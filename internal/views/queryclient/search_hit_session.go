package queryclient

import (
	"context"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/searchutil/hitlocation"
	searchstream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/util/shallowcopy"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/contextutil"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/internal/views/viewquery/hitpin"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type hitOwner struct {
	walReplica *types.PChannelInfoAssigned
	node       qviews.WorkNode
	request    *viewpb.ReadSearchHitsRequest
}

// SearchHitReader materializes and releases the physical hits of one Search attempt.
type SearchHitReader interface {
	ReadFused(context.Context, [][]SearchHitRef, []int64, []string) ([]*schemapb.FieldData, error)
	Close(context.Context) error
}

// SearchHitSession binds worker tokens to their issuing RPCs. It is owned by
// one Search attempt and can serve multiple projections before Close.
type SearchHitSession struct {
	client SearchHitClient[qviews.WorkNode]
	mu     sync.Mutex
	owners map[string]hitOwner
	closed bool
}

type retainingSearchClient struct {
	ViewQueryServiceClient
	session *SearchHitSession
}

func retainRequest(req *viewpb.SearchOnViewRequest) *viewpb.SearchOnViewRequest {
	if req.GetExecutionOptions().GetFilterOnly() {
		return req
	}
	// Worker requests can share execution options with other concurrent RPCs.
	out := shallowcopy.Message(req)
	out.ExecutionOptions = shallowcopy.Message(req.ExecutionOptions)
	out.ExecutionOptions.RetainHitLocations = true
	return out
}

func (c *retainingSearchClient) SearchOnView(ctx context.Context, node qviews.WorkNode, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
	result, err := c.ViewQueryServiceClient.SearchOnView(ctx, node, retainRequest(req))
	if err == nil {
		err = c.session.remember(ctx, node, req, result.GetLegacyResults())
	}
	return result, err
}

func (c *retainingSearchClient) SearchOnViewStream(ctx context.Context, node qviews.WorkNode, req *viewpb.SearchOnViewRequest) (searchstream.ReduceStream, error) {
	stream, err := c.ViewQueryServiceClient.SearchOnViewStream(ctx, node, retainRequest(req))
	if err != nil {
		return nil, err
	}
	return &pinStream{ReduceStream: stream, record: func(r *internalpb.SearchResults) error { return c.session.remember(ctx, node, req, r) }}, nil
}

type pinStream struct {
	searchstream.ReduceStream
	record func(*internalpb.SearchResults) error
}

func (s *pinStream) Recv() (*internalpb.SearchResults, error) {
	r, err := s.ReduceStream.Recv()
	if err == nil {
		err = s.record(r)
	}
	return r, err
}

func (s *SearchHitSession) remember(ctx context.Context, node qviews.WorkNode, req *viewpb.SearchOnViewRequest, r *internalpb.SearchResults) error {
	record := func(loc *internalpb.SearchHitLocations) error {
		if loc == nil {
			return nil
		}
		if len(loc.PinToken) == 0 || len(loc.PinTokens) != 0 {
			return merr.WrapErrServiceInternalMsg("expected a worker-local Search hit pin")
		}
		key := string(loc.PinToken)
		s.mu.Lock()
		if _, ok := s.owners[key]; ok {
			s.mu.Unlock()
			return nil
		}
		owner := hitOwner{node: node, walReplica: contextutil.QueryWALReplica(ctx), request: &viewpb.ReadSearchHitsRequest{ShardId: req.ShardId, Version: req.Version, Mvcc: req.Mvcc, CollectionId: req.GetLegacyReq().GetCollectionID(), SchemaVersion: req.GetLegacyReq().GetSchemaVersion(), PinToken: loc.PinToken}}
		closed := s.closed
		if !closed {
			s.owners[key] = owner
		}
		s.mu.Unlock()
		if closed {
			return s.release(ctx, owner)
		}
		return nil
	}
	if err := record(r.GetHitLocations()); err != nil {
		return err
	}
	for _, sub := range r.GetSubResults() {
		if err := record(sub.GetHitLocations()); err != nil {
			return err
		}
	}
	return nil
}

func (s *SearchHitSession) release(ctx context.Context, owner hitOwner) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	status, err := s.client.ReleaseSearchHits(contextutil.WithQueryWALReplica(ctx, owner.walReplica), owner.node, &viewpb.ReleaseSearchHitsRequest{ShardId: owner.request.ShardId, PinToken: owner.request.PinToken})
	return merr.CheckRPCCall(status, err)
}

func (s *SearchHitSession) Close(ctx context.Context) error {
	s.mu.Lock()
	owners := s.owners
	s.owners = nil
	s.closed = true
	s.mu.Unlock()
	var group errgroup.Group
	for _, owner := range owners {
		group.Go(func() error { return s.release(ctx, owner) })
	}
	return group.Wait()
}

type hitReadBatch struct {
	owner      hitOwner
	groups     []*viewpb.SegmentHitOffsets
	groupIndex map[int64]int
	starts     []int
	result     []*schemapb.FieldData
	indexer    *typeutil.FieldDataIdxComputer
}
type hitSlot struct {
	batch      *hitReadBatch
	group, row int
}

// Read gathers fields for selected physical hits in their supplied order. A
// pin may contribute several disjoint runs and different hits can share a PK.
func (s *SearchHitSession) Read(ctx context.Context, loc *internalpb.SearchHitLocations, fields []int64, dynamic []string) ([]*schemapb.FieldData, error) {
	if loc == nil {
		return nil, merr.WrapErrServiceInternalMsg("missing selected Search hit locations")
	}
	rows := len(loc.SegmentIds)
	if err := hitlocation.Validate(loc, rows); err != nil {
		return nil, err
	}
	if rows == 0 {
		return nil, nil
	}
	batches := make(map[string]*hitReadBatch)
	slots := make([]hitSlot, 0, rows)
	s.mu.Lock()
	for i, seg := range loc.SegmentIds {
		token := string(hitlocation.TokenAt(loc, int64(i)))
		b := batches[token]
		if b == nil {
			owner, ok := s.owners[token]
			if !ok {
				s.mu.Unlock()
				return nil, merr.WrapErrServiceInternalMsg("unknown Search hit owner")
			}
			b = &hitReadBatch{owner: owner, groupIndex: map[int64]int{}}
			batches[token] = b
		}
		g, ok := b.groupIndex[seg]
		if !ok {
			g = len(b.groups)
			b.groupIndex[seg] = g
			b.groups = append(b.groups, &viewpb.SegmentHitOffsets{SegmentId: seg})
		}
		group := b.groups[g]
		slots = append(slots, hitSlot{batch: b, group: g, row: len(group.Offsets)})
		group.Offsets = append(group.Offsets, loc.SegmentOffsets[i])
	}
	s.mu.Unlock()
	group, readCtx := errgroup.WithContext(ctx)
	for _, b := range batches {
		group.Go(func() error {
			req := proto.Clone(b.owner.request).(*viewpb.ReadSearchHitsRequest)
			req.OutputFieldIds = fields
			req.DynamicFields = dynamic
			req.Segments = b.groups
			result, err := s.client.ReadSearchHits(contextutil.WithQueryWALReplica(readCtx, b.owner.walReplica), b.owner.node, req)
			if err := merr.CheckRPCCall(result, err); err != nil {
				return err
			}
			if len(result.FieldsData) != len(fields) {
				return merr.WrapErrServiceInternalMsg("incomplete Search hit response")
			}
			n := 0
			for _, g := range b.groups {
				b.starts = append(b.starts, n)
				n += len(g.Offsets)
			}
			byID := make(map[int64]*schemapb.FieldData, len(fields))
			for _, f := range result.FieldsData {
				byID[f.GetFieldId()] = f
			}
			b.result = make([]*schemapb.FieldData, len(fields))
			for i, id := range fields {
				f := byID[id]
				if f == nil {
					return merr.WrapErrServiceInternalMsg("missing Search hit response field %d", id)
				}
				b.result[i] = f
				count, err := funcutil.GetNumRowOfFieldData(f)
				if err != nil {
					return err
				}
				if count != uint64(n) {
					return merr.WrapErrServiceInternalMsg("incomplete Search hit field %d", f.FieldId)
				}
			}
			b.indexer = typeutil.NewFieldDataIdxComputer(b.result)
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	out := typeutil.PrepareResultFieldData(slots[0].batch.result, int64(rows))
	limit := paramtable.Get().QuotaConfig.MaxOutputSize.GetAsInt64()
	var size int64
	for _, slot := range slots {
		b := slot.batch
		idx := int64(slot.row + b.starts[slot.group])
		size += typeutil.AppendFieldData(out, b.result, idx, b.indexer.Compute(idx)...)
		if size > limit {
			return nil, merr.WrapErrServiceQuotaExceeded("Search hit materialization exceeds output limit")
		}
	}
	return out, nil
}

// SearchHitRef identifies one contributing row in a validated reduction result.
type SearchHitRef struct {
	Locations *internalpb.SearchHitLocations
	Row       int64
}

// ReadFused reads one physical row per output slot. The caller supplies only
// the contributions to that slot, keeping independent query vectors separate.
func (s *SearchHitSession) ReadFused(ctx context.Context, slots [][]SearchHitRef, fields []int64, dynamic []string) ([]*schemapb.FieldData, error) {
	if len(slots) == 0 {
		return nil, nil
	}
	var rows hitlocation.Builder
	validated := make(map[*internalpb.SearchHitLocations]bool)
	for _, group := range slots {
		if len(group) == 0 {
			return nil, merr.WrapErrServiceInternalMsg("missing contributors to fused Search hit")
		}
		var owner hitOwner
		var segment, offset int64
		for i, ref := range group {
			loc := ref.Locations
			if loc == nil || ref.Row < 0 || ref.Row >= int64(len(loc.SegmentIds)) {
				return nil, merr.WrapErrServiceInternalMsg("invalid fused Search hit reference")
			}
			if !validated[loc] {
				if err := hitlocation.Validate(loc, len(loc.SegmentIds)); err != nil {
					return nil, err
				}
				validated[loc] = true
			}
			token := hitlocation.TokenAt(loc, ref.Row)
			s.mu.Lock()
			candidate, ok := s.owners[string(token)]
			s.mu.Unlock()
			if !ok {
				return nil, viewerror.NewViewInvalidated("Search hit pin is no longer bound to this attempt")
			}
			if i == 0 {
				owner, segment, offset = candidate, loc.SegmentIds[ref.Row], loc.SegmentOffsets[ref.Row]
				rows.Append(loc, ref.Row)
				continue
			}
			a, b := owner.request, candidate.request
			if segment != loc.SegmentIds[ref.Row] || offset != loc.SegmentOffsets[ref.Row] || owner.node.Key() != candidate.node.Key() ||
				(owner.node.NodeType() == qviews.NodeTypeStreamingNode && !hitpin.SameIssuer(a.PinToken, b.PinToken)) ||
				a.CollectionId != b.CollectionId || a.SchemaVersion != b.SchemaVersion ||
				!proto.Equal(a.ShardId, b.ShardId) || !proto.Equal(a.Version, b.Version) || !proto.Equal(a.Mvcc, b.Mvcc) {
				return nil, viewerror.NewViewInvalidated("fused Search contributions refer to different physical rows")
			}
		}
	}
	return s.Read(ctx, rows.Locations(), fields, dynamic)
}
