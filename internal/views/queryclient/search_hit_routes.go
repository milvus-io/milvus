package queryclient

import (
	"context"
	"sync"

	"github.com/cockroachdb/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/queryutil"
	"github.com/milvus-io/milvus/internal/util/searchutil/hitlocation"
	searchstream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/util/shallowcopy"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/contextutil"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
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
	request    *viewpb.ReadHitsOnViewRequest
}

// SearchHitReader projects rows selected by one Search attempt.
type SearchHitReader interface {
	Read(context.Context, *internalpb.SearchHitLocations, []int64, []string) ([]*schemapb.FieldData, error)
}

// searchHitRoutes stores one route per responding RPC. No worker handle
// survives the RPC, so abandoning a stream needs no additional cleanup.
type searchHitRoutes struct {
	client SearchHitClient[qviews.WorkNode]
	mu     sync.Mutex
	owners []hitOwner
}

type locationSearchClient struct {
	ViewQueryServiceClient
	routes *searchHitRoutes
}

func locationRequest(req *viewpb.SearchOnViewRequest) *viewpb.SearchOnViewRequest {
	if req.GetExecutionOptions().GetFilterOnly() {
		return req
	}
	// Worker requests can share execution options with other concurrent RPCs.
	out := shallowcopy.Message(req)
	out.ExecutionOptions = shallowcopy.Message(req.ExecutionOptions)
	out.ExecutionOptions.ReturnHitLocations = true
	return out
}

func (c *locationSearchClient) SearchOnView(ctx context.Context, node qviews.WorkNode, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
	var executed *types.PChannelInfoAssigned
	result, err := c.ViewQueryServiceClient.SearchOnView(contextutil.WithQueryWALReplicaSink(ctx, &executed), node, locationRequest(req))
	if err == nil {
		if executed != nil {
			ctx = contextutil.WithQueryWALReplica(ctx, executed)
		}
		err = c.routes.recorder(ctx, node, req)(result.GetLegacyResults())
	}
	return result, err
}

func (c *locationSearchClient) SearchOnViewStream(ctx context.Context, node qviews.WorkNode, req *viewpb.SearchOnViewRequest) (searchstream.ReduceStream, error) {
	var executed *types.PChannelInfoAssigned
	stream, err := c.ViewQueryServiceClient.SearchOnViewStream(contextutil.WithQueryWALReplicaSink(ctx, &executed), node, locationRequest(req))
	if err != nil {
		return nil, err
	}
	if executed != nil {
		ctx = contextutil.WithQueryWALReplica(ctx, executed)
	}
	return &locationStream{ReduceStream: stream, record: c.routes.recorder(ctx, node, req)}, nil
}

type locationStream struct {
	searchstream.ReduceStream
	record func(*internalpb.SearchResults) error
}

func (s *locationStream) Recv() (*internalpb.SearchResults, error) {
	r, err := s.ReduceStream.Recv()
	if err == nil {
		err = s.record(r)
	}
	return r, err
}

func (s *searchHitRoutes) recorder(ctx context.Context, node qviews.WorkNode, req *viewpb.SearchOnViewRequest) func(*internalpb.SearchResults) error {
	source := sync.OnceValue(func() uint32 {
		owner := hitOwner{node: node, walReplica: contextutil.QueryWALReplica(ctx), request: &viewpb.ReadHitsOnViewRequest{
			ShardId: req.ShardId, Version: req.Version, Mvcc: req.Mvcc, CollectionId: req.GetLegacyReq().GetCollectionID(), SchemaVersion: req.GetLegacyReq().GetSchemaVersion(),
		}}
		s.mu.Lock()
		defer s.mu.Unlock()
		index := uint32(len(s.owners))
		s.owners = append(s.owners, owner)
		return index
	})
	record := func(loc *internalpb.SearchHitLocations) error {
		if loc == nil {
			return nil
		}
		if len(loc.SourceIndices) != 0 {
			return merr.WrapErrServiceInternalMsg("worker returned proxy-local Search sources")
		}
		loc.SourceIndices = make([]uint32, len(loc.SegmentIds))
		for i := range loc.SourceIndices {
			loc.SourceIndices[i] = source()
		}
		return nil
	}
	return func(r *internalpb.SearchResults) error {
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
}

// Only loss of the original worker during projection invalidates the routes.
// Let the outer DQL policy decide whether it can obtain a new snapshot.
func hitReadError(err error) error {
	if err == nil {
		return nil
	}
	ve := viewerror.AsViewError(err)
	var session *viewerror.NodeSessionUnavailable
	if errors.As(err, &session) || ve.IsOnShutdown() || ve.IsNotPrimary() || status.Code(err) == codes.Unavailable {
		return ToMilvusError(viewerror.NewViewInvalidated("Search hit worker unavailable: %v", err))
	}
	return ToMilvusError(err)
}

type hitReadBatch struct {
	owner      hitOwner
	groups     []*viewpb.SegmentHitOffsets
	groupIndex map[int64]*hitReadGroup
	starts     []int
	result     []*schemapb.FieldData
	rowSizes   []int64
	compact    [][]int
}

type hitReadGroup struct {
	index int
	rows  map[int64]int
}

type hitSlot struct {
	batch      *hitReadBatch
	group, row int
}

func (b *hitReadBatch) add(seg, offset int64) hitSlot {
	g := b.groupIndex[seg]
	if g == nil {
		g = &hitReadGroup{index: len(b.groups), rows: make(map[int64]int)}
		b.groupIndex[seg] = g
		b.groups = append(b.groups, &viewpb.SegmentHitOffsets{SegmentId: seg})
	}
	// Fetch a physical row once per source, even when multiple queries select it.
	row, ok := g.rows[offset]
	if !ok {
		group := b.groups[g.index]
		row = len(group.Offsets)
		g.rows[offset] = row
		group.Offsets = append(group.Offsets, offset)
	}
	return hitSlot{batch: b, group: g.index, row: row}
}

// Read gathers fields for selected physical hits in their supplied order. A
// worker may contribute several disjoint runs and different hits can share a PK.
func (s *searchHitRoutes) Read(ctx context.Context, loc *internalpb.SearchHitLocations, fields []int64, dynamic []string) ([]*schemapb.FieldData, error) {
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
	if len(loc.SourceIndices) != rows {
		return nil, merr.WrapErrServiceInternalMsg("missing Search hit sources")
	}
	batches := make(map[uint32]*hitReadBatch)
	slots := make([]hitSlot, 0, rows)
	s.mu.Lock()
	for i, seg := range loc.SegmentIds {
		source := loc.SourceIndices[i]
		b := batches[source]
		if b == nil {
			if uint64(source) >= uint64(len(s.owners)) {
				s.mu.Unlock()
				return nil, merr.WrapErrServiceInternalMsg("unknown Search hit owner")
			}
			b = &hitReadBatch{owner: s.owners[source], groupIndex: make(map[int64]*hitReadGroup)}
			batches[source] = b
		}
		slots = append(slots, b.add(seg, loc.SegmentOffsets[i]))
	}
	s.mu.Unlock()
	batchList := make([]*hitReadBatch, 0, len(batches))
	for _, b := range batches {
		b.groupIndex = nil
		batchList = append(batchList, b)
	}
	var changed <-chan struct{}
	if availability, ok := s.client.(interface {
		UnavailableQueryNodes() ([]int64, <-chan struct{})
	}); ok {
		_, changed = availability.UnavailableQueryNodes()
	}
	if err := fanOut(ctx, len(batchList), func(readCtx context.Context, i int) error {
		b := batchList[i]
		req := proto.Clone(b.owner.request).(*viewpb.ReadHitsOnViewRequest)
		req.OutputFieldIds = fields
		req.DynamicFields = dynamic
		req.Segments = b.groups
		rpcCtx := contextutil.WithQueryWALReplica(readCtx, b.owner.walReplica)
		if changed != nil {
			rpcCtx = context.WithValue(rpcCtx, routingAttemptKey{}, &routingAttempt{
				pickerChanged: changed,
				collectionID:  req.GetCollectionId(),
			})
		}
		response, err := s.client.ReadHitsOnView(rpcCtx, b.owner.node, req)
		if err != nil {
			return err
		}
		result := response.GetLegacyResults()
		if result == nil {
			return merr.WrapErrServiceInternalMsg("missing ReadHitsOnView results")
		}
		if err := merr.CheckRPCCall(result, nil); err != nil {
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
		b.prepareScatter(n)
		return nil
	}); err != nil {
		public := hitReadError(err)
		if r := QueryRetryContextFromContext(ctx); r != nil {
			_ = r.publicError(err)
			if errors.IsAny(public, merr.ErrServiceUnavailable, merr.ErrQueryViewNotReady) &&
				r.WorkerAttributedFailure() && !IsAllCandidatesExcluded(public) && retryableQueryError(err) {
				r.MarkRetainedFailure()
			}
		}
		return nil, public
	}
	return scatterSearchHits(slots)
}

func (b *hitReadBatch) prepareScatter(n int) {
	// Repeated hits can jump backwards through compact nullable vectors.
	// Index them once instead of rescanning the validity mask for each jump.
	for i, field := range b.result {
		if typeutil.IsCompactNullableVectorFieldData(field) {
			if b.compact == nil {
				b.compact = make([][]int, len(b.result))
			}
			b.compact[i], _ = typeutil.BuildNullableVectorDataIndices(typeutil.GetFieldDataValidData(field))
		}
	}
	sizes := queryutil.NewOrderedRowSizeCalculator(b.result, nil, nil)
	b.rowSizes = make([]int64, n)
	for i := range b.rowSizes {
		b.rowSizes[i] = sizes.RowSize(int64(i))
	}
}

func scatterSearchHits(slots []hitSlot) ([]*schemapb.FieldData, error) {
	fields := slots[0].batch.result
	// Charge every occurrence before allocating the expanded output columns.
	limit := paramtable.Get().QuotaConfig.MaxOutputSize.GetAsInt64()
	validRows := make([]int64, len(fields))
	var size int64
	for _, slot := range slots {
		b := slot.batch
		idx := slot.row + b.starts[slot.group]
		size += b.rowSizes[idx]
		for i, compact := range b.compact {
			if compact != nil && compact[idx] >= 0 {
				validRows[i]++
			}
		}
		if size > limit {
			return nil, merr.WrapErrParameterInvalidMsg("Search hit materialization exceeds the maxOutputSize limit %d", limit)
		}
	}
	out := make([]*schemapb.FieldData, len(fields))
	for i, field := range fields {
		out[i] = typeutil.PrepareFieldData(field, int64(len(slots)), validRows[i])
	}
	indices := make([]int64, len(fields))
	for _, slot := range slots {
		b := slot.batch
		idx := int64(slot.row + b.starts[slot.group])
		for i, compact := range b.compact {
			indices[i] = idx
			if compact != nil {
				indices[i] = int64(compact[idx])
			}
		}
		typeutil.AppendFieldData(out, b.result, idx, indices[:len(b.compact)]...)
	}
	return out, nil
}
