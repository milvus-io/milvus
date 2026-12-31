package idf

import (
	"context"
	"sync"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/queryresource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/internal/util/function"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

var (
	_ queryresource.QueryRuntimeModuleBuilder = (*Provider)(nil)
	_ queryresource.QueryRuntimeModuleBuilder = (*FutureProvider)(nil)
)

// Provider resolves growing fragments and sealed statistics for an exact DataView.
type Provider struct {
	client       datapb.DataCoordClient
	chunkManager storage.ChunkManager
}

type ProviderOption func(*Provider)

func WithChunkManager(chunkManager storage.ChunkManager) ProviderOption {
	return func(p *Provider) {
		p.chunkManager = chunkManager
	}
}

func NewProvider(client datapb.DataCoordClient, opts ...ProviderOption) *Provider {
	provider := &Provider{client: client}
	for _, opt := range opts {
		opt(provider)
	}
	return provider
}

type FutureProvider struct {
	client       *syncutil.Future[types.MixCoordClient]
	chunkManager storage.ChunkManager
}

func NewFutureProvider(client *syncutil.Future[types.MixCoordClient], opts ...ProviderOption) *FutureProvider {
	provider := &Provider{}
	for _, opt := range opts {
		opt(provider)
	}
	return &FutureProvider{
		client:       client,
		chunkManager: provider.chunkManager,
	}
}

func (p *FutureProvider) NewRuntime() (queryresource.QueryRuntimeModule, error) {
	return &StatsManager{future: p}, nil
}

func (p *Provider) NewRuntime() (queryresource.QueryRuntimeModule, error) {
	return &StatsManager{provider: p}, nil
}

// StatsManager owns the BM25 fields shared by the QueryViews of one vchannel.
// Each View binds its own replica's Global manager separately.
type StatsManager struct {
	shards                      map[int64]*shardStats // replica ID within this vchannel
	mu                          sync.RWMutex
	provider                    *Provider
	future                      *FutureProvider
	prepareMu                   sync.Mutex
	cond                        *sync.Cond
	refresh                     *schemaRefresh
	fields                      map[fieldKey]*fieldResource
	bindings                    map[bindingKey]*resolvedBinding
	minDataVersion              qviews.DataVersion
	minRequiredStreamingVersion int64
	sealCoverageKnown           bool
	appliedSealedVersion        int64
	view                        walview.VChannelWALView
	closed                      bool
}

// Bootstrap only installs the WAL capture/ordering context. All schema-dependent
// statistics belong to explicit View bindings, including the initial View.
func (r *StatsManager) Prepare(ctx context.Context, view walview.VChannelWALView) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return context.Canceled
	}
	r.cond = sync.NewCond(&r.mu)
	r.view = walview.VChannelWALView{
		CaptureQueryView:            view.CaptureQueryView,
		CaptureQueryViewWithContext: view.CaptureQueryViewWithContext,
		RuntimeContext:              view.RuntimeContext,
		ResourceEventBarrier:        view.ResourceEventBarrier,
	}
	if view.CaptureQueryMetadata != nil {
		r.view.CaptureQueryViewWithContext = view.CaptureQueryMetadata
	}
	r.minDataVersion = view.SegmentSnapshot.DataVersion
	r.minRequiredStreamingVersion = view.RequiredStreamingVersion
	r.sealCoverageKnown = view.SyncShardAssignments != nil
	r.appliedSealedVersion = view.RequiredStreamingVersion
	r.fields = make(map[fieldKey]*fieldResource)
	r.bindings = make(map[bindingKey]*resolvedBinding)
	return nil
}

func (r *StatsManager) resolveProvider(ctx context.Context) (*Provider, error) {
	if r.provider != nil {
		return r.provider, nil
	}
	if r.future == nil {
		return nil, merr.WrapErrServiceInternalMsg("BM25 stats provider is nil")
	}
	if r.future.client == nil {
		return nil, merr.WrapErrServiceInternalMsg("mixcoord client future is nil")
	}
	client, err := r.future.client.GetWithContext(ctx)
	if err != nil {
		return nil, err
	}
	return &Provider{
		client:       client,
		chunkManager: r.future.chunkManager,
	}, nil
}

func loadFieldIDs(fields []*viewpb.LoadFieldConfig) []int64 {
	ids := make([]int64, 0, len(fields))
	for _, field := range fields {
		ids = append(ids, field.GetFieldId())
	}
	return ids
}

// BeforeRelease advances the retention floor shared by all growing fields.
func (r *StatsManager) BeforeRelease(ctx context.Context, target qviews.DataVersion, requiredStreamingVersion int64) error {
	if !r.prepareMu.TryLock() {
		return merr.WrapErrServiceNotReadyMsg("BM25 field preparation is in progress")
	}
	defer r.prepareMu.Unlock()
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	if target.GTE(r.minDataVersion) {
		r.minDataVersion = target
		r.minRequiredStreamingVersion = max(r.minRequiredStreamingVersion, requiredStreamingVersion)
	}
	if len(r.fields) > 0 && r.sealCoverageKnown && r.appliedSealedVersion < r.minRequiredStreamingVersion {
		r.mu.Unlock()
		return nodescheduler.ErrDelay
	}
	target = r.minDataVersion
	fields := r.fields
	r.mu.Unlock()
	// prepareMu stabilizes field ownership while live WAL events continue.
	for _, field := range fields {
		if field.growing != nil {
			field.growing.advanceFloor(target)
		}
	}
	return nil
}

func (r *StatsManager) ApplyLiveEvent(ctx context.Context, event walview.VChannelResourceEvent) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	// Capture needs the WAL owner lock to install its snapshot. Until then,
	// blocking dispatch could stall an observer holding that same lock.
	for r.refresh != nil && !r.refresh.capturing && r.refresh.err == nil && len(r.refresh.pending) >= 1024 && !r.closed {
		r.cond.Wait()
	}
	if r.closed {
		return nil
	}
	if covered := event.SealedVersionCovered; covered != nil {
		r.sealCoverageKnown = true
		r.appliedSealedVersion = max(r.appliedSealedVersion, covered.StreamingVersion)
		return nil
	}
	if stage := r.refresh; stage != nil && stage.err == nil && stage.includes(event) {
		stage.pending = append(stage.pending, event)
	}
	for _, field := range r.fields {
		if field.growing != nil && field.coverage.includes(event) {
			if err := field.growing.ApplyLiveEvent(ctx, event); err != nil {
				return err
			}
		}
	}
	return nil
}
func (*StatsManager) Advance(qviews.DataVersion) {}
func (r *StatsManager) Close() {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return
	}
	r.closed = true
	if r.cond != nil {
		r.cond.Broadcast()
	}
	fields, shards := r.fields, r.shards
	r.fields, r.shards = nil, nil
	r.bindings = nil
	r.mu.Unlock()
	for _, shard := range shards {
		shard.DiscardLegacyFiles()
	}
	for _, field := range fields {
		if field.growing != nil {
			field.growing.Close()
		}
	}
}

func (r *growingRuntime) collectGrowingInsertStats(ctx context.Context, stats bm25Stats, insert walview.SegmentInsertMessage) error {
	if len(stats) == 0 {
		return nil
	}
	request, err := insert.RowsReader.ReadRows(ctx, r.schema, insert.Rows)
	if err != nil {
		return err
	}
	missing := false
	for fieldID := range stats {
		if !function.HasFieldData(request.GetFieldsData(), fieldID) {
			missing = true
			break
		}
	}
	if missing {
		request = storage.CopyInsertRequestMetadata(request)
		// Only fill outputs required by this field. Retained read schemas can
		// contain removed or unrelated functions whose inputs are no longer written.
		for fieldID := range stats {
			if function.HasFieldData(request.GetFieldsData(), fieldID) {
				continue
			}
			if _, err := function.GetManager().RunWithRunner(ctx, r.collectionID, r.functionKey, fieldID, func(runner function.FunctionRunner) error {
				_, err := function.FillFunctionFields([]function.FunctionRunner{runner}, request)
				return err
			}); err != nil {
				return err
			}
		}
	}
	for fieldID, fieldStats := range stats {
		var sparse *schemapb.SparseFloatArray
		for _, data := range request.GetFieldsData() {
			if data.GetFieldId() == fieldID {
				sparse = data.GetVectors().GetSparseFloatVector()
				break
			}
		}
		if sparse == nil || len(sparse.GetContents()) != int(request.GetNumRows()) {
			return merr.WrapErrDataIntegrityMsg("BM25 insert field %d does not contain all %d rows", fieldID, request.GetNumRows())
		}
		fieldStats.AppendBytes(sparse.GetContents()...)
	}
	return nil
}

func validateResourceResponseFor(collectionID int64, vchannel string, dataVersion qviews.DataVersion, resp *datapb.GetStreamingNodeQueryViewResourcesResponse) error {
	if resp.GetCollectionId() != collectionID {
		return merr.WrapErrServiceInternalMsg(
			"bm25 resource response mismatch: request collection %d, response collection %d",
			collectionID,
			resp.GetCollectionId(),
		)
	}
	if resp.GetVchannel() != vchannel {
		return merr.WrapErrServiceInternalMsg(
			"bm25 resource response mismatch: request vchannel %s, response vchannel %s",
			vchannel,
			resp.GetVchannel(),
		)
	}
	if resp.GetDataVersion() == nil {
		return merr.WrapErrServiceInternalMsg("bm25 resource response mismatch: response data version is nil")
	}
	responseVersion := qviews.FromProtoDataVersion(resp.GetDataVersion())
	if !responseVersion.EQ(dataVersion) {
		return merr.WrapErrServiceInternalMsg(
			"bm25 resource response mismatch: request data version %s, response data version %s",
			dataVersion.String(),
			responseVersion.String(),
		)
	}
	return nil
}
