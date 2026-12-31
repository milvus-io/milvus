package idf

import (
	"context"
	"fmt"
	"slices"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/queryresource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/internal/util/function"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
)

type schemaRefresh struct {
	capturing bool
	timeTick  uint64
	version   qviews.DataVersion
	pending   []walview.VChannelResourceEvent
	err       error
}

func (s *schemaRefresh) includes(event walview.VChannelResourceEvent) bool {
	if s.capturing {
		// WAL messages are in the snapshot. Assignment sync can deliver a
		// first seal after the segment baseline was read but before install.
		return event.SegmentSealed != nil
	}
	if event.Message != nil {
		return event.Message.TimeTick() > s.timeTick
	}
	return event.SegmentSealed != nil && event.SegmentSealed.SealedAtDataVersion.GT(s.version)
}

// VChannel is implicit in the owning StatsManager. Field semantics and the
// statistics scope identify data shared by View bindings.
type fieldKey struct {
	scope     string
	fieldID   int64
	signature string
}
type fieldResource struct {
	key      fieldKey
	refs     int
	growing  *growingRuntime
	coverage schemaRefresh
}

// Only live views retain a resolution. The fields themselves can outlive
// this identity when another schema or load scope shares their statistics.
type bindingKey struct {
	schemaVersion   int32
	loadInfoVersion uint64
}

type resolvedBinding struct {
	fields []*fieldResource
	refs   int
}

type viewBinding struct {
	boundKey       bindingKey
	hasBoundKey    bool
	pendingBarrier bool
	manager        *StatsManager
	meta           *viewpb.QueryViewMeta
	fields         []*fieldResource
	resolved       bool
	// Global pins can precede schema resolution and must survive a partial Prepare.
	byField map[int64]*viewFieldStats
	globals *shardStats
	// Retain paths for the pinned DataVersion until legacy acquisition succeeds.
	pendingLegacy map[int64]map[int64][]string
	released      bool
}

func (r *StatsManager) BindView(meta *viewpb.QueryViewMeta) queryresource.QueryViewResource {
	return &viewBinding{manager: r, meta: meta}
}

func partitionScopeKey(ids []int64) string {
	if ids == nil {
		return "all"
	}
	ids = slices.Clone(ids)
	slices.Sort(ids)
	ids = slices.Compact(ids)
	return fmt.Sprint(ids)
}

func (b *viewBinding) Prepare(ctx context.Context, loadInfo queryresource.LoadInfoProvider) error {
	if err := b.acquireGlobals(ctx); err != nil {
		return err
	}
	if err := b.prepareFields(ctx, loadInfo); err != nil {
		return err
	}
	// All fields share the View's load scope. Keep legacy lookup and
	// partition I/O outside the growing fields' preparation lock.
	if !b.resolved && len(b.fields) > 0 {
		if err := b.acquireViewLegacy(ctx, b.fields[0].growing.partitionIDs); err != nil {
			return err
		}
	}
	b.resolved = true
	for _, field := range b.fields {
		global := b.byField[field.key.fieldID].global
		if global == nil {
			continue
		}
		if err := global.PreparePartitions(ctx, field.growing.partitionIDs); err != nil {
			return err
		}
	}
	return nil
}

func (b *viewBinding) prepareFields(ctx context.Context, loadInfo queryresource.LoadInfoProvider) error {
	r := b.manager
	if !r.prepareMu.TryLock() {
		return merr.WrapErrServiceNotReadyMsg("BM25 field preparation is in progress")
	}
	defer r.prepareMu.Unlock()
	r.mu.RLock()
	base, closed, floor := r.view, r.closed, r.minDataVersion
	required := max(b.meta.GetRequiredStreamingVersion(), r.minRequiredStreamingVersion)
	waitForSeals := r.sealCoverageKnown && r.appliedSealedVersion < required
	r.mu.RUnlock()
	if closed {
		return context.Canceled
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if waitForSeals {
		return nodescheduler.ErrDelay
	}
	if b.resolved {
		return nil
	}
	key := bindingKey{schemaVersion: b.meta.GetSchemaVersion(), loadInfoVersion: b.meta.GetLoadInfoVersion()}
	if b.fields == nil && key.loadInfoVersion > 0 {
		b.acquireActive(key)
	}
	// A non-nil empty slice is a resolved collection without BM25 fields.
	// Retain acquired references across preparation retries, including ErrDelay.
	if b.fields == nil || !fieldsReady(b.fields) {
		return b.prepareSnapshot(ctx, base, floor, required, key, loadInfo)
	}
	return b.finish(ctx, base.ResourceEventBarrier, key)
}

func fieldsReady(fields []*fieldResource) bool {
	for _, field := range fields {
		if field.growing == nil {
			return false
		}
	}
	return true
}

func (b *viewBinding) acquireActive(key bindingKey) {
	r := b.manager
	r.mu.Lock()
	defer r.mu.Unlock()
	spec := r.bindings[key]
	if spec == nil || !fieldsReady(spec.fields) {
		return
	}
	for _, field := range spec.fields {
		if r.fields[field.key] != field {
			return
		}
	}
	b.fields = make([]*fieldResource, 0, len(spec.fields))
	for _, field := range spec.fields {
		field.refs++
		b.fields = append(b.fields, field)
		b.fieldStats(field.key.fieldID).resource = field
	}
	spec.refs++
	b.boundKey, b.hasBoundKey = key, true
}

func (b *viewBinding) prepareSnapshot(ctx context.Context, base walview.VChannelWALView, floor qviews.DataVersion, required int64, key bindingKey, loadInfo queryresource.LoadInfoProvider) error {
	r := b.manager
	if base.CaptureQueryView == nil && base.CaptureQueryViewWithContext == nil {
		return merr.WrapErrServiceInternalMsg("BM25 preparation has no WAL snapshot provider")
	}
	target := proto.Clone(b.meta).(*viewpb.QueryViewMeta)
	// A newer View can prepare first. Seed shared growing at the oldest retained
	// DataVersion. Global pins and legacy resource lookups still use b.meta.
	target.Version.DataVersion = floor.IntoProto()
	target.RequiredStreamingVersion = required
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	if base.RuntimeContext != nil {
		stop := context.AfterFunc(base.RuntimeContext, cancel)
		defer stop()
	}
	// Start buffering seals before reading the baseline. Another View can
	// finish assignment sync before Capture installs our snapshot.
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return context.Canceled
	}
	stage := &schemaRefresh{capturing: true}
	r.refresh = stage
	r.mu.Unlock()
	defer func() { r.mu.Lock(); r.refresh = nil; r.cond.Broadcast(); r.mu.Unlock() }()
	stop := context.AfterFunc(ctx, func() { r.mu.Lock(); stage.err = ctx.Err(); r.cond.Broadcast(); r.mu.Unlock() })
	defer stop()
	var view walview.VChannelWALView
	if !base.Capture(ctx, target, func(v walview.VChannelWALView) {
		view = v
		r.mu.Lock()
		stage.timeTick = v.BaseGrowingTimeTick
		stage.version = v.SegmentSnapshot.DataVersion
		stage.capturing = false
		r.mu.Unlock()
	}) {
		return merr.WrapErrServiceNotReadyMsg("BM25 schema snapshot is not ready")
	}
	if view.Schema.GetVersion() != b.meta.GetSchemaVersion() {
		return merr.WrapErrServiceNotReadyMsg("BM25 schema snapshot version mismatch")
	}
	if loadInfo != nil {
		info, err := loadInfo.QueryViewLoadInfo(ctx, view.CollectionID, b.meta.GetLoadInfoVersion())
		if err != nil {
			return err
		}
		view.PartitionIDs = append([]int64{}, info.PartitionIDs...)
		view.RequiredFields = info.RequiredFields
	}
	if b.fields == nil {
		allowed := make(map[int64]bool)
		for _, field := range view.RequiredFields {
			allowed[field.GetFieldId()] = true
		}
		scope := partitionScopeKey(view.PartitionIDs)
		keys := make([]fieldKey, 0)
		for _, fn := range view.Schema.GetFunctions() {
			if fn.GetType() != schemapb.FunctionType_BM25 || len(fn.GetOutputFieldIds()) != 1 {
				continue
			}
			id := fn.GetOutputFieldIds()[0]
			if !allowed[id] {
				continue
			}
			signature, err := function.FunctionSignature(view.Schema, fn)
			if err != nil {
				return err
			}
			keys = append(keys, fieldKey{scope, id, signature})
		}
		r.mu.Lock()
		if r.closed {
			r.mu.Unlock()
			return context.Canceled
		}
		b.fields = make([]*fieldResource, 0, len(keys))
		b.pendingBarrier = base.ResourceEventBarrier != nil
		for _, key := range keys {
			field := r.fields[key]
			if field == nil {
				field = &fieldResource{key: key}
				r.fields[key] = field
			}
			field.refs++
			b.fields = append(b.fields, field)
			b.fieldStats(key.fieldID).resource = field
		}
		r.mu.Unlock()
	}
	next := make(map[*fieldResource]*growingRuntime)
	published := false
	defer func() {
		if !published {
			for _, growing := range next {
				growing.Close()
			}
		}
	}()
	for _, field := range b.fields {
		if field.growing != nil {
			continue
		}
		provider, err := r.resolveProvider(ctx)
		if err != nil {
			return err
		}
		fieldView := view
		fieldView.RequiredFields = []*viewpb.LoadFieldConfig{{FieldId: field.key.fieldID}}
		growing, err := newGrowingRuntime(ctx, provider, fieldView)
		if err != nil {
			return err
		}
		next[field] = growing
	}
	for {
		r.mu.Lock()
		if r.closed || ctx.Err() != nil {
			r.mu.Unlock()
			return context.Canceled
		}
		batch := stage.pending
		stage.pending = nil
		r.cond.Broadcast()
		if len(batch) == 0 {
			for field, growing := range next {
				field.growing = growing
				field.coverage = schemaRefresh{timeTick: stage.timeTick, version: stage.version}
			}
			r.refresh = nil
			published = true
			r.mu.Unlock()
			break
		}
		r.mu.Unlock()
		for _, growing := range next {
			for _, event := range batch {
				if err := growing.ApplyLiveEvent(ctx, event); err != nil {
					return err
				}
			}
		}
	}
	return b.finish(ctx, base.ResourceEventBarrier, key)
}

func (b *viewBinding) finish(ctx context.Context, barrier func(context.Context) error, key bindingKey) error {
	// Shared fields may still be receiving events already covered by the new
	// field's snapshot. Drain that prefix before publishing this binding as ready.
	if b.pendingBarrier {
		if err := barrier(ctx); err != nil {
			return err
		}
		b.pendingBarrier = false
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	r := b.manager
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return context.Canceled
	}
	if key.loadInfoVersion > 0 && !b.hasBoundKey {
		spec := r.bindings[key]
		if spec == nil {
			spec = &resolvedBinding{fields: slices.Clone(b.fields)}
			r.bindings[key] = spec
		}
		spec.refs++
		b.boundKey, b.hasBoundKey = key, true
	}
	return nil
}

func (b *viewBinding) Release() {
	// Legacy callers have no retry surface. Production uses ReleaseResources.
	_ = b.ReleaseResources()
}

func (b *viewBinding) ReleaseResources() error {
	r := b.manager
	r.mu.RLock()
	runtimeCtx := r.view.RuntimeContext
	r.mu.RUnlock()
	if runtimeCtx == nil {
		runtimeCtx = context.Background()
	}
	// When the whole runtime stops, Close discards the corpus after all Views drain.
	if runtimeCtx.Err() != nil {
		return nil
	}
	// The View has drained and serializes retries. Retiring legacy files can
	// require I/O, so keep it outside the shared field preparation lock.
	for _, field := range b.byField {
		if field.global != nil {
			if err := field.global.Release(runtimeCtx); err != nil {
				// Shutdown can race a remote read after a local cache miss.
				if runtimeCtx.Err() != nil {
					return nil
				}
				// Retiring a legacy segment may need to retry a cache or object-store read.
				return errors.Mark(err, nodescheduler.ErrDelay)
			}
			field.global = nil
		}
	}
	if !r.prepareMu.TryLock() {
		return nodescheduler.ErrDelay
	}
	defer r.prepareMu.Unlock()
	if b.released {
		return nil
	}
	r.mu.Lock()
	if b.hasBoundKey {
		if spec := r.bindings[b.boundKey]; spec != nil {
			spec.refs--
			if spec.refs == 0 {
				delete(r.bindings, b.boundKey)
			}
		}
		b.hasBoundKey = false
	}
	if b.globals != nil {
		b.globals.views--
		if b.globals.views == 0 {
			delete(r.shards, b.meta.GetReplicaId())
		}
		b.globals = nil
	}
	var retired []*growingRuntime
	for _, field := range b.fields {
		field.refs--
		if field.refs == 0 {
			delete(r.fields, field.key)
			if field.growing != nil {
				retired = append(retired, field.growing)
			}
		}
	}
	b.fields = nil
	r.mu.Unlock()
	for _, growing := range retired {
		growing.Close()
	}
	b.released = true
	return nil
}

func (b *viewBinding) BuildIDFBatch(ctx context.Context, requests []queryresource.IDFRequest) ([]queryresource.IDFResult, error) {
	return b.manager.buildIDFBatch(ctx, b, requests)
}

func (r *StatsManager) buildIDFBatch(ctx context.Context, b *viewBinding, requests []queryresource.IDFRequest) ([]queryresource.IDFResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Collect the terms once per field, including repeated hybrid subqueries.
	terms := make(map[int64][]uint32)
	for _, req := range requests {
		field := b.byField[req.FieldID]
		if field == nil || field.resource == nil {
			return nil, merr.WrapErrServiceInternalMsg("BM25 field %d is not bound to the QueryView", req.FieldID)
		}
		terms[req.FieldID] = appendBM25Terms(terms[req.FieldID], req.TFs)
	}
	snapshots := make(map[int64]fieldQueryStats, len(terms))
	for id, selected := range terms {
		snapshots[id] = b.byField[id].sealedStats(selected)
	}
	if err := r.addGrowingBatch(b, snapshots); err != nil {
		return nil, err
	}
	for id, stats := range snapshots {
		adjusted, err := stats.sum.NormalizeForQuery()
		if err != nil {
			return nil, err
		}
		if adjusted {
			mlog.RatedWarn(ctx, 1, "clamped negative BM25 query counts to zero",
				mlog.FieldCollectionID(b.meta.GetCollectionId()), mlog.FieldVChannel(b.meta.GetVchannel()), mlog.FieldFieldID(id))
		}
	}
	results := make([]queryresource.IDFResult, len(requests))
	for i, req := range requests {
		results[i] = buildIDFResult(snapshots[req.FieldID].sum, req.TFs)
	}
	return results, nil
}

// One WAL event updates every field together. Only reading growing state
// requires the event boundary, not sealed term lookup or building vectors.
func (r *StatsManager) addGrowingBatch(b *viewBinding, snapshots map[int64]fieldQueryStats) error {
	version := qviews.FromProtoDataVersion(b.meta.GetVersion().GetDataVersion())
	r.mu.RLock()
	defer r.mu.RUnlock()
	for id, stats := range snapshots {
		if err := b.byField[id].addGrowing(version, stats); err != nil {
			return err
		}
	}
	return nil
}

func buildIDFResult(stats *storage.BM25StatsSum, tfs *schemapb.SparseFloatArray) queryresource.IDFResult {
	result := queryresource.IDFResult{Avgdl: stats.GetAvgdl()}
	if result.Avgdl <= 0 {
		result.Avgdl = 1
	}
	for _, tf := range tfs.GetContents() {
		result.Vectors = append(result.Vectors, stats.BuildIDF(tf))
	}
	return result
}
