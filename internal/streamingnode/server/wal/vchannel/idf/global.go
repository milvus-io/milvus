package idf

import (
	"context"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/globalstats"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Each View owns its exact Global pin and legacy references. Its field resource
// is shared with other bindings and continues to receive growing updates.
type viewFieldStats struct {
	resource *fieldResource
	global   *globalstats.Handle
}

func (b *viewBinding) fieldStats(id int64) *viewFieldStats {
	if b.byField == nil {
		b.byField = make(map[int64]*viewFieldStats)
	}
	field := b.byField[id]
	if field == nil {
		field = &viewFieldStats{}
		b.byField[id] = field
	}
	return field
}

// One vchannel runtime can serve several logical replicas. Each owns its
// own versions, file cache and legacy corpus until its last View drains.
type shardStats struct {
	*globalstats.Manager
	manifests syncutil.FlightGroup[string, map[int64][]string]
	views     int
}

func (b *viewBinding) bindShard(ctx context.Context) error {
	if b.globals != nil {
		return nil
	}
	r := b.manager
	provider, err := r.resolveProvider(ctx)
	if err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return context.Canceled
	}
	if r.shards == nil {
		r.shards = make(map[int64]*shardStats)
	}
	id := b.meta.GetReplicaId()
	b.globals = r.shards[id]
	if b.globals == nil {
		b.globals = provider.newShardStats()
		r.shards[id] = b.globals
	}
	b.globals.views++
	return nil
}

func (p *Provider) newShardStats() *shardStats {
	cm := p.chunkManager
	root := ""
	if cm != nil {
		root = cm.RootPath()
	}
	read := func(ctx context.Context, path string) (storage.BM25StatsReader, error) {
		if cm == nil {
			return nil, merr.WrapErrServiceNotReadyMsg("Global stats storage is unavailable")
		}
		data, err := cm.Read(ctx, path)
		if err != nil {
			return nil, storage.ToMilvusIoError(path, err)
		}
		return storage.DecodeGlobalBM25Stats(data)
	}
	shard := &shardStats{}
	shard.Manager = globalstats.NewManager(root, read, shard.legacyResolver(p.client))
	return shard
}

// A DataVersion owns its fallback IDs even when it shares the previous Global version.
func (b *viewBinding) acquireGlobals(ctx context.Context) error {
	var missing []*viewpb.FieldGlobalStatsRef
	for _, field := range b.meta.GetGlobalStats() {
		if b.fieldStats(field.GetFieldId()).global == nil {
			missing = append(missing, field)
		}
	}
	if len(missing) == 0 {
		return nil
	}
	if err := b.bindShard(ctx); err != nil {
		return err
	}
	provider, err := b.manager.resolveProvider(ctx)
	if err != nil {
		return err
	}
	// Global descriptors belong to this DataVersion, even if growing replay starts earlier.
	// Omit LoadInfoVersion so MixCoord doesn't turn this into a partition-scoped segment lookup.
	resp, err := provider.queryViewResources(ctx, &datapb.GetStreamingNodeQueryViewResourcesRequest{
		CollectionId: b.meta.CollectionId, Vchannel: b.meta.Vchannel, DataVersion: b.meta.GetVersion().GetDataVersion(),
		GlobalStats: missing,
	})
	if err != nil {
		return err
	}
	if len(resp.GlobalStats) != len(missing) {
		return merr.WrapErrServiceNotReadyMsg("incomplete Global stats response for %s", b.meta.Vchannel)
	}
	for i, info := range resp.GlobalStats {
		want := model.GlobalStatsRefFromProto(&viewpb.GlobalStatsRef{
			CollectionId: b.meta.CollectionId, Vchannel: b.meta.Vchannel, Field: missing[i],
		})
		if model.GlobalStatsRefFromProto(info.GetRef()) != want {
			return merr.WrapErrDataIntegrityMsg("unexpected Global stats reference for field %d", want.Key.FieldID)
		}
		handle, err := b.globals.Acquire(ctx, info, resp.LegacyManifestVersions)
		if err != nil {
			return err
		}
		b.byField[want.Key.FieldID].global = handle
	}
	return nil
}

// Uninitialized fields and pre-Global Views have no reference. Read their
// sealed contributions at the exact DataVersion retained by the View.
func (b *viewBinding) acquireViewLegacy(ctx context.Context, partitions []int64) error {
	// An empty partition filter on the resource RPC means all partitions.
	if partitions != nil && len(partitions) == 0 {
		return nil
	}
	if b.pendingLegacy == nil {
		paths, err := b.resolveViewLegacy(ctx, partitions)
		if err != nil {
			return err
		}
		b.pendingLegacy = paths
	}
	for id, segments := range b.pendingLegacy {
		if len(segments) == 0 {
			continue // Growing-only channel or a column not yet backfilled.
		}
		key := model.GlobalStatsKey{CollectionID: b.meta.GetCollectionId(), VChannel: b.meta.GetVchannel(), FieldID: id}
		handle, err := b.globals.AcquireViewLegacy(ctx, key, segments)
		if err != nil {
			return err
		}
		b.byField[id].global = handle
		delete(b.pendingLegacy, id)
	}
	b.pendingLegacy = nil
	return nil
}

func (b *viewBinding) resolveViewLegacy(ctx context.Context, partitions []int64) (map[int64]map[int64][]string, error) {
	missing := make(map[int64]map[int64][]string)
	for _, field := range b.fields {
		id := field.key.fieldID
		if b.byField[id].global == nil {
			missing[id] = make(map[int64][]string)
		}
	}
	if len(missing) == 0 {
		return nil, nil
	}
	provider, err := b.manager.resolveProvider(ctx)
	if err != nil {
		return nil, err
	}
	version := qviews.FromProtoDataVersion(b.meta.GetVersion().GetDataVersion())
	resources, err := provider.getSealedBM25Resources(ctx, b.meta.GetCollectionId(), b.meta.GetVchannel(), version, partitions, b.meta.GetLoadInfoVersion())
	if err != nil || len(resources) == 0 {
		return nil, err
	}
	if err := b.bindShard(ctx); err != nil {
		return nil, err
	}
	cached := make(map[int64]globalstats.LegacySegments, len(missing))
	for field := range missing {
		cached[field] = b.globals.LegacySources(field)
	}
	var pending []*datapb.StreamingNodeBM25Resource
	for _, resource := range resources {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		id := resource.GetSegmentId()
		// Only reuse positive coverage. Backfill can add a field to the same segment.
		needsPaths := false
		for field, segments := range missing {
			if paths := cached[field].Paths(id); len(paths) > 0 {
				segments[id] = paths
			} else {
				needsPaths = true
			}
		}
		if needsPaths {
			pending = append(pending, resource)
		}
	}
	fields, err := b.globals.resolveLegacyBatch(ctx, pending)
	if err != nil {
		return nil, err
	}
	for i, resource := range pending {
		id := resource.GetSegmentId()
		for field, segments := range missing {
			if paths := fields[i][field]; len(paths) > 0 && len(segments[id]) == 0 {
				segments[id] = paths
			}
		}
	}
	return missing, nil
}

func appendBM25Terms(terms []uint32, tfs *schemapb.SparseFloatArray) []uint32 {
	for _, row := range tfs.GetContents() {
		for j := 0; j < typeutil.SparseFloatRowElementCount(row); j++ {
			terms = append(terms, typeutil.SparseFloatRowIndexAt(row, j))
		}
	}
	return terms
}

// The legacy contribution and its membership must come from the same
// snapshot. The View pin keeps the immutable Global files alive.
type fieldQueryStats struct {
	sum    *storage.BM25StatsSum
	legacy globalstats.LegacySegments
}

func (f *viewFieldStats) sealedStats(terms []uint32) fieldQueryStats {
	if f.global == nil {
		return fieldQueryStats{sum: storage.NewBM25QuerySum(terms)}
	}
	sum, legacy := f.global.SelectTermsAndLegacy(terms)
	return fieldQueryStats{sum: sum, legacy: legacy}
}

func (f *viewFieldStats) addGrowing(version qviews.DataVersion, stats fieldQueryStats) error {
	growing := f.resource.growing
	growing.mu.RLock()
	defer growing.mu.RUnlock()
	if growing.closed {
		return context.Canceled
	}
	for id, segment := range growing.growingStore.segments {
		if _, counted := stats.legacy[id]; counted || !walview.IsGrowingAt(segment.sealedAt, version) {
			continue
		}
		if contribution := segment.stats[f.resource.key.fieldID]; contribution != nil {
			stats.sum.AccumulateSelected(contribution, false)
		}
	}
	return nil
}
