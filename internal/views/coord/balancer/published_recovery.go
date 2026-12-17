package balancer

import (
	"context"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/views/coord/balancer/api"
	"github.com/milvus-io/milvus/internal/views/coord/coordview"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// publishedRecoveryBase reuses ordinary placement policy with a retained read
// obligation instead of the target schema's newer materialized membership.
type publishedRecoveryBase struct {
	collectionID              int64
	shardID                   qviews.ShardID
	dataVersion               qviews.DataVersion
	minimumHandoffDataVersion qviews.DataVersion
	schemaVersion             int32
	loadInfoVersion           uint64
	shard                     *ShardDataView
}

func newPublishedRecoveryBase(id qviews.ShardID, recovery *coordview.PublishedRecovery) *publishedRecoveryBase {
	meta := recovery.View.GetMeta()
	shard := &ShardDataView{
		VChannel:                             id.VChannel,
		RequiredStreamingVersion:             meta.GetRequiredStreamingVersion(),
		SplitSource:                          meta.GetSplitSource(),
		GrowingTransformStartAfterTimetick:   meta.GetTransformStartAfterTimetick(),
		CompactedTransformStartAfterTimetick: meta.GetTransformStartAfterTimetick(),
	}
	partitions := make(map[int64]*PartitionDataView)
	for _, node := range recovery.View.GetQueryNode() {
		for _, part := range node.GetPartitions() {
			partition := partitions[part.GetPartitionId()]
			if partition == nil {
				partition = &PartitionDataView{PartitionID: part.GetPartitionId()}
				partitions[part.GetPartitionId()] = partition
				shard.Partitions = append(shard.Partitions, partition)
			}
			for i, segmentID := range part.GetSegmentIds() {
				segment := &SegmentDataView{SegmentID: segmentID, LogicalSize: recovery.Sizes[segmentID]}
				if len(part.SegmentRowCounts) == len(part.SegmentIds) {
					segment.RowNum = part.SegmentRowCounts[i]
				} else {
					segment.MissingRowCount = true
				}
				if i < len(part.GetSegmentManifestVersions()) {
					segment.ManifestVersion = part.GetSegmentManifestVersions()[i]
				}
				partition.Segments = append(partition.Segments, segment)
			}
		}
	}
	for _, ref := range recovery.View.GetStreamingNode().GetPartitionStats() {
		if partition := partitions[ref.GetPartitionId()]; partition != nil {
			partition.PartitionStatsVersion = ref.GetVersion()
		}
	}
	api.PrepareCollectionDataView(&CollectionDataView{Shards: []*ShardDataView{shard}})
	dataVersion := qviews.FromProtoDataVersion(meta.GetVersion().GetDataVersion())
	return &publishedRecoveryBase{
		collectionID: meta.GetCollectionId(), shardID: id,
		dataVersion:               dataVersion,
		minimumHandoffDataVersion: qviews.EffectiveHandoffMinimum(dataVersion, qviews.FromProtoDataVersion(meta.GetMinimumHandoffDataVersion())),
		schemaVersion:             meta.GetSchemaVersion(), loadInfoVersion: meta.GetLoadInfoVersion(), shard: shard,
	}
}

func recoveryPlacementEligible(p *planningContext, id qviews.ShardID, view *viewpb.QueryViewOfShard) bool {
	cfg := p.ConfigForShard(id)
	for _, node := range view.GetQueryNode() {
		if !eligibleShardNode(p, cfg, id, node.GetNodeId()) {
			return false
		}
	}
	return true
}

// Recover the latest published view while target data is not ready. Once a
// newer view is registered, ordinary planning owns its preparation and recovery.
func (b *DefaultBalancer) recoverPublishedSchemas(ctx context.Context, p *planningContext, dirty []qviews.ShardID) error {
	var result error
	for _, id := range dirty {
		cfg := p.ConfigForShard(id)
		if cfg == nil {
			continue
		}
		if nodes, known := p.TargetNodes(id); known && len(nodes) == 0 {
			continue
		}
		manager := b.viewRegistry.Get(id)
		if manager == nil || configForShard(b.cache, id) != cfg {
			continue
		}
		var recovery *coordview.PublishedRecovery
		if coll := p.GetCollection(cfg.CollectionID); coll.DataView() != nil && coll.DataView().Shard(id.VChannel) == nil {
			recovery = manager.RetainedShardRecovery()
		} else {
			recovery = manager.PublishedRecovery(p.targetSchemaVersion(cfg.CollectionID))
		}
		if recovery == nil {
			continue
		}
		if recovery.View.GetMeta().GetState() != viewpb.QueryViewState_QueryViewStateUnrecoverable && recoveryPlacementEligible(p, id, recovery.View) {
			continue
		}
		retained := *p
		retained.recovery = newPublishedRecoveryBase(id, recovery)
		baseRows := initialProjectedRows(p.NodesMap())
		subtractRows(baseRows, currentShardRows(p, id))
		allocation := allocate(&retained, id, baseRows, false)
		var err error
		if allocation == nil {
			err = merr.WrapErrServiceUnavailableMsg("published schema placement for shard %s is not ready", id.String())
		} else {
			source := qviews.FromProtoQueryViewVersion(recovery.View.GetMeta().GetVersion())
			err = manager.AddPublishedRecovery(ctx, allocation.materialize(&retained, id), source)
		}
		if err != nil {
			result = errors.CombineErrors(result, err)
		}
	}
	return result
}
