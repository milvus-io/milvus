package policy

import (
	"context"
	"math"

	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/view"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// MixGroupKey isolates routine Mix and ForceMerge compactions by
// (collection, partition, channel, MixLevel, cluster_group_id), plus StaleForL2Repair
// when an active repair group holds both < V and >= V segments so version poisoning cannot occur.
type MixGroupKey struct {
	view.CompactionGroupLabel
	Level            datapb.SegmentLevel
	GroupID          int64
	StaleForL2Repair bool
}

type ClusterPartitionKey struct {
	CollectionID int64
	PartitionID  int64
	Channel      string
}

type PartitionRepairState struct {
	SnapVersion  int64
	RepairGroups map[int64]bool
}

func SegmentMixGroup(s *meta.SegmentInfo) MixGroupKey {
	level := clusterutil.MixLevel(s.GetLevel())
	var gid int64
	if level == datapb.SegmentLevel_L2 {
		gid = s.GetClusterGroupId()
	}
	return MixGroupKey{
		CompactionGroupLabel: view.CompactionGroupLabel{
			CollectionID: s.GetCollectionID(),
			PartitionID:  s.GetPartitionID(),
			Channel:      s.GetInsertChannel(),
		},
		Level:   level,
		GroupID: gid,
	}
}

func SegmentMixGroupWithRepairState(
	s *meta.SegmentInfo,
	repairMap map[ClusterPartitionKey]PartitionRepairState,
) (MixGroupKey, bool) {
	key := SegmentMixGroup(s)
	if key.Level == datapb.SegmentLevel_L2 && key.GroupID > 0 && len(repairMap) > 0 {
		pk := ClusterPartitionKey{
			CollectionID: key.CollectionID,
			PartitionID:  key.PartitionID,
			Channel:      key.Channel,
		}
		if st, ok := repairMap[pk]; ok && st.SnapVersion > 0 && st.RepairGroups[key.GroupID] &&
			s.GetClusterSnapshotVersion() < st.SnapVersion {
			key.StaleForL2Repair = true
			return key, true
		}
	}
	return key, false
}

// LoadPartitionRepairGroupSnapshot resolves active repair groups per (collection, partition, channel)
// for collections present in segments that contain clustered L2 segments.
func LoadPartitionRepairGroupSnapshot(
	ctx context.Context,
	mt *meta.Meta,
	segments []*meta.SegmentInfo,
) map[ClusterPartitionKey]PartitionRepairState {
	if mt == nil || mt.DataViewManager == nil || mt.ChunkManager == nil || len(segments) == 0 {
		return nil
	}
	collIDs := make(map[int64]struct{})
	for _, seg := range segments {
		if seg != nil && clusterutil.MixLevel(seg.GetLevel()) == datapb.SegmentLevel_L2 && seg.GetClusterGroupId() > 0 {
			collIDs[seg.GetCollectionID()] = struct{}{}
		}
	}
	if len(collIDs) == 0 {
		return nil
	}

	cfg := &Params.DataCoordCfg
	crossGroupThr := cfg.ClusterIndexShuffleCrossGroupThreshold.GetAsFloat()
	if crossGroupThr <= 0 || math.IsNaN(crossGroupThr) {
		crossGroupThr = 0.05
	}
	crossClusterThr := cfg.ClusterIndexShuffleCrossClusterThreshold.GetAsFloat()
	if crossClusterThr <= 0 || math.IsNaN(crossClusterThr) {
		crossClusterThr = 0.15
	}

	out := make(map[ClusterPartitionKey]PartitionRepairState)
	for collID := range collIDs {
		lease, err := mt.DataViewManager.Latest(ctx, collID)
		if err != nil || lease == nil {
			if lease != nil {
				lease.Deref()
			}
			continue
		}
		dv := lease.DataView()
		if dv != nil {
			for _, shard := range dv.GetShards() {
				ch := shard.GetVchannel()
				for _, part := range shard.GetPartitions() {
					for _, ref := range part.GetClusterStats() {
						if ref == nil || ref.GetVersion() <= 0 || ref.GetPath() == "" {
							continue
						}
						snap, lErr := mt.LoadClusterStatsSnapshot(ctx, ref.GetPath(), ref)
						if lErr != nil || snap == nil || snap.Metadata() == nil {
							continue
						}
						md := snap.Metadata()
						pk := ClusterPartitionKey{
							CollectionID: collID,
							PartitionID:  part.GetPartitionId(),
							Channel:      ch,
						}
						st := out[pk]
						if md.GetVersion() > st.SnapVersion {
							st.SnapVersion = md.GetVersion()
							st.RepairGroups = make(map[int64]bool)
						}
						if st.RepairGroups == nil {
							st.RepairGroups = make(map[int64]bool)
						}
						for gid := range CollectSnapshotRepairGroups(md, crossGroupThr, crossClusterThr) {
							st.RepairGroups[gid] = true
						}
						out[pk] = st
					}
				}
			}
		}
		lease.Deref()
	}
	return out
}

type ForceMergeCompactionPolicy struct {
	meta            *meta.Meta
	IndexMeta       *index.IndexMeta
	allocator       allocator.Allocator
	handler         meta.Handler
	topologyQuerier view.CollectionTopologyQuerier
}

func NewForceMergeCompactionPolicy(mt *meta.Meta, indexMeta *index.IndexMeta, allocator allocator.Allocator, handler meta.Handler) *ForceMergeCompactionPolicy {
	return &ForceMergeCompactionPolicy{
		meta:            mt,
		IndexMeta:       indexMeta,
		allocator:       allocator,
		handler:         handler,
		topologyQuerier: nil,
	}
}

func (policy *ForceMergeCompactionPolicy) SetTopologyQuerier(querier view.CollectionTopologyQuerier) {
	policy.topologyQuerier = querier
}

func (policy *ForceMergeCompactionPolicy) TriggerOneCollection(
	ctx context.Context,
	collectionID int64,
	targetSize int64,
) ([]view.CompactionView, int64, error) {
	if HasPendingTruncate(collectionID) {
		return nil, 0, nil
	}
	log := mlog.With(
		mlog.FieldCollectionID(collectionID),
		mlog.Int64("targetSize", targetSize))
	if policy.meta.IsCollectionCompactionBlocked(collectionID) {
		log.Info(ctx, "skip force merge compaction for collection due to unloaded protected snapshot RefIndex",
			mlog.FieldCollectionID(collectionID))
		return nil, 0, nil
	}
	collection, err := policy.handler.GetCollection(ctx, collectionID)
	if err != nil {
		return nil, 0, err
	}
	triggerID, err := policy.allocator.AllocID(ctx)
	if err != nil {
		return nil, 0, err
	}

	collectionTTL, err := common.GetCollectionTTL(collection.Properties)
	if err != nil {
		log.Warn(ctx, "failed to get collection ttl, use default", mlog.Err(err))
		collectionTTL = 0
	}

	// Convert targetSize from MB to bytes (per design doc: targetSize is in MB)
	// Handle overflow: when targetSize is very large (e.g., max_int64 for auto-calculate mode)
	var targetSizeBytes int64
	if targetSize > math.MaxInt64/(1024*1024) {
		targetSizeBytes = math.MaxInt64
	} else {
		targetSizeBytes = targetSize * 1024 * 1024
	}

	configMaxSize := GetExpectedSegmentSize(policy.IndexMeta, collectionID, collection.Schema)
	if targetSizeBytes < configMaxSize {
		return nil, 0, merr.WrapErrParameterInvalidMsg("targetSize %d MB should be greater than or equal to configMaxSize %d MB", targetSize, configMaxSize/(1024*1024))
	}

	segments := policy.meta.SelectSegments(ctx, meta.WithCollection(collectionID), meta.SegmentFilterFunc(func(segment *meta.SegmentInfo) bool {
		return IsNormalManualCompactionCandidate(policy.meta, segment)
	}))

	if len(segments) == 0 {
		log.Info(ctx, "no eligible segments for force merge")
		return nil, 0, nil
	}

	topology, err := policy.topologyQuerier.GetCollectionTopology(ctx, collectionID)
	if err != nil {
		return nil, 0, err
	}
	topology.NumShards = len(collection.VChannelNames)

	repairMap := LoadPartitionRepairGroupSnapshot(ctx, policy.meta, segments)
	views := []view.CompactionView{}
	for label, groups := range groupByPartitionChannelWithRepair(segments, repairMap) {
		cv := &view.ForceMergeSegmentView{
			Label:         label,
			Segments:      groups,
			TriggerID:     triggerID,
			CollectionTTL: collectionTTL,

			ConfigMaxSize:      float64(configMaxSize),
			ExpectedTargetSize: float64(targetSizeBytes),
			Topology:           topology,
		}
		views = append(views, cv)
	}

	log.Info(ctx, "force merge triggered", mlog.Int("viewCount", len(views)))
	return views, triggerID, nil
}

func groupByPartitionChannel(segments []*meta.SegmentInfo) map[*view.CompactionGroupLabel][]*meta.SegmentInfo {
	return groupByPartitionChannelWithRepair(segments, nil)
}

func groupByPartitionChannelWithRepair(
	segments []*meta.SegmentInfo,
	repairMap map[ClusterPartitionKey]PartitionRepairState,
) map[*view.CompactionGroupLabel][]*meta.SegmentInfo {
	groups := make(map[MixGroupKey][]*meta.SegmentInfo)
	for _, seg := range segments {
		key, _ := SegmentMixGroupWithRepairState(seg, repairMap)
		groups[key] = append(groups[key], seg)
	}

	result := make(map[*view.CompactionGroupLabel][]*meta.SegmentInfo, len(groups))
	for key, group := range groups {
		label := key.CompactionGroupLabel
		result[&label] = group
	}

	return result
}

var _ view.CollectionTopologyQuerier = (*view.MetricsNodeMemoryQuerier)(nil)
