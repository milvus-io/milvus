package qviews

import (
	"slices"
	"sort"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// NewQueryViewAtCoordBuilderFromView owns a placement copy while preserving the
// exact data, schema, load and physical metadata of its planning source.
func NewQueryViewAtCoordBuilderFromView(view *viewpb.QueryViewOfShard) *QueryViewAtCoordBuilder {
	m := view.GetMeta()
	b := &QueryViewAtCoordBuilder{
		collectionID: m.GetCollectionId(), replicaID: m.GetReplicaId(), vchannel: m.GetVchannel(),
		dataVersion: FromProtoDataVersion(m.GetVersion().GetDataVersion()), queryVersion: m.GetVersion().GetQueryVersion(),
		minimumHandoffDataVersion:   FromProtoDataVersion(m.GetMinimumHandoffDataVersion()),
		requiredStreamingVersion:    m.GetRequiredStreamingVersion(),
		splitSource:                 proto.CloneOf(m.GetSplitSource()),
		transformStartAfterTimetick: m.GetTransformStartAfterTimetick(),
		loadInfoVersion:             m.GetLoadInfoVersion(), schemaVersion: m.GetSchemaVersion(),
		assignments: make(map[int64]map[int64][]int64), segmentManifestVersions: make(map[int64]int64),
		segmentRowCounts: make(map[int64]int64),
		streamingNode:    proto.Clone(view.GetStreamingNode()).(*viewpb.QueryViewOfStreamingNode),
		globalStats:      cloneGlobalStatsRefs(m.GetGlobalStats()),
	}
	if m.Control != nil {
		b.control = proto.Clone(m.Control).(*viewpb.QueryViewControl)
	}
	for _, node := range view.GetQueryNode() {
		partitions := make(map[int64][]int64)
		for _, p := range node.GetPartitions() {
			partitions[p.GetPartitionId()] = slices.Clone(p.GetSegmentIds())
			for i, id := range p.GetSegmentIds() {
				if len(p.SegmentRowCounts) == len(p.SegmentIds) {
					b.segmentRowCounts[id] = p.SegmentRowCounts[i]
				}
				if i < len(p.GetSegmentManifestVersions()) {
					b.segmentManifestVersions[id] = p.GetSegmentManifestVersions()[i]
				}
			}
		}
		b.assignments[node.GetNodeId()] = partitions
	}
	return b
}

// Assignments is mutable only by the owner of this builder. The owner must not
// retain or mutate it after submitting the builder.
func (b *QueryViewAtCoordBuilder) Assignments() map[int64]map[int64][]int64 {
	return b.assignments
}

// QueryViewAtCoordBuilder builds a complete QueryViewOfShard from a DataViewOfCollection.
type QueryViewAtCoordBuilder struct {
	control                     *viewpb.QueryViewControl
	collectionID                int64
	replicaID                   int64
	vchannel                    string
	dataVersion                 DataVersion
	minimumHandoffDataVersion   DataVersion
	queryVersion                int64
	requiredStreamingVersion    int64
	splitSource                 *viewpb.SplitSource
	transformStartAfterTimetick uint64
	loadInfoVersion             uint64
	schemaVersion               int32
	assignments                 map[int64]map[int64][]int64
	segmentRowCounts            map[int64]int64
	segmentManifestVersions     map[int64]int64
	streamingNode               *viewpb.QueryViewOfStreamingNode
	partitionStatsVersions      map[int64]int64
	globalStats                 []*viewpb.FieldGlobalStatsRef
}

func NewQueryViewAtCoordBuilder(replicaID int64, dataView *viewpb.DataViewOfCollection, vchannel string) *QueryViewAtCoordBuilder {
	var shardView *viewpb.DataViewOfShard
	for _, shard := range dataView.Shards {
		if shard.Vchannel == vchannel {
			shardView = shard
			break
		}
	}
	if shardView == nil {
		panic("vchannel " + vchannel + " not found in DataViewOfCollection")
	}
	manifests := make(map[int64]int64)
	stats := make(map[int64]int64)
	for _, partition := range shardView.GetPartitions() {
		stats[partition.GetPartitionId()] = partition.GetPartitionStatsVersion()
		for idx, segmentID := range partition.GetSegmentIds() {
			if idx < len(partition.GetSegmentManifestVersions()) {
				manifests[segmentID] = partition.GetSegmentManifestVersions()[idx]
			}
		}
	}
	return &QueryViewAtCoordBuilder{
		collectionID:                dataView.CollectionId,
		schemaVersion:               dataView.GetSchemaVersion(),
		replicaID:                   replicaID,
		vchannel:                    vchannel,
		dataVersion:                 FromProtoDataVersion(dataView.DataVersion),
		minimumHandoffDataVersion:   FromProtoDataVersion(dataView.GetMinimumHandoffDataVersion()),
		requiredStreamingVersion:    shardView.GetRequiredStreamingVersion(),
		splitSource:                 proto.CloneOf(shardView.GetSplitSource()),
		transformStartAfterTimetick: min(shardView.GetGrowingTransformStartAfterTimetick(), shardView.GetCompactedTransformStartAfterTimetick()),
		queryVersion:                1,
		assignments:                 make(map[int64]map[int64][]int64),
		segmentManifestVersions:     manifests,
		partitionStatsVersions:      stats,
		globalStats:                 cloneGlobalStatsRefs(shardView.GetGlobalStats()),
	}
}

// QueryViewBuilderMetadata is the native metadata needed to materialize a view.
// Maps are immutable after handing them to the builder; the builder only reads
// them and never exposes them in the resulting protobuf.
type QueryViewBuilderMetadata struct {
	CollectionID                int64
	DataVersion                 DataVersion
	MinimumHandoffDataVersion   DataVersion
	SchemaVersion               int32
	RequiredStreamingVersion    int64
	SplitSource                 *viewpb.SplitSource
	TransformStartAfterTimetick uint64
	SegmentRowCounts            map[int64]int64
	SegmentManifestVersions     map[int64]int64
	PartitionStatsVersions      map[int64]int64
	GlobalStats                 []*viewpb.FieldGlobalStatsRef
}

// NewQueryViewAtCoordBuilderFromMetadata avoids a temporary DataView protobuf
// when a planner already owns native immutable metadata.
func NewQueryViewAtCoordBuilderFromMetadata(id ShardID, metadata QueryViewBuilderMetadata) *QueryViewAtCoordBuilder {
	return &QueryViewAtCoordBuilder{
		collectionID: metadata.CollectionID, replicaID: id.ReplicaID, vchannel: id.VChannel,
		dataVersion: metadata.DataVersion, queryVersion: 1, schemaVersion: metadata.SchemaVersion,
		minimumHandoffDataVersion:   metadata.MinimumHandoffDataVersion,
		requiredStreamingVersion:    metadata.RequiredStreamingVersion,
		splitSource:                 proto.CloneOf(metadata.SplitSource),
		transformStartAfterTimetick: metadata.TransformStartAfterTimetick,
		segmentRowCounts:            metadata.SegmentRowCounts,
		segmentManifestVersions:     metadata.SegmentManifestVersions,
		partitionStatsVersions:      metadata.PartitionStatsVersions,
		globalStats:                 cloneGlobalStatsRefs(metadata.GlobalStats),
	}
}

func (b *QueryViewAtCoordBuilder) DataVersion() DataVersion {
	return b.dataVersion
}

// LoadIdentity identifies the desired load used to plan this ordinary preparation.
func (b *QueryViewAtCoordBuilder) LoadIdentity() (int64, uint64) {
	return b.collectionID, b.loadInfoVersion
}

func (b *QueryViewAtCoordBuilder) SetQueryVersion(queryVersion int64) *QueryViewAtCoordBuilder {
	b.queryVersion = queryVersion
	return b
}

func (b *QueryViewAtCoordBuilder) SetLoadInfoVersion(version uint64) *QueryViewAtCoordBuilder {
	b.loadInfoVersion = version
	return b
}

func (b *QueryViewAtCoordBuilder) SetSchemaVersion(version int32) *QueryViewAtCoordBuilder {
	b.schemaVersion = version
	return b
}

// SetPreparationPriority fixes the priority of the new view before publication.
// Replaying or recovering an existing view never calls this setter.
func (b *QueryViewAtCoordBuilder) SetPreparationPriority(priority int32) *QueryViewAtCoordBuilder {
	if b.control != nil || priority != 0 {
		if b.control == nil {
			b.control = &viewpb.QueryViewControl{}
		}
		b.control.PreparationPriority = priority
	}
	return b
}

func cloneGlobalStatsRefs(refs []*viewpb.FieldGlobalStatsRef) []*viewpb.FieldGlobalStatsRef {
	result := make([]*viewpb.FieldGlobalStatsRef, 0, len(refs))
	for _, ref := range refs {
		result = append(result, proto.CloneOf(ref))
	}
	return result
}

func (b *QueryViewAtCoordBuilder) SetGlobalStats(refs []*viewpb.FieldGlobalStatsRef) *QueryViewAtCoordBuilder {
	b.globalStats = cloneGlobalStatsRefs(refs)
	return b
}

// SelectGlobalStats checks only initialized fields in the load scope.
// Fields without an instance in this DataVersion use segment-level statistics.
func (b *QueryViewAtCoordBuilder) SelectGlobalStats(fields []*viewpb.LoadFieldConfig, initializedFields []int64) error {
	var selected []*viewpb.FieldGlobalStatsRef
	for _, id := range initializedFields {
		if !slices.ContainsFunc(fields, func(f *viewpb.LoadFieldConfig) bool { return f.GetFieldId() == id }) {
			continue
		}
		i := slices.IndexFunc(b.globalStats, func(ref *viewpb.FieldGlobalStatsRef) bool { return ref.GetFieldId() == id })
		if i < 0 {
			return merr.WrapErrServiceNotReadyMsg("no serviceable Global stats for collection %d vchannel %s field %d", b.collectionID, b.vchannel, id)
		}
		selected = append(selected, b.globalStats[i])
	}
	b.globalStats = selected
	return nil
}

func (b *QueryViewAtCoordBuilder) SetSegmentRowCounts(rows map[int64]int64) *QueryViewAtCoordBuilder {
	b.segmentRowCounts = rows
	return b
}

func (b *QueryViewAtCoordBuilder) SetAssignments(assignments map[int64]map[int64][]int64) *QueryViewAtCoordBuilder {
	b.assignments = assignments
	return b
}

func (b *QueryViewAtCoordBuilder) Build() *viewpb.QueryViewOfShard {
	meta := &viewpb.QueryViewMeta{
		CollectionId: b.collectionID,
		ReplicaId:    b.replicaID,
		Vchannel:     b.vchannel,
		Version: &viewpb.QueryViewVersion{
			DataVersion:  b.dataVersion.IntoProto(),
			QueryVersion: b.queryVersion,
		},
		State:                       viewpb.QueryViewState_QueryViewStatePreparing,
		RequiredStreamingVersion:    b.requiredStreamingVersion,
		SplitSource:                 proto.CloneOf(b.splitSource),
		TransformStartAfterTimetick: b.transformStartAfterTimetick,
		LoadInfoVersion:             b.loadInfoVersion,
		SchemaVersion:               b.schemaVersion,
		GlobalStats:                 cloneGlobalStatsRefs(b.globalStats),
	}
	if b.minimumHandoffDataVersion != (DataVersion{}) {
		meta.MinimumHandoffDataVersion = b.minimumHandoffDataVersion.IntoProto()
	}
	if b.control != nil {
		meta.Control = proto.Clone(b.control).(*viewpb.QueryViewControl)
	}

	nodeIDs := make([]int64, 0, len(b.assignments))
	for nodeID := range b.assignments {
		nodeIDs = append(nodeIDs, nodeID)
	}
	sort.Slice(nodeIDs, func(i, j int) bool { return nodeIDs[i] < nodeIDs[j] })

	queryNodes := make([]*viewpb.QueryViewOfQueryNode, 0, len(nodeIDs))
	for _, nodeID := range nodeIDs {
		partitionsByID := b.assignments[nodeID]
		partitionIDs := make([]int64, 0, len(partitionsByID))
		for partitionID := range partitionsByID {
			partitionIDs = append(partitionIDs, partitionID)
		}
		sort.Slice(partitionIDs, func(i, j int) bool { return partitionIDs[i] < partitionIDs[j] })

		partitions := make([]*viewpb.QueryViewOfPartition, 0, len(partitionIDs))
		for _, partitionID := range partitionIDs {
			partition := &viewpb.QueryViewOfPartition{
				PartitionId: partitionID,
				SegmentIds:  partitionsByID[partitionID],
			}
			if len(b.segmentManifestVersions) != 0 {
				for _, segmentID := range partition.SegmentIds {
					partition.SegmentManifestVersions = append(partition.SegmentManifestVersions, b.segmentManifestVersions[segmentID])
				}
			}
			if len(b.segmentRowCounts) > 0 {
				partition.SegmentRowCounts = make([]int64, len(partition.SegmentIds))
				for i, id := range partition.SegmentIds {
					rows, ok := b.segmentRowCounts[id]
					if !ok {
						partition.SegmentRowCounts = nil
						break
					}
					partition.SegmentRowCounts[i] = rows
				}
			}
			partitions = append(partitions, partition)
		}
		queryNodes = append(queryNodes, &viewpb.QueryViewOfQueryNode{NodeId: nodeID, Partitions: partitions})
	}

	stats := &viewpb.QueryViewOfStreamingNode{}
	if b.streamingNode != nil {
		// Manual placement preserves all streaming resources, including stats
		// for partitions without sealed segments in this shard.
		stats = proto.Clone(b.streamingNode).(*viewpb.QueryViewOfStreamingNode)
	} else {
		selected := make(map[int64]bool)
		for _, node := range queryNodes {
			for _, partition := range node.GetPartitions() {
				selected[partition.GetPartitionId()] = true
			}
		}
		ids := make([]int64, 0, len(selected))
		for id := range selected {
			ids = append(ids, id)
		}
		sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
		for _, id := range ids {
			if version := b.partitionStatsVersions[id]; version > 0 {
				stats.PartitionStats = append(stats.PartitionStats, &viewpb.ClusteredPartitionStats{PartitionId: id, Version: version})
			}
		}
	}
	return &viewpb.QueryViewOfShard{
		Meta:          meta,
		QueryNode:     queryNodes,
		StreamingNode: stats,
	}
}
