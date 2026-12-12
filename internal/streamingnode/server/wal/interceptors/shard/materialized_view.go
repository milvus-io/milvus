package shard

import (
	"context"
	"sort"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard/shards"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/materializedview"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/materializedviewpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/messageutil"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type materializedViewTarget struct {
	id         int64
	vchannel   string
	partitions map[int64]int64
}

// Only source-channel exclusive DDL can mutate its target list or partition maps.
func (impl *shardInterceptor) targets(src string) []materializedViewTarget {
	v, ok := impl.materializedViews.Load(src)
	if !ok {
		return nil
	}
	return v.([]materializedViewTarget)
}

func (impl *shardInterceptor) bindTarget(src, target string, id int64, inherited *materializedviewpb.InheritedPartitions) {
	targets := impl.targets(src)
	for _, t := range targets {
		if t.id == id {
			return
		}
	}
	t := materializedViewTarget{id: id, vchannel: target, partitions: make(map[int64]int64, len(inherited.GetPairs()))}
	for _, p := range inherited.GetPairs() {
		t.partitions[p.GetSourcePartitionId()] = p.GetTargetPartitionId()
	}
	targets = append(targets, t)
	sort.Slice(targets, func(i, j int) bool { return targets[i].id < targets[j].id })
	impl.materializedViews.Store(src, targets)
	impl.sourceChannels.Store(target, src)
}

func (impl *shardInterceptor) handleCreateMaterializedView(ctx context.Context, msg message.MutableMessage, appendOp interceptors.Append) (message.MessageID, error) {
	create := message.MustAsMutableCreateMaterializedViewMessageV1(msg)
	info := create.MustBody().GetMaterializedViewInfo()
	meta := info.GetMeta()
	_, source, _, err := funcutil.ParseVChannel(msg.VChannel())
	if err != nil {
		return nil, err
	}
	if source != meta.GetSourceBinding().GetSourceCollectionId() || meta.GetMaterializedViewId() == 0 || meta.GetMaterializedViewId() != create.Header().GetMaterializedViewId() || meta.GetDbId() != create.Header().GetDbId() || info.GetSchema() == nil || meta.GetPartitioning().GetInheritSource() == nil {
		return nil, status.NewUnrecoverableError("invalid materialized view binding on %s", msg.VChannel())
	}
	if err := impl.shardManager.CheckIfCollectionExists(source); err != nil {
		return nil, err
	}
	if err := impl.shardManager.CheckIfCollectionCanBeCreated(meta.MaterializedViewId); err != nil {
		return nil, err
	}
	if _, nested := impl.sourceChannels.Load(msg.VChannel()); nested {
		return nil, status.NewUnrecoverableError("nested materialized view on %s", msg.VChannel())
	}
	schema := impl.shardManager.GetCollectionSchemaSnapshot(source)
	if !paramtable.Get().FunctionCfg.EnableWriteBeforeMaterialization.GetAsBool() {
		for _, f := range schema.GetFields() {
			if _, referenced := meta.SourceBinding.SourceFieldIds[f.Name]; referenced && f.GetIsFunctionOutput() {
				return nil, status.NewUnrecoverableError("function output %s is not materialized before WAL append", f.Name)
			}
		}
	}
	if _, err := materializedview.Bind(info, schema); err != nil {
		return nil, err
	}
	id, err := appendOp(ctx, msg)
	if err != nil {
		return id, err
	}
	created, err := messageutil.MaterializedViewCollection(message.MustAsImmutableCreateMaterializedViewMessageV1(msg.IntoImmutableMessage(id)))
	if err != nil {
		panic(err)
	}
	if _, err := impl.shardManager.FlushAndFenceSegmentAllocUntil(source, msg.TimeTick()); err != nil {
		panic(err)
	}
	impl.shardManager.CreateCollection(created)
	impl.bindTarget(msg.VChannel(), created.VChannel(), meta.GetMaterializedViewId(), meta.GetPartitioning().GetInheritSource())
	return id, nil
}

func (impl *shardInterceptor) handleDropMaterializedView(ctx context.Context, msg message.MutableMessage, appendOp interceptors.Append) (message.MessageID, error) {
	target := message.MustAsMutableDropMaterializedViewMessageV1(msg).Header().GetMaterializedViewId()
	id, err := appendOp(ctx, msg)
	if err != nil {
		return id, err
	}
	targets := impl.targets(msg.VChannel())
	for i, t := range targets {
		if t.id == target {
			impl.sourceChannels.Delete(t.vchannel)
			impl.shardManager.DropCollection(messageutil.MaterializedViewDrop(msg.IntoImmutableMessage(id), t.vchannel, target))
			if len(targets) == 1 {
				impl.materializedViews.Delete(msg.VChannel())
			} else {
				impl.materializedViews.Store(msg.VChannel(), append(targets[:i], targets[i+1:]...))
			}
			break
		}
	}
	return id, nil
}

// assignRowSegments reserves the source and all projections in one accounting
// batch. A retry or a replicated write must use only the current local bindings.
func (impl *shardInterceptor) assignRowSegments(channel string, partitions []*message.PartitionSegmentAssignment, requests []*shards.AssignSegmentRequest) ([]*shards.AssignSegmentResult, error) {
	targets := impl.targets(channel)
	for i, part := range partitions {
		part.MaterializedViewAssignments = nil
		for _, target := range targets {
			partition, ok := target.partitions[part.PartitionId]
			if !ok {
				return nil, status.NewUnrecoverableError("source partition %d missing from materialized view %d", part.PartitionId, target.id)
			}
			req := *requests[i]
			req.CollectionID = target.id
			req.PartitionID = partition
			requests = append(requests, &req)
		}
	}
	assignments, err := impl.shardManager.AssignSegments(requests)
	if errors.Is(err, shards.ErrWaitForNewSegment) {
		// Redo already waits for source partitions. Target IDs are local to
		// this attempt and are not in the incoming message.
		for _, req := range requests[len(partitions):] {
			ready, waitErr := impl.shardManager.WaitUntilGrowingSegmentReady(shards.PartitionUniqueKey{CollectionID: req.CollectionID, PartitionID: req.PartitionID})
			if waitErr != nil {
				return nil, waitErr
			}
			select {
			case <-ready:
			default:
				return nil, &interceptors.WaitForWALResource{Ready: ready}
			}
		}
	}
	if err != nil {
		return nil, err
	}
	next := len(partitions)
	for i, part := range partitions {
		part.SegmentAssignment = &message.SegmentAssignment{SegmentId: assignments[i].SegmentID}
		for range targets {
			req := requests[next]
			part.MaterializedViewAssignments = append(part.MaterializedViewAssignments, &messagespb.MaterializedViewInsertAssignment{
				MaterializedViewId: req.CollectionID,
				PartitionId:        req.PartitionID,
				SegmentAssignment:  &message.SegmentAssignment{SegmentId: assignments[next].SegmentID},
			})
			next++
		}
	}
	return assignments, nil
}
