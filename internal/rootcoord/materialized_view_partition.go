package rootcoord

import (
	"context"
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	mv "github.com/milvus-io/milvus/pkg/v3/proto/materializedviewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// All source DDL and MV creation/deletion hold conflicting broadcast locks.
func (mt *MetaTable) ListMaterializedViewsBySource(source int64, includeUnavailable bool) []*model.Collection {
	mt.ddLock.RLock()
	defer mt.ddLock.RUnlock()
	var targets []*model.Collection
	for id := range mt.materializedViewsBySource[source] {
		coll := mt.collID2Meta[id]
		if includeUnavailable || coll.Available() {
			targets = append(targets, coll.ShallowClone())
		}
	}
	return targets
}

func (mt *MetaTable) UpdateInheritedPartition(ctx context.Context, id, sourcePart, targetPart int64, name string, create bool, tt uint64, results map[string]*message.AppendResult) error {
	mt.ddLock.Lock()
	defer mt.ddLock.Unlock()
	coll := mt.collID2Meta[id]
	if coll == nil || coll.MaterializedView == nil {
		return merr.WrapErrServiceInternalMsg("missing materialized view %d", id)
	}
	updated := coll.ShallowClone()
	info := proto.CloneOf(coll.MaterializedView)
	updated.MaterializedView = info
	meta := info.Meta
	pairs := meta.Partitioning.GetInheritSource()
	find := slices.IndexFunc(pairs.Pairs, func(p *mv.InheritedPartitionPair) bool { return p.SourcePartitionId == sourcePart })
	if create {
		if find >= 0 {
			if pairs.Pairs[find].TargetPartitionId != targetPart {
				return merr.WrapErrServiceInternalMsg("inconsistent target partition for materialized view %d", id)
			}
			return nil
		}
		part := &etcdpb.PartitionInfo{CollectionId: id, PartitionID: targetPart, PartitionName: name, PartitionCreatedTimestamp: tt, State: etcdpb.PartitionState_PartitionCreated}
		meta.Partitions = append(meta.Partitions, part)
		pairs.Pairs = append(pairs.Pairs, &mv.InheritedPartitionPair{SourcePartitionId: sourcePart, TargetPartitionId: targetPart})
		updated.Partitions = append(slices.Clone(coll.Partitions), model.UnmarshalPartitionModel(part))
	} else {
		if find < 0 {
			return nil
		}
		pairs.Pairs = slices.Delete(pairs.Pairs, find, find+1)
		meta.Partitions = slices.DeleteFunc(meta.Partitions, func(p *etcdpb.PartitionInfo) bool { return p.PartitionID == targetPart })
		updated.Partitions = slices.DeleteFunc(slices.Clone(coll.Partitions), func(p *model.Partition) bool { return p.PartitionID == targetPart })
	}
	meta.UpdateTimetick = tt
	updated.UpdateTimestamp = tt
	for _, s := range meta.Shards {
		src := funcutil.GetVirtualChannel(s.PhysicalChannel, meta.SourceBinding.SourceCollectionId, int(s.Offset))
		if result := results[src]; result != nil {
			s.UpdateTimetick = result.TimeTick
		}
	}
	if err := mt.catalog.AlterCollection(ctx, coll, updated, metastore.MODIFY, tt, false); err != nil {
		return err
	}
	if create {
		mt.partitionName2ID[id][name] = targetPart
		mt.generalCnt += int(coll.ShardsNum)
	} else {
		delete(mt.partitionName2ID[id], name)
		mt.generalCnt -= int(coll.ShardsNum)
	}
	mt.setCollectionLocked(updated)
	return nil
}
