package model

import (
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
)

func CollectionFromMaterializedView(info *etcdpb.MaterializedViewInfo) *Collection {
	meta := info.GetMeta()
	coll := &etcdpb.CollectionInfo{
		ID: meta.MaterializedViewId, DbId: meta.DbId, Schema: info.Schema,
		CreateTime: meta.CreateTimetick, UpdateTimestamp: meta.UpdateTimetick,
		State: meta.GetCollectionState(), ShardsNum: int32(len(meta.Shards)),
	}
	for _, s := range meta.Shards {
		coll.VirtualChannelNames = append(coll.VirtualChannelNames, funcutil.GetVirtualChannel(s.PhysicalChannel, coll.ID, int(s.Offset)))
		coll.PhysicalChannelNames = append(coll.PhysicalChannelNames, s.PhysicalChannel)
	}
	result := UnmarshalCollectionModel(coll)
	result.MaterializedView = info
	for _, p := range meta.Partitions {
		result.Partitions = append(result.Partitions, UnmarshalPartitionModel(p))
	}
	return result
}
