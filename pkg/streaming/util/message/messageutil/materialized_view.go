package messageutil

import (
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// MaterializedViewChannel derives the target channel on the same physical shard.
func MaterializedViewChannel(source string, id int64) (string, error) {
	physical, _, offset, err := funcutil.ParseVChannel(source)
	if err != nil {
		return "", err
	}
	return funcutil.GetVirtualChannel(physical, id, offset), nil
}

// MaterializedViewCollection projects a committed create onto the independent
// target collection. Its message identity is the source WAL record's identity.
func MaterializedViewCollection(msg message.ImmutableCreateMaterializedViewMessageV1) (message.ImmutableCreateCollectionMessageV1, error) {
	info := msg.MustBody().GetMaterializedViewInfo()
	meta := info.GetMeta()
	id := msg.Header().GetMaterializedViewId()
	if meta.GetMaterializedViewId() != id || id == 0 || info.GetSchema() == nil || meta.GetDbId() != msg.Header().GetDbId() {
		return nil, merr.WrapErrServiceInternalMsg("inconsistent materialized view create for collection %d", id)
	}
	src := msg.VChannel()
	physical, sourceID, offset, err := funcutil.ParseVChannel(src)
	if err != nil {
		return nil, err
	}
	if sourceID != meta.GetSourceBinding().GetSourceCollectionId() {
		return nil, merr.WrapErrServiceInternalMsg("source channel %s does not belong to materialized view %d", src, id)
	}
	target := funcutil.GetVirtualChannel(physical, id, offset)
	partitions := make([]int64, 0, len(meta.GetPartitions()))
	names := make([]string, 0, len(meta.GetPartitions()))
	for _, p := range meta.GetPartitions() {
		partitions = append(partitions, p.GetPartitionID())
		names = append(names, p.GetPartitionName())
	}
	schema := info.GetSchema()
	// Public projection schemas omit RowID and Timestamp. The ordinary
	// collection flush writer expects both system columns in its storage schema.
	if typeutil.GetField(schema, common.TimeStampField) == nil {
		schema = typeutil.AppendSystemFields(schema)
	}
	m := message.NewCreateCollectionMessageBuilderV1().WithVChannel(target).
		WithHeader(&message.CreateCollectionMessageHeader{CollectionId: id, DbId: meta.GetDbId(), PartitionIds: partitions}).
		WithBody(&message.CreateCollectionRequest{CollectionID: id, DbID: meta.GetDbId(), CollectionName: meta.GetMaterializedViewName(), CollectionSchema: schema, PartitionIDs: partitions, PartitionNames: names, VirtualChannelNames: []string{target}, PhysicalChannelNames: []string{physical}}).MustBuildMutable()
	return message.MustAsImmutableCreateCollectionMessageV1(atSourcePosition(m, msg)), nil
}

func atSourcePosition(m message.MutableMessage, src message.ImmutableMessage) message.ImmutableMessage {
	return m.WithTimeTick(src.TimeTick()).WithLastConfirmed(src.LastConfirmedMessageID()).IntoImmutableMessage(src.MessageID())
}

func MaterializedViewDrop(src message.ImmutableMessage, target string, id int64) message.ImmutableDropCollectionMessageV1 {
	m := message.NewDropCollectionMessageBuilderV1().WithVChannel(target).WithHeader(&message.DropCollectionMessageHeader{CollectionId: id}).WithBody(&message.DropCollectionRequest{CollectionID: id}).MustBuildMutable()
	return message.MustAsImmutableDropCollectionMessageV1(atSourcePosition(m, src))
}

func MaterializedViewPartitionCreate(src message.ImmutableCreatePartitionMessageV1, target string, id, partition int64) message.ImmutableCreatePartitionMessageV1 {
	m := message.NewCreatePartitionMessageBuilderV1().WithVChannel(target).WithHeader(&message.CreatePartitionMessageHeader{CollectionId: id, PartitionId: partition}).WithBody(&message.CreatePartitionRequest{CollectionID: id, PartitionID: partition, PartitionName: src.MustBody().GetPartitionName()}).MustBuildMutable()
	return message.MustAsImmutableCreatePartitionMessageV1(atSourcePosition(m, src))
}

func MaterializedViewPartitionDrop(src message.ImmutableMessage, target string, id, partition int64) message.ImmutableDropPartitionMessageV1 {
	m := message.NewDropPartitionMessageBuilderV1().WithVChannel(target).WithHeader(&message.DropPartitionMessageHeader{CollectionId: id, PartitionId: partition}).WithBody(&message.DropPartitionRequest{CollectionID: id, PartitionID: partition}).MustBuildMutable()
	return message.MustAsImmutableDropPartitionMessageV1(atSourcePosition(m, src))
}
