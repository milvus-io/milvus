package shards

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

func TestFlushAdmissionFailurePreservesSchemaAndAllocation(t *testing.T) {
	resource.InitForTest(t)
	for _, alter := range []bool{false, true} {
		m := newShardManagerWithGrowingSegment(t, 10, 20, 3001)
		schema := &schemapb.CollectionSchema{Name: "old", Version: 1}
		m.collections[10].setSchema(&streamingpb.CollectionSchemaOfVChannel{Schema: schema})
		pm := m.partitionManagers[PartitionUniqueKey{CollectionID: 10, PartitionID: 20}]
		fence := pm.fencedAssignTimeTick
		check := func(ids []int64) error { require.Equal(t, []int64{3001}, ids); return context.DeadlineExceeded }
		var err error
		if alter {
			msg := message.MustAsMutableAlterCollectionMessageV2(message.NewAlterCollectionMessageBuilderV2().WithVChannel("v_alter").WithHeader(&message.AlterCollectionMessageHeader{CollectionId: 10, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{message.FieldMaskCollectionSchema}}}).WithBody(&message.AlterCollectionMessageBody{Updates: &message.AlterCollectionMessageUpdates{Schema: &schemapb.CollectionSchema{Name: "new", Version: 2}}}).MustBuildMutable().WithTimeTick(500))
			_, err = m.AlterCollection(msg, check)
		} else {
			_, err = m.FlushAndFenceSegmentAllocUntil(10, 500, check)
		}
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Same(t, schema, m.collections[10].Schema.Schema)
		require.Equal(t, fence, pm.fencedAssignTimeTick)
		require.Contains(t, pm.segments, int64(3001))
		// A subsequent valid operation still flushes the original segment.
		ids, err := m.FlushAndFenceSegmentAllocUntil(10, 501, func(ids []int64) error { require.Equal(t, []int64{3001}, ids); return nil })
		require.NoError(t, err)
		require.Equal(t, []int64{3001}, ids)
		m.Close()
	}
}
