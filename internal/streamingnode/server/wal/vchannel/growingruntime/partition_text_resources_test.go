package growingruntime

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/util/mock_segcore"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/internal/util/fileresource"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestPreparePartitionsRetainsTextBindingsAcrossAlter(t *testing.T) {
	paramtable.Init()
	ctx := t.Context()
	initial := mock_segcore.GenTestCollectionSchema("partition-text", schemapb.DataType_Int64, false)
	updated := proto.CloneOf(initial)
	updated.Version = 1
	versions := make(map[*textBinding]int32)
	defer mockey.Mock(prepareTextResources).To(func(_ context.Context, schema *schemapb.CollectionSchema) (*textResources, error) {
		owner, err := segcore.PrepareTextSchema(schema, "")
		require.NoError(t, err)
		resource := &textBinding{Resources: &fileresource.Resources{}, owner: owner}
		versions[resource] = schema.GetVersion()
		return typeutil.NewSharedReference(resource), nil
	}).Build().UnPatch()
	defer mockey.Mock((*growingSegment).ensureCSegment).Return(nil).Build().UnPatch()
	r := newRuntime()
	defer r.Close()
	require.NoError(t, r.Prepare(ctx, walview.VChannelWALView{
		CollectionID: 1, Schema: initial, PartitionIDs: []int64{10}, BaseGrowingTimeTick: 10,
		CaptureQueryView: func(_ *viewpb.QueryViewMeta, install func(walview.VChannelWALView)) bool {
			install(walview.VChannelWALView{
				Schema: updated, WriteSchema: initial, BaseGrowingTimeTick: 10,
				SegmentSnapshot: walview.VisibleSegmentSnapshot{Segments: []walview.VisibleSegment{
					{SegmentID: 1, PartitionID: 20, Schema: proto.CloneOf(initial)},
					{SegmentID: 2, PartitionID: 20}, // Fall back to the captured write schema.
				}},
			})
			// The serving collection advances before the stage replays the same ALTER.
			alter := message.NewAlterCollectionMessageBuilderV2().WithVChannel("p_1v0").
				WithHeader(&messagespb.AlterCollectionMessageHeader{CollectionId: 1, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{message.FieldMaskCollectionSchema}}}).
				WithBody(&messagespb.AlterCollectionMessageBody{Updates: &messagespb.AlterCollectionMessageUpdates{Schema: updated}}).
				MustBuildMutable().WithTimeTick(11).WithLastConfirmedUseMessageID().IntoImmutableMessage(rmq.NewRmqID(11))
			create := message.NewCreateSegmentMessageBuilderV2().WithVChannel("p_1v0").
				WithHeader(&message.CreateSegmentMessageHeader{CollectionId: 1, PartitionId: 20, SegmentId: 3}).
				WithBody(&message.CreateSegmentMessageBody{}).
				MustBuildMutable().WithTimeTick(12).WithLastConfirmedUseMessageID().IntoImmutableMessage(rmq.NewRmqID(12))
			require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: alter}))
			require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: create}))
			return true
		},
	}))
	require.NoError(t, r.PreparePartitions(ctx, &viewpb.QueryViewMeta{}, []int64{20}))
	for id, version := range map[int64]int32{1: 0, 2: 0, 3: 1} {
		segment := r.segments[id]
		require.NotNil(t, segment)
		require.Equal(t, version, segment.encodingSchema.GetVersion())
		require.NotNil(t, segment.textResources)
		pinned := segment.textResources.Clone()
		require.Equal(t, version, versions[pinned.Deref()])
		pinned.Close()
	}
	require.Same(t, r.segments[1].textResources.Deref(), r.segments[2].textResources.Deref())
}
