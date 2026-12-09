package broadcaster

import (
	"context"
	"sync"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/registry"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/resource"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestAckOnceMetadataAtomicSaveAndUncertainResponse(t *testing.T) {
	paramtable.Init()
	registry.ResetRegistration()
	t.Cleanup(registry.ResetRegistration)
	resource.InitForTest(resource.OptStreamingCatalog(&schemaTestCatalog{}))
	msg := message.NewCreateSnapshotMessageBuilderV2().WithHeader(&message.CreateSnapshotMessageHeader{CollectionId: 7, SnapshotId: 42}).WithBody(&message.CreateSnapshotMessageBody{}).WithBroadcast([]string{"v1"}).MustBuildBroadcast().WithBroadcastID(42)
	scheduler := newAckCallbackScheduler(mlog.With())
	task := newBroadcastTaskFromBroadcastMessage(msg, newBroadcasterMetrics(), scheduler)
	task.SetLogger(mlog.With())
	calls := 0
	failCallback := true
	registry.RegisterCreateSnapshotV2AckOnceMetaCallback(func(context.Context, message.AckResultCreateSnapshotMessageV2) (proto.Message, error) {
		calls++
		if failCallback {
			return nil, merr.ErrServiceUnavailable
		}
		return wrapperspb.String("frozen-recipe"), nil
	})
	ack := schemaTestAck(msg, "v1", 100)
	require.ErrorIs(t, task.Ack(t.Context(), ack), merr.ErrServiceUnavailable)
	require.Zero(t, task.task.AckedCheckpoints[0].GetTimeTick(), "failed callback cannot leave a persistable ACK")
	failCallback = false
	var durable *streamingpb.BroadcastTask
	canceled, cancel := context.WithCancel(t.Context())
	defer cancel()
	patch := mockey.Mock((*schemaTestCatalog).SaveBroadcastTask).To(func(_ *schemaTestCatalog, _ context.Context, _ uint64, row *streamingpb.BroadcastTask) error {
		durable = proto.Clone(row).(*streamingpb.BroadcastTask)
		cancel()
		return context.Canceled // Save landed, response lost during shutdown.
	}).Build()
	t.Cleanup(func() { patch.UnPatch() })
	require.ErrorIs(t, task.Ack(canceled, ack), context.Canceled)
	require.Equal(t, 2, calls)
	require.EqualValues(t, 100, durable.AckedCheckpoints[0].GetTimeTick())
	require.True(t, durable.AckedCheckpoints[0].AckOnceMeta.MessageIs(&wrapperspb.StringValue{}))
	select {
	case <-task.allAcked:
		t.Fatal("unconfirmed save released ACK barrier")
	default:
	}
	patch.UnPatch()
	success := mockey.Mock((*schemaTestCatalog).SaveBroadcastTask).Return(nil).Build()
	defer success.UnPatch()
	require.NoError(t, task.Ack(t.Context(), ack))
	require.Equal(t, 2, calls, "retry reused the prepared recipe")
	metadata := task.AckOnceMetadata()["v1"]
	value := &wrapperspb.StringValue{}
	require.NoError(t, metadata.UnmarshalTo(value))
	require.Equal(t, "frozen-recipe", value.Value)
	metadata.Value = nil
	require.NotEmpty(t, task.AckOnceMetadata()["v1"].GetValue(), "callback receives a copy")
	recovered := newBroadcastTaskFromProto(durable, newBroadcasterMetrics(), scheduler)
	recovered.SetLogger(mlog.With())
	require.NoError(t, recovered.Ack(t.Context(), ack))
	require.Equal(t, 2, calls, "restart does not rerun a committed AckOnce")
	require.NoError(t, recovered.AckOnceMetadata()["v1"].UnmarshalTo(value))
}

type anchorTestSource struct {
	next, exact, released int64
	failExact             bool
}

func (a *anchorTestSource) PinLatest(context.Context, int64) (*viewpb.DataVersion, func(), error) {
	a.next++
	return &viewpb.DataVersion{CompactVersion: a.next}, func() { a.released++ }, nil
}

func (a *anchorTestSource) PinExact(_ context.Context, _ int64, v *viewpb.DataVersion) (func(), error) {
	if a.failExact {
		return nil, merr.ErrDataIntegrity
	}
	a.exact = v.CompactVersion
	return func() { a.released++ }, nil
}

func TestDataViewAnchorAckRecovery(t *testing.T) {
	paramtable.Init()
	registry.ResetRegistration()
	t.Cleanup(registry.ResetRegistration)
	resource.InitForTest(resource.OptStreamingCatalog(&schemaTestCatalog{}))
	msg := message.NewCreateSnapshotMessageBuilderV2().WithHeader(&message.CreateSnapshotMessageHeader{CollectionId: 7, SnapshotId: 42}).WithBody(&message.CreateSnapshotMessageBody{}).WithBroadcast([]string{"v1", "x_vcchan"}, message.OptBuildBroadcastDataViewAnchor(7), message.OptBuildBroadcastAckBarrier()).MustBuildBroadcast().WithBroadcastID(42)
	scheduler := newAckCallbackScheduler(mlog.With())
	task := newBroadcastTaskFromBroadcastMessage(msg, newBroadcasterMetrics(), scheduler)
	task.SetLogger(mlog.With())
	source := &anchorTestSource{}
	var versions []int64
	registry.RegisterCreateSnapshotV2AckOnceMetaCallback(func(_ context.Context, r message.AckResultCreateSnapshotMessageV2) (proto.Message, error) {
		version := r.AckDataVersion.GetCompactVersion()
		versions = append(versions, version)
		if r.AckDataVersion != nil {
			r.AckDataVersion.CompactVersion++ // The callback owns its copy.
		}
		if version == 1 {
			return nil, merr.ErrServiceNotReady
		}
		return wrapperspb.Int64(version), nil
	})
	idx := findIdxOfVChannel("v1", msg.BroadcastHeader().VChannels)
	id := schemaTestAck(msg, "v1", 100).MessageID()
	ack := msg.SplitIntoMutableMessage()[idx].WithTimeTick(100).WithLastConfirmed(id).IntoImmutableMessage(id)
	require.ErrorIs(t, task.Ack(t.Context(), ack), merr.ErrServiceNotReady)
	require.NoError(t, task.attachDataViewAnchor(t.Context(), source))
	require.ErrorIs(t, task.Ack(t.Context(), ack), merr.ErrServiceNotReady)
	require.EqualValues(t, 1, source.released)
	var durable *streamingpb.BroadcastTask
	saveErr := error(merr.ErrServiceUnavailable)
	patch := mockey.Mock((*schemaTestCatalog).SaveBroadcastTask).To(func(_ *schemaTestCatalog, _ context.Context, _ uint64, row *streamingpb.BroadcastTask) error {
		durable = proto.CloneOf(row)
		return saveErr
	}).Build()
	defer patch.UnPatch()
	require.ErrorIs(t, task.Ack(t.Context(), ack), saveErr)
	require.EqualValues(t, 1, source.released)
	checkpoint := durable.AckedCheckpoints[findIdxOfVChannel("v1", msg.BroadcastHeader().VChannels)]
	require.EqualValues(t, 2, checkpoint.GetAckDataVersion().GetCompactVersion())
	value := &wrapperspb.Int64Value{}
	require.NoError(t, checkpoint.AckOnceMeta.UnmarshalTo(value))
	require.EqualValues(t, 2, value.Value)
	saveErr = nil
	require.NoError(t, task.Ack(t.Context(), ack))
	require.Equal(t, []int64{1, 2}, versions)
	require.Empty(t, task.pendingAckDataVersion)
	// Recover only the persisted task. A missing exact version blocks startup;
	// successful recovery neither reruns the callback nor samples Latest.
	recovered := newBroadcastTaskFromProto(durable, newBroadcasterMetrics(), scheduler)
	recovered.SetLogger(mlog.With())
	restarted := &anchorTestSource{failExact: true}
	manager := &broadcastTaskManager{mu: &sync.Mutex{}, tasks: map[uint64]*broadcastTask{42: recovered}}
	require.ErrorIs(t, manager.AttachDataViewAnchor(t.Context(), restarted), merr.ErrDataIntegrity)
	restarted.failExact = false
	require.NoError(t, manager.AttachDataViewAnchor(t.Context(), restarted))
	require.EqualValues(t, 2, restarted.exact)
	require.NoError(t, recovered.Ack(t.Context(), schemaTestAck(msg, "x_vcchan", 101)))
	_, results := recovered.BroadcastResult()
	require.EqualValues(t, 2, results["v1"].AckDataVersion.CompactVersion)
	results["v1"].AckDataVersion.CompactVersion++
	_, again := recovered.BroadcastResult()
	require.EqualValues(t, 2, again["v1"].AckDataVersion.GetCompactVersion())
	require.Nil(t, results["x_vcchan"].AckDataVersion)
	require.Zero(t, restarted.next)
	saveErr = merr.ErrServiceUnavailable
	require.ErrorIs(t, recovered.MarkAckCallbackDone(t.Context()), saveErr)
	require.Zero(t, restarted.released)
	saveErr = nil
	require.NoError(t, recovered.MarkAckCallbackDone(t.Context()))
	require.NoError(t, recovered.MarkAckCallbackDone(t.Context()))
	require.EqualValues(t, 1, restarted.released)
	require.NoError(t, recovered.attachDataViewAnchor(t.Context(), &anchorTestSource{failExact: true}))
	// Replication preserves the source snapshot identity while rewriting the local shard and cut.
	transport := message.MustNewReplicateMessage("primary", ack.IntoImmutableMessageProto())
	transport.OverwriteReplicateVChannel("peer_v1", []string{"peer_v1", "peer_vcchan"})
	local := transport.WithTimeTick(500).WithLastConfirmed(id).IntoImmutableMessage(id)
	peerMessage := local.IntoBroadcastMutableMessage()
	require.Equal(t, msg.Payload(), peerMessage.Payload())
	require.EqualValues(t, 7, peerMessage.BroadcastHeader().DataViewCollectionID)
	require.EqualValues(t, 100, local.ReplicateHeader().TimeTick)
	replica := newBroadcastTaskFromBroadcastMessage(peerMessage, newBroadcasterMetrics(), scheduler)
	replica.SetLogger(mlog.With())
	peer := &anchorTestSource{next: 20}
	require.NoError(t, replica.attachDataViewAnchor(t.Context(), peer))
	require.NoError(t, replica.Ack(t.Context(), local))
	remote := durable.AckedCheckpoints[findIdxOfVChannel("peer_v1", peerMessage.BroadcastHeader().VChannels)]
	require.EqualValues(t, 500, remote.TimeTick)
	require.EqualValues(t, 21, remote.AckDataVersion.CompactVersion)
	require.NoError(t, replica.MarkAckCallbackDone(t.Context()))
	require.NoError(t, task.MarkAckCallbackDone(t.Context()))
	require.EqualValues(t, 2, source.released)
}
