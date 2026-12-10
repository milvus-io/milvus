package shards

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/txn"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

func TestSegmentAssignmentAfterConcurrentTransactionExpiry(t *testing.T) {
	shardManager, segments := newAssignmentTestManager(t)
	segment := segments[0]
	manager := txn.NewTxnManager(shardManager.pchannel, nil)
	begin := message.NewBeginTxnMessageBuilderV2().WithVChannel("v1").
		WithHeader(&message.BeginTxnMessageHeader{KeepaliveMilliseconds: 1000}).
		WithBody(&message.BeginTxnMessageBody{}).MustBuildMutable().WithTimeTick(1)
	session, err := manager.BeginNewTxn(t.Context(), message.MustAsMutableBeginTxnMessageV2(begin))
	require.NoError(t, err)
	require.NoError(t, session.AddNewMessage(t.Context(), 200))
	expiration := tsoutil.AddPhysicalDurationOnTs(1, time.Second)
	require.True(t, status.AsStreamingError(session.AddNewMessage(t.Context(), expiration)).IsTxnExpired())
	request := assignmentRequest(2)
	request.TxnSession = session
	var assigned *AssignSegmentResult
	require.NotPanics(t, func() {
		assigned, err = shardManager.AssignSegment(request)
	})
	require.NoError(t, err)
	require.EqualValues(t, 1, segment.TxnSem())
	manager.CleanupTxnUntil(1)
	require.EqualValues(t, 1, segment.TxnSem(), "cleanup must not release the accepted body")
	assigned.Acknowledge.Dec()
	session.AddNewMessageDoneAndKeepalive(message.CreateTestEmptyInsertMesage(1, nil).WithTimeTick(200).WithLastConfirmedUseMessageID().IntoImmutableMessage(walimplstest.NewTestMessageID(2)))
	manager.CleanupTxnUntil(expiration)
	manager.CleanupTxnUntil(expiration + 1)
	require.Zero(t, segment.TxnSem())
	require.Zero(t, segment.AckSem())
	require.NoError(t, manager.GracefulClose(t.Context()))
}
