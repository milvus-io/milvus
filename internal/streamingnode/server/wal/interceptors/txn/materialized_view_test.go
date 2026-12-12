package txn

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

func TestManualFlushWaitsForSourceTxnOutcome(t *testing.T) {
	for _, commit := range []bool{false, true} {
		session := newTxnSession("source", message.TxnContext{TxnID: 1, Keepalive: message.TxnKeepaliveInfinite}, 1, nil)
		manager := &TxnManager{sessions: map[message.TxnID]*TxnSession{1: session}}
		require.Nil(t, manager.PendingCompletion("source"), "a transaction without an insert owns no target segment")
		require.NoError(t, session.AddNewMessage(t.Context(), 2))
		session.AddNewMessageDoneAndKeepalive(newTxnBodyMessage(2, message.MessageTypeUpsert, 1))
		require.Nil(t, manager.PendingCompletion("other"))
		done := manager.PendingCompletion("source")
		require.NotNil(t, done)
		require.Equal(t, done, manager.PendingCompletion("source"))
		select {
		case <-done:
			t.Fatal("live transaction released a target flush")
		default:
		}
		if commit {
			session.state = message.TxnStateOnCommit
			session.CommitDone()
		} else {
			session.abort()
		}
		select {
		case <-done:
		default:
			t.Fatal("completed transaction still blocks a target flush")
		}
		require.Nil(t, manager.PendingCompletion("source"))
	}
}
