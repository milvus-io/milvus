package utility

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

func TestExpiredTxnsIteratesInRetirementOrder(t *testing.T) {
	records := NewExpiredTxns()
	records.AddAt(3, 10)
	records.AddAt(2, 20)
	records.AddAt(1, 15) // An older tick cannot move the retirement clock backwards.
	records.AddAt(2, 30) // A duplicate keeps its position and original timestamp.
	records.Remove(3)
	records.Add(3)

	var order []expiredTxn
	records.ForEach(func(id message.TxnID, ts uint64) {
		order = append(order, expiredTxn{id: id, timeTick: ts})
	})
	require.Equal(t, []expiredTxn{{id: 2, timeTick: 20}, {id: 1, timeTick: 20}, {id: 3, timeTick: 30}}, order)
}

func TestExpiredTxnsClone(t *testing.T) {
	records := NewExpiredTxns()
	records.AddAt(1, 10)
	records.AddAt(2, 20)
	records.Advance(30)
	clone := records.Clone()
	records.Remove(1)
	records.AddAt(3, 40)
	clone.Remove(2)
	clone.Add(4)
	var copied []expiredTxn
	clone.ForEach(func(id message.TxnID, ts uint64) {
		copied = append(copied, expiredTxn{id: id, timeTick: ts})
	})
	require.Equal(t, []expiredTxn{{1, 10}, {4, 30}}, copied)
	require.True(t, records.Contains(2))
	require.False(t, records.Contains(4))
}
