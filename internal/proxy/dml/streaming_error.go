package dml

import (
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// unwrapStreamingMutationError projects missing transaction history, ambiguous
// autocommit CAS outcomes, and partial multi-shard commit failures with
// retriable errors (when idempotency is not enabled) to a non-retriable public
// error. An unknown outcome on any shard must take precedence over a rejection
// on another shard, especially a CAS rejection or retriable error that could
// trigger replay and duplicate already-committed rows. When idempotencyEnabled
// is true, partial-commit retriable errors remain retriable so the caller can
// safely replay with the same idempotency key.
// Responses must be in the original message order, as guaranteed by AppendMessages.
func unwrapStreamingMutationError(resp streaming.AppendResponses, msgs []message.MutableMessage, idempotencyEnabled bool) error {
	var firstErr, casErr error
	firstErrIdx := -1
	hasCommitted := false
	for i, response := range resp.Responses {
		if response.Error == nil {
			hasCommitted = true
			continue
		}
		se := status.AsStreamingError(response.Error)
		if status.IsAppendOutcomeUnknown(response.Error) || se.IsTxnNotFound() {
			return wrapWriteOutcomeUnknown(msgs, i)
		}
		if isPartialUpdateCASRetry(response.Error) {
			if casErr == nil {
				casErr = response.Error
			}
		} else if firstErr == nil {
			firstErr = response.Error
			firstErrIdx = i
		}
	}
	if firstErr != nil {
		if hasCommitted && !idempotencyEnabled && merr.IsRetryableErr(firstErr) {
			return wrapWriteOutcomeUnknown(msgs, firstErrIdx)
		}
		return firstErr
	}
	return casErr
}

func wrapWriteOutcomeUnknown(msgs []message.MutableMessage, idx int) error {
	if idx >= 0 && idx < len(msgs) {
		return merr.Wrapf(merr.ErrServiceWriteOutcomeUnknown, "vchannel=%s", msgs[idx].VChannel())
	}
	return merr.Wrapf(merr.ErrServiceWriteOutcomeUnknown, "shardIndex=%d", idx)
}
