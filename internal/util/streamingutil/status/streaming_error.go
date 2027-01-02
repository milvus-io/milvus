package status

import (
	"fmt"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/redact"

	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

var _ error = (*StreamingError)(nil)

// StreamingError is the error type for streaming internal module.
// Should be used at logic layer.
type (
	StreamingError streamingpb.StreamingError
	StreamingCode  streamingpb.StreamingCode
)

// Error implements StreamingError as error.
func (e *StreamingError) Error() string {
	return fmt.Sprintf("code: %s, cause: %s", e.Code.String(), e.Cause)
}

// AsPBError convert StreamingError to streamingpb.StreamingError.
func (e *StreamingError) AsPBError() *streamingpb.StreamingError {
	return (*streamingpb.StreamingError)(e)
}

// IsWrongStreamingNode returns true if the error is caused by wrong streamingnode.
// Client for producing and consuming should report these error to coord and block until new assignment term coming.
func (e *StreamingError) IsWrongStreamingNode() bool {
	return e.Code == streamingpb.StreamingCode_STREAMING_CODE_UNMATCHED_CHANNEL_TERM || // channel term not match
		e.Code == streamingpb.StreamingCode_STREAMING_CODE_CHANNEL_NOT_EXIST // channel do not exist on streamingnode
}

// IsHandoffForced reports that the source completed the phase after cancellation.
func IsHandoffForced(err error) bool {
	return err != nil && AsStreamingError(err).Code == streamingpb.StreamingCode_STREAMING_CODE_HANDOFF_FORCED
}

// IsFenced returns true if the error is caused by fenced channel.
func (e *StreamingError) IsFenced() bool {
	return e.Code == streamingpb.StreamingCode_STREAMING_CODE_CHANNEL_FENCED
}

// IsIgnoredOperation returns true if the operation is ignored.
func (e *StreamingError) IsIgnoredOperation() bool {
	return e.Code == streamingpb.StreamingCode_STREAMING_CODE_IGNORED_OPERATION
}

// IsSkippedOperation returns true if the operation is ignored or skipped.
func (e *StreamingError) IsSkippedOperation() bool {
	return e.IsIgnoredOperation() ||
		e.Code == streamingpb.StreamingCode_STREAMING_CODE_UNMATCHED_CHANNEL_TERM
}

// IsUnrecoverable returns true if the error is unrecoverable.
// Stop resuming retry and report to user.
func (e *StreamingError) IsUnrecoverable() bool {
	return e.Code == streamingpb.StreamingCode_STREAMING_CODE_UNRECOVERABLE ||
		e.IsInvalidArgument() ||
		e.IsPrimaryKeyDuplicate() ||
		e.IsReplicateViolation() ||
		e.IsTxnNotFound() ||
		e.IsRoutingStale() || e.IsShardFenced() ||
		e.IsTxnUnavilable() || e.IsSchemaVersionMismatch() ||
		e.IsUnavailableRejection()
}

// IsReplicateViolation returns true if the error is caused by replicate violation.
func (e *StreamingError) IsReplicateViolation() bool {
	return e.Code == streamingpb.StreamingCode_STREAMING_CODE_REPLICATE_VIOLATION
}

// IsWALNameMismatch returns true if the error is caused by wal name mismatch.
func (e *StreamingError) IsWALNameMismatch() bool {
	return e.Code == streamingpb.StreamingCode_STREAMING_CODE_WALNAME_MISMATCH
}

// IsTxnUnavilable returns true if the transaction is unavailable.
func (e *StreamingError) IsTxnUnavilable() bool {
	return e.Code == streamingpb.StreamingCode_STREAMING_CODE_TRANSACTION_EXPIRED ||
		e.Code == streamingpb.StreamingCode_STREAMING_CODE_INVALID_TRANSACTION_STATE
}

// IsTxnExpired returns true if the transaction is expired.
func (e *StreamingError) IsTxnExpired() bool {
	return e.Code == streamingpb.StreamingCode_STREAMING_CODE_TRANSACTION_EXPIRED
}

// IsTxnNotFound reports missing history, not a definite expiration.
func (e *StreamingError) IsTxnNotFound() bool {
	return e.Code == streamingpb.StreamingCode_STREAMING_CODE_TRANSACTION_NOT_FOUND
}

// IsRoutingStale reports a write batch that must be rebuilt with current shard routing.
func (e *StreamingError) IsRoutingStale() bool {
	return e.Code == streamingpb.StreamingCode_STREAMING_CODE_ROUTING_STALE
}

// IsShardFenced reports a VChannel whose split state currently forbids writes.
func (e *StreamingError) IsShardFenced() bool {
	return e.Code == streamingpb.StreamingCode_STREAMING_CODE_SHARD_FENCED
}

// IsResourceAcquired returns true if the resource is acquired.
func (e *StreamingError) IsResourceAcquired() bool {
	return e.Code == streamingpb.StreamingCode_STREAMING_CODE_RESOURCE_ACQUIRED
}

// IsSchemaVersionMismatch returns true if the error is caused by schema version mismatch.
func (e *StreamingError) IsSchemaVersionMismatch() bool {
	return e.Code == streamingpb.StreamingCode_STREAMING_CODE_SCHEMA_VERSION_MISMATCH
}

// IsInvalidArgument returns true if the error is caused by invalid argument.
func (e *StreamingError) IsInvalidArgument() bool {
	return e.Code == streamingpb.StreamingCode_STREAMING_CODE_INVAILD_ARGUMENT
}

// IsPrimaryKeyDuplicate returns true if the error is caused by a duplicate primary key conflict.
func (e *StreamingError) IsPrimaryKeyDuplicate() bool {
	return e.Code == streamingpb.StreamingCode_STREAMING_CODE_PRIMARY_KEY_DUPLICATE
}

// IsOnShutdown returns true if the error is caused by on shutdown.
func (e *StreamingError) IsOnShutdown() bool {
	return e.Code == streamingpb.StreamingCode_STREAMING_CODE_ON_SHUTDOWN
}

// IsRateLimitRejected returns true if the error is caused by rate limit rejected.
func (e *StreamingError) IsRateLimitRejected() bool {
	return e.Code == streamingpb.StreamingCode_STREAMING_CODE_RATE_LIMIT_REJECTED
}

// IsPartialUpdateRetryableCAS returns true if the partial update CAS error is retryable.
func (e *StreamingError) IsPartialUpdateRetryableCAS() bool {
	return e.Code == streamingpb.StreamingCode_STREAMING_CODE_PARTIAL_UPDATE_RETRYABLE
}

// IsUnavailableRejection returns true if the error is a transient pre-persistence
// rejection (e.g. transient KMS unavailability) that should stop producer retry
// and let the proxy decide retriability based on commit state.
func (e *StreamingError) IsUnavailableRejection() bool {
	return e.Code == streamingpb.StreamingCode_STREAMING_CODE_UNAVAILABLE_REJECTION
}

// NewOnShutdownError creates a new StreamingError with code STREAMING_CODE_ON_SHUTDOWN.
func NewOnShutdownError(format string, args ...interface{}) *StreamingError {
	return New(streamingpb.StreamingCode_STREAMING_CODE_ON_SHUTDOWN, format, args...)
}

// NewUnknownError creates a new StreamingError with code STREAMING_CODE_UNKNOWN.
func NewUnknownError(format string, args ...interface{}) *StreamingError {
	return New(streamingpb.StreamingCode_STREAMING_CODE_UNKNOWN, format, args...)
}

// NewInvalidRequestSeq creates a new StreamingError with code STREAMING_CODE_INVALID_REQUEST_SEQ.
func NewInvalidRequestSeq(format string, args ...interface{}) *StreamingError {
	return New(streamingpb.StreamingCode_STREAMING_CODE_INVALID_REQUEST_SEQ, format, args...)
}

// NewChannelFenced creates a new StreamingError with code STREAMING_CODE_CHANNEL_FENCED.
func NewChannelFenced(channel string) *StreamingError {
	return New(streamingpb.StreamingCode_STREAMING_CODE_CHANNEL_FENCED, "%s fenced", channel)
}

// NewChannelNotExist creates a new StreamingError with code STREAMING_CODE_CHANNEL_NOT_EXIST.
func NewChannelNotExist(channel string) *StreamingError {
	return New(streamingpb.StreamingCode_STREAMING_CODE_CHANNEL_NOT_EXIST, "%s not exist", channel)
}

// NewUnmatchedChannelTerm creates a new StreamingError with code StreamingCode_STREAMING_CODE_UNMATCHED_CHANNEL_TERM.
func NewUnmatchedChannelTerm(channel string, expectedTerm int64, currentTerm int64) *StreamingError {
	return New(streamingpb.StreamingCode_STREAMING_CODE_UNMATCHED_CHANNEL_TERM, "channel %s at term %d is expected, but current term is %d", channel, expectedTerm, currentTerm)
}

// NewIgnoreOperation creates a new StreamingError with code STREAMING_CODE_IGNORED_OPERATION.
func NewIgnoreOperation(format string, args ...interface{}) *StreamingError {
	return New(streamingpb.StreamingCode_STREAMING_CODE_IGNORED_OPERATION, format, args...)
}

// NewInner creates a new StreamingError with code STREAMING_CODE_INNER.
func NewInner(format string, args ...interface{}) *StreamingError {
	return New(streamingpb.StreamingCode_STREAMING_CODE_INNER, format, args...)
}

// NewInvalidArgument creates a new StreamingError with code STREAMING_CODE_INVAILD_ARGUMENT.
// (The proto enum still carries the historical typo INVAILD; only the Go factory uses the correct spelling.)
func NewInvalidArgument(format string, args ...interface{}) *StreamingError {
	return New(streamingpb.StreamingCode_STREAMING_CODE_INVAILD_ARGUMENT, format, args...)
}

// NewPrimaryKeyDuplicate creates a new StreamingError with code STREAMING_CODE_PRIMARY_KEY_DUPLICATE.
func NewPrimaryKeyDuplicate(format string, args ...interface{}) *StreamingError {
	return New(streamingpb.StreamingCode_STREAMING_CODE_PRIMARY_KEY_DUPLICATE, format, args...)
}

// NewRoutingStale rejects a batch that the proxy must route again.
func NewRoutingStale(format string, args ...interface{}) *StreamingError {
	return New(streamingpb.StreamingCode_STREAMING_CODE_ROUTING_STALE, format, args...)
}

// NewShardFenced rejects DML for a preparing target or a fenced or retired source.
func NewShardFenced(format string, args ...interface{}) *StreamingError {
	return New(streamingpb.StreamingCode_STREAMING_CODE_SHARD_FENCED, format, args...)
}

// NewSchemaVersionMismatch creates a new StreamingError with code STREAMING_CODE_SCHEMA_VERSION_MISMATCH.
func NewSchemaVersionMismatch(format string, args ...interface{}) *StreamingError {
	return New(streamingpb.StreamingCode_STREAMING_CODE_SCHEMA_VERSION_MISMATCH, format, args...)
}

// NewTransactionExpired creates a new StreamingError with code STREAMING_CODE_TRANSACTION_EXPIRED.
func NewTransactionExpired(format string, args ...interface{}) *StreamingError {
	return New(streamingpb.StreamingCode_STREAMING_CODE_TRANSACTION_EXPIRED, format, args...)
}

// NewTransactionNotFound reports missing transaction state, which does not prove
// expiration or authorize replay.
func NewTransactionNotFound(id message.TxnID) *StreamingError {
	return New(streamingpb.StreamingCode_STREAMING_CODE_TRANSACTION_NOT_FOUND, "transaction %d not found; its outcome is unavailable", id)
}

// NewInvalidTransactionState creates a new StreamingError with code STREAMING_CODE_INVALID_TRANSACTION_STATE.
func NewInvalidTransactionState(operation string, expectState message.TxnState, currentState message.TxnState) *StreamingError {
	return New(streamingpb.StreamingCode_STREAMING_CODE_INVALID_TRANSACTION_STATE, "invalid transaction state for operation %s, expect %s, current %s", operation, expectState, currentState)
}

// NewUnrecoverableError creates a new StreamingError with code STREAMING_CODE_UNRECOVERABLE.
func NewUnrecoverableError(format string, args ...interface{}) *StreamingError {
	return New(streamingpb.StreamingCode_STREAMING_CODE_UNRECOVERABLE, format, args...)
}

// NewReplicateViolation creates a new StreamingError with code STREAMING_CODE_REPLICATE_VIOLATION.
func NewReplicateViolation(format string, args ...interface{}) *StreamingError {
	return New(streamingpb.StreamingCode_STREAMING_CODE_REPLICATE_VIOLATION, format, args...)
}

// NewWALNameMismatchError creates a new StreamingError with code STREAMING_CODE_WALNAME_MISMATCH.
func NewWALNameMismatchError(expectedWALName string, actualWALName string) *StreamingError {
	return New(streamingpb.StreamingCode_STREAMING_CODE_WALNAME_MISMATCH, "wal name mismatch, expected %s, actual %s", expectedWALName, actualWALName)
}

// NewResourceAcquired creates a new StreamingError with code STREAMING_CODE_RESOURCE_ACQUIRED.
func NewResourceAcquired(format string, args ...interface{}) *StreamingError {
	return New(streamingpb.StreamingCode_STREAMING_CODE_RESOURCE_ACQUIRED, format, args...)
}

// NewRateLimitRejected creates a new StreamingError with code STREAMING_CODE_RATE_LIMIT_REJECTED.
func NewRateLimitRejected(format string, args ...interface{}) *StreamingError {
	return New(streamingpb.StreamingCode_STREAMING_CODE_RATE_LIMIT_REJECTED, format, args...)
}

// NewPartialUpdateRetryable creates a retryable partial update CAS error.
func NewPartialUpdateRetryable(format string, args ...interface{}) *StreamingError {
	return New(streamingpb.StreamingCode_STREAMING_CODE_PARTIAL_UPDATE_RETRYABLE, format, args...)
}

// NewUnavailableRejection creates a transient pre-persistence rejection error.
func NewUnavailableRejection(format string, args ...interface{}) *StreamingError {
	return New(streamingpb.StreamingCode_STREAMING_CODE_UNAVAILABLE_REJECTION, format, args...)
}

// New creates a new StreamingError with the given code and cause.
func New(code streamingpb.StreamingCode, format string, args ...interface{}) *StreamingError {
	if len(args) == 0 {
		return &StreamingError{
			Code:  code,
			Cause: format,
		}
	}
	return &StreamingError{
		Code:  code,
		Cause: redact.Sprintf(format, args...).StripMarkers(),
	}
}

// As implements StreamingError as error.
func AsStreamingError(err error) *StreamingError {
	if err == nil {
		return nil
	}

	// If the error is a StreamingError, return it directly.
	var e *StreamingError
	if errors.As(err, &e) {
		return e
	}

	// If the error is StreamingStatus,
	var st *StreamingClientStatus
	if errors.As(err, &st) {
		e = st.TryIntoStreamingError()
		if e != nil {
			return e
		}
	}

	// Return a default StreamingError.
	return &StreamingError{
		Code:  streamingpb.StreamingCode_STREAMING_CODE_UNKNOWN,
		Cause: err.Error(),
	}
}
