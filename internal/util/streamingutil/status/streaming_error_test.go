package status

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
)

func TestStreamingError(t *testing.T) {
	streamingErr := NewOnShutdownError("test")
	assert.Contains(t, streamingErr.Error(), "code: STREAMING_CODE_ON_SHUTDOWN, cause: test")
	assert.False(t, streamingErr.IsWrongStreamingNode())
	pbErr := streamingErr.AsPBError()
	assert.Equal(t, streamingpb.StreamingCode_STREAMING_CODE_ON_SHUTDOWN, pbErr.Code)

	streamingErr = NewUnknownError("test")
	assert.Contains(t, streamingErr.Error(), "code: STREAMING_CODE_UNKNOWN, cause: test")
	assert.False(t, streamingErr.IsWrongStreamingNode())
	pbErr = streamingErr.AsPBError()
	assert.Equal(t, streamingpb.StreamingCode_STREAMING_CODE_UNKNOWN, pbErr.Code)

	streamingErr = NewInvalidRequestSeq("test")
	assert.Contains(t, streamingErr.Error(), "code: STREAMING_CODE_INVALID_REQUEST_SEQ, cause: test")
	assert.False(t, streamingErr.IsWrongStreamingNode())
	pbErr = streamingErr.AsPBError()
	assert.Equal(t, streamingpb.StreamingCode_STREAMING_CODE_INVALID_REQUEST_SEQ, pbErr.Code)

	streamingErr = NewChannelNotExist("test")
	assert.Contains(t, streamingErr.Error(), "code: STREAMING_CODE_CHANNEL_NOT_EXIST, cause: test")
	assert.True(t, streamingErr.IsWrongStreamingNode())
	pbErr = streamingErr.AsPBError()
	assert.Equal(t, streamingpb.StreamingCode_STREAMING_CODE_CHANNEL_NOT_EXIST, pbErr.Code)

	streamingErr = NewUnmatchedChannelTerm("test", 1, 2)
	assert.Contains(t, streamingErr.Error(), "code: STREAMING_CODE_UNMATCHED_CHANNEL_TERM, cause: channel test")
	assert.True(t, streamingErr.IsWrongStreamingNode())
	pbErr = streamingErr.AsPBError()
	assert.Equal(t, streamingpb.StreamingCode_STREAMING_CODE_UNMATCHED_CHANNEL_TERM, pbErr.Code)

	streamingErr = NewIgnoreOperation("test")
	assert.Contains(t, streamingErr.Error(), "code: STREAMING_CODE_IGNORED_OPERATION, cause: test")
	assert.False(t, streamingErr.IsWrongStreamingNode())
	pbErr = streamingErr.AsPBError()
	assert.Equal(t, streamingpb.StreamingCode_STREAMING_CODE_IGNORED_OPERATION, pbErr.Code)

	streamingErr = NewInner("test")
	assert.Contains(t, streamingErr.Error(), "code: STREAMING_CODE_INNER, cause: test")
	assert.False(t, streamingErr.IsWrongStreamingNode())
	pbErr = streamingErr.AsPBError()
	assert.Equal(t, streamingpb.StreamingCode_STREAMING_CODE_INNER, pbErr.Code)

	streamingErr = NewOnShutdownError("test, %d", 1)
	assert.Contains(t, streamingErr.Error(), "code: STREAMING_CODE_ON_SHUTDOWN, cause: test, 1")
	assert.False(t, streamingErr.IsWrongStreamingNode())
	pbErr = streamingErr.AsPBError()
	assert.Equal(t, streamingpb.StreamingCode_STREAMING_CODE_ON_SHUTDOWN, pbErr.Code)

	streamingErr = NewResourceAcquired("test, %d", 1)
	assert.Contains(t, streamingErr.Error(), "code: STREAMING_CODE_RESOURCE_ACQUIRED, cause: test, 1")
	assert.False(t, streamingErr.IsWrongStreamingNode())
	pbErr = streamingErr.AsPBError()
	assert.Equal(t, streamingpb.StreamingCode_STREAMING_CODE_RESOURCE_ACQUIRED, pbErr.Code)

	streamingErr = NewTransactionExpired("test, %d", 1)
	assert.Contains(t, streamingErr.Error(), "code: STREAMING_CODE_TRANSACTION_EXPIRED, cause: test, 1")
	assert.True(t, streamingErr.IsTxnExpired())
	assert.True(t, streamingErr.IsTxnUnavilable())
	assert.True(t, streamingErr.IsUnrecoverable())
	pbErr = streamingErr.AsPBError()
	assert.Equal(t, streamingpb.StreamingCode_STREAMING_CODE_TRANSACTION_EXPIRED, pbErr.Code)

	streamingErr = NewInvalidArgument("test")
	assert.True(t, streamingErr.IsInvalidArgument())
	assert.True(t, streamingErr.IsUnrecoverable())
	pbErr = streamingErr.AsPBError()
	assert.Equal(t, streamingpb.StreamingCode_STREAMING_CODE_INVAILD_ARGUMENT, pbErr.Code)
}

func TestPartialUpdateCASErrors(t *testing.T) {
	retryable := NewPartialUpdateRetryable("retry")
	require.Equal(t, streamingpb.StreamingCode_STREAMING_CODE_PARTIAL_UPDATE_RETRYABLE, retryable.Code)
	require.True(t, retryable.IsPartialUpdateRetryableCAS())

	unrecoverable := NewUnrecoverableError("bad metadata")
	require.Equal(t, streamingpb.StreamingCode_STREAMING_CODE_UNRECOVERABLE, unrecoverable.Code)
	require.False(t, unrecoverable.IsPartialUpdateRetryableCAS())
	require.False(t, unrecoverable.IsUnavailableRejection())
	require.True(t, unrecoverable.IsUnrecoverable())
}

func TestUnavailableRejectionError(t *testing.T) {
	err := NewUnavailableRejection("kms throttled: %s", "rate limit")
	require.Equal(t, streamingpb.StreamingCode_STREAMING_CODE_UNAVAILABLE_REJECTION, err.Code)
	require.Equal(t, "kms throttled: rate limit", err.Cause)
	require.True(t, err.IsUnavailableRejection())
	require.True(t, err.IsUnrecoverable())
	require.False(t, err.IsWrongStreamingNode())
	require.False(t, err.IsPartialUpdateRetryableCAS())

	pbErr := err.AsPBError()
	require.Equal(t, streamingpb.StreamingCode_STREAMING_CODE_UNAVAILABLE_REJECTION, pbErr.GetCode())
	require.Equal(t, err.Cause, pbErr.GetCause())

	st := NewGRPCStatusFromStreamingError(err)
	require.Equal(t, codes.Unavailable, st.Code())
	roundTrip := AsStreamingError(ConvertStreamingError("Append", st.Err()))
	require.Equal(t, streamingpb.StreamingCode_STREAMING_CODE_UNAVAILABLE_REJECTION, roundTrip.Code)
	require.Equal(t, err.Cause, roundTrip.Cause)
	require.True(t, roundTrip.IsUnavailableRejection())
	require.True(t, roundTrip.IsUnrecoverable())
}

func TestPrimaryKeyDuplicateError(t *testing.T) {
	dup := NewPrimaryKeyDuplicate("duplicate primary key on vchannel %s: %d conflicting row(s)", "v1", 2)
	require.Equal(t, streamingpb.StreamingCode_STREAMING_CODE_PRIMARY_KEY_DUPLICATE, dup.Code)
	require.True(t, dup.IsPrimaryKeyDuplicate())
	require.True(t, dup.IsUnrecoverable())
	require.False(t, dup.IsInvalidArgument())
	require.Contains(t, dup.Error(), "STREAMING_CODE_PRIMARY_KEY_DUPLICATE")

	grpcStatus := NewGRPCStatusFromStreamingError(dup)
	require.Equal(t, codes.AlreadyExists, grpcStatus.Code())

	clientErr := ConvertStreamingError("Append", grpcStatus.Err())
	recovered := AsStreamingError(clientErr)
	require.NotNil(t, recovered)
	require.True(t, recovered.IsPrimaryKeyDuplicate())
	require.True(t, recovered.IsUnrecoverable())
	require.Equal(t, dup.Cause, recovered.Cause)
}
