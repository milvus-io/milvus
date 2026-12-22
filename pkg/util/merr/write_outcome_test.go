package merr

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
)

func TestWriteOutcomeUnknownWireContract(t *testing.T) {
	st := Status(ErrServiceWriteOutcomeUnknown)
	require.Equal(t, int32(13), st.GetCode())
	require.Equal(t, commonpb.ErrorCode_UnexpectedError, st.GetErrorCode())
	require.False(t, st.GetRetriable())
	require.Equal(t, SystemError, GetErrorType(ErrServiceWriteOutcomeUnknown))
	require.Contains(t, st.GetReason(), "write may have succeeded")
	require.Contains(t, st.GetReason(), "retrying may result in duplicate data")
	wire, err := proto.Marshal(st)
	require.NoError(t, err)
	var decoded commonpb.Status
	require.NoError(t, proto.Unmarshal(wire, &decoded))
	roundTrip := Error(&decoded)
	require.ErrorIs(t, roundTrip, ErrServiceWriteOutcomeUnknown)
	require.False(t, IsRetryableErr(roundTrip))
	require.Equal(t, SystemError, GetErrorType(roundTrip))
}

func TestCollectionDDLConflictWireContract(t *testing.T) {
	orig := WrapErrCollectionDDLConflictMsg("collection or alias %s target changed", "my_alias")
	st := Status(orig)
	require.Equal(t, int32(113), st.GetCode())
	require.Equal(t, commonpb.ErrorCode_UnexpectedError, st.GetErrorCode())
	require.False(t, st.GetRetriable())
	require.Equal(t, SystemError, GetErrorType(orig))
	require.NotErrorIs(t, orig, ErrServiceInternal)
	require.Contains(t, st.GetReason(), "collection or alias my_alias target changed")
	wire, err := proto.Marshal(st)
	require.NoError(t, err)
	var decoded commonpb.Status
	require.NoError(t, proto.Unmarshal(wire, &decoded))
	roundTrip := Error(&decoded)
	require.ErrorIs(t, roundTrip, ErrCollectionDDLConflict)
	require.NotErrorIs(t, roundTrip, ErrServiceInternal)
	require.False(t, IsRetryableErr(roundTrip))
	require.Equal(t, SystemError, GetErrorType(roundTrip))
}
