package walimpls

import (
	"context"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type stubMessageID struct {
	walName message.WALName
	seq     int64
}

func (id stubMessageID) WALName() message.WALName { return id.walName }
func (id stubMessageID) LT(other message.MessageID) bool {
	return id.seq < other.(stubMessageID).seq
}

func (id stubMessageID) LTE(other message.MessageID) bool {
	return id.seq <= other.(stubMessageID).seq
}

func (id stubMessageID) EQ(other message.MessageID) bool {
	return id.seq == other.(stubMessageID).seq
}
func (id stubMessageID) Marshal() string { return "" }
func (id stubMessageID) IntoProto() *commonpb.MessageID {
	return &commonpb.MessageID{WALName: commonpb.WALName(id.walName)}
}
func (id stubMessageID) String() string { return "" }

type stubROWAL struct{}

func (stubROWAL) WALName() message.WALName                               { return message.WALNameWoodpecker }
func (stubROWAL) Channel() types.PChannelInfo                            { return types.PChannelInfo{} }
func (stubROWAL) Close()                                                 {}
func (stubROWAL) Read(context.Context, ReadOption) (ScannerImpls, error) { return nil, nil }

type stubInspectingROWAL struct {
	stubROWAL
	truncated message.MessageID
	err       error
}

func (w stubInspectingROWAL) TruncatedMessageID(context.Context, message.WALName) (message.MessageID, error) {
	return w.truncated, w.err
}

func TestVerifyStartPosition(t *testing.T) {
	ctx := context.Background()
	id1 := stubMessageID{walName: message.WALNameWoodpecker, seq: 1}
	id2 := stubMessageID{walName: message.WALNameWoodpecker, seq: 2}
	id3 := stubMessageID{walName: message.WALNameWoodpecker, seq: 3}
	otherWAL := stubMessageID{walName: message.WALNamePulsar, seq: 2}

	// Intact match succeeds without inspector.
	require.NoError(t, VerifyStartPosition(ctx, stubROWAL{}, id2, id2))

	// Non-inspector rejects mismatch.
	require.ErrorIs(t, VerifyStartPosition(ctx, stubROWAL{}, id2, id3), ErrReplayStartTruncated)

	// Context errors propagate; generic inspector errors fail closed.
	require.ErrorIs(t, VerifyStartPosition(ctx, stubInspectingROWAL{err: context.Canceled}, id2, id3), context.Canceled)
	require.ErrorIs(t, VerifyStartPosition(ctx, stubInspectingROWAL{err: context.DeadlineExceeded}, id2, id3), context.DeadlineExceeded)
	require.ErrorIs(t, VerifyStartPosition(ctx, stubInspectingROWAL{err: errors.New("rpc failed")}, id2, id3), ErrReplayStartTruncated)

	// Nil, mismatched-WAL, earlier, or later truncation points are rejected.
	require.ErrorIs(t, VerifyStartPosition(ctx, stubInspectingROWAL{truncated: nil}, id2, id3), ErrReplayStartTruncated)
	require.ErrorIs(t, VerifyStartPosition(ctx, stubInspectingROWAL{truncated: otherWAL}, id2, id3), ErrReplayStartTruncated)
	require.ErrorIs(t, VerifyStartPosition(ctx, stubInspectingROWAL{truncated: id1}, id2, id3), ErrReplayStartTruncated)
	require.ErrorIs(t, VerifyStartPosition(ctx, stubInspectingROWAL{truncated: id3}, id2, id3), ErrReplayStartTruncated)

	// Exact inclusive truncation rejects backwards or cross-WAL actual IDs.
	require.ErrorIs(t, VerifyStartPosition(ctx, stubInspectingROWAL{truncated: id2}, id2, id1), ErrReplayStartTruncated)
	require.ErrorIs(t, VerifyStartPosition(ctx, stubInspectingROWAL{truncated: id2}, id2, otherWAL), ErrReplayStartTruncated)

	// Exact inclusive truncation at expected with actual > expected succeeds.
	require.NoError(t, VerifyStartPosition(ctx, stubInspectingROWAL{truncated: id2}, id2, id3))

	// ErrReplayStartTruncated must match by sentinel identity, never unrelated
	// merr.ErrServiceUnavailable errors (such as rmq consumer channel close).
	require.False(t, errors.Is(merr.WrapErrServiceUnavailable("mq consumer unexpected channel closed"), ErrReplayStartTruncated))
	require.True(t, errors.Is(merr.WrapErrServiceUnavailableErr(ErrReplayStartTruncated, "truncated"), ErrReplayStartTruncated))
	require.True(t, errors.Is(merr.WrapErrServiceUnavailableErr(ErrReplayStartTruncated, "truncated"), merr.ErrServiceUnavailable))
}
