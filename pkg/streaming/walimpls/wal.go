package walimpls

import (
	"context"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

var (
	ErrFenced = errors.New("fenced")

	// ErrMessageTooLarge means the backend rejected this record before sending it.
	// Retrying the same record cannot make it fit.
	ErrMessageTooLarge = errors.New("WAL record exceeds the message size limit")

	// ErrReplayStartTruncated is returned when a verified replay scan observes a
	// first physical record past its requested start position without exact
	// inclusive truncation at that start position.
	ErrReplayStartTruncated = errors.New("replica replay start position was truncated")
)

// ROWALImpls is the underlying implementation for a read-only wal.
type ROWALImpls interface {
	// WALName returns the name of the wal.
	WALName() message.WALName

	// Channel returns the channel assignment info of the wal.
	// Should be read-only.
	Channel() types.PChannelInfo

	// Close closes the wal instance.
	Close()

	// Read returns a scanner for All, StartFrom or StartAfter.
	// All starts at the earliest retained record of the initially selected
	// physical backend. For autowalimpls this is the current backend; it does
	// not discover earlier backends. Use StartFrom/StartAfter with a checkpoint
	// MessageID to read retained history across WAL switches.
	// The deprecated Latest policy returns an error.
	Read(ctx context.Context, opts ReadOption) (ScannerImpls, error)
}

// WALImpls is the underlying implementation for a wal that supports read and write operations.
type WALImpls interface {
	ROWALImpls

	// Append writes a record to the log.
	// Can be only called when the wal is in read-write mode.
	// If ErrFenced is returned, the wal write operation is fenced forever and cannot recover.
	// The caller should close the wal and recreate a new wal instance to recover the write operation.
	Append(ctx context.Context, msg message.MutableMessage) (message.MessageID, error)

	// Truncate truncates the wal to the given id (inclusive).
	Truncate(ctx context.Context, id message.MessageID) error
}

// CompressionSizer reports the extra bytes needed by the active writer's codec.
// The bound includes any batch metadata compressed together with the payload.
type CompressionSizer interface {
	CompressionOverhead(maxMessageSize int) int
}

// ChunkPayloadSize returns the current physical payload budget, or zero for an unbounded WAL.
func ChunkPayloadSize(w WALImpls) int {
	walName := w.WALName()
	params := paramtable.Get()
	maxMessageSize := params.WALMaxMessageSize(walName.String())
	_, reserve := params.PulsarCfg.GetMessageSizeLimitsFor(maxMessageSize)
	if maxMessageSize <= 0 || reserve < 0 || reserve >= maxMessageSize {
		return 0
	}
	if sizer, ok := w.(CompressionSizer); ok {
		// The configured reserve covers both metadata and compression. Grow it
		// only when worst-case expansion would eat into the metadata minimum.
		reserve = max(reserve, paramtable.MinPulsarMessageReserveSize+sizer.CompressionOverhead(maxMessageSize))
	}
	return max(paramtable.MinWALRecordBudget, maxMessageSize-reserve)
}

// TruncationInspector is optionally implemented by WAL backends whose
// Truncate(id) inclusively removes id itself (such as Woodpecker).
// TruncatedMessageID returns the latest inclusively truncated MessageID for
// walName, or nil if the log has not been truncated.
type TruncationInspector interface {
	TruncatedMessageID(ctx context.Context, walName message.WALName) (message.MessageID, error)
}

// VerifyStartPosition checks that actual is either expected itself or the first
// record immediately following an exact inclusive truncation at expected.
func VerifyStartPosition(ctx context.Context, wal ROWALImpls, expected, actual message.MessageID) error {
	if actual.WALName() == expected.WALName() && actual.EQ(expected) {
		return nil
	}
	inspector, ok := wal.(TruncationInspector)
	if !ok {
		return ErrReplayStartTruncated
	}
	truncated, err := inspector.TruncatedMessageID(ctx, expected.WALName())
	if err != nil {
		if errors.IsAny(err, context.Canceled, context.DeadlineExceeded) {
			return err
		}
		return ErrReplayStartTruncated
	}
	// Backends such as Woodpecker truncate inclusively through checkpoint.MessageID
	// and start the reader at checkpoint.MessageID+1. Accept only when the reported
	// truncation point equals expected (never when truncated past expected or before it).
	if truncated == nil || truncated.WALName() != expected.WALName() || !truncated.EQ(expected) {
		return ErrReplayStartTruncated
	}
	if actual.WALName() != expected.WALName() || actual.LT(expected) {
		return ErrReplayStartTruncated
	}
	return nil
}
