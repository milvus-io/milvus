package status

import (
	"context"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

// RowWriteDecodeError translates failures from row-write header/projection/result
// decoding into the producer's retry dialect. Decryption already retries transient
// KMS failures with ctx; a permanent decode/contract failure cannot heal by
// resending the same message. Malformed protocol data uses InvalidArgument;
// other permanent failures use Unrecoverable.
func RowWriteDecodeError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || message.IsRetryableCipherError(err) {
		return err
	}
	var streamingErr *StreamingError
	if errors.As(err, &streamingErr) {
		return err
	}
	if errors.Is(err, message.ErrMalformedBody) {
		return errors.Join(NewInvalidArgument("malformed row-write protocol"), err)
	}
	return errors.Join(NewUnrecoverableError("row-write decoding failed"), err)
}
