package message

import (
	"context"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/cockroachdb/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus-proto/go-api/v3/hook"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

var cipherProvider atomic.Pointer[func() hook.Cipher]

// RegisterCipher registers a cipher to be used for encrypting and decrypting messages.
func RegisterCipher(c hook.Cipher) {
	RegisterCipherProvider(func() hook.Cipher { return c })
}

// RegisterCipherProvider registers a provider that runs once, on the first cipher lookup.
// The first registration wins, including a provider that resolves to nil.
func RegisterCipherProvider(provider func() hook.Cipher) {
	if provider != nil {
		resolve := sync.OnceValue(provider)
		cipherProvider.CompareAndSwap(nil, &resolve)
	}
}

// mustGetCipher returns the registered cipher.
func mustGetCipher() hook.Cipher {
	c, err := getCipher()
	if err != nil {
		panic("cipher not registered")
	}
	return c
}

func getCipher() (hook.Cipher, error) {
	if provider := cipherProvider.Load(); provider != nil {
		if c := (*provider)(); c != nil {
			return c, nil
		}
	}
	return nil, merr.WrapErrServiceInternalMsg("cipher not registered")
}

// ErrKmsKeyInvalid is the error returned when a KMS key is invalid or revoked.
// This error is also defined in the milvus-cloud-plugin. It is checked using `errors.Is`
// to allow for proper error wrapping and reliable error handling.
var ErrKmsKeyInvalid = errors.New("kms key invalid")

func isKmsKeyInvalidError(err error) bool {
	if err == nil {
		return false
	}
	// Check both errors.Is for local errors and string matching for errors
	// that cross the plugin boundary (which lose type information)
	return errors.Is(err, ErrKmsKeyInvalid) || strings.Contains(err.Error(), "kms key invalid")
}

// TryDecryptPayload makes one decryption attempt, leaving retries to the caller.
// Terminal cipher failures panic as in Payload.
func TryDecryptPayload(msg BasicMessage) ([]byte, error) {
	m := messageParts(msg)
	if err := ValidateMessageFrame(m); err != nil {
		return nil, err
	}
	header, ok := m.properties[messageCipherHeader]
	if !ok {
		return m.bodyBytes, nil
	}
	ch := &messagespb.CipherHeader{}
	if err := DecodeProto(header, ch); err != nil {
		panic(fmt.Sprintf("can not decode message payload: %s", err))
	}
	c, err := getCipher()
	var payload []byte
	if err == nil {
		var decryptor hook.Decryptor
		decryptor, err = c.GetDecryptor(ch.EzId, ch.CollectionId, ch.SafeKey)
		if err == nil {
			payload, err = decryptor.Decrypt(m.bodyBytes)
		}
	}
	if err != nil {
		if isKmsKeyInvalidError(err) {
			return nil, errors.Mark(err, ErrKmsKeyInvalid)
		}
		if isRetryableCipherError(err) {
			return nil, err
		}
		panic(fmt.Sprintf("can not decode message payload: %s", err))
	}
	return payload, nil
}

// IsRetryableCipherError shares the existing cipher retry classification with consumers.
func IsRetryableCipherError(err error) bool {
	return isRetryableCipherError(err)
}

// decryptPayloadWithRetry retries only recoverable cipher failures, before any
// consumer applies the message. Reacquire the decryptor after each failure so a
// refreshed key can replace the previous one. There is no per-message goroutine.
func decryptPayloadWithRetry(ctx context.Context, ezID, collectionID int64, safeKey, payload []byte) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cipher, err := getCipher()
	if err != nil {
		return nil, err
	}

	backoff := 100 * time.Millisecond
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		decryptor, err := cipher.GetDecryptor(ezID, collectionID, safeKey)
		if err == nil {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			var decoded []byte
			decoded, err = decryptor.Decrypt(payload)
			if err == nil {
				return decoded, nil
			}
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if !isRetryableCipherError(err) {
			return nil, err
		}
		mlog.Warn(ctx, "message decryption failed, will retry",
			mlog.Int64("ezID", ezID),
			mlog.FieldCollectionID(collectionID),
			mlog.Int("attempt", attempt),
			mlog.Duration("backoff", backoff),
			mlog.Err(err))

		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
		backoff = min(backoff*2, 3*time.Second)
	}
}

// Unknown plugin errors stay terminal: retrying corrupt ciphertext forever
// would hide the failure. Preserve the existing KMS key restoration contract.
func isRetryableCipherError(err error) bool {
	if err == nil {
		return false
	}
	if isKmsKeyInvalidError(err) {
		return true
	}
	if merr.IsMilvusError(err) {
		return merr.IsRetryableErr(err)
	}
	if errors.Is(err, context.Canceled) {
		return false
	}
	if errors.IsAny(err, context.DeadlineExceeded, syscall.ECONNRESET, syscall.ECONNREFUSED, syscall.EPIPE) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return true
	}
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted:
		return true
	default:
		return false
	}
}

// CipherConfig is the configuration for cipher that is used to encrypt and decrypt messages.
type CipherConfig struct {
	// EzID is the encryption zone ID.
	EzID int64

	// Collection ID
	CollectionID int64
}
