package message

import (
	"context"
	"fmt"
	"net"
	"strconv"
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

// HasCipher reports whether a non-nil cipher plugin is registered.
func HasCipher() bool {
	c, err := getCipher()
	return err == nil && c != nil
}

// HasCipherHeader reports whether msg carries an encrypted WAL cipher header (_ch).
func HasCipherHeader(msg BasicMessage) bool {
	return msg != nil && msg.Properties().Exist(messageCipherHeader)
}

// HasCipherExpected reports whether msg carries a WAL-boundary cipher marker (_ce).
func HasCipherExpected(msg BasicMessage) bool {
	return msg != nil && msg.Properties().Exist(messageCipherExpected)
}

// CipherExpectedEzID parses the positive encryption zone ID from _ce if present.
func CipherExpectedEzID(msg BasicMessage) (int64, bool, error) {
	if msg == nil {
		return 0, false, nil
	}
	raw, ok := msg.Properties().Get(messageCipherExpected)
	if !ok {
		return 0, false, nil
	}
	ezID, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || ezID <= 0 {
		return 0, true, merr.WrapErrServiceInternalMsg("invalid cipher expected ezID %q", raw)
	}
	return ezID, true, nil
}

// IsKmsKeyInvalidError reports whether err represents a revoked or invalid KMS key.
func IsKmsKeyInvalidError(err error) bool {
	return isKmsKeyInvalidError(err)
}

// EncryptMutableMessageForWAL acquires a one-time encryptor for ezID, encrypts
// the body of msg immediately, and returns a shallow-cloned outbound message
// carrying _ch without _ce. The encryptor and safeKey are never cached or passed
// across layers. The original msg remains plaintext and unmodified so WAB can
// retain plaintext.
func EncryptMutableMessageForWAL(msg MutableMessage, ezID int64) (MutableMessage, error) {
	if msg == nil {
		return nil, merr.WrapErrServiceInternalMsg("nil message for WAL encryption")
	}
	if ezID <= 0 {
		return nil, merr.WrapErrServiceInternalMsg("invalid encryption zone id %d", ezID)
	}
	if !msg.MessageType().CanEnableCipher() {
		return nil, merr.WrapErrServiceInternalMsg("message type %s cannot enable cipher", msg.MessageType())
	}
	m := messageParts(msg)
	if err := ValidateMessageFrame(m); err != nil {
		return nil, err
	}
	if m.properties.Exist(messageCipherHeader) {
		return nil, merr.WrapErrServiceInternalMsg("message already carries cipher header")
	}

	c, err := getCipher()
	if err != nil {
		return nil, err
	}
	// Cipher plugins ignore collectionID and key exclusively by ezID.
	encryptor, safeKey, err := c.GetEncryptor(ezID, 0)
	if err != nil {
		return nil, err
	}
	if encryptor == nil {
		return nil, merr.WrapErrServiceInternalMsg("cipher plugin returned nil encryptor for ezID %d", ezID)
	}

	plaintextLen := len(m.bodyBytes)
	ciphertext, err := encryptor.Encrypt(m.bodyBytes)
	if err != nil {
		return nil, err
	}
	ch, err := EncodeProto(&messagespb.CipherHeader{
		EzId:         ezID,
		SafeKey:      safeKey,
		PayloadBytes: int64(plaintextLen),
	})
	if err != nil {
		return nil, merr.Wrap(err, "failed to encode cipher header")
	}

	outbound := m.cloneParts()
	outbound.properties.Delete(messageCipherExpected)
	outbound.properties.Set(messageCipherHeader, ch)
	outbound.bodyBytes = ciphertext
	outbound.wirePayload = nil
	outbound.sharedWire = false
	return &outbound, nil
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

// retryableDecryptorError wraps any GetDecryptor failure returned by
// TryDecryptPayload so callers (e.g. dispatchers) always treat GetDecryptor
// failures as retryable instead of panicking.
type retryableDecryptorError struct {
	err error
}

func (e *retryableDecryptorError) Error() string {
	return e.err.Error()
}

func (e *retryableDecryptorError) Unwrap() error {
	return e.err
}

// TryDecryptPayload makes one decryption attempt, leaving retries to the caller.
// GetDecryptor failures always return a retryable error rather than panicking;
// terminal Decrypt failures (e.g. corrupt ciphertext) panic as in Payload.
func TryDecryptPayload(msg BasicMessage) ([]byte, error) {
	if err := ValidateMessageFrame(msg); err != nil {
		return nil, err
	}
	var cs *immutableCipherState
	var m *messageImpl
	if im, ok := msg.(interface{ immutableMessage() *immutableMessageImpl }); ok {
		imm := im.immutableMessage()
		m = &imm.messageImpl
		cs = imm.cipherState
	} else {
		m = messageParts(msg)
	}
	header, ok := m.properties[messageCipherHeader]
	if !ok {
		return m.bodyBytes, nil
	}
	var rawBody []byte
	if cs != nil {
		cs.mu.Lock()
		if cs.decrypted {
			plain := cs.bodyBytes
			cs.mu.Unlock()
			return plain, nil
		}
		rawBody = cs.bodyBytes
		cs.mu.Unlock()
	} else {
		rawBody = m.bodyBytes
	}
	ch := &messagespb.CipherHeader{}
	if err := DecodeProto(header, ch); err != nil {
		panic(fmt.Sprintf("can not decode message payload: %s", err))
	}
	c, err := getCipher()
	if err != nil {
		if isRetryableCipherError(err) {
			return nil, err
		}
		panic(fmt.Sprintf("can not decode message payload: %s", err))
	}
	decryptor, err := c.GetDecryptor(ch.EzId, ch.CollectionId, ch.SafeKey)
	if err != nil {
		if isKmsKeyInvalidError(err) {
			err = errors.Mark(err, ErrKmsKeyInvalid)
		}
		return nil, &retryableDecryptorError{err: err}
	}
	payload, err := decryptor.Decrypt(rawBody)
	if err != nil {
		if isKmsKeyInvalidError(err) {
			return nil, errors.Mark(err, ErrKmsKeyInvalid)
		}
		if isRetryableCipherError(err) {
			return nil, err
		}
		panic(fmt.Sprintf("can not decode message payload: %s", err))
	}
	if cs != nil {
		cs.mu.Lock()
		if !cs.decrypted {
			cs.bodyBytes = payload
			cs.wirePayload = nil
			cs.decrypted = true
		}
		payload = cs.bodyBytes
		cs.mu.Unlock()
	}
	return payload, nil
}

// IsRetryableCipherError shares the existing cipher retry classification with consumers.
func IsRetryableCipherError(err error) bool {
	return isRetryableCipherError(err)
}

// decryptPayloadWithRetry always retries GetDecryptor failures with capped
// exponential backoff until success or caller cancellation, because KMS/IAM/etcd
// failures cross the Go plugin boundary with varied error strings and may recover.
// Decryptor instances are acquired per attempt and discarded immediately after
// use. Non-retryable Decrypt failures (e.g. corrupt ciphertext) stop immediately.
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
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			mlog.Warn(ctx, "failed to get decryptor, will retry",
				mlog.Int64("ezID", ezID),
				mlog.FieldCollectionID(collectionID),
				mlog.Int("attempt", attempt),
				mlog.Duration("backoff", backoff),
				mlog.Err(err))
		} else {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			var decoded []byte
			decoded, err = decryptor.Decrypt(payload)
			if err == nil {
				return decoded, nil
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
		}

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

// Unknown Decrypt errors stay terminal: retrying corrupt ciphertext forever
// would hide the failure. GetDecryptor failures are wrapped in
// retryableDecryptorError by TryDecryptPayload or retried unconditionally in
// decryptPayloadWithRetry.
func isRetryableCipherError(err error) bool {
	if err == nil {
		return false
	}
	var decErr *retryableDecryptorError
	if errors.As(err, &decErr) {
		return true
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

// immutableCipherState coordinates Lazy-Once decryption on an encrypted
// immutableMessageImpl without mutating read-only properties or pinning the
// original ciphertext backing array after decryption succeeds.
//
// Concurrent first-time readers share one decryption attempt while isolating
// individual caller context cancellations (matching bodyCacheManager.get).
type immutableCipherState struct {
	mu            sync.Mutex
	wirePayload   []byte // original wire bytes while encrypted; cleared once decrypted.
	bodyBytes     []byte // ciphertext while !decrypted; plaintext once decrypted.
	decrypted     bool
	loading       *decryptAttempt
	cipherBodyLen int // immutable ciphertext body length for lock-free wireSize/logging.
}

type decryptAttempt struct {
	done     chan struct{}
	payload  []byte
	err      error
	canceled bool
}

// newImmutableCipherState detaches ciphertext ownership from m into a shared
// Lazy-Once state when m is a complete encrypted message.
// Raw chunks keep their original wire bytes untouched for ChunkAssembler.
func newImmutableCipherState(m *messageImpl) *immutableCipherState {
	if !m.properties.Exist(messageCipherHeader) || IsChunkedPayload(m) {
		return nil
	}
	// Detach headerBytes from the raw ciphertext wire backing array so GC can
	// reclaim the ciphertext buffer immediately after Lazy-Once decryption,
	// including when headerBytes is a zero-length subslice of raw.
	if m.framed {
		if len(m.headerBytes) > 0 {
			hdr := make([]byte, len(m.headerBytes))
			copy(hdr, m.headerBytes)
			m.headerBytes = hdr
		} else {
			m.headerBytes = nil
		}
	}
	cs := &immutableCipherState{
		wirePayload:   m.wirePayload,
		bodyBytes:     m.bodyBytes,
		cipherBodyLen: len(m.bodyBytes),
	}
	m.wirePayload = nil
	m.bodyBytes = nil
	return cs
}

func (cs *immutableCipherState) decryptOnce(
	ctx context.Context,
	decodeHeader func() (*messagespb.CipherHeader, error),
) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		cs.mu.Lock()
		if cs.decrypted {
			plain := cs.bodyBytes
			cs.mu.Unlock()
			return plain, nil
		}
		attempt := cs.loading
		if attempt == nil {
			ch, err := decodeHeader()
			if err != nil {
				cs.mu.Unlock()
				return nil, err
			}
			if ch == nil {
				plain := cs.bodyBytes
				cs.mu.Unlock()
				return plain, nil
			}
			ciphertext := cs.bodyBytes
			attempt = &decryptAttempt{done: make(chan struct{})}
			cs.loading = attempt
			cs.mu.Unlock()

			return cs.runDecryptAttempt(ctx, attempt, ch, ciphertext)
		}
		cs.mu.Unlock()

		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-attempt.done:
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if attempt.canceled {
				// The loader's cancellation must not fail independent waiters.
				continue
			}
			return attempt.payload, attempt.err
		}
	}
}

func (cs *immutableCipherState) runDecryptAttempt(
	ctx context.Context,
	attempt *decryptAttempt,
	ch *messagespb.CipherHeader,
	ciphertext []byte,
) ([]byte, error) {
	completed := false
	defer func() {
		if completed {
			return
		}
		// Unblock waiters if the external cipher plugin panics.
		cs.mu.Lock()
		attempt.canceled = true
		cs.loading = nil
		close(attempt.done)
		cs.mu.Unlock()
	}()

	plaintext, err := decryptPayloadWithRetry(ctx, ch.EzId, ch.CollectionId, ch.SafeKey, ciphertext)

	cs.mu.Lock()
	if cs.decrypted {
		// A concurrent TryDecryptPayload already published plaintext.
		plaintext = cs.bodyBytes
		err = nil
	} else if err == nil {
		cs.bodyBytes = plaintext
		cs.wirePayload = nil
		cs.decrypted = true
	} else {
		plaintext = nil
	}
	attempt.payload, attempt.err = plaintext, err
	attempt.canceled = err != nil && ctx.Err() != nil && errors.Is(err, ctx.Err())
	cs.loading = nil
	close(attempt.done)
	completed = true
	cs.mu.Unlock()
	return plaintext, err
}

// wireSnapshot returns a mutually consistent (payload, properties) pair without
// mutating m.properties in place: ciphertext paired with _ch before decryption,
// or plaintext without _ch after Lazy-Once decryption has replaced the body.
// Both branches return a caller-owned clone of properties.
func (cs *immutableCipherState) wireSnapshot(m *messageImpl) ([]byte, map[string]string) {
	cs.mu.Lock()
	decrypted := cs.decrypted
	wire := cs.wirePayload
	body := cs.bodyBytes
	cs.mu.Unlock()

	props := m.properties.Clone()
	if !decrypted {
		if wire != nil {
			return wire, props.ToRawMap()
		}
		return serializeBodyWithFrame(body, m.headerBytes, m.framed), props.ToRawMap()
	}

	props.Delete(messageCipherHeader)
	return serializeBodyWithFrame(body, m.headerBytes, m.framed), props.ToRawMap()
}

func serializeBodyWithFrame(body, header []byte, framed bool) []byte {
	if !framed {
		return body
	}
	buf := make([]byte, len(body), len(body)+len(header)+frameTrailerSize)
	copy(buf, body)
	return appendHeaderTrailer(buf, header)
}
