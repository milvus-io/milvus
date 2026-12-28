package message

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/cockroachdb/errors"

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

// IsKmsKeyInvalidError reports whether err represents a revoked or invalid KMS key.
func IsKmsKeyInvalidError(err error) bool {
	return isKmsKeyInvalidError(err)
}

func messageParts(msg BasicMessage) *messageImpl {
	if local, ok := msg.(interface{ innerMessage() *messageImpl }); ok {
		return local.innerMessage()
	}
	wire := msg.IntoMessageProto()
	return &messageImpl{
		payload:    wire.Payload,
		properties: wire.Properties,
	}
}

// PreEncryptedWALBody holds the opaque ciphertext, encoded cipher header (_ch),
// and source body identity produced by EncryptBodyForWAL so WAL assembly can
// pack the final message properties and header after mutation without retaining
// any encryptor or key material.
type PreEncryptedWALBody struct {
	ciphertext          []byte
	encodedCipherHeader string
	sourceBodyPtr       *byte
	sourceBodyLen       int
}

// EncryptBodyForWAL acquires a one-time encryptor for (ezID, collectionID),
// encrypts the payload of msg immediately, encodes _ch, and discards the
// encryptor and safeKey before returning. The returned PreEncryptedWALBody
// retains only the opaque ciphertext, encoded _ch, and source payload identity
// guard for AssembleEncryptedWALMessage. The original msg remains plaintext
// and unmodified.
func EncryptBodyForWAL(msg MutableMessage, ezID, collectionID int64) (*PreEncryptedWALBody, error) {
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
	if m.properties.Exist(messageCipherHeader) {
		return nil, merr.WrapErrServiceInternalMsg("message already carries cipher header")
	}

	c, err := getCipher()
	if err != nil {
		return nil, err
	}
	encryptor, safeKey, err := c.GetEncryptor(ezID, collectionID)
	if err != nil {
		return nil, err
	}
	if encryptor == nil {
		return nil, merr.WrapErrServiceInternalMsg("cipher plugin returned nil encryptor for ezID %d", ezID)
	}

	plaintextLen := len(m.payload)
	ciphertext, err := encryptor.Encrypt(m.payload)
	if err != nil {
		return nil, err
	}
	ch, err := EncodeProto(&messagespb.CipherHeader{
		EzId:         ezID,
		CollectionId: collectionID,
		SafeKey:      safeKey,
		PayloadBytes: int64(plaintextLen),
	})
	if err != nil {
		return nil, merr.Wrap(err, "failed to encode cipher header")
	}

	return &PreEncryptedWALBody{
		ciphertext:          ciphertext,
		encodedCipherHeader: ch,
		sourceBodyPtr:       unsafe.SliceData(m.payload),
		sourceBodyLen:       len(m.payload),
	}, nil
}

// AssembleEncryptedWALMessage combines pre-encrypted ciphertext and _ch from
// EncryptBodyForWAL with the final properties and header of msg into an
// outbound MutableMessage backed by an owned payload buffer with zero slice
// references to msg. Fails closed if msg's payload was replaced or resized
// after EncryptBodyForWAL.
func AssembleEncryptedWALMessage(msg MutableMessage, pre *PreEncryptedWALBody) (MutableMessage, error) {
	if msg == nil {
		return nil, merr.WrapErrServiceInternalMsg("nil message for WAL encryption assembly")
	}
	if pre == nil || pre.encodedCipherHeader == "" {
		return nil, merr.WrapErrServiceInternalMsg("nil or empty pre-encrypted WAL body")
	}
	if !msg.MessageType().CanEnableCipher() {
		return nil, merr.WrapErrServiceInternalMsg("message type %s cannot enable cipher", msg.MessageType())
	}
	m := messageParts(msg)
	if m.properties.Exist(messageCipherHeader) {
		return nil, merr.WrapErrServiceInternalMsg("message already carries cipher header")
	}
	if unsafe.SliceData(m.payload) != pre.sourceBodyPtr || len(m.payload) != pre.sourceBodyLen {
		return nil, merr.WrapErrServiceInternalMsg("message body mutated after WAL pre-encryption")
	}

	props := m.properties.Clone()
	props.Set(messageCipherHeader, pre.encodedCipherHeader)

	raw := pre.ciphertext
	if slicesOverlap(raw, m.payload) {
		raw = append([]byte(nil), raw...)
	}
	raw = raw[:len(raw):len(raw)]

	return &messageImpl{
		payload:    raw,
		properties: props,
	}, nil
}

func slicesOverlap(a, b []byte) bool {
	if len(a) == 0 || len(b) == 0 {
		return false
	}
	aStart := uintptr(unsafe.Pointer(unsafe.SliceData(a)))
	bStart := uintptr(unsafe.Pointer(unsafe.SliceData(b)))
	return aStart < bStart+uintptr(cap(b)) && bStart < aStart+uintptr(cap(a))
}

// EncryptMutableMessageForWAL acquires a one-time encryptor for (ezID, collectionID),
// encrypts the body of msg immediately, and returns an outbound message backed by an
// owned payload buffer carrying _ch. The encryptor and safeKey are never cached or
// passed across layers, and the original msg remains plaintext and unmodified.
func EncryptMutableMessageForWAL(msg MutableMessage, ezID, collectionID int64) (MutableMessage, error) {
	pre, err := EncryptBodyForWAL(msg, ezID, collectionID)
	if err != nil {
		return nil, err
	}
	return AssembleEncryptedWALMessage(msg, pre)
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

// TryDecryptPayload makes one decryptor lookup, leaving retries to the caller.
// Retriable errors wrap ErrKmsKeyInvalid; other cipher failures panic as in Payload.
func TryDecryptPayload(msg BasicMessage) ([]byte, error) {
	wire := msg.IntoMessageProto()
	header, ok := wire.Properties[messageCipherHeader]
	if !ok {
		return wire.Payload, nil
	}
	ch := &messagespb.CipherHeader{}
	if err := DecodeProto(header, ch); err != nil {
		panic("can not decode cipher header")
	}
	decryptor, err := mustGetCipher().GetDecryptor(ch.EzId, ch.CollectionId, ch.SafeKey)
	if err != nil {
		if isKmsKeyInvalidError(err) {
			return nil, errors.Wrap(ErrKmsKeyInvalid, err.Error())
		}
		panic(fmt.Sprintf("can not decode message payload: %s", err))
	}
	payload, err := decryptor.Decrypt(wire.Payload)
	if err != nil {
		panic(fmt.Sprintf("can not decode message payload: %s", err))
	}
	return payload, nil
}

// getDecryptorWithRetry wraps cipher.GetDecryptor with retry logic for streaming node consumption.
// It retries with exponential backoff if the error is KmsKeyInvalid (retriable).
// For other errors, it returns immediately without retry.
func getDecryptorWithRetry(ezID, collectionID int64, safeKey []byte) (hook.Decryptor, error) {
	return getDecryptorWithRetryContext(context.Background(), ezID, collectionID, safeKey)
}

func getDecryptorWithRetryContext(
	ctx context.Context,
	ezID, collectionID int64,
	safeKey []byte,
) (hook.Decryptor, error) {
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

	const (
		initialBackoff = 100 * time.Millisecond
		maxBackoff     = 3 * time.Second
		backoffFactor  = 2.0
	)

	backoff := initialBackoff
	attempt := 0

	for {
		attempt++
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		decryptor, err := cipher.GetDecryptor(ezID, collectionID, safeKey)
		if err == nil {
			return decryptor, nil
		}

		// If it's NOT a KMS key invalid error, fail immediately (non-retriable)
		if !isKmsKeyInvalidError(err) {
			mlog.Error(ctx, "failed to get decryptor with non-retriable error",
				mlog.Int64("ezID", ezID),
				mlog.FieldCollectionID(collectionID),
				mlog.Int("attempt", attempt),
				mlog.Err(err))
			return nil, err
		}

		// KMS key invalid error - log and retry
		mlog.Warn(ctx, "KMS key invalid, will retry",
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

		// Exponential backoff with max cap
		backoff = time.Duration(float64(backoff) * backoffFactor)
		if backoff > maxBackoff {
			backoff = maxBackoff
		}
	}
}

// CipherConfig is the configuration for cipher that is used to encrypt and decrypt messages.
type CipherConfig struct {
	// EzID is the encryption zone ID.
	EzID int64

	// Collection ID
	CollectionID int64
}
