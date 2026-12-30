package message

import (
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"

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

// FallbackCipherConfig returns a copy of the transient non-wire fallback cipher
// configuration attached to msg, or nil if msg is nil, already carries a cipher
// header (_ch), or has no valid fallback cipher configuration.
func FallbackCipherConfig(msg MutableMessage) *CipherConfig {
	if msg == nil || HasCipherHeader(msg) {
		return nil
	}
	cfg := messageParts(msg).fallbackCipher
	if cfg == nil || cfg.EzID <= 0 {
		return nil
	}
	return &CipherConfig{
		EzID:         cfg.EzID,
		CollectionID: cfg.CollectionID,
	}
}

// IsKmsKeyInvalidError reports whether err represents a revoked or invalid KMS key.
func IsKmsKeyInvalidError(err error) bool {
	return isKmsKeyInvalidError(err)
}

// PreEncryptedWALBody holds the opaque ciphertext, encoded cipher header (_ch),
// and source body identity produced by EncryptBodyForWAL so WAL assembly can
// pack the final message header after mutation without retaining any encryptor
// or key material.
type PreEncryptedWALBody struct {
	ciphertext          []byte
	encodedCipherHeader string
	sourceBodyPtr       *byte
	sourceBodyLen       int
}

// EncryptBodyForWAL acquires a one-time encryptor for (ezID, collectionID),
// encrypts the body of msg immediately, encodes _ch, and discards the encryptor
// and safeKey before returning. The returned PreEncryptedWALBody retains only
// the opaque ciphertext, encoded _ch, and source bodyBytes identity guard for
// AssembleEncryptedWALMessage. The original msg remains plaintext and unmodified.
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
	encryptor, safeKey, err := c.GetEncryptor(ezID, collectionID)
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
		sourceBodyPtr:       unsafe.SliceData(m.bodyBytes),
		sourceBodyLen:       len(m.bodyBytes),
	}, nil
}

// AssembleEncryptedWALMessage combines pre-encrypted ciphertext and _ch from
// EncryptBodyForWAL with the final properties and header of msg into an outbound
// MutableMessage backed by a single owned wire buffer with zero slice references
// to msg. Fails closed if msg's bodyBytes was replaced or resized after
// EncryptBodyForWAL.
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
	if err := ValidateMessageFrame(m); err != nil {
		return nil, err
	}
	if m.properties.Exist(messageCipherHeader) {
		return nil, merr.WrapErrServiceInternalMsg("message already carries cipher header")
	}
	if unsafe.SliceData(m.bodyBytes) != pre.sourceBodyPtr || len(m.bodyBytes) != pre.sourceBodyLen {
		return nil, merr.WrapErrServiceInternalMsg("message body mutated after WAL pre-encryption")
	}

	props := m.properties.Clone()
	props.Set(messageCipherHeader, pre.encodedCipherHeader)

	outbound := messageImpl{
		properties: props,
		sharedWire: true,
	}
	if m.framed {
		bodyLen := len(pre.ciphertext)
		headerLen := len(m.headerBytes)
		if uint64(headerLen) > math.MaxUint32 {
			return nil, merr.WrapErrServiceInternalMsg("WAL header length %d exceeds uint32", headerLen)
		}
		headerEnd := bodyLen + headerLen
		raw := make([]byte, headerEnd+frameTrailerSize)
		copy(raw, pre.ciphertext)
		copy(raw[bodyLen:headerEnd], m.headerBytes)
		binary.BigEndian.PutUint32(raw[headerEnd:], uint32(headerLen))

		outbound.wirePayload = raw
		outbound.bodyBytes = raw[:bodyLen:bodyLen]
		outbound.headerBytes = raw[bodyLen:headerEnd:headerEnd]
		outbound.framed = true
	} else {
		raw := pre.ciphertext
		if slicesOverlap(raw, m.bodyBytes) || slicesOverlap(raw, m.wirePayload) {
			raw = append([]byte(nil), raw...)
		}
		raw = raw[:len(raw):len(raw)]
		outbound.wirePayload = raw
		outbound.bodyBytes = raw
		outbound.headerBytes = nil
	}
	return &outbound, nil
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
// encrypts the body of msg immediately, and returns an outbound message backed by a
// single owned wire buffer carrying _ch. The encryptor and safeKey are never cached
// or passed across layers. The original msg remains plaintext and unmodified.
func EncryptMutableMessageForWAL(msg MutableMessage, ezID int64, collectionID int64) (MutableMessage, error) {
	pre, err := EncryptBodyForWAL(msg, ezID, collectionID)
	if err != nil {
		return nil, err
	}
	return AssembleEncryptedWALMessage(msg, pre)
}

// DecryptImmutableMessage decrypts an encrypted immutable WAL message into a fresh
// owned plaintext immutable message with _ch removed. For an ImmutableTxnMessage,
// every encrypted body message is decrypted into a fresh transaction copy without
// mutating the original. Messages that are nil or carry no _ch are returned unchanged
// with zero allocations and zero cipher lookups.
func DecryptImmutableMessage(ctx context.Context, msg ImmutableMessage) (ImmutableMessage, error) {
	if msg == nil {
		return nil, nil
	}
	if txnMsg, ok := msg.(ImmutableTxnMessage); ok {
		return decryptImmutableTxnMessage(ctx, txnMsg)
	}
	if !HasCipherHeader(msg) {
		return msg, nil
	}
	if err := ValidateMessageFrame(msg); err != nil {
		return nil, err
	}
	if IsChunkedPayload(msg) {
		return nil, merr.WrapErrServiceInternalMsg("cannot decrypt chunked WAL message before reassembly")
	}

	m := messageParts(msg)
	ch, err := m.decodeCipherHeader()
	if err != nil {
		return nil, err
	}
	if ch == nil {
		return msg, nil
	}

	plaintext, err := decryptPayloadWithRetry(ctx, ch.EzId, ch.CollectionId, ch.SafeKey, m.bodyBytes)
	if err != nil {
		return nil, err
	}

	props := m.properties.Clone()
	props.Delete(messageCipherHeader)

	plain := messageImpl{
		properties: props,
		sharedWire: true,
	}
	if m.framed {
		bodyLen := len(plaintext)
		headerLen := len(m.headerBytes)
		if uint64(headerLen) > math.MaxUint32 {
			return nil, merr.WrapErrServiceInternalMsg("WAL header length %d exceeds uint32", headerLen)
		}
		headerEnd := bodyLen + headerLen
		raw := make([]byte, headerEnd+frameTrailerSize)
		copy(raw, plaintext)
		copy(raw[bodyLen:headerEnd], m.headerBytes)
		binary.BigEndian.PutUint32(raw[headerEnd:], uint32(headerLen))

		plain.wirePayload = raw
		plain.bodyBytes = raw[:bodyLen:bodyLen]
		plain.headerBytes = raw[bodyLen:headerEnd:headerEnd]
		plain.framed = true
	} else {
		raw := plaintext
		if slicesOverlap(raw, m.bodyBytes) || slicesOverlap(raw, m.wirePayload) {
			raw = append([]byte(nil), raw...)
		}
		raw = raw[:len(raw):len(raw)]
		plain.wirePayload = raw
		plain.bodyBytes = raw
		plain.headerBytes = nil
	}

	return &immutableMessageImpl{
		id:          msg.MessageID(),
		bodyCache:   newBodyCacheSlot(),
		messageImpl: plain,
	}, nil
}

func decryptImmutableTxnMessage(ctx context.Context, txnMsg ImmutableTxnMessage) (ImmutableMessage, error) {
	hasEncrypted := false
	_ = txnMsg.RangeOver(func(m ImmutableMessage) error {
		if HasCipherHeader(m) {
			hasEncrypted = true
		}
		return nil
	})
	if !hasEncrypted {
		return txnMsg, nil
	}

	decrypted := make([]ImmutableMessage, 0, txnMsg.Size())
	if err := txnMsg.RangeOver(func(m ImmutableMessage) error {
		plain, err := DecryptImmutableMessage(ctx, m)
		if err != nil {
			return err
		}
		decrypted = append(decrypted, plain)
		return nil
	}); err != nil {
		return nil, err
	}

	if txnImpl, ok := txnMsg.(*immutableTxnMessageImpl); ok {
		return &immutableTxnMessageImpl{
			immutableMessageImpl: *txnImpl.clone(),
			begin:                txnImpl.begin,
			messages:             decrypted,
			commit:               txnImpl.commit,
		}, nil
	}
	return newImmutableTxnMesasgeFromWAL(
		MustAsImmutableBeginTxnMessageV2(txnMsg.Begin()),
		decrypted,
		MustAsImmutableCommitTxnMessageV2(txnMsg.Commit()),
	)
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
