package message

import (
	"fmt"
	"math"
	"reflect"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/util/fastpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// NewMutableMessageBeforeAppend creates a new mutable message.
// !!! Only used at server side for streamingnode internal service, don't use it at client side.
func NewMutableMessageBeforeAppend(payload []byte, properties map[string]string) MutableMessage {
	m := newMessageImpl(payload, properties)
	return &m
}

// NewBroadcastMutableMessageBeforeAppend creates a new broadcast mutable message.
// !!! Only used at server side for streamingcoord internal service, don't use it at client side.
func NewBroadcastMutableMessageBeforeAppend(payload []byte, properties map[string]string) BroadcastMutableMessage {
	m := newMessageImpl(payload, properties)
	m.sharedWire = true
	if !m.properties.Exist(messageBroadcastHeader) {
		panic("current message is not a broadcast message")
	}
	return &m
}

// NewImmutableMessage creates a new immutable message.
// !!! Only used at server side for streaming internal service, don't use it at client side.
func NewImmutableMesasge(
	id MessageID,
	payload []byte,
	properties map[string]string,
) ImmutableMessage {
	return &immutableMessageImpl{
		id:          id,
		bodyCache:   newBodyCacheSlot(),
		messageImpl: newMessageImpl(payload, properties),
	}
}

// MustNewReplicateMessage creates a new replicate message.
func MustNewReplicateMessage(clustrID string, im *commonpb.ImmutableMessage) ReplicateMutableMessage {
	m, err := NewReplicateMessage(clustrID, im)
	if err != nil {
		panic(err)
	}
	return m
}

// NewReplicateMessage creates a new replicate message.
func NewReplicateMessage(clustrID string, im *commonpb.ImmutableMessage) (ReplicateMutableMessage, error) {
	messageID := MustUnmarshalMessageID(im.GetId())
	msg := NewImmutableMesasge(messageID, im.GetPayload(), im.GetProperties()).(*immutableMessageImpl)
	if msg.ReplicateHeader() != nil {
		return nil, merr.WrapErrParameterInvalidMsg("message is already a replicate message")
	}

	m := msg.cloneParts()
	m.properties.Delete(messageLastConfirmedIDSameWithMessageID)
	m.properties.Delete(messageTimeTick)
	m.properties.Delete(messageLastConfirmed)
	m.properties.Delete(messageWALTerm)
	// A primary-cluster TSO barrier is meaningless in a secondary cluster's
	// independent TSO allocator and must never leak across replication.
	m.properties.Delete(messageBarrierTimeTick)
	m.WithReplicateHeader(&ReplicateHeader{
		ClusterID:              clustrID,
		MessageID:              msg.MessageID(),
		LastConfirmedMessageID: msg.LastConfirmedMessageID(),
		TimeTick:               msg.TimeTick(),
		VChannel:               msg.VChannel(),
	})
	return &m, nil
}

func MilvusMessageToImmutableMessage(im *commonpb.ImmutableMessage) ImmutableMessage {
	messageID := MustUnmarshalMessageID(im.GetId())
	msg := NewImmutableMesasge(messageID, im.GetPayload(), im.GetProperties())
	return msg
}

func MilvusMessagesToImmutableMessages(ims []*commonpb.ImmutableMessage) []ImmutableMessage {
	return lo.Map(ims, func(im *commonpb.ImmutableMessage, _ int) ImmutableMessage {
		return MilvusMessageToImmutableMessage(im)
	})
}

func ImmutableMessageToMilvusMessage(walName string, im ImmutableMessage) *commonpb.ImmutableMessage {
	msg := im.IntoImmutableMessageProto()
	return &commonpb.ImmutableMessage{
		Id:         im.MessageID().IntoProto(),
		Payload:    msg.GetPayload(),
		Properties: msg.GetProperties(),
	}
}

// newMutableMessageBuilder creates a new builder.
// Should only used at client side.
func newMutableMessageBuilder[H proto.Message, B proto.Message]() *mutableMesasgeBuilder[H, B] {
	messageType := MustGetMessageTypeWithVersion[H, B]()
	properties := make(propertiesImpl)
	properties.Set(messageTypeKey, messageType.MessageType.marshal())
	properties.Set(messageVersion, messageType.Version.String())
	if messageType.MessageType == MessageTypeRetireSplitSource {
		// Each cluster retires the source after its own readers drain.
		properties.Set(messageUnreplicable, "")
	}
	return &mutableMesasgeBuilder[H, B]{
		properties: properties,
	}
}

// BodyEncoder encodes a body of type B directly into a caller-provided buffer.
// EncodedSize must return the exact number of bytes MarshalTo writes. BodyType
// is a compile-time type marker; builders consume the encoder synchronously and
// retain only the encoded payload.
type BodyEncoder[B proto.Message] interface {
	EncodedSize() (int, error)
	MarshalTo([]byte) (int, error)
	BodyType() B
}

// mutableMesasgeBuilder is the builder for message.
type mutableMesasgeBuilder[H proto.Message, B proto.Message] struct {
	header         H
	body           B
	bodyEncoder    BodyEncoder[B]
	properties     propertiesImpl
	cipherConfig   *CipherConfig
	fallbackCipher *CipherConfig
	allVChannel    bool
}

// WithMessageHeader creates a new builder with determined message type.
func (b *mutableMesasgeBuilder[H, B]) WithHeader(h H) *mutableMesasgeBuilder[H, B] {
	b.header = h
	return b
}

// WithNotPersist creates a new builder with not persisted property.
func (b *mutableMesasgeBuilder[H, B]) WithNotPersisted() *mutableMesasgeBuilder[H, B] {
	messageType := MustGetMessageTypeWithVersion[H, B]()
	if messageType.MessageType != MessageTypeTimeTick && messageType.MessageType != MessageTypeMVCCBarrier {
		panic("only sync confirmation messages can be not persisted")
	}
	b.WithProperty(messageNotPersisteted, "")
	return b
}

// WithUnreplicable marks this concrete message as unsafe for cross-cluster replication.
func (b *mutableMesasgeBuilder[H, B]) WithUnreplicable() *mutableMesasgeBuilder[H, B] {
	b.WithProperty(messageUnreplicable, "")
	return b
}

// WithBody creates a new builder with message body.
func (b *mutableMesasgeBuilder[H, B]) WithBody(body B) *mutableMesasgeBuilder[H, B] {
	b.body = body
	return b
}

// WithBodyEncoder creates a new builder with a body encoder that writes the
// encoded body directly into the message payload during Build.
func (b *mutableMesasgeBuilder[H, B]) WithBodyEncoder(bodyEncoder BodyEncoder[B]) *mutableMesasgeBuilder[H, B] {
	b.bodyEncoder = bodyEncoder
	return b
}

// WithVChannel creates a new builder with virtual channel.
func (b *mutableMesasgeBuilder[H, B]) WithVChannel(vchannel string) *mutableMesasgeBuilder[H, B] {
	if b.allVChannel {
		panic("a all vchannel message cannot set up vchannel property")
	}
	b.WithProperty(messageVChannel, vchannel)
	return b
}

// OptBuildBroadcast is the option for building broadcast message.
type OptBuildBroadcast func(*messagespb.BroadcastHeader)

// OptBuildBroadcastAckMode selects consuming-side ordering. Sync modes also
// set the deprecated bool for older readers; they cannot enforce two-way
// isolation on a consumer that does not support AckBarrier.
func OptBuildBroadcastAckMode(mode BroadcastAckMode) OptBuildBroadcast {
	effectiveMode := decodeBroadcastAckMode(&messagespb.BroadcastHeader{AckMode: mode})
	return func(bh *messagespb.BroadcastHeader) {
		bh.AckMode = effectiveMode
		bh.AckSyncUp = effectiveMode != BroadcastAckModeNone //nolint:staticcheck // Compatibility write for older consumers.
	}
}

// OptBuildBroadcastAckSyncUp waits for consuming-side dependencies, without
// waiting for global checkpoint publication.
// This compatibility alias writes BroadcastAckModeSyncUp, which supersedes
// the deprecated ack_sync_up wire field.
func OptBuildBroadcastAckSyncUp() OptBuildBroadcast {
	return OptBuildBroadcastAckMode(BroadcastAckModeSyncUp)
}

// OptBuildBroadcastAckBarrier also fences following Flush until durable ACK.
func OptBuildBroadcastAckBarrier() OptBuildBroadcast {
	return OptBuildBroadcastAckMode(BroadcastAckModeBarrier)
}

// WithBroadcast creates a new builder with broadcast property.
// vchannels holds the data vchannels, the broadcaster adds the control channel when it is missing.
// A broadcast to the control channel only uses WithControlChannelBroadcast.
// !!! This method should only be called from coordinator side.
func (b *mutableMesasgeBuilder[H, B]) WithBroadcast(vchannels []string, opts ...OptBuildBroadcast) *mutableMesasgeBuilder[H, B] {
	if len(vchannels) < 1 {
		panic("broadcast message must have at least one vchannel")
	}
	return b.withBroadcastHeader(vchannels, opts...)
}

// WithControlChannelBroadcast creates a new builder that broadcasts to the control channel only.
// The broadcaster adds the control channel, so the header holds no vchannel here.
// !!! This method should only be called from coordinator side.
func (b *mutableMesasgeBuilder[H, B]) WithControlChannelBroadcast(opts ...OptBuildBroadcast) *mutableMesasgeBuilder[H, B] {
	return b.withBroadcastHeader(nil, opts...)
}

// withBroadcastHeader sets the broadcast header with the given vchannels.
func (b *mutableMesasgeBuilder[H, B]) withBroadcastHeader(vchannels []string, opts ...OptBuildBroadcast) *mutableMesasgeBuilder[H, B] {
	if b.allVChannel {
		panic("a all vchannel message cannot set up vchannel property")
	}
	if b.properties.Exist(messageVChannel) {
		panic("a broadcast message cannot set up vchannel property")
	}
	deduplicated := typeutil.NewSet(vchannels...)
	bhpb := &messagespb.BroadcastHeader{
		Vchannels: deduplicated.Collect(),
		AckMode:   BroadcastAckModeNone,
	}
	for _, opt := range opts {
		opt(bhpb)
	}

	bh, err := EncodeProto(bhpb)
	if err != nil {
		panic("failed to encode vchannels")
	}
	b.properties.Set(messageBroadcastHeader, bh)
	return b
}

// WithClusterLevelBroadcast creates a new builder with cluster-level broadcast property.
// It builds the broadcast channel list from cc by substituting the control channel
// for the pchannel it resides on, marks the message as pchannel-level.
// Panics if cc.Channels is empty or cc.ControlChannel does not belong to any pchannel.
// !!! This method should only be called from coordinator side.
func (b *mutableMesasgeBuilder[H, B]) WithClusterLevelBroadcast(cc ClusterChannels, opts ...OptBuildBroadcast) *mutableMesasgeBuilder[H, B] {
	if len(cc.Channels) == 0 {
		panic("ClusterChannels.Channels must not be empty")
	}
	if cc.ControlChannel == "" {
		panic("ClusterChannels.ControlChannel must not be empty")
	}

	found := false
	broadcastChannels := make([]string, 0, len(cc.Channels))
	for _, ch := range cc.Channels {
		if funcutil.IsOnPhysicalChannel(cc.ControlChannel, ch) {
			broadcastChannels = append(broadcastChannels, cc.ControlChannel)
			found = true
		} else {
			if !funcutil.IsPhysicalChannel(ch) {
				panic(fmt.Sprintf("ClusterChannels.Channels contains non-pchannel %q", ch))
			}
			broadcastChannels = append(broadcastChannels, ch)
		}
	}
	if !found {
		panic(fmt.Sprintf("ClusterChannels.ControlChannel %q does not reside on any pchannel in %v", cc.ControlChannel, cc.Channels))
	}

	b.WithBroadcast(broadcastChannels, opts...)
	b.properties.Set(messagePChannelLevel, "")
	return b
}

// WithAllVChannel creates a new builder with all vchannel property.
func (b *mutableMesasgeBuilder[H, B]) WithAllVChannel() *mutableMesasgeBuilder[H, B] {
	if b.properties.Exist(messageVChannel) || b.properties.Exist(messageBroadcastHeader) {
		panic("a vchannel or broadcast message cannot set up all vchannel property")
	}
	b.allVChannel = true
	return b
}

// WithProperty creates a new builder with message property.
// A key started with '_' is reserved for streaming system, should never used at user of client.
func (b *mutableMesasgeBuilder[H, B]) WithProperty(key string, val string) *mutableMesasgeBuilder[H, B] {
	b.properties.Set(key, val)
	return b
}

// WithProperties creates a new builder with message properties.
// A key started with '_' is reserved for streaming system, should never used at user of client.
func (b *mutableMesasgeBuilder[H, B]) WithProperties(kvs map[string]string) *mutableMesasgeBuilder[H, B] {
	for key, val := range kvs {
		b.properties.Set(key, val)
	}
	return b
}

// WithIdempotencyKey creates a new builder carrying the idempotency key of an
// idempotent write. A zero key is a no-op, so callers can pass the key
// unconditionally without materializing an empty property.
//
// The parameter is an `IdempotencyKey` rather than a string because a key is
// meaningless without the scope it deduplicates within: it is built by one of the
// New*ScopedIdempotencyKey constructors, which is what keeps a caller from
// shipping an accidentally unscoped key.
//
// The key is a property rather than a per-message-type header field so that every
// producer and consumer reads it the same way (see `IdempotencyKeyOf`), and so
// that a broadcast message carries it without any per-type schema change.
//
// A deduplicated broadcast returns the ORIGINAL broadcast's per-channel append
// results, so a caller reading `BroadcastAppendResult.GetAppendResult(...)` needs no
// special handling for the duplicate path. The one exception is an original that has
// not finished being acked, which leaves the results nil; a caller that dereferences
// them without a nil check would panic there — a branch no success-path test reaches.
func (b *mutableMesasgeBuilder[H, B]) WithIdempotencyKey(key IdempotencyKey) *mutableMesasgeBuilder[H, B] {
	if key != "" {
		b.properties.Set(messageIdempotencyKey, string(key))
	}
	return b
}

// WithSplitTarget attaches a split target routing header in the WAL envelope
// property `_st`. Ordinary writes omit this property.
func (b *mutableMesasgeBuilder[H, B]) WithSplitTarget(target *SplitTarget) *mutableMesasgeBuilder[H, B] {
	if target != nil {
		encoded, err := EncodeProto(target)
		if err != nil {
			panic("should not happen on split target header proto")
		}
		b.properties.Set(messageSplitTarget, encoded)
	}
	return b
}

// WithCipher creates a new builder with cipher property.
func (b *mutableMesasgeBuilder[H, B]) WithCipher(cipherConfig *CipherConfig) *mutableMesasgeBuilder[H, B] {
	b.cipherConfig = cipherConfig
	return b
}

// WithFallbackCipher attaches a non-wire transient cipher configuration to the
// built message so a producer connected to an older StreamingNode without
// WAL-boundary encryption can encrypt the cloned outbound message fail-closed.
// Unlike WithCipher, it does not invoke getCipher, encrypt the body, or set any
// wire property.
func (b *mutableMesasgeBuilder[H, B]) WithFallbackCipher(cipherConfig *CipherConfig) *mutableMesasgeBuilder[H, B] {
	if cipherConfig == nil {
		b.fallbackCipher = nil
		return b
	}
	cfg := *cipherConfig
	b.fallbackCipher = &cfg
	return b
}

// BuildMutable builds a mutable message.
// Panic if not set payload and message type.
// should only used at client side.
func (b *mutableMesasgeBuilder[H, B]) BuildMutable() (MutableMessage, error) {
	if !b.allVChannel && !b.properties.Exist(messageVChannel) {
		panic("a non broadcast message builder not ready for vchannel field")
	}

	msg, err := b.build()
	if err != nil {
		return nil, err
	}
	return msg, nil
}

// MustBuildMutable builds a mutable message.
// Panics if build failed.
func (b *mutableMesasgeBuilder[H, B]) MustBuildMutable() MutableMessage {
	msg, err := b.BuildMutable()
	if err != nil {
		panic(err)
	}
	return msg
}

// BuildBroadcast builds a broad mutable message.
// Panic if not set payload and message type.
// should only used at client side.
func (b *mutableMesasgeBuilder[H, B]) BuildBroadcast() (BroadcastMutableMessage, error) {
	if !b.properties.Exist(messageBroadcastHeader) {
		panic("a broadcast message builder not ready for vchannel field")
	}

	msg, err := b.build()
	if err != nil {
		return nil, err
	}
	return msg, nil
}

// MustBuildBroadcast build broadcast message
// Panics if build failed.
func (b *mutableMesasgeBuilder[H, B]) MustBuildBroadcast() BroadcastMutableMessage {
	msg, err := b.BuildBroadcast()
	if err != nil {
		panic(err)
	}
	return msg
}

// build builds a message.
func (b *mutableMesasgeBuilder[H, B]) build() (*messageImpl, error) {
	// payload and header must be a pointer
	if reflect.ValueOf(b.header).IsNil() {
		panic("message builder not ready for header field")
	}
	bodySet := !reflect.ValueOf(b.body).IsNil()
	bodyEncoderSet := !isNilBodyEncoder(b.bodyEncoder)
	if !bodySet && !bodyEncoderSet {
		panic("message builder not ready for body field")
	}
	if bodySet && bodyEncoderSet {
		panic("message builder must set exactly one of body or body encoder")
	}

	// setup header.
	headerSize := proto.Size(b.header)
	typ := MustGetMessageTypeWithVersion[H, B]().MessageType
	tailForBody := func(bodySize int) int {
		if b.cipherConfig != nil {
			return 0
		}
		tail := headerSize + frameTrailerSize
		if (typ == MessageTypeInsert || typ == MessageTypeUpsert) && bodySize >= headerOverwriteHeadroomMinBody {
			tail += headerOverwriteHeadroom
		}
		return tail
	}
	var err error
	b.properties.Delete(messageHeader)
	b.properties.Set(messageBodyFormat, bodyFormatV1)

	var payload []byte
	if bodyEncoderSet {
		payload, err = marshalBodyEncoder(b.bodyEncoder, tailForBody)
	} else {
		body := fastpb.PrepareInsertOrUpsertBody(b.body)
		bodySize := proto.Size(body)
		payload, err = (proto.MarshalOptions{}).MarshalAppend(make([]byte, 0, bodySize+tailForBody(bodySize)), body)
		if err != nil {
			err = errors.Wrap(err, "failed to marshal body")
		}
	}
	if err != nil {
		return nil, err
	}
	if b.cipherConfig != nil {
		messageType := MustGetMessageTypeWithVersion[H, B]()
		if !messageType.MessageType.CanEnableCipher() {
			panic(fmt.Sprintf("the message type cannot enable cipher, %s", messageType))
		}

		cipher := mustGetCipher()
		encryptor, safeKey, err := cipher.GetEncryptor(b.cipherConfig.EzID, b.cipherConfig.CollectionID)
		if err != nil {
			return nil, errors.Wrap(err, "failed to get encryptor")
		}
		payloadBytes := len(payload)
		if payload, err = encryptor.Encrypt(payload); err != nil {
			return nil, errors.Wrap(err, "failed to encrypt payload")
		}
		ch, err := EncodeProto(&messagespb.CipherHeader{
			EzId:         b.cipherConfig.EzID,
			CollectionId: b.cipherConfig.CollectionID,
			SafeKey:      safeKey,
			PayloadBytes: int64(payloadBytes),
		})
		if err != nil {
			return nil, errors.Wrap(err, "failed to encode cipher header")
		}
		b.properties.Set(messageCipherHeader, ch)
	}
	bodyLen := len(payload)
	if cap(payload)-bodyLen < headerSize+frameTrailerSize {
		buf := make([]byte, bodyLen, bodyLen+headerSize+frameTrailerSize)
		copy(buf, payload)
		payload = buf
	}
	raw, err := (proto.MarshalOptions{}).MarshalAppend(payload, b.header)
	if err != nil {
		return nil, merr.Wrap(err, "encode message header")
	}
	raw = appendHeaderLen(raw, len(raw)-bodyLen)
	m := newMessageImpl(raw, b.properties)
	if b.fallbackCipher != nil && !m.properties.Exist(messageCipherHeader) {
		messageType := MustGetMessageTypeWithVersion[H, B]()
		if !messageType.MessageType.CanEnableCipher() {
			panic(fmt.Sprintf("the message type cannot enable cipher, %s", messageType))
		}
		if b.fallbackCipher.EzID <= 0 {
			return nil, merr.WrapErrServiceInternalMsg("invalid fallback cipher ezID %d", b.fallbackCipher.EzID)
		}
		cfg := *b.fallbackCipher
		m.fallbackCipher = &cfg
	}
	return &m, nil
}

func isNilBodyEncoder[B proto.Message](bodyEncoder BodyEncoder[B]) bool {
	if bodyEncoder == nil {
		return true
	}

	value := reflect.ValueOf(bodyEncoder)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return value.IsNil()
	default:
		return false
	}
}

func marshalBodyEncoder[B proto.Message](bodyEncoder BodyEncoder[B], tailForBody func(int) int) ([]byte, error) {
	size, err := bodyEncoder.EncodedSize()
	if err != nil {
		return nil, merr.Wrap(err, "failed to get encoded body size")
	}
	if size < 0 {
		return nil, merr.WrapErrServiceInternalMsg("body encoder returned negative encoded size %d", size)
	}

	payload := make([]byte, size, size+tailForBody(size))
	written, err := bodyEncoder.MarshalTo(payload[:size:size])
	if err != nil {
		return nil, merr.Wrap(err, "failed to marshal body")
	}
	if written != size {
		return nil, merr.WrapErrServiceInternalMsg("body encoder wrote %d bytes, expected %d", written, size)
	}
	return payload, nil
}

// NewImmutableTxnMessageBuilder creates a new txn builder.
func NewImmutableTxnMessageBuilder(begin ImmutableBeginTxnMessageV2) *ImmutableTxnMessageBuilder {
	return &ImmutableTxnMessageBuilder{
		txnCtx:   *begin.TxnContext(),
		begin:    begin,
		messages: make([]ImmutableMessage, 0),
	}
}

// ImmutableTxnMessageBuilder is a builder for txn message.
type ImmutableTxnMessageBuilder struct {
	txnCtx   TxnContext
	begin    ImmutableBeginTxnMessageV2
	messages []ImmutableMessage
}

// ExpiredTimeTick returns the expired time tick of the txn.
func (b *ImmutableTxnMessageBuilder) ExpiredTimeTick() uint64 {
	if b.txnCtx.Keepalive == TxnKeepaliveInfinite {
		return math.MaxUint64
	}
	if len(b.messages) > 0 {
		return tsoutil.AddPhysicalDurationOnTs(b.messages[len(b.messages)-1].TimeTick(), b.txnCtx.Keepalive)
	}
	return tsoutil.AddPhysicalDurationOnTs(b.begin.TimeTick(), b.txnCtx.Keepalive)
}

// Push pushes a message into the txn builder.
func (b *ImmutableTxnMessageBuilder) Add(msg ImmutableMessage) *ImmutableTxnMessageBuilder {
	b.messages = append(b.messages, msg)
	return b
}

// EstimateSize estimates the size of the txn message.
func (b *ImmutableTxnMessageBuilder) EstimateSize() int {
	size := b.begin.EstimateSize()
	for _, m := range b.messages {
		size += m.EstimateSize()
	}
	return size
}

// LastConfirmedMessageID returns the last confirmed message id of the txn.
func (b *ImmutableTxnMessageBuilder) LastConfirmedMessageID() MessageID {
	return b.begin.LastConfirmedMessageID()
}

// Messages returns the begin message and body messages.
func (b *ImmutableTxnMessageBuilder) Messages() (ImmutableBeginTxnMessageV2, []ImmutableMessage) {
	return b.begin, b.messages
}

// Build builds a txn message.
func (b *ImmutableTxnMessageBuilder) Build(commit ImmutableCommitTxnMessageV2) (ImmutableTxnMessage, error) {
	msg, err := newImmutableTxnMesasgeFromWAL(b.begin, b.messages, commit)
	b.begin = nil
	b.messages = nil
	return msg, err
}

// newImmutableTxnMesasgeFromWAL creates a new immutable transaction message.
func newImmutableTxnMesasgeFromWAL(
	begin ImmutableBeginTxnMessageV2,
	body []ImmutableMessage,
	commit ImmutableCommitTxnMessageV2,
) (ImmutableTxnMessage, error) {
	// combine begin and commit messages into one.
	msg, err := newMutableMessageBuilder[*TxnMessageHeader, *TxnMessageBody]().
		WithHeader(&TxnMessageHeader{}).
		WithBody(&TxnMessageBody{}).
		WithVChannel(begin.VChannel()).
		BuildMutable()
	if err != nil {
		return nil, err
	}

	// begin message will be used to replicate, so we also need to set it timetick and last confirmed message id into committed message.
	var beginImmutable ImmutableMessage = begin
	beginImmutable = beginImmutable.(*specializedImmutableMessageImpl[*BeginTxnMessageHeader, *BeginTxnMessageBody]).cloneForTxnBody(commit.TimeTick(), commit.LastConfirmedMessageID())
	for idx, m := range body {
		body[idx] = m.(*immutableMessageImpl).cloneForTxnBody(commit.TimeTick(), commit.LastConfirmedMessageID())
	}
	immutableMessage := msg.WithTimeTick(commit.TimeTick()).
		WithLastConfirmed(commit.LastConfirmedMessageID()).
		WithTxnContext(*commit.TxnContext()).
		WithReplicateHeader(commit.ReplicateHeader()).
		IntoImmutableMessage(commit.MessageID())
	// The assembled txn message uses CommitTxn's trace as the txn-level trace.
	if traceContext, ok := commit.Properties().Get(messageTraceContext); ok {
		immutableMessage.(*immutableMessageImpl).properties.Set(messageTraceContext, traceContext)
	}
	return &immutableTxnMessageImpl{
		immutableMessageImpl: *immutableMessage.(*immutableMessageImpl),
		begin:                MustAsImmutableBeginTxnMessageV2(beginImmutable),
		messages:             body,
		commit:               commit,
	}, nil
}
