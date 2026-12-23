package message

import (
	"reflect"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// newBroadcastHeaderFromProto creates a BroadcastHeader from proto.
func newBroadcastHeaderFromProto(pb *messagespb.BroadcastHeader) *BroadcastHeader {
	rks := make(typeutil.Set[ResourceKey], len(pb.GetResourceKeys()))
	for _, key := range pb.GetResourceKeys() {
		rks.Insert(NewResourceKeyFromProto(key))
	}
	return &BroadcastHeader{
		BroadcastID:  pb.GetBroadcastId(),
		VChannels:    pb.GetVchannels(),
		ResourceKeys: rks,
		AckMode:      decodeBroadcastAckMode(pb),
	}
}

type BroadcastHeader struct {
	BroadcastID  uint64
	VChannels    []string
	ResourceKeys typeutil.Set[ResourceKey]
	AckMode      BroadcastAckMode
}

// BroadcastAckMode is the ordering strength carried by every broadcast copy.
type BroadcastAckMode = messagespb.BroadcastAckMode

const (
	BroadcastAckModeNone    = messagespb.BroadcastAckMode_BROADCAST_ACK_MODE_NONE
	BroadcastAckModeSyncUp  = messagespb.BroadcastAckMode_BROADCAST_ACK_MODE_SYNC_UP
	BroadcastAckModeBarrier = messagespb.BroadcastAckMode_BROADCAST_ACK_MODE_BARRIER
)

func decodeBroadcastAckMode(pb *messagespb.BroadcastHeader) BroadcastAckMode {
	switch mode := pb.GetAckMode(); mode {
	case messagespb.BroadcastAckMode_BROADCAST_ACK_MODE_UNSPECIFIED:
		if pb.GetAckSyncUp() { //nolint:staticcheck // Historical WAL headers only carry ack_sync_up.
			return BroadcastAckModeSyncUp
		}
		return BroadcastAckModeNone
	case BroadcastAckModeNone, BroadcastAckModeSyncUp, BroadcastAckModeBarrier:
		return mode
	default:
		panic(merr.Wrapf(merr.ErrServiceUnimplemented, "unsupported broadcast ACK mode %d", mode))
	}
}

// BroadcastCollectionID reads the target ID without decoding the body. Import
// carries its collection identity in the business VChannels instead of the header.
func BroadcastCollectionID(msg BroadcastMutableMessage) int64 {
	if msg.MessageType() == MessageTypeImport {
		for _, ch := range msg.BroadcastHeader().VChannels {
			if _, id, _, err := funcutil.ParseVChannel(ch); err == nil {
				return id
			}
		}
		return 0
	}
	typ, ok := GetSerializeType(msg.MessageTypeWithVersion())
	if !ok {
		return 0
	}
	header, ok := reflect.New(typ.HeaderType.Elem()).Interface().(interface {
		proto.Message
		GetCollectionId() int64
	})
	if !ok {
		return 0
	}
	if err := readMessageHeader(msg, header); err != nil {
		panic(err)
	}
	return header.GetCollectionId()
}

// IsAckBarrier identifies the common bidirectional Flush/ACK protocol.
func IsAckBarrier(msg BasicMessage) bool {
	header := msg.BroadcastHeader()
	return header != nil && header.AckMode == BroadcastAckModeBarrier
}

// BroadcastResult is the result of broadcast operation.
type BroadcastResult[H proto.Message, B proto.Message] struct {
	Message SpecializedBroadcastMessage[H, B]
	Results map[string]*AppendResult
}

// AckResult is the result of ack operation.
type AckResult[H proto.Message, B proto.Message] struct {
	AckDataVersion *viewpb.DataVersion
	Message        SpecializedImmutableMessage[H, B]
}

// GetMaxTimeTick returns the max time tick of the broadcast result.
func (br *BroadcastResult[H, B]) GetMaxTimeTick() uint64 {
	maxTimeTick := uint64(0)
	for _, result := range br.Results {
		if result.TimeTick > maxTimeTick {
			maxTimeTick = result.TimeTick
		}
	}
	return maxTimeTick
}

// GetControlChannelResult returns the append result of the control channel.
// Return nil if the control channel is not found.
func (br *BroadcastResult[H, B]) GetControlChannelResult() *AppendResult {
	for vchannel, result := range br.Results {
		if funcutil.IsControlChannel(vchannel) {
			return result
		}
	}
	return nil
}

// GetVChannelsWithoutControlChannel returns the vchannels without control channel.
func (br *BroadcastResult[H, B]) GetVChannelsWithoutControlChannel() []string {
	vchannels := make([]string, 0, len(br.Results))
	for vchannel := range br.Results {
		if !funcutil.IsControlChannel(vchannel) {
			vchannels = append(vchannels, vchannel)
		}
	}
	return vchannels
}

// AppendResult is the result of append operation.
type AppendResult struct {
	// DataView is borrowed for the duration of AckAll only.
	DataView       func() *viewpb.DataViewOfCollection
	AckDataVersion *viewpb.DataVersion
	// AckOnceMeta is local coordinator metadata persisted with this ACK.
	AckOnceMeta            *anypb.Any
	MessageID              MessageID
	LastConfirmedMessageID MessageID
	TimeTick               uint64
}
