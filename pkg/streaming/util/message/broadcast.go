package message

import (
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// newBroadcastHeaderFromProto creates a BroadcastHeader from proto.
func newBroadcastHeaderFromProto(proto *messagespb.BroadcastHeader) *BroadcastHeader {
	rks := make(typeutil.Set[ResourceKey], len(proto.GetResourceKeys()))
	for _, key := range proto.GetResourceKeys() {
		rks.Insert(NewResourceKeyFromProto(key))
	}
	header := &BroadcastHeader{
		BroadcastID:  proto.GetBroadcastId(),
		VChannels:    proto.GetVchannels(),
		ResourceKeys: rks,
		AckSyncUp:    proto.GetAckSyncUp(), //nolint:staticcheck // Historical WAL compatibility.
		AckMode:      proto.GetAckMode(),
	}
	header.GetAckMode() // Validate before exposing a decoded header.
	return header
}

type BroadcastHeader struct {
	BroadcastID  uint64
	VChannels    []string
	ResourceKeys typeutil.Set[ResourceKey]
	// Deprecated: use GetAckMode; BroadcastAckModeSyncUp supersedes this bool.
	AckSyncUp bool
	AckMode   BroadcastAckMode
}

// BroadcastAckMode is the ordering strength carried by every broadcast copy.
type BroadcastAckMode = messagespb.BroadcastAckMode

const (
	BroadcastAckModeNone    = messagespb.BroadcastAckMode_BROADCAST_ACK_MODE_NONE
	BroadcastAckModeSyncUp  = messagespb.BroadcastAckMode_BROADCAST_ACK_MODE_SYNC_UP
	BroadcastAckModeBarrier = messagespb.BroadcastAckMode_BROADCAST_ACK_MODE_BARRIER
)

// GetAckMode interprets old headers without weakening explicitly selected modes.
func (h *BroadcastHeader) GetAckMode() BroadcastAckMode {
	switch h.AckMode {
	case messagespb.BroadcastAckMode_BROADCAST_ACK_MODE_UNSPECIFIED:
		if h.AckSyncUp {
			return BroadcastAckModeSyncUp
		}
		return BroadcastAckModeNone
	case BroadcastAckModeNone, BroadcastAckModeSyncUp, BroadcastAckModeBarrier:
		return h.AckMode
	default:
		panic(merr.Wrapf(merr.ErrServiceUnimplemented, "unsupported broadcast ACK mode %d", h.AckMode))
	}
}

// IsAckBarrier identifies the common bidirectional Flush/ACK protocol.
func IsAckBarrier(msg BasicMessage) bool {
	header := msg.BroadcastHeader()
	return header != nil && header.GetAckMode() == BroadcastAckModeBarrier
}

// BroadcastResult is the result of broadcast operation.
type BroadcastResult[H proto.Message, B proto.Message] struct {
	Message SpecializedBroadcastMessage[H, B]
	Results map[string]*AppendResult
}

// AckResult is the result of ack operation.
type AckResult[H proto.Message, B proto.Message] struct {
	Message SpecializedImmutableMessage[H, B]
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
	MessageID              MessageID
	LastConfirmedMessageID MessageID
	TimeTick               uint64
}
