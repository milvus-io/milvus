package lock

import (
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/messageutil"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
)

// The shard interceptor replaces these source-local IDs before checking the
// complete local header and mutating shard state. Do not charge the discarded
// list at entry. Keep the original message intact for replication admission.
// CChannel copies bypass shard handling, so their headers must be checked as-is.
func incomingRecordProperties(msg message.MutableMessage) message.MutableMessage {
	if msg.ReplicateHeader() == nil || funcutil.IsControlChannel(msg.VChannel()) {
		return msg
	}
	switch msg.MessageType() {
	case message.MessageTypeAlterCollection:
		if !messageutil.IsSchemaChange(message.MustAsMutableAlterCollectionMessageV2(msg).Header()) {
			return msg
		}
		copy := message.CloneMutableMessage(msg)
		typed := message.MustAsMutableAlterCollectionMessageV2(copy)
		header := typed.Header()
		header.FlushedSegmentIds = nil
		typed.OverwriteHeader(header)
		return copy
	case message.MessageTypeSchemaChange:
		copy := message.CloneMutableMessage(msg)
		typed := message.MustAsMutableSchemaChangeMessageV2(copy)
		header := typed.Header()
		header.FlushedSegmentIds = nil
		typed.OverwriteHeader(header)
		return copy
	case message.MessageTypeManualFlush:
		copy := message.CloneMutableMessage(msg)
		typed := message.MustAsMutableManualFlushMessageV2(copy)
		header := typed.Header()
		header.SegmentIds = nil
		typed.OverwriteHeader(header)
		return copy
	case message.MessageTypeTruncateCollection:
		copy := message.CloneMutableMessage(msg)
		typed := message.MustAsMutableTruncateCollectionMessageV2(copy)
		header := typed.Header()
		header.SegmentIds = nil
		typed.OverwriteHeader(header)
		return copy
	default:
		return msg
	}
}
