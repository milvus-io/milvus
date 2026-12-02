package adaptor

import (
	"math"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

// recordPayloadBudget charges properties in addition to the configured reserve.
// Pulsar's batch metadata repeats the first message's properties, so charge two
// copies of each encoded KeyValue. This also conservatively covers Kafka headers
// and Woodpecker properties. The reserve remains for framing, trace propagation,
// TimeTick/Txn fields and the two chunk markers added below this calculation.
func (w *walAdaptorImpl) recordPayloadBudget(msg message.MutableMessage) (int, error) {
	budget := w.chunkPayloadSize()
	if budget <= 0 {
		return 0, nil
	}
	for key, value := range msg.IntoMessageProto().GetProperties() {
		kv := protowire.SizeTag(1) + protowire.SizeBytes(len(key)) + protowire.SizeTag(2) + protowire.SizeBytes(len(value))
		budget -= 2 * (protowire.SizeTag(4) + protowire.SizeBytes(kv))
	}
	if budget <= 0 {
		return 0, status.NewUnrecoverableError("WAL message properties exceed the configured physical record budget")
	}
	return budget, nil
}

// Check admission before interceptors can allocate segments or update delete/CAS
// state. Row-write headers grow during assignment: budget the largest encoded
// binary size and segment ID for each existing partition, without changing msg.
func (w *walAdaptorImpl) validateRecordProperties(msg message.MutableMessage) error {
	if w.chunkPayloadSize() <= 0 {
		return nil
	}
	upper := msg
	if message.IsInsertOrUpsertMessage(msg) {
		upper = message.CloneMutableMessage(msg)
		fill := func(partitions []*message.PartitionSegmentAssignment) {
			for _, p := range partitions {
				p.BinarySize = math.MaxUint64
				p.SegmentAssignment = &message.SegmentAssignment{SegmentId: math.MaxInt64}
			}
		}
		if msg.MessageType() == message.MessageTypeUpsert {
			typed, err := message.AsMutableUpsertMessageV2(upper)
			if err != nil {
				return status.NewInvalidArgument("malformed Upsert header")
			}
			header := proto.Clone(typed.Header()).(*message.UpsertMessageHeader)
			fill(header.Partitions)
			typed.OverwriteHeader(header)
		} else {
			typed, err := message.AsMutableInsertMessageV2(upper)
			if err != nil {
				return status.NewInvalidArgument("malformed Insert V2 header")
			}
			header := proto.Clone(typed.Header()).(*message.InsertMessageHeaderV2)
			fill(header.Partitions)
			typed.OverwriteHeader(header)
		}
	}
	budget, err := w.recordPayloadBudget(upper)
	if err != nil {
		return err
	}
	// TimeTick adds a uint64 timestamp and a fixed-field backend MessageID;
	// BeginTxn also adds two integer TxnContext fields. Their doubled encoded
	// properties fit within 1 KiB. Leave this admission headroom in addition to
	// the framing reserve, so adding them cannot exhaust the final payload
	// budget after shard state has changed.
	const interceptorPropertyGrowthReserve = 1024
	if budget <= interceptorPropertyGrowthReserve {
		return status.NewUnrecoverableError("WAL message properties leave no room for interceptor metadata")
	}
	return nil
}
