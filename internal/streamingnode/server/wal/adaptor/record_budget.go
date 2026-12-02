package adaptor

import (
	"math"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// Check admission before interceptors can allocate segments or update delete/CAS
// state. Row-write headers grow during assignment: budget the largest encoded
// binary size and segment ID for each existing partition, without changing msg.
func validateRecordProperties(msg message.MutableMessage, recordBudget int) error {
	if recordBudget <= 0 {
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
	budget, err := interceptors.RecordPayloadBudget(upper, recordBudget)
	if err != nil {
		return err
	}
	// TimeTick adds a uint64 timestamp and a fixed-field backend MessageID;
	// BeginTxn also adds two integer TxnContext fields. Their doubled encoded
	// properties fit within 1 KiB. Leave this admission headroom in addition to
	// the framing reserve, so adding them cannot exhaust the final payload
	// budget after shard state has changed.
	const interceptorPropertyGrowthReserve = paramtable.WALRecordPropertyGrowthReserve
	if budget <= interceptorPropertyGrowthReserve {
		return status.NewUnrecoverableError("WAL message properties leave no room for interceptor metadata")
	}
	return nil
}
