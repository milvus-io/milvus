package interceptors

import (
	"context"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

const maxWALPropertiesBudget = 256 * 1024

type recordBudgetKey struct{}

// WithRecordBudget supplies a budget reader evaluated under the WAL lock.
// Each redo attempt starts from this parent context and captures a fresh budget.
func WithRecordBudget(ctx context.Context, prepare func() int) context.Context {
	return context.WithValue(ctx, recordBudgetKey{}, prepare)
}

// PrepareRecordBudget captures the active backend/config after locking, before
// shard accounting. Volatile appends have no physical budget reader.
func PrepareRecordBudget(ctx context.Context) context.Context {
	if prepare, ok := ctx.Value(recordBudgetKey{}).(func() int); ok {
		return context.WithValue(ctx, recordBudgetKey{}, prepare())
	}
	return ctx
}

// RecordBudget returns the snapshot prepared by the lock interceptor. Interceptors
// used without a physical adaptor have no record limit.
func RecordBudget(ctx context.Context) int {
	budget, _ := ctx.Value(recordBudgetKey{}).(int)
	return budget
}

// PropertiesBudget returns the property-encoding budget carved out of a bounded
// physical record budget (maxMessageSize - reserve). The remainder is reserved
// exclusively for payload chunking.
func PropertiesBudget(recordBudget int) int {
	if recordBudget <= 0 {
		return 0
	}
	return min(recordBudget/2, maxWALPropertiesBudget)
}

// ChunkPayloadSize returns the payload chunk size for a bounded physical record
// budget, independent of per-message properties.
func ChunkPayloadSize(recordBudget int) int {
	if recordBudget <= 0 {
		return 0
	}
	return recordBudget - PropertiesBudget(recordBudget)
}

// CheckProperties enforces the property budget on a bounded physical WAL
// record. Primary replicable DML uses half of PropertiesBudget so that
// secondary CDC replay (adding _rh and rewriting _vc) fits under the full
// PropertiesBudget at the same record budget. Empty-payload non-DML messages
// (e.g. CreateSnapshot) never chunk and may use the full recordBudget, while
// internal control messages panic if they exceed recordBudget. A zero
// recordBudget denotes an unbounded backend.
func CheckProperties(msg message.MutableMessage, recordBudget int) error {
	if recordBudget <= 0 {
		return nil
	}
	pb := msg.IntoMessageProto()
	propCost := 0
	for key, value := range pb.GetProperties() {
		propCost += propertyBudgetCost(len(key), len(value))
	}
	propBudget := PropertiesBudget(recordBudget)
	if isInternalControlMessage(msg.MessageType()) {
		chunkSize := recordBudget - propBudget
		payloadInRecord := min(len(pb.GetPayload()), chunkSize)
		if propCost+payloadInRecord >= recordBudget {
			// Internally generated confirmation/flush headers must fit one record.
			// A normal rejection after schema/fence mutation would leave the live
			// writer inconsistent with its WAL. Volatile confirmations bypass this.
			panic(status.NewUnrecoverableError("WAL message properties exceed the configured physical record budget"))
		}
		return nil
	}
	if !isDMLMessage(msg.MessageType()) && len(pb.GetPayload()) == 0 {
		if propCost >= recordBudget {
			return status.NewUnrecoverableError("WAL message properties exceed the configured physical record budget")
		}
		return nil
	}
	limit := propBudget
	if isPrimaryReplicableDML(msg) {
		limit = propBudget / 2
	}
	if propCost > limit {
		return status.NewUnrecoverableError("WAL message properties exceed the configured physical record budget")
	}
	return nil
}

func propertyBudgetCost(keyLen, valueLen int) int {
	kv := protowire.SizeTag(1) + protowire.SizeBytes(keyLen) + protowire.SizeTag(2) + protowire.SizeBytes(valueLen)
	return 2 * (protowire.SizeTag(4) + protowire.SizeBytes(kv))
}

func isInternalControlMessage(typ message.MessageType) bool {
	switch typ {
	case message.MessageTypeTimeTick, message.MessageTypeRecoveryBarrier, message.MessageTypeMVCCBarrier,
		message.MessageTypeAlterCollection, message.MessageTypeSchemaChange,
		message.MessageTypeManualFlush, message.MessageTypeTruncateCollection:
		return true
	default:
		return false
	}
}

func isDMLMessage(typ message.MessageType) bool {
	switch typ {
	case message.MessageTypeInsert, message.MessageTypeUpsert, message.MessageTypeDelete:
		return true
	default:
		return false
	}
}

func isPrimaryReplicableDML(msg message.MutableMessage) bool {
	if msg.ReplicateHeader() != nil || msg.IsUnreplicable() {
		return false
	}
	return isDMLMessage(msg.MessageType())
}
