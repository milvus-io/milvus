package interceptors

import (
	"context"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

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

// RecordPayloadBudget subtracts the properties repeated in Pulsar batch metadata
// (and, on non-replicated replicable DML writes, headroom for the _rh property
// attached by CDC replication so primary-admitted records remain admissible on a
// secondary with the same record budget). A zero budget denotes an unbounded
// backend. The caller supplies a stable backend/config snapshot; this
// calculation does not access the adaptor cache.
func RecordPayloadBudget(msg message.MutableMessage, budget int) (int, error) {
	if budget <= 0 {
		return 0, nil
	}
	for key, value := range msg.IntoMessageProto().GetProperties() {
		budget -= propertyBudgetCost(len(key), len(value))
	}
	if shouldReserveReplicationHeadroom(msg) {
		budget -= replicationHeadroomCost(msg)
	}
	if budget <= 0 {
		err := status.NewUnrecoverableError("WAL message properties exceed the configured physical record budget")
		// Internally generated confirmation/flush headers must fit one record.
		// A normal rejection after schema/fence mutation would leave the live
		// writer inconsistent with its WAL. Volatile confirmations bypass this.
		switch msg.MessageType() {
		case message.MessageTypeTimeTick, message.MessageTypeRecoveryBarrier, message.MessageTypeMVCCBarrier,
			message.MessageTypeAlterCollection, message.MessageTypeSchemaChange,
			message.MessageTypeManualFlush, message.MessageTypeTruncateCollection:
			panic(err)
		}
		return 0, err
	}
	return budget, nil
}

func propertyBudgetCost(keyLen, valueLen int) int {
	kv := protowire.SizeTag(1) + protowire.SizeBytes(keyLen) + protowire.SizeTag(2) + protowire.SizeBytes(valueLen)
	return 2 * (protowire.SizeTag(4) + protowire.SizeBytes(kv))
}

func shouldReserveReplicationHeadroom(msg message.MutableMessage) bool {
	if msg.ReplicateHeader() != nil || msg.IsUnreplicable() {
		return false
	}
	switch msg.MessageType() {
	case message.MessageTypeInsert, message.MessageTypeUpsert, message.MessageTypeDelete:
		return true
	default:
		return false
	}
}

func replicationHeadroomCost(msg message.MutableMessage) int {
	clusterID := paramtable.Get().CommonCfg.ClusterPrefix.GetValue()
	// ReplicateHeader protobuf: cluster_id (field 1), message_id (field 2),
	// last_confirmed_message_id (field 3), time_tick (field 4), vchannel (field 5).
	const fixedReplicateHeaderProtoBytes = 160 // covers both MessageIDs + uint64 time_tick
	rhProtoBytes := protowire.SizeTag(1) + protowire.SizeBytes(len(clusterID)) +
		protowire.SizeTag(5) + protowire.SizeBytes(len(msg.VChannel())) +
		fixedReplicateHeaderProtoBytes
	rhBase64 := ((rhProtoBytes + 2) / 3) * 4
	const secondaryLocalMetadataDelta = 256
	return propertyBudgetCost(len("_rh"), rhBase64) + secondaryLocalMetadataDelta
}
