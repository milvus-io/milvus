package messageutil

import "github.com/milvus-io/milvus/pkg/v3/streaming/util/message"

// AdvancesQueryTransformMVCC classifies a committed VChannel message for both
// query planning and TransformLog notifications. The caller excludes uncommitted
// transaction bodies; a Commit also needs the caller's insert-only session
// classification. Upsert advances Transform only with explicit deletes.
// Publication and schema barriers retain their existing frontier behavior.
func AdvancesQueryTransformMVCC(msg message.BasicMessage) bool {
	switch msg.MessageType() {
	case message.MessageTypeCreateCollection,
		message.MessageTypeDelete,
		message.MessageTypeUpdate,
		message.MessageTypeCommitTxn,
		message.MessageTypeCommitImport,
		message.MessageTypeFlush,
		message.MessageTypeManualFlush,
		message.MessageTypePrepareShardSplit,
		message.MessageTypeSwitchShardSplit,
		message.MessageTypeCreateSnapshot,
		message.MessageTypeRestoreSnapshot,
		message.MessageTypeRefreshExternalCollection,
		message.MessageTypeDropPartition,
		message.MessageTypeDropCollection,
		message.MessageTypeTruncateCollection,
		message.MessageTypeFlushAll,
		message.MessageTypeCreateAllSnapshots,
		message.MessageTypeAlterWAL:
		return true
	case message.MessageTypeUpsert:
		if immutable, ok := msg.(message.ImmutableMessage); ok {
			return message.MustAsImmutableUpsertMessageV2(immutable).Header().GetDeleteRows() > 0
		}
		return message.MustAsMutableUpsertMessageV2(msg.(message.MutableMessage)).Header().GetDeleteRows() > 0
	case message.MessageTypeAlterCollection:
		if immutable, ok := msg.(message.ImmutableMessage); ok {
			return IsSchemaChange(message.MustAsImmutableAlterCollectionMessageV2(immutable).Header())
		}
		return IsSchemaChange(message.MustAsMutableAlterCollectionMessageV2(msg).Header())
	default:
		return false
	}
}

// IsPChannelTransformBarrier identifies query-frontier changes applying to every
// VChannel, rather than ordinary TimeTick confirmations.
func IsPChannelTransformBarrier(typ message.MessageType) bool {
	return typ == message.MessageTypeFlushAll || typ == message.MessageTypeCreateAllSnapshots || typ == message.MessageTypeAlterWAL
}
