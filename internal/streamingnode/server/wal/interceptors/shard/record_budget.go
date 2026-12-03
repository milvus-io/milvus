package shard

import (
	"context"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// checkDMLRecordBudget rejects oversized headers before segment/delete accounting.
// The shard handler supplies the partition count from its already decoded header;
// no message/header clone or speculative marshal is needed.
func checkDMLRecordBudget(ctx context.Context, msg message.MutableMessage, partitions int) error {
	limit := interceptors.RecordBudget(ctx)
	if limit <= 0 {
		return nil
	}
	budget, err := interceptors.RecordPayloadBudget(msg, limit)
	if err != nil {
		return err
	}
	// A partition can gain at most 11 bytes for binary_size, 12 for the nested
	// segment assignment and 1 for its enclosing length varint. Base64 turns
	// these 24 bytes into 32; Pulsar repeats properties, charging at most 64.
	// The fixed reserve also covers enclosing property-length varints and
	// bounded metadata growth. Existing source assignments only reduce growth.
	const partitionPropertyGrowth = 64
	if budget <= partitions*partitionPropertyGrowth+paramtable.WALRecordPropertyGrowthReserve {
		return status.NewUnrecoverableError("WAL message properties leave no room for segment assignment and interceptor metadata")
	}
	return nil
}
