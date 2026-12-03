package shard

import (
	"context"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// replicatedMetadataReserve covers post-check _h varint growth plus any
// not-yet-attached local metadata (_tt/_lc/_wt) on a replicated message whose
// _rh property is already counted in RecordPayloadBudget.
const replicatedMetadataReserve = 320

// checkDMLRecordBudget rejects oversized headers before segment/delete accounting.
// The shard handler supplies the already decoded partition slice; no message or
// header clone or speculative marshal is needed.
func checkDMLRecordBudget(ctx context.Context, msg message.MutableMessage, partitions []*message.PartitionSegmentAssignment) error {
	limit := interceptors.RecordBudget(ctx)
	if limit <= 0 {
		return nil
	}
	budget, err := interceptors.RecordPayloadBudget(msg, limit)
	if err != nil {
		return err
	}
	// Each partition assignment can grow at most to a full binary_size (tag +
	// 10-byte uint64 varint = 11 bytes) and segment_assignment (tag + 1-byte
	// length + tag + 10-byte int64 varint = 13 bytes). Credit bytes already
	// encoded in source assignments so replicated writes do not pay twice.
	// Base64 expands g bytes by at most 4*ceil(g/3); Pulsar repeats properties,
	// doubling the byte cost.
	protoGrowth := 0
	for _, partition := range partitions {
		protoGrowth += partitionAssignmentProtoGrowth(partition)
	}
	assignmentGrowth := 2 * ((protoGrowth + 2) / 3) * 4

	// Primary admission keeps WALRecordPropertyGrowthReserve so a replicated
	// copy carrying _rh still fits under the same budget. Replicated messages
	// already include _rh in RecordPayloadBudget, so they only need local
	// metadata headroom.
	metadataReserve := paramtable.WALRecordPropertyGrowthReserve
	if msg.ReplicateHeader() != nil {
		metadataReserve = replicatedMetadataReserve
	}
	if budget <= assignmentGrowth+metadataReserve {
		return status.NewUnrecoverableError("WAL message properties leave no room for segment assignment and interceptor metadata")
	}
	return nil
}

func partitionAssignmentProtoGrowth(p *message.PartitionSegmentAssignment) int {
	const (
		maxBinarySizeBytes        = 11 // tag(3) + max 10-byte uint64 varint
		maxSegmentAssignmentBytes = 13 // tag(4) + 1-byte len + tag(1) + max 10-byte int64 varint
	)
	currentBinarySize := 0
	if v := p.GetBinarySize(); v != 0 {
		currentBinarySize = protowire.SizeTag(3) + protowire.SizeVarint(v)
	}
	currentSegmentAssignment := 0
	if sa := p.GetSegmentAssignment(); sa != nil {
		inner := 0
		if id := sa.GetSegmentId(); id != 0 {
			inner = protowire.SizeTag(1) + protowire.SizeVarint(uint64(id))
		}
		currentSegmentAssignment = protowire.SizeTag(4) + protowire.SizeBytes(inner)
	}
	growth := (maxBinarySizeBytes - currentBinarySize) + (maxSegmentAssignmentBytes - currentSegmentAssignment)
	if growth < 0 {
		return 0
	}
	return growth
}
