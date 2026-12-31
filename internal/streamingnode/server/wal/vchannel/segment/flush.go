package segment

import (
	"context"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

type PackWriter interface {
	FlushInsertBuffer(ctx context.Context, pack *flushPack) (*flushResult, error)
}

type flushPack struct {
	Meta         *streamingpb.SegmentAssignmentMeta
	CollectionID int64
	PartitionID  int64
	SegmentID    int64
	VChannel     string
	FromTimeTick uint64
	ToTimeTick   uint64
	Schema       *schemapb.CollectionSchema
	PreviousRows uint64 // Rows at the checkpoint that supplied Meta.PersistedStorage.
	Rows         uint64
	BinarySize   uint64
	Inserts      []message.ImmutableMessage
}

type flushResult struct {
	PersistedStorage *streamingpb.L1SegmentPersistedStorage
}
