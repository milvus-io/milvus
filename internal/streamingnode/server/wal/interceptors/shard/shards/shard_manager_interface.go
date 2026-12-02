package shards

import (
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard/utils"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
)

type ShardManager interface {
	mlog.WithLogger

	Channel() types.PChannelInfo

	CheckIfCollectionCanBeCreated(collectionID int64) error

	CheckIfCollectionExists(collectionID int64) error

	// GetCollectionSchemaSnapshot returns the current immutable schema, or nil
	// when the collection or its schema is absent. Callers may retain the pointer
	// across schema updates and collection removal, but must not mutate it.
	GetCollectionSchemaSnapshot(collectionID int64) *schemapb.CollectionSchema

	CreateCollection(msg message.ImmutableCreateCollectionMessageV1)

	DropCollection(msg message.ImmutableDropCollectionMessageV1)

	CheckIfPartitionCanBeCreated(uniquePartitionKey PartitionUniqueKey) error

	CheckIfPartitionExists(uniquePartitionKey PartitionUniqueKey) error

	CreatePartition(msg message.ImmutableCreatePartitionMessageV1)

	DropPartition(msg message.ImmutableDropPartitionMessageV1)

	CheckIfSegmentCanBeCreated(uniquePartitionKey PartitionUniqueKey, segmentID int64) error

	CheckIfSegmentCanBeFlushed(uniquePartitionKey PartitionUniqueKey, segmentID int64) error

	CreateSegment(msg message.ImmutableCreateSegmentMessageV2)

	FlushSegment(msg message.ImmutableFlushMessageV2)

	AssignSegment(req *AssignSegmentRequest) (*AssignSegmentResult, error)

	AssignSegments(requests []*AssignSegmentRequest) ([]*AssignSegmentResult, error)

	// GetWriteSchema returns a snapshot with a ready collection schema or an error.
	GetWriteSchema(collectionID int64, vchannel string) (*schemapb.CollectionSchema, error)

	RecordDelete(vchannel string, timeTick, rows, binarySize uint64)

	WaitUntilGrowingSegmentReady(uniquePartitionKey PartitionUniqueKey) (<-chan struct{}, error)

	// Optional checks see the complete prospective header segment list under the
	// shard lock, before any flush/fence mutation. Failure preserves shard state.
	FlushAndFenceSegmentAllocUntil(collectionID int64, timetick uint64, checks ...func([]int64) error) ([]int64, error)

	FlushAllAndFenceSegmentAllocUntil(timetick uint64) ([]int64, error)

	AsyncFlushSegment(signal utils.SealSegmentSignal)

	// AlterCollection updates collection state and, for schema changes, flushes and
	// fences segment allocation atomically within one critical region.
	// Checks run before schema/flush mutations; returns the flushed segment IDs.
	AlterCollection(msg message.MutableAlterCollectionMessageV2, checks ...func([]int64) error) ([]int64, error)

	// CheckIfCollectionSchemaVersionMatch validates insert header schema version against in-memory collection state.
	CheckIfCollectionSchemaVersionMatch(header *message.InsertMessageHeader) (int32, error)

	Close()
}
