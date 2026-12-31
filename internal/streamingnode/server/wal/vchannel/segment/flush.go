package segment

import (
	"context"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

type PackWriter interface {
	FlushInsertBuffer(ctx context.Context, pack *flushPack) (*flushResult, error)
	FlushGlobalStats(ctx context.Context, meta *streamingpb.SegmentAssignmentMeta, fields []int64, stats map[int64]*storage.BM25Stats) ([]*datapb.GlobalStatsDelta, error)
}

type flushPack struct {
	GlobalBM25Fields []int64
	BM25Stats        map[int64]*storage.BM25Stats
	Meta             *streamingpb.SegmentAssignmentMeta
	CollectionID     int64
	PartitionID      int64
	SegmentID        int64
	VChannel         string
	FromTimeTick     uint64
	ToTimeTick       uint64
	Schema           *schemapb.CollectionSchema
	PreviousRows     uint64 // Rows at the checkpoint that supplied Meta.PersistedStorage.
	Rows             uint64
	BinarySize       uint64
	Inserts          []message.ImmutableMessage
}

type flushResult struct {
	BM25Stats        map[int64]*storage.BM25Stats // committed baseline, possibly restored from fragments
	BM25Delta        map[int64]*storage.BM25Stats // merged once after growing metadata publication
	PersistedStorage *streamingpb.L1SegmentPersistedStorage
}

func cloneL1SegmentBinLogs(binlogs []*streamingpb.L1SegmentBinLogs) []*streamingpb.L1SegmentBinLogs {
	if len(binlogs) == 0 {
		return nil
	}
	cloned := make([]*streamingpb.L1SegmentBinLogs, 0, len(binlogs))
	for _, binlog := range binlogs {
		cloned = append(cloned, cloneL1SegmentBinLog(binlog))
	}
	return cloned
}

func cloneL1SegmentBinLog(value *streamingpb.L1SegmentBinLogs) *streamingpb.L1SegmentBinLogs {
	if value == nil {
		return nil
	}
	return proto.Clone(value).(*streamingpb.L1SegmentBinLogs)
}

func cloneFieldBinlog(value *datapb.FieldBinlog) *datapb.FieldBinlog {
	if value == nil {
		return nil
	}
	return proto.Clone(value).(*datapb.FieldBinlog)
}
