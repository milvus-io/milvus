package streamingnode

import (
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// SegmentView compares its frozen snapshot with durableMeta after publication.
// Only copy the snapshot when there are paths to normalize.
func marshalSegmentAssignment(info *streamingpb.SegmentAssignmentMeta) ([]byte, error) {
	if hasBinlogPaths(info.GetPersistedStorage().GetV2()) {
		info = proto.CloneOf(info)
		if err := compressSegmentAssignment(info); err != nil {
			return nil, err
		}
	}
	data, err := proto.Marshal(info)
	if err != nil {
		return nil, merr.WrapErrSerializationFailed(err, "marshal segment assignment")
	}
	return data, nil
}

func hasBinlogPaths(v2 *streamingpb.L1SegmentPersistedStorageV2) bool {
	for _, fields := range [][]*datapb.FieldBinlog{v2.GetBinlogs(), v2.GetStatslogs(), v2.GetBm25Statslogs(), v2.GetDeltalogs()} {
		for _, field := range fields {
			for _, b := range field.GetBinlogs() {
				if b.GetLogPath() != "" {
					return true
				}
			}
		}
	}
	return false
}

func compressSegmentAssignment(info *streamingpb.SegmentAssignmentMeta) error {
	v2 := info.GetPersistedStorage().GetV2()
	if v2 == nil {
		return nil
	}
	return binlog.CompressBinLogs(v2.Binlogs, v2.Statslogs, v2.Bm25Statslogs, v2.Deltalogs)
}
