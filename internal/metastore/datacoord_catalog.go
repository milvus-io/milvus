package metastore

import (
	"context"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type BinlogsIncrement struct {
	Segment    *datapb.SegmentInfo
	UpdateMask BinlogsUpdateMask
	// DroppedBinlogFieldIDs lists FieldBinlog.FieldID values whose insert-binlog
	// KV entries must be removed from etcd. AlterSegments only upserts; without
	// explicit removal, a prefix scan in listBinlogs will resurrect the zombie
	// entry on restart. Used by operators (e.g. V2 column-group backfill commit)
	// that structurally drop a FieldBinlog from segment.Binlogs.
	DroppedBinlogFieldIDs []int64
}

type BinlogsUpdateMask struct {
	WithoutBinlogs       bool // if true, the binlogs will not be updated
	WithoutDeltalogs     bool // if true, the deltalogs will not be updated
	WithoutStatslogs     bool // if true, the statslogs will not be updated
	WithoutBm25Statslogs bool // if true, the bm25 statslogs will not be updated
}

func (m *BinlogsIncrement) GetUpdateBinlogs() []*datapb.FieldBinlog {
	if m.UpdateMask.WithoutBinlogs {
		return nil
	}
	return m.cloneBinlogs(m.Segment.GetBinlogs())
}

func (m *BinlogsIncrement) GetUpdateDeltalogs() []*datapb.FieldBinlog {
	if m.UpdateMask.WithoutDeltalogs {
		return nil
	}
	return m.cloneBinlogs(m.Segment.GetDeltalogs())
}

func (m *BinlogsIncrement) GetUpdateStatslogs() []*datapb.FieldBinlog {
	if m.UpdateMask.WithoutStatslogs {
		return nil
	}
	return m.cloneBinlogs(m.Segment.GetStatslogs())
}

func (m *BinlogsIncrement) GetUpdateBm25Statslogs() []*datapb.FieldBinlog {
	if m.UpdateMask.WithoutBm25Statslogs {
		return nil
	}
	return m.cloneBinlogs(m.Segment.GetBm25Statslogs())
}

func (m *BinlogsIncrement) cloneBinlogs(binlogs []*datapb.FieldBinlog) []*datapb.FieldBinlog {
	res := make([]*datapb.FieldBinlog, len(binlogs))
	for i, binlog := range binlogs {
		res[i] = proto.Clone(binlog).(*datapb.FieldBinlog)
	}
	return res
}

//go:generate mockery --name=DataCoordCatalog --with-expecter
type DataCoordCatalog interface {
	GenericCatalog

	ListSegments(ctx context.Context, collectionID int64) ([]*datapb.SegmentInfo, error)
	AddSegment(ctx context.Context, segment *datapb.SegmentInfo) error
	// TODO Remove this later, we should update flush segments info for each segment separately, so far we still need transaction
	AlterSegments(ctx context.Context, newSegments []*datapb.SegmentInfo, binlogs ...BinlogsIncrement) error
	SaveDroppedSegmentsInBatch(ctx context.Context, segments []*datapb.SegmentInfo) error
	DropSegment(ctx context.Context, segment *datapb.SegmentInfo) error

	GcConfirm(ctx context.Context, collectionID, partitionID typeutil.UniqueID) bool

	GetCurrentPartitionStatsVersion(ctx context.Context, collID, partID int64, vChannel string) (int64, error)
	DropCurrentPartitionStatsVersion(ctx context.Context, collID, partID int64, vChannel string) error
}
