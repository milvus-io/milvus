package syncmgr

import (
	"context"
	"strings"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/flushcommon/broker"
	"github.com/milvus-io/milvus/internal/flushcommon/metacache"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/storagev2"
	"github.com/milvus-io/milvus/pkg/v3/util/commonpbutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
)

// MetaWriter is the interface for SyncManager to write segment sync meta.
type MetaWriter interface {
	UpdateSync(context.Context, *SyncTask) error
}

type brokerMetaWriter struct {
	broker   broker.Broker
	opts     []retry.Option
	serverID int64
}

func BrokerMetaWriter(broker broker.Broker, serverID int64, opts ...retry.Option) MetaWriter {
	return &brokerMetaWriter{
		broker:   broker,
		serverID: serverID,
		opts:     opts,
	}
}

// CanPublishManifestOnly reports whether a growing insert segment can publish
// its committed file inventory by reference. Keep the legacy representation for
// L0, initial/opaque descriptors and writers without cumulative insert statistics.
func CanPublishManifestOnly(version int64, level datapb.SegmentLevel, manifest string, stats *datapb.Statistics, hasDeltas bool) bool {
	if version != storage.StorageV3 || level == datapb.SegmentLevel_L0 || manifest == "" ||
		stats.GetInsertBinlogCount() <= 0 || len(stats.GetLoadResource().GetColumnGroups()) == 0 ||
		(hasDeltas && stats.GetDeltaBinlogCount() <= 0) {
		return false
	}
	base, revision, err := storagev2.UnmarshalManifestPath(manifest)
	return err == nil && revision > storagev2.ManifestEarliest && strings.TrimSpace(base) != ""
}

func (b *brokerMetaWriter) UpdateSync(ctx context.Context, pack *SyncTask) error {
	checkPoints := []*datapb.CheckPoint{}
	// only current segment checkpoint info
	segment, ok := pack.metacache.GetSegmentByID(pack.segmentID)
	if !ok {
		return merr.WrapErrSegmentNotFound(pack.segmentID)
	}

	var insertFieldBinlogs, statsFieldBinlogs, deltaFieldBinlogs, deltaBm25StatsBinlogs []*datapb.FieldBinlog
	hasDeltas := len(segment.Deltalogs()) > 0 || len(pack.deltaBinlog.GetBinlogs()) > 0
	if !CanPublishManifestOnly(segment.GetStorageVersion(), segment.Level(), pack.manifestPath, pack.stats, hasDeltas) {
		insertFieldBinlogs = append(segment.Binlogs(), storage.SortFieldBinlogs(pack.insertBinlogs)...)
		statsFieldBinlogs = append(segment.Statslogs(), lo.Values(pack.statsBinlogs)...)
		deltaFieldBinlogs = segment.Deltalogs()
		if len(pack.deltaBinlog.GetBinlogs()) > 0 {
			deltaFieldBinlogs = append(deltaFieldBinlogs, pack.deltaBinlog)
		}
		deltaBm25StatsBinlogs = append(segment.Bm25logs(), lo.Values(pack.bm25Binlogs)...)
	}

	checkPoints = append(checkPoints, &datapb.CheckPoint{
		SegmentID: pack.segmentID,
		NumOfRows: segment.FlushedRows() + pack.batchRows,
		Position:  pack.checkpoint,
	})

	// Get not reported L1's start positions
	startPos := lo.Map(pack.metacache.GetSegmentsBy(
		metacache.WithSegmentState(commonpb.SegmentState_Growing, commonpb.SegmentState_Sealed, commonpb.SegmentState_Flushing),
		metacache.WithLevel(datapb.SegmentLevel_L1), metacache.WithStartPosNotRecorded()),
		func(info *metacache.SegmentInfo, _ int) *datapb.SegmentStartPosition {
			return &datapb.SegmentStartPosition{
				SegmentID:     info.SegmentID(),
				StartPosition: info.StartPosition(),
			}
		})

	// L0 brings its own start position
	if segment.Level() == datapb.SegmentLevel_L0 {
		startPos = append(startPos, &datapb.SegmentStartPosition{SegmentID: pack.segmentID, StartPosition: pack.StartPosition()})
	}

	getBinlogNum := func(fBinlog *datapb.FieldBinlog) int { return len(fBinlog.GetBinlogs()) }
	mlog.Info(ctx, "SaveBinlogPath",
		mlog.Int64("SegmentID", pack.segmentID),
		mlog.Int64("CollectionID", pack.collectionID),
		mlog.Int64("ParitionID", pack.partitionID),
		mlog.Any("startPos", startPos),
		mlog.Any("checkPoints", checkPoints),
		mlog.Int("binlogNum", lo.SumBy(insertFieldBinlogs, getBinlogNum)),
		mlog.Int("statslogNum", lo.SumBy(statsFieldBinlogs, getBinlogNum)),
		mlog.Int("deltalogNum", lo.SumBy(deltaFieldBinlogs, getBinlogNum)),
		mlog.Int("bm25logNum", lo.SumBy(deltaBm25StatsBinlogs, getBinlogNum)),
		mlog.String("manifestPath", pack.manifestPath),
		mlog.String("vChannelName", pack.channelName),
	)

	req := &datapb.SaveBinlogPathsRequest{
		Base: commonpbutil.NewMsgBase(
			commonpbutil.WithMsgType(0),
			commonpbutil.WithMsgID(0),
			commonpbutil.WithSourceID(b.serverID),
		),
		SegmentID:           pack.segmentID,
		CollectionID:        pack.collectionID,
		PartitionID:         pack.partitionID,
		Field2BinlogPaths:   insertFieldBinlogs,
		Field2StatslogPaths: statsFieldBinlogs,
		Field2Bm25LogPaths:  deltaBm25StatsBinlogs,
		Deltalogs:           deltaFieldBinlogs,

		CheckPoints: checkPoints,

		StartPositions:  startPos,
		Flushed:         pack.pack.isFlush,
		Dropped:         pack.pack.isDrop,
		Channel:         pack.channelName,
		SegLevel:        pack.level,
		StorageVersion:  segment.GetStorageVersion(),
		WithFullBinlogs: true,
		ManifestPath:    pack.manifestPath,
		// Stats carries the complete cumulative Statistics for the segment,
		// published from the growing-segment collector (all fields, both V2
		// and V3).
		Stats: pack.stats,
	}
	err := retry.Handle(ctx, func() (bool, error) {
		err := b.broker.SaveBinlogPaths(ctx, req)
		// Ownership may still be converging. The recovery task retries with
		// scheduler backoff until registration succeeds or demotion cancels it.
		if errors.Is(err, merr.ErrChannelMisrouted) {
			return false, err
		}
		// Segment not found during stale segment flush. Segment might get compacted already.
		// Stop retry and still proceed to the end, ignoring this error.
		if !pack.pack.isFlush && errors.Is(err, merr.ErrSegmentNotFound) {
			mlog.Warn(ctx, "stale segment not found, could be compacted",
				mlog.FieldSegmentID(pack.segmentID))
			mlog.Warn(ctx, "failed to SaveBinlogPaths",
				mlog.FieldSegmentID(pack.segmentID),
				mlog.Err(err))
			return false, nil
		}
		// A missing channel now denotes a durable lifecycle tombstone.
		if errors.IsAny(err, merr.ErrSegmentNotFound, merr.ErrChannelNotFound) {
			mlog.Warn(ctx, "meta error found, skip sync and start to drop virtual channel", mlog.String("channel", pack.channelName))
			return false, nil
		}

		if err != nil {
			return !merr.IsCanceledOrTimeout(err), err
		}

		return false, nil
	}, b.opts...)
	if err != nil {
		mlog.Warn(ctx, "failed to SaveBinlogPaths",
			mlog.FieldSegmentID(pack.segmentID),
			mlog.Err(err))
		return err
	}

	pack.metacache.UpdateSegments(metacache.SetStartPosRecorded(true), metacache.WithSegmentIDs(lo.Map(startPos, func(pos *datapb.SegmentStartPosition, _ int) int64 { return pos.GetSegmentID() })...))
	pack.metacache.UpdateSegments(metacache.MergeSegmentAction(
		metacache.UpdateBinlogs(insertFieldBinlogs),
		metacache.UpdateStatslogs(statsFieldBinlogs),
		metacache.UpdateDeltalogs(deltaFieldBinlogs),
		metacache.UpdateBm25logs(deltaBm25StatsBinlogs),
	), metacache.WithSegmentIDs(pack.segmentID))
	return nil
}
