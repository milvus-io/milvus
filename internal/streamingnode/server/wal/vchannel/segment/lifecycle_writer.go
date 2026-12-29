package segment

import (
	"context"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/flushcommon/syncmgr"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/commonpbutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
)

type segmentLifecycleWriter struct {
	coord    types.MixCoordClient
	serverID int64
}

func NewSegmentLifecycleWriter(coord types.MixCoordClient, serverID int64) Lifecycle {
	return &segmentLifecycleWriter{
		coord:    coord,
		serverID: serverID,
	}
}

// maxRPCAttempts bounds the coordinator client's built-in retry loop (default
// 10 attempts, ~42.6s of backoff for a fully failing call) to this many attempts
// per RPC call — 3 attempts cost roughly 0.6s of client backoff per execution.
// A task that exhausts them returns its error to the task layer, which requeues
// it via ErrDelay — releasing the scheduler worker between executions instead
// of blocking it for the whole coordinator outage.
const maxRPCAttempts = 3

func (w *segmentLifecycleWriter) EnsureGrowingSegment(ctx context.Context, meta *streamingpb.SegmentAssignmentMeta) error {
	req := buildEnsureGrowingSegmentRequest(meta)
	ctx = retry.WithMaxAttemptsContext(ctx, maxRPCAttempts)
	// AllocSegment never reports a permanently-gone target: it either creates
	// the growing segment or fails transiently (unhealthy coordinator, ID
	// allocation), so transient errors stay retryable. A request-content error
	// (e.g. a zero field from a malformed create message) is permanent —
	// retrying the same request can never succeed — so it fails the segment.
	// A segment that no longer exists surfaces later as ErrSegmentNotFound on
	// the commit path, where it is ignored instead.
	resp, err := w.coord.AllocSegment(ctx, req)
	err = merr.CheckRPCCall(resp, err)
	if merr.GetErrorType(err) == merr.InputError {
		return retry.Unrecoverable(err)
	}
	return err
}

func (w *segmentLifecycleWriter) CommitL1Segment(ctx context.Context, meta *streamingpb.SegmentAssignmentMeta) (*viewpb.DataVersion, error) {
	return w.CommitL1SegmentWithTransformStart(ctx, meta, 0)
}

func (w *segmentLifecycleWriter) CommitL1SegmentWithTransformStart(ctx context.Context, meta *streamingpb.SegmentAssignmentMeta, startAfter uint64) (*viewpb.DataVersion, error) {
	// All data packs have already published their positions. Preserve them on
	// final commit, including retries recovered from SN metadata. Coord can
	// still be processing the new writer report when the first request arrives.
	ctx = retry.WithMaxAttemptsContext(ctx, maxRPCAttempts)
	req := buildCommitL1SegmentRequest(w.serverID, meta)
	req.GrowingTransformStartAfterTimetick = startAfter
	resp, err := w.coord.SaveBinlogPaths(ctx, req)
	if err = merr.CheckRPCCall(resp, err); err != nil {
		if errors.IsAny(err, merr.ErrSegmentNotFound, merr.ErrChannelNotFound) {
			// A retired segment/channel does not need a fabricated publication version.
			return nil, nil
		}
		if merr.GetErrorType(err) == merr.InputError {
			err = retry.Unrecoverable(err)
		}
		return nil, err
	}
	return dataview.ParseFlushResult(resp)
}

// Existing query recovery loads growing binlogs through DataCoord. QueryView
// also relies on the first StartPosition being durable before Insert completion
// lets the reported checkpoint advance. Retiring the binlog publication bridge
// must preserve that registration barrier for Transform coverage.
func (w *segmentLifecycleWriter) PersistGrowingSegment(ctx context.Context, meta *streamingpb.SegmentAssignmentMeta, start, checkpoint *msgpb.MsgPosition) error {
	req := buildSaveBinlogPathsRequest(w.serverID, meta)
	if start != nil {
		req.StartPositions = []*datapb.SegmentStartPosition{{SegmentID: meta.GetSegmentId(), StartPosition: start}}
	}
	req.CheckPoints = []*datapb.CheckPoint{{
		SegmentID: meta.GetSegmentId(),
		NumOfRows: int64(meta.GetStat().GetModifiedRows()),
		Position:  checkpoint,
	}}
	return w.saveBinlogPaths(ctx, req)
}

func (w *segmentLifecycleWriter) saveBinlogPaths(ctx context.Context, req *datapb.SaveBinlogPathsRequest) error {
	// Same bounded retry loop for the coordinator client's built-in retries as
	// in EnsureGrowingSegment; further retries happen at the task layer.
	ctx = retry.WithMaxAttemptsContext(ctx, maxRPCAttempts)
	resp, err := w.coord.SaveBinlogPaths(ctx, req)
	err = merr.CheckRPCCall(resp, err)
	if errors.IsAny(err, merr.ErrSegmentNotFound, merr.ErrChannelNotFound) {
		// The segment or its channel has retired in DataCoord:
		// there is nothing to commit, so ignore the error and treat the
		// commit as done. DataCoord itself ignores writes to dropped
		// segments (returns success), and retrying or failing the segment
		// here would only surface a lifecycle event as a task failure.
		mlog.Warn(ctx, "segment or channel retired in DataCoord, ignore the L1 commit",
			mlog.Int64("segmentID", req.GetSegmentID()),
			mlog.String("vchannel", req.GetChannel()))
		return nil
	}
	if merr.GetErrorType(err) == merr.InputError {
		// A request-content rejection is permanent — e.g. a TEXT segment
		// saved with a pre-V3 storage version, or a V3 segment without a
		// manifest path. DataCoord will never accept the same request, so
		// fail the segment instead of hot-looping on it.
		return retry.Unrecoverable(err)
	}
	return err
}

func buildEnsureGrowingSegmentRequest(meta *streamingpb.SegmentAssignmentMeta) *datapb.AllocSegmentRequest {
	return &datapb.AllocSegmentRequest{
		CollectionId:         meta.GetCollectionId(),
		PartitionId:          meta.GetPartitionId(),
		SegmentId:            meta.GetSegmentId(),
		Vchannel:             meta.GetVchannel(),
		StorageVersion:       meta.GetStorageVersion(),
		SchemaVersion:        meta.GetSchemaVersion(),
		IsCreatedByStreaming: true,
	}
}

func buildCommitL1SegmentRequest(serverID int64, meta *streamingpb.SegmentAssignmentMeta) *datapb.SaveBinlogPathsRequest {
	req := buildSaveBinlogPathsRequest(serverID, meta)
	req.Flushed = true
	// An empty segment has no data or manifest to publish. Retire it explicitly
	// and wait for DataCoord's confirmation before installing the SN tombstone.
	// Use cumulative rows: an empty buffer may have already persisted data.
	req.Dropped = meta.GetStat().GetModifiedRows() == 0
	return req
}

func buildSaveBinlogPathsRequest(serverID int64, meta *streamingpb.SegmentAssignmentMeta) *datapb.SaveBinlogPathsRequest {
	storage := meta.GetPersistedStorage()
	req := &datapb.SaveBinlogPathsRequest{
		Base: commonpbutil.NewMsgBase(
			commonpbutil.WithMsgType(0),
			commonpbutil.WithMsgID(0),
			commonpbutil.WithSourceID(serverID),
		),
		SegmentID:       meta.GetSegmentId(),
		CollectionID:    meta.GetCollectionId(),
		PartitionID:     meta.GetPartitionId(),
		Stats:           storage.GetStatistics(),
		Channel:         meta.GetVchannel(),
		SegLevel:        meta.GetStat().GetLevel(),
		StorageVersion:  meta.GetStorageVersion(),
		WithFullBinlogs: true,
		ManifestPath:    storage.GetManifestPath(),
	}
	// Keep WithFullBinlogs so a manifest-only update replaces any cached
	// arrays sent by an earlier writer, including on the final commit.
	if syncmgr.CanPublishManifestOnly(req.StorageVersion, req.SegLevel, req.ManifestPath, req.Stats, len(storage.GetDeltaBinlog()) > 0) {
		return req
	}
	for _, batch := range storage.GetBinlogs() {
		req.Field2BinlogPaths = append(req.Field2BinlogPaths, batch.GetFieldBinlog()...)
		req.Field2StatslogPaths = append(req.Field2StatslogPaths, batch.GetStatsBinlog()...)
		req.Field2Bm25LogPaths = append(req.Field2Bm25LogPaths, batch.GetBm25Binlog()...)
	}
	if storage.GetMergedStatsBinlog() != nil {
		req.Field2StatslogPaths = append(req.Field2StatslogPaths, storage.GetMergedStatsBinlog())
	}
	req.Deltalogs = storage.GetDeltaBinlog()
	return req
}

var _ Lifecycle = (*segmentLifecycleWriter)(nil)
