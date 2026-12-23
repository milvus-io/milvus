package compactor

import (
	"context"
	"math"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/flushcommon/io"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/materializedview"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mq/msgstream"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Each task stages at most one target segment. DataCoord owns the source
// references and publishes the result together with the other backfill units.
type materializedViewBackfillTask struct {
	ctx      context.Context
	cancel   context.CancelFunc
	done     chan struct{}
	binlogIO io.BinlogIO
	plan     *datapb.CompactionPlan
	params   compaction.Params
}

func NewMaterializedViewBackfillTask(ctx context.Context, binlogIO io.BinlogIO, plan *datapb.CompactionPlan, params compaction.Params) *materializedViewBackfillTask {
	ctx, cancel := context.WithCancel(ctx)
	return &materializedViewBackfillTask{
		ctx: ctx, cancel: cancel, done: make(chan struct{}),
		binlogIO: binlogIO, plan: plan, params: params,
	}
}

func (t *materializedViewBackfillTask) Complete() {
	t.cancel()
	close(t.done)
}

func (t *materializedViewBackfillTask) Stop() {
	t.cancel()
	<-t.done
}

func (t *materializedViewBackfillTask) GetPlanID() int64 {
	return t.plan.GetPlanID()
}

func (t *materializedViewBackfillTask) GetCollection() int64 {
	return t.plan.GetMaterializedViewBackfill().GetMaterializedView().GetMeta().GetMaterializedViewId()
}

func (t *materializedViewBackfillTask) GetChannelName() string {
	return t.plan.GetChannel()
}

func (t *materializedViewBackfillTask) GetCompactionType() datapb.CompactionType {
	return datapb.CompactionType_MaterializedViewBackfillCompaction
}

func (t *materializedViewBackfillTask) GetSlotUsage() int64 {
	return t.plan.GetSlotUsage()
}

func (t *materializedViewBackfillTask) GetStorageConfig() *indexpb.StorageConfig {
	return t.params.StorageConfig
}

func (t *materializedViewBackfillTask) bind() (*materializedview.HistoryProjector, error) {
	plan := t.plan
	spec := plan.GetMaterializedViewBackfill()
	info := spec.GetMaterializedView()
	segments, logs := plan.GetPreAllocatedSegmentIDs(), plan.GetPreAllocatedLogIDs()
	if plan.GetTotalRows() <= 0 || len(plan.GetSegmentBinlogs()) == 0 || spec.GetTransformStartAfterTimetick() == 0 ||
		segments.GetBegin() <= 0 || segments.GetEnd() <= segments.GetBegin() || logs.GetBegin() <= 0 || logs.GetEnd() <= logs.GetBegin() ||
		t.params.StorageConfig == nil {
		return nil, merr.WrapErrServiceInternalMsg("incomplete materialized view backfill plan %d", t.GetPlanID())
	}
	base := plan.SegmentBinlogs[0]
	sourceID := info.GetMeta().GetSourceBinding().GetSourceCollectionId()
	if sourceID <= 0 || sourceID == t.GetCollection() {
		return nil, merr.WrapErrServiceInternalMsg("invalid source collection %d for materialized view %d", sourceID, t.GetCollection())
	}
	switch base.GetLevel() {
	case datapb.SegmentLevel_Legacy, datapb.SegmentLevel_L1, datapb.SegmentLevel_L2:
	default:
		return nil, merr.WrapErrServiceInternalMsg("invalid materialized view source base %d", base.GetSegmentID())
	}
	for i, s := range plan.SegmentBinlogs {
		if s.GetSegmentID() <= 0 || s.GetSegmentID() == segments.Begin || s.GetCollectionID() != sourceID || s.GetInsertChannel() != base.GetInsertChannel() {
			return nil, merr.WrapErrServiceInternalMsg("wrong source identity for backfill segment %d", s.GetSegmentID())
		}
		if i > 0 && (s.GetLevel() != datapb.SegmentLevel_L0 || s.GetSegmentID() == base.GetSegmentID() ||
			(s.GetPartitionID() != base.GetPartitionID() && s.GetPartitionID() != common.AllPartitionsID)) {
			return nil, merr.WrapErrServiceInternalMsg("invalid L0 segment %d for source base %d", s.GetSegmentID(), base.GetSegmentID())
		}
	}
	p, err := materializedview.NewHistoryProjector(info, plan.Schema, base.InsertChannel, base.PartitionID)
	if err != nil {
		return nil, err
	}
	if channel, _ := p.Target(); channel != plan.Channel {
		return nil, merr.WrapErrServiceInternalMsg("wrong target channel for backfill of %s", base.InsertChannel)
	}
	return p, nil
}

func (t *materializedViewBackfillTask) Compact() (*datapb.CompactionPlanResult, error) {
	if err := t.ctx.Err(); err != nil {
		return nil, err
	}
	projector, err := t.bind()
	if err != nil {
		return nil, err
	}
	if err := t.loadDeletes(projector); err != nil {
		return nil, err
	}
	_, partition := projector.Target()
	target := t.plan.MaterializedViewBackfill.MaterializedView.Schema
	if typeutil.GetField(target, common.RowIDField) == nil {
		target = typeutil.AppendSystemFields(target)
	}
	writer, err := t.newWriter(target, partition)
	if err != nil {
		return nil, err
	}
	rows, readErr := t.project(projector, target, writer)
	closeErr := writer.Close()
	if readErr != nil {
		return nil, readErr
	}
	if closeErr != nil {
		return nil, closeErr
	}
	if err := t.ctx.Err(); err != nil {
		return nil, err
	}

	result := &datapb.CompactionPlanResult{
		PlanID: t.GetPlanID(), Type: t.GetCompactionType(), State: datapb.CompactionTaskState_completed,
		Channel: t.GetChannelName(), PartitionId: partition, Segments: writer.GetCompactionSegments(),
	}
	// MultiSegmentWriter opens its first file lazily. A fully filtered base
	// completes this unit without allocating a physical segment.
	if rows == 0 && len(result.Segments) == 0 {
		return result, nil
	}
	if len(result.Segments) != 1 || result.Segments[0].GetNumOfRows() != rows {
		return nil, merr.WrapErrDataIntegrityMsg("unexpected backfill output for plan %d", t.GetPlanID())
	}
	if err := t.finishSegment(result.Segments[0], partition); err != nil {
		return nil, err
	}
	return result, nil
}

func (t *materializedViewBackfillTask) newWriter(schema *schemapb.CollectionSchema, partition int64) (*MultiSegmentWriter, error) {
	params := t.params
	opts := []storage.RwOption{
		storage.WithStorageConfig(params.StorageConfig), storage.WithUseLoonFFI(params.UseLoonFFI),
		storage.WithWriterFormat(params.GetStorageFormat()),
	}
	if fields := compaction.GetTEXTFieldIDsFromSchema(schema); len(fields) > 0 {
		if params.StorageVersion != storage.StorageV3 {
			return nil, merr.WrapErrServiceInternalMsg("materialized view TEXT output requires manifest storage")
		}
		// A source LOB reference is relative to the source partition.
		lob := compaction.NewLOBCompactionContext()
		lob.ForceRewriteAllAcrossPartitionBases(fields)
		base := storage.SegmentPartitionBasePath(params.StorageConfig.GetRootPath(), t.GetCollection(), partition)
		opts = append(opts, storage.WithTextColumnConfigs(lob.GetTextColumnConfigs(base,
			params.TextInlineThreshold, params.TextMaxLobFileBytes, params.TextFlushThresholdBytes)))
	}
	segments, logs := t.plan.PreAllocatedSegmentIDs, t.plan.PreAllocatedLogIDs
	alloc := NewCompactionAllocator(allocator.NewLocalAllocator(segments.Begin, segments.End), allocator.NewLocalAllocator(logs.Begin, logs.End))
	return NewMultiSegmentWriter(t.ctx, t.binlogIO, alloc, math.MaxInt64, schema, params, t.plan.TotalRows,
		partition, t.GetCollection(), t.GetChannelName(), 4096, opts...)
}

func (t *materializedViewBackfillTask) project(p *materializedview.HistoryProjector, target *schemapb.CollectionSchema, writer *MultiSegmentWriter) (int64, error) {
	base := t.plan.SegmentBinlogs[0]
	reader, err := t.openBase(base, p.SourceSchema())
	if err != nil {
		return 0, err
	}
	var rows int64
	err = readBackfillRecords(t.ctx, reader, t.plan.TotalRows, func(rec storage.Record) error {
		out, err := p.ProjectRecord(rec, base.CommitTimestamp, t.plan.PreAllocatedSegmentIDs.Begin)
		if err != nil || out.NumRows == 0 {
			return err
		}
		if err := writeProjectedBatch(out, target, writer); err != nil {
			return err
		}
		rows += int64(out.NumRows)
		return nil
	})
	return rows, err
}

func writeProjectedBatch(batch *msgpb.InsertRequest, target *schemapb.CollectionSchema, writer *MultiSegmentWriter) error {
	data, err := storage.ColumnBasedInsertMsgToInsertData(&msgstream.InsertMsg{InsertRequest: batch}, target)
	if err != nil {
		return err
	}
	reader, err := storage.NewInsertDataRecordReader(data, target)
	if err != nil {
		return err
	}
	defer reader.Close()
	rec, err := reader.Next()
	if err != nil {
		return err
	}
	return writer.Write(rec)
}

func (t *materializedViewBackfillTask) finishSegment(s *datapb.CompactionSegment, partition int64) error {
	root := t.GetStorageConfig().GetRootPath()
	if s.SegmentID != t.plan.PreAllocatedSegmentIDs.Begin || s.Channel != t.GetChannelName() || len(s.InsertLogs) == 0 {
		return merr.WrapErrDataIntegrityMsg("invalid materialized view output segment %d", s.SegmentID)
	}
	if s.StorageVersion == storage.StorageV3 {
		base, version, err := packed.UnmarshalManifestPath(s.Manifest)
		if err != nil || version <= packed.ManifestEarliest || base != storage.SegmentManifestBasePath(root, t.GetCollection(), partition, s.SegmentID) {
			return merr.WrapErrDataIntegrityMsg("invalid target manifest for segment %d", s.SegmentID)
		}
		// Stats are embedded in the manifest.
		s.Field2StatslogPaths = nil
	} else if s.Manifest != "" {
		return merr.WrapErrDataIntegrityMsg("unexpected manifest for unversioned segment %d", s.SegmentID)
	}
	for kind, groups := range map[storage.BinlogType][]*datapb.FieldBinlog{
		storage.InsertBinlog: s.InsertLogs, storage.StatsBinlog: s.Field2StatslogPaths, storage.BM25Binlog: s.Bm25Logs,
	} {
		for _, group := range groups {
			if len(group.GetBinlogs()) == 0 {
				return merr.WrapErrDataIntegrityMsg("empty output log group for segment %d", s.SegmentID)
			}
			for _, log := range group.GetBinlogs() {
				id, err := binlog.GetLogIDFromBingLogPath(log.GetLogPath())
				if err != nil {
					return err
				}
				expected, err := binlog.BuildLogPathWithRootPath(root, kind, t.GetCollection(), partition, s.SegmentID, group.FieldID, id)
				if err != nil {
					return err
				}
				// V3 uses synthetic column-group IDs. The manifest locates its physical files.
				if log.LogPath != expected || (s.StorageVersion != storage.StorageV3 && (id < t.plan.PreAllocatedLogIDs.Begin || id >= t.plan.PreAllocatedLogIDs.End)) {
					return merr.WrapErrDataIntegrityMsg("unexpected log for materialized view segment %d", s.SegmentID)
				}
			}
		}
	}
	return binlog.CompressCompactionBinlogs([]*datapb.CompactionSegment{s})
}
