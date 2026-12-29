// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package compactor

import (
	"context"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/samber/lo"
	"go.opentelemetry.io/otel"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/datanode/taskcost"
	"github.com/milvus-io/milvus/internal/flushcommon/io"
	"github.com/milvus-io/milvus/internal/flushcommon/metacache/pkoracle"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/storagev2"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type LevelZeroCompactionTask struct {
	io.BinlogIO
	allocator allocator.Interface
	cm        storage.ChunkManager

	plan *datapb.CompactionPlan

	ctx    context.Context
	cancel context.CancelFunc

	done chan struct{}
	tr   *timerecord.TimeRecorder

	compactionParams compaction.Params
	pluginContext    *indexcgopb.StoragePluginContext
}

// make sure compactionTask implements compactor interface
var _ Compactor = (*LevelZeroCompactionTask)(nil)

func NewLevelZeroCompactionTask(
	ctx context.Context,
	binlogIO io.BinlogIO,
	cm storage.ChunkManager,
	plan *datapb.CompactionPlan,
	compactionParams compaction.Params,
) *LevelZeroCompactionTask {
	ctx, cancel := context.WithCancel(ctx)
	alloc := allocator.NewLocalAllocator(plan.GetPreAllocatedLogIDs().GetBegin(), plan.GetPreAllocatedLogIDs().GetEnd())
	return &LevelZeroCompactionTask{
		ctx:    ctx,
		cancel: cancel,

		BinlogIO:         binlogIO,
		allocator:        alloc,
		cm:               cm,
		plan:             plan,
		tr:               timerecord.NewTimeRecorder("levelzero compaction"),
		done:             make(chan struct{}, 1),
		compactionParams: compactionParams,
	}
}

func (t *LevelZeroCompactionTask) Complete() {
	t.done <- struct{}{}
}

func (t *LevelZeroCompactionTask) Stop() {
	t.cancel()
	<-t.done
}

func (t *LevelZeroCompactionTask) GetPlanID() typeutil.UniqueID {
	return t.plan.GetPlanID()
}

func (t *LevelZeroCompactionTask) GetChannelName() string {
	return t.plan.GetChannel()
}

func (t *LevelZeroCompactionTask) GetCompactionType() datapb.CompactionType {
	return t.plan.GetType()
}

func (t *LevelZeroCompactionTask) GetCollection() int64 {
	// The length of SegmentBinlogs is checked before task enqueueing.
	return t.plan.GetSegmentBinlogs()[0].GetCollectionID()
}

func (t *LevelZeroCompactionTask) Compact() (*datapb.CompactionPlanResult, error) {
	ctx, span := otel.Tracer(typeutil.DataNodeRole).Start(t.ctx, "L0Compact")
	defer span.End()
	mlog.Info(ctx, "L0 compaction", mlog.Duration("wait in queue elapse", t.tr.RecordSpan()))

	if !funcutil.CheckCtxValid(ctx) {
		mlog.Warn(ctx, "compact wrong, task context done or timeout")
		return nil, ctx.Err()
	}

	var err error
	l0Segments := lo.Filter(t.plan.GetSegmentBinlogs(), func(s *datapb.CompactionSegmentBinlogs, _ int) bool {
		return s.Level == datapb.SegmentLevel_L0
	})

	targetSegments := lo.Filter(t.plan.GetSegmentBinlogs(), func(s *datapb.CompactionSegmentBinlogs, _ int) bool {
		return s.Level != datapb.SegmentLevel_L0
	})
	if len(targetSegments) == 0 {
		mlog.Warn(ctx, "compact wrong, not target sealed segments")
		// The plan is produced by datacoord, so a malformed plan is an internal
		// protocol violation, not user input.
		return nil, merr.WrapErrServiceInternalMsg("illegal compaction plan with empty target segments")
	}
	t.pluginContext, err = hookutil.GetCPluginContext(t.plan.GetPluginContext(), t.GetCollection())
	if err != nil {
		return nil, err
	}
	err = binlog.DecompressCompactionBinlogsWithRootPath(t.compactionParams.StorageConfig.GetRootPath(), l0Segments)
	if err != nil {
		mlog.Warn(ctx, "DecompressCompactionBinlogs failed", mlog.Err(err))
		return nil, err
	}

	memorySize := t.plan.GetReadBasisBytes()
	if memorySize <= 0 {
		memorySize = 0
		for _, segment := range l0Segments {
			memorySize += taskcost.BinlogBytes(segment.GetDeltalogs())
		}
		for _, segment := range targetSegments {
			memorySize += taskcost.BinlogBytes(segment.GetField2StatslogPaths())
		}
	}
	resultSegments, err := t.process(ctx, memorySize, targetSegments, l0Segments)
	if err != nil {
		return nil, err
	}

	result := &datapb.CompactionPlanResult{
		PlanID:   t.plan.GetPlanID(),
		State:    datapb.CompactionTaskState_completed,
		Segments: resultSegments,
		Channel:  t.plan.GetChannel(),
		Type:     t.plan.GetType(),
	}

	mlog.Info(ctx, "L0 compaction finished", mlog.Duration("elapse", t.tr.ElapseSpan()))

	return result, nil
}

type l0Output struct {
	writer        storage.RecordWriter
	log           *datapb.ManifestDeltaLog
	publish       bool
	manifestDelta bool
}

func (t *LevelZeroCompactionTask) openOutput(ctx context.Context, target *l0Target, pkType schemapb.DataType, budget int64) (*l0Output, error) {
	segment := target.input
	logID, err := t.allocator.AllocOne()
	if err != nil {
		return nil, err
	}
	version := storage.StorageV1
	var path string
	if segment.GetManifest() != "" {
		version = storage.StorageV2
		basePath, _, err := packed.UnmarshalManifestPath(segment.GetManifest())
		if err != nil {
			return nil, err
		}
		path = metautil.BuildDeltaLogPathV3(basePath, logID)
		target.packedPath = path
	} else {
		path = metautil.BuildDeltaLogPath(t.compactionParams.StorageConfig.GetRootPath(),
			segment.GetCollectionID(), segment.GetPartitionID(), segment.GetSegmentID(), logID)
	}
	out := &l0Output{
		log: &datapb.ManifestDeltaLog{LogId: logID, Path: path, TimestampFrom: math.MaxUint64},
		manifestDelta: t.plan.GetEnableManifestDeltaLogs() && segment.GetStorageVersion() == storage.StorageV3 &&
			storagev2.HasCommittedManifestPath(segment.GetManifest()),
	}
	// Legacy Close calls the uploader even during error cleanup.
	upload := func(_ context.Context, kvs map[string][]byte) error {
		if !out.publish {
			return nil
		}
		out.log.LogSize = int64(len(kvs[path]))
		return t.Upload(ctx, kvs)
	}
	// Match flush so packed deltalogs remain readable without the plan's plugin context.
	writer, err := storage.NewDeltalogWriter(ctx, segment.GetCollectionID(), segment.GetPartitionID(), segment.GetSegmentID(),
		logID, pkType, path, storage.WithUploader(upload), storage.WithStorageConfig(t.compactionParams.StorageConfig),
		storage.WithVersion(version), storage.WithBufferSize(budget))
	if err != nil {
		return nil, err
	}
	out.writer = writer
	return out, nil
}

// Each nonempty target owns one deltalog across all input batches.
type l0Target struct {
	input  *datapb.CompactionSegmentBinlogs
	result *datapb.CompactionSegment
	out    *l0Output
	// Keep the path through Close, including a failed Close. Cleanup cannot
	// depend on a result that is populated only after a successful write.
	packedPath string
	buffer     storage.OutputBuffer
	commits    storage.OutputCommits[struct{}]
}

func (out *l0Output) add(rows int64, from, to uint64) {
	out.log.NumEntries += rows
	out.log.TimestampFrom = min(out.log.TimestampFrom, from)
	out.log.TimestampTo = max(out.log.TimestampTo, to)
}

func (target *l0Target) finish() error {
	out := target.out
	target.out = nil
	out.publish = true
	if err := out.writer.Close(); err != nil {
		return err
	}
	target.result.NumOfRows = out.log.NumEntries
	out.log.MemorySize = int64(out.writer.GetWrittenUncompressed())
	// Packed deltalogs have one column group. Close records its file size.
	if packed, ok := out.writer.(interface {
		GetColumnGroupWrittenCompressed(typeutil.UniqueID) uint64
	}); ok {
		out.log.LogSize = int64(packed.GetColumnGroupWrittenCompressed(0))
	}
	if out.manifestDelta {
		target.result.ManifestDelta = &datapb.SegmentManifestDelta{DeltaLogs: []*datapb.ManifestDeltaLog{out.log}}
	} else {
		target.result.Deltalogs = LegacyL0Deltalogs([]*datapb.ManifestDeltaLog{out.log})
	}
	target.result.Stats = &datapb.Statistics{
		DeltaBinlogCount:   1,
		DeleteNumRows:      out.log.NumEntries,
		DeltaBinlogSize:    out.log.MemorySize,
		DeltaTimestampFrom: out.log.TimestampFrom,
		DeltaTimestampTo:   out.log.TimestampTo,
	}
	return nil
}

// LegacyL0Deltalogs projects a completed L0 append into the wire format
// expected by older coordinators. Do not retain aliases to a cached result.
func LegacyL0Deltalogs(logs []*datapb.ManifestDeltaLog) []*datapb.FieldBinlog {
	if len(logs) == 0 {
		return nil
	}
	field := &datapb.FieldBinlog{Binlogs: make([]*datapb.Binlog, len(logs))}
	for i, log := range logs {
		field.Binlogs[i] = &datapb.Binlog{
			LogID: log.GetLogId(), LogPath: log.GetPath(), EntriesNum: log.GetNumEntries(),
			LogSize: log.GetLogSize(), MemorySize: log.GetMemorySize(),
			TimestampFrom: log.GetTimestampFrom(), TimestampTo: log.GetTimestampTo(),
		}
	}
	return []*datapb.FieldBinlog{field}
}

// Packed Close can publish a file even after a failed scan. Drain all writers
// before removing this plan's unpublished delta files from live V3 segments.
func (t *LevelZeroCompactionTask) discardOutputs(ctx context.Context, outputs []l0Target) {
	var paths []string
	for i := range outputs {
		target := &outputs[i]
		_, _ = target.commits.Wait()
		target.buffer.Release()
		target.discardWriter()
		if target.packedPath != "" {
			paths = append(paths, target.packedPath)
		}
	}
	if len(paths) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	if err := t.cm.MultiRemove(ctx, paths); err != nil {
		mlog.Warn(ctx, "failed to remove unpublished L0 deltalogs",
			mlog.Int64("planID", t.plan.GetPlanID()), mlog.Err(err))
	}
}

type deleteScan func(pkType schemapb.DataType, visit func(*storage.DeleteBatch) error) error

func (t *LevelZeroCompactionTask) splitAndWrite(
	ctx context.Context,
	scan deleteScan,
	segmentBfs map[int64]*pkoracle.BloomFilterSet,
	budget taskcost.Budget,
	targets []*datapb.CompactionSegmentBinlogs,
) ([]*datapb.CompactionSegment, error) {
	ctx, span := otel.Tracer(typeutil.DataNodeRole).Start(ctx, "L0Compact splitAndWrite")
	defer span.End()

	pkField, err := typeutil.GetPrimaryFieldSchema(t.plan.GetSchema())
	if err != nil {
		return nil, err
	}
	plan := budget.Writers(len(segmentBfs), false)
	encrypted := t.pluginContext != nil || encryptedCompaction(t.plan)
	spill := storage.OutputSpill{Share: plan.Share, Encrypted: encrypted}
	defer spill.Close()
	outputs := make([]l0Target, len(targets))
	for i, target := range targets {
		outputs[i].input = target
	}
	completed := false
	defer func() {
		if !completed {
			t.discardOutputs(ctx, outputs)
		}
	}()

	var rows []int
	var hits []l0BatchHits
	err = scan(pkField.GetDataType(), func(batch *storage.DeleteBatch) error {
		hits, err = t.applyBFInParallel(ctx, batch.Pks, segmentBfs, hits)
		if err != nil {
			return err
		}
		for i := range outputs {
			target := &outputs[i]
			id := target.input.GetSegmentID()
			rows = rows[:0]
			for _, group := range hits {
				for j, hit := range group.Segment2Hits[id] {
					if hit {
						rows = append(rows, group.StartIdx+j)
					}
				}
			}
			if len(rows) == 0 {
				continue
			}
			if target.result == nil {
				target.result = &datapb.CompactionSegment{
					SegmentID: id, Channel: t.plan.GetChannel(),
				}
			}
			if plan.Stage {
				err = target.bufferDeletes(ctx, batch, rows, &spill)
			} else {
				err = t.writeDirectDeletes(ctx, target, pkField.GetDataType(), batch, rows, plan.Share)
			}
			if err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	results := make([]*datapb.CompactionSegment, 0, len(targets))
	for i := range outputs {
		target := &outputs[i]
		if target.result == nil {
			continue
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if plan.Stage {
			err = target.buffer.Flush(&spill, nil)
		} else {
			err = target.commits.Seal(func() (struct{}, error) {
				return struct{}{}, target.finish()
			})
		}
		if err != nil {
			return nil, err
		}
		results = append(results, target.result)
	}
	for i := range outputs {
		if _, err := outputs[i].commits.Wait(); err != nil {
			return nil, err
		}
	}
	err = spill.ReplayWriters(ctx, plan.ReplayConcurrency(0), func(replay *storage.OutputReplay) error {
		for i := range outputs {
			target := &outputs[i]
			if target.result == nil {
				continue
			}
			if err := replay.Submit(func(ctx context.Context) error {
				defer target.discardWriter()
				if err := t.ensureOutput(ctx, target, pkField.GetDataType(), plan.Share); err != nil {
					return err
				}
				err := replay.ForEach(&target.buffer, func(input storage.OutputBatch) error {
					from, to, err := input.WriteDeletes(target.out.writer)
					if err != nil {
						return err
					}
					target.out.add(input.Rows, from, to)
					return nil
				})
				if err != nil {
					return err
				}
				return target.finish()
			}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	completed = true
	return results, nil
}

func (target *l0Target) bufferDeletes(ctx context.Context, batch *storage.DeleteBatch, rows []int,
	spill *storage.OutputSpill,
) error {
	for len(rows) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, size := storage.DeleteBatchSize(batch.Pks, rows, spill.Share-target.buffer.LogicalBytes)
		if err := target.buffer.Append(spill, size, func() (storage.Record, error) {
			return batch.SelectRecord(rows[:n], target.input.GetManifest() == "")
		}, nil); err != nil {
			return err
		}
		rows = rows[n:]
	}
	return nil
}

func (target *l0Target) discardWriter() {
	if target.out != nil {
		_ = target.out.writer.Close()
		target.out = nil
	}
}

func (t *LevelZeroCompactionTask) ensureOutput(ctx context.Context, target *l0Target, pkType schemapb.DataType, share int64) error {
	if target.out != nil {
		return nil
	}
	out, err := t.openOutput(ctx, target, pkType, share)
	if err != nil {
		return err
	}
	target.out = out
	return nil
}

func (t *LevelZeroCompactionTask) writeDirectDeletes(ctx context.Context, target *l0Target, pkType schemapb.DataType,
	batch *storage.DeleteBatch, rows []int, share int64,
) error {
	if err := t.ensureOutput(ctx, target, pkType, share); err != nil {
		return err
	}
	// Consume the selection while the scan still owns the source record.
	for len(rows) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, _ := storage.DeleteBatchSize(batch.Pks, rows, share)
		if err := batch.WriteSelected(target.out.writer, rows[:n]); err != nil {
			return err
		}
		from, to := uint64(math.MaxUint64), uint64(0)
		for _, row := range rows[:n] {
			from = min(from, batch.Tss[row])
			to = max(to, batch.Tss[row])
		}
		target.out.add(int64(n), from, to)
		rows = rows[n:]
	}
	return nil
}

type l0BatchHits struct {
	cache        storage.BatchLocationsCache
	StartIdx     int
	Segment2Hits map[int64][]bool
}

func (t *LevelZeroCompactionTask) applyBFInParallel(
	ctx context.Context,
	pks []storage.PrimaryKey,
	filters map[int64]*pkoracle.BloomFilterSet,
	hits []l0BatchHits,
) ([]l0BatchHits, error) {
	pool := io.GetBFApplyPool()
	size := max(1, t.compactionParams.BloomFilterApplyBatchSize)
	n := (len(pks)-1)/size + 1
	hits = slices.Grow(hits[:0], n)[:n]
	futures := make([]*conc.Future[any], 0, len(hits))
	for i := range hits {
		if ctx.Err() != nil {
			break
		}
		futures = append(futures, pool.Submit(func() (any, error) {
			start := i * size
			batch := &hits[i]
			batch.StartIdx = start
			batch.cache.Reset(pks[start:min(start+size, len(pks))])
			if batch.Segment2Hits == nil {
				batch.Segment2Hits = make(map[int64][]bool, len(filters))
			}
			for id, bf := range filters {
				matches := slices.Grow(batch.Segment2Hits[id][:0], batch.cache.Size())[:batch.cache.Size()]
				clear(matches)
				batch.Segment2Hits[id] = bf.BatchPkExistWithHits(&batch.cache, matches)
			}
			batch.cache.Reset(nil)
			return nil, nil
		}))
	}
	if err := conc.BlockOnAll(futures...); err != nil {
		return nil, err
	}
	return hits, ctx.Err()
}

func (t *LevelZeroCompactionTask) process(ctx context.Context, l0MemSize int64, targetSegments []*datapb.CompactionSegmentBinlogs,
	l0Segments []*datapb.CompactionSegmentBinlogs,
) ([]*datapb.CompactionSegment, error) {
	_, span := otel.Tracer(typeutil.DataNodeRole).Start(ctx, "L0Compact process")
	defer span.End()

	budget := taskcost.NewBudget(l0MemSize)
	mlog.Info(ctx, "L0 compaction process start")
	scan := func(pkType schemapb.DataType, visit func(*storage.DeleteBatch) error) error {
		return compaction.VisitDeleteBatches(ctx, pkType, l0Segments, visit,
			storage.WithBufferSize(budget.ReadBatchBytes(1)),
			storage.WithDownloader(t.Download),
			storage.WithPluginContext(t.pluginContext),
			storage.WithStorageConfig(t.compactionParams.StorageConfig))
	}
	segmentBFs, err := t.loadBF(ctx, targetSegments)
	if err != nil {
		return nil, err
	}
	results, err := t.splitAndWrite(ctx, scan, segmentBFs, budget, targetSegments)
	if err != nil {
		return nil, err
	}
	// Targets without a match must advance their replay cursor as well.
	for _, result := range results {
		delete(segmentBFs, result.GetSegmentID())
	}
	for _, target := range targetSegments {
		if _, noMatch := segmentBFs[target.GetSegmentID()]; noMatch {
			results = append(results, &datapb.CompactionSegment{SegmentID: target.GetSegmentID()})
		}
	}
	mlog.Info(ctx, "L0 compaction process done")
	return results, nil
}

func (t *LevelZeroCompactionTask) loadBF(ctx context.Context, targetSegments []*datapb.CompactionSegmentBinlogs,
) (map[int64]*pkoracle.BloomFilterSet, error) {
	ctx, span := otel.Tracer(typeutil.DataNodeRole).Start(ctx, "L0Compact loadBF")
	defer span.End()
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	pkField, err := typeutil.GetPrimaryFieldSchema(t.plan.GetSchema())
	if err != nil {
		return nil, err
	}

	var (
		futures = make([]*conc.Future[any], 0, len(targetSegments))
		pool    = io.GetOrCreateStatsPool()

		mu  = &sync.Mutex{}
		bfs = make(map[int64]*pkoracle.BloomFilterSet)
	)

	for _, segment := range targetSegments {
		if ctx.Err() != nil {
			break
		}
		future := pool.Submit(func() (_ any, loadErr error) {
			defer func() {
				if loadErr != nil {
					cancel(loadErr)
				}
			}()
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			// Decompress fills in LogPath from LogID for legacy segments; no-op for V3.
			err := binlog.DecompressBinLogWithRootPath(
				t.compactionParams.StorageConfig.GetRootPath(),
				storage.StatsBinlog,
				segment.GetCollectionID(),
				segment.GetPartitionID(),
				segment.GetSegmentID(),
				segment.GetField2StatslogPaths())
			if err != nil {
				mlog.Warn(ctx, "failed to decompress segment stats log",
					mlog.Int64("planID", t.plan.GetPlanID()),
					mlog.String("type", t.plan.GetType().String()),
					mlog.Err(err))
				return nil, err
			}

			resolver := packed.NewStatsResolver(segment.GetManifest(), t.compactionParams.StorageConfig).
				WithStatslogs(segment.GetField2StatslogPaths())
			paths, err := resolver.BloomFilterPaths(ctx, pkField.GetFieldID())
			if err != nil {
				return nil, err
			}
			if segment.GetManifest() != "" && len(paths) == 0 {
				err := merr.WrapErrDataIntegrityMsg(
					"L0 compaction target segment %d manifest %s missing bloom filter stats for primary field %d",
					segment.GetSegmentID(), segment.GetManifest(), pkField.GetFieldID())
				return nil, err
			}

			pks, err := compaction.LoadStatsFromPaths(ctx, t.cm, segment.GetSegmentID(), paths)
			if err != nil {
				mlog.Warn(ctx, "failed to load segment stats log",
					mlog.Int64("planID", t.plan.GetPlanID()),
					mlog.String("type", t.plan.GetType().String()),
					mlog.Int64("segmentID", segment.GetSegmentID()),
					mlog.Err(err))
				return nil, err
			}
			bf := pkoracle.NewBloomFilterSet(pks...)
			mu.Lock()
			defer mu.Unlock()
			bfs[segment.GetSegmentID()] = bf
			return nil, nil
		})
		futures = append(futures, future)
	}

	err = conc.BlockOnAll(futures...)
	if cause := context.Cause(ctx); cause != nil {
		return nil, cause
	}
	return bfs, err
}

func (t *LevelZeroCompactionTask) GetSlotUsage() int64 {
	return t.plan.GetSlotUsage()
}

func (t *LevelZeroCompactionTask) GetStorageConfig() *indexpb.StorageConfig {
	return t.compactionParams.StorageConfig
}
