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
	"math/bits"
	"slices"
	"sync"
	"time"

	"github.com/bits-and-blooms/bitset"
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
	writer  storage.RecordWriter
	log     *datapb.Binlog
	publish bool
}

func (t *LevelZeroCompactionTask) newDeltaLog(segment *datapb.CompactionSegmentBinlogs) (*datapb.Binlog, error) {
	logID, err := t.allocator.AllocOne()
	if err != nil {
		return nil, err
	}
	var path string
	if segment.GetManifest() != "" {
		basePath, _, err := packed.UnmarshalManifestPath(segment.GetManifest())
		if err != nil {
			return nil, err
		}
		path = metautil.BuildDeltaLogPathV3(basePath, logID)
	} else {
		path = metautil.BuildDeltaLogPath(t.compactionParams.StorageConfig.GetRootPath(),
			segment.GetCollectionID(), segment.GetPartitionID(), segment.GetSegmentID(), logID)
	}
	return &datapb.Binlog{LogID: logID, LogPath: path, TimestampFrom: math.MaxUint64}, nil
}

func (t *LevelZeroCompactionTask) openOutput(ctx context.Context, segment *datapb.CompactionSegmentBinlogs, pkType schemapb.DataType, budget int64) (*l0Output, error) {
	log, err := t.newDeltaLog(segment)
	if err != nil {
		return nil, err
	}
	version := storage.StorageV1
	if segment.GetManifest() != "" {
		version = storage.StorageV2
	}
	out := &l0Output{log: log}
	path, logID := log.LogPath, log.LogID
	// Legacy Close calls the uploader even during error cleanup.
	upload := func(_ context.Context, kvs map[string][]byte) error {
		if !out.publish {
			return nil
		}
		out.log.LogSize = int64(len(kvs[path]))
		return t.Upload(ctx, kvs)
	}
	writer, err := storage.NewDeltalogWriter(ctx, segment.GetCollectionID(), segment.GetPartitionID(), segment.GetSegmentID(),
		logID, pkType, path, storage.WithUploader(upload), storage.WithStorageConfig(t.compactionParams.StorageConfig),
		storage.WithVersion(version), storage.WithBufferSize(budget), storage.WithPluginContext(t.pluginContext))
	if err != nil {
		return nil, err
	}
	out.writer = writer
	return out, nil
}

// A target owns at most one deltalog per operation across all input batches.
type l0Target struct {
	input   *datapb.CompactionSegmentBinlogs
	result  *datapb.CompactionSegment
	out     *l0Output
	update  *l0UpdateOutput
	buffer  storage.OutputBuffer
	commits storage.OutputCommits[struct{}]
}

func (out *l0Output) add(rows int64, from, to uint64) {
	out.log.EntriesNum += rows
	out.log.TimestampFrom = min(out.log.TimestampFrom, from)
	out.log.TimestampTo = max(out.log.TimestampTo, to)
}

func (target *l0Target) finish() error {
	out := target.out
	target.out = nil
	if target.input.GetManifest() == "" {
		// Legacy Close starts the upload. Track it even if the response is lost.
		field := target.result.Deltalogs[0]
		field.Binlogs = append(field.Binlogs, out.log)
	}
	out.publish = true
	if err := out.writer.Close(); err != nil {
		return err
	}
	target.result.NumOfRows = out.log.EntriesNum
	out.log.MemorySize = int64(out.writer.GetWrittenUncompressed())
	// Packed deltalogs have one column group. Close records its file size.
	if packed, ok := out.writer.(interface {
		GetColumnGroupWrittenCompressed(typeutil.UniqueID) uint64
	}); ok {
		out.log.LogSize = int64(packed.GetColumnGroupWrittenCompressed(0))
	}
	return nil
}

// Packed Close can publish a file even after a failed scan. Drain all writers
// before removing this plan's unpublished delta files from the target segments.
func (t *LevelZeroCompactionTask) discardOutputs(ctx context.Context, outputs []l0Target) {
	var paths []string
	for i := range outputs {
		target := &outputs[i]
		_, _ = target.commits.Wait()
		target.buffer.Release()
		target.discardWriter()
		if target.update != nil {
			target.update.close()
		}
		for _, field := range target.result.GetDeltalogs() {
			for _, binlog := range field.GetBinlogs() {
				paths = append(paths, binlog.GetLogPath())
			}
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
	scan l0Scan,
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
	plan := budget.Writers(scan.writerCount(targets), false)
	encrypted := t.pluginContext != nil || encryptedCompaction(t.plan)
	spill := storage.OutputSpill{Share: plan.Share, Encrypted: encrypted}
	closeSpill := sync.OnceFunc(spill.Close)
	defer closeSpill()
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

	scopes := scan.scopeFilters(targets, segmentBfs)
	var rows []int
	for part, read := range scan.deletes {
		var hits []l0BatchHits
		scope := scopes[part]
		if len(scope.indexes) == 0 {
			continue
		}
		err = read(pkField.GetDataType(), func(batch *storage.DeleteBatch) error {
			hits, err = t.applyBFInParallel(ctx, batch.Pks, scope.filters, hits)
			if err != nil {
				return err
			}
			for _, i := range scope.indexes {
				target := &outputs[i]
				id := target.input.GetSegmentID()
				rows = rows[:0]
				for _, group := range hits {
					mask := group.Segment2Hits[id]
					for j, word := range mask.Bytes() {
						for word != 0 {
							rows = append(rows, group.StartIdx+j*64+bits.TrailingZeros64(word))
							word &= word - 1
						}
					}
				}
				if len(rows) == 0 {
					continue
				}
				if target.result == nil {
					target.result = &datapb.CompactionSegment{
						SegmentID: id, Channel: t.plan.GetChannel(), Deltalogs: []*datapb.FieldBinlog{{}},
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
	}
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
	if len(scan.updates) > 0 {
		// DELETE replay has joined all writers. Reclaim its scratch space before staging UPDATEs.
		closeSpill()
		for i := range outputs {
			outputs[i].buffer = storage.OutputBuffer{}
		}
		if err := t.writeUpdates(ctx, scan, scopes, outputs, plan, budget.ReadBatchBytes(1)); err != nil {
			return nil, err
		}
	}
	results := make([]*datapb.CompactionSegment, len(outputs))
	for i := range outputs {
		target := &outputs[i]
		if target.result == nil {
			// A checked target advances its replay cursor even with no hits.
			results[i] = &datapb.CompactionSegment{SegmentID: target.input.GetSegmentID()}
			continue
		}
		target.result.Stats = buildCompactionOutputStats(nil, target.result.Deltalogs, nil, 0)
		results[i] = target.result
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
	out, err := t.openOutput(ctx, target.input, pkType, share)
	if err != nil {
		return err
	}
	target.out = out
	if target.input.GetManifest() != "" {
		// Packed writers can create a partial file before finish.
		field := target.result.Deltalogs[0]
		field.Binlogs = append(field.Binlogs, out.log)
	}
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
	scratch      []bool
	Segment2Hits map[int64]bitset.BitSet
}

// Each probe group reuses one bool slice across targets. Only the packed
// results need to survive until all groups have finished probing.
func packL0Hits(prev bitset.BitSet, matches []bool) bitset.BitSet {
	if prev.Len() != uint(len(matches)) {
		n := (len(matches) + 63) / 64
		words := slices.Grow(prev.Bytes()[:0], n)[:n]
		prev = *bitset.FromWithLength(uint(len(matches)), words)
	}
	words := prev.Bytes()
	clear(words)
	for i, hit := range matches {
		if hit {
			words[i/64] |= 1 << (i % 64)
		}
	}
	return prev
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
				batch.Segment2Hits = make(map[int64]bitset.BitSet, len(filters))
			}
			batch.scratch = slices.Grow(batch.scratch[:0], batch.cache.Size())[:batch.cache.Size()]
			for id, bf := range filters {
				clear(batch.scratch)
				matches := bf.BatchPkExistWithHits(&batch.cache, batch.scratch)
				batch.Segment2Hits[id] = packL0Hits(batch.Segment2Hits[id], matches)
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
	scan, err := t.planScan(ctx, l0Segments, targetSegments, budget)
	if err != nil {
		return nil, err
	}
	active := targetSegments
	var skipped []*datapb.CompactionSegment
	if len(scan.updates) > 0 {
		active = lo.Filter(targetSegments, func(target *datapb.CompactionSegmentBinlogs, _ int) bool {
			if scan.hasDeletes(target.GetPartitionID()) || scan.schemas[target.GetPartitionID()] != nil {
				return true
			}
			// All applicable fields were dropped. Still validate every input below.
			skipped = append(skipped, &datapb.CompactionSegment{SegmentID: target.GetSegmentID()})
			return false
		})
	}
	var segmentBFs map[int64]*pkoracle.BloomFilterSet
	if len(active) > 0 {
		segmentBFs, err = t.loadBF(ctx, active)
		if err != nil {
			return nil, err
		}
	}
	results, err := t.splitAndWrite(ctx, scan, segmentBFs, budget, active)
	if err != nil {
		return nil, err
	}
	results = append(results, skipped...)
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
			if len(paths) == 0 {
				err := merr.WrapErrDataIntegrityMsg(
					"L0 compaction target segment %d manifest %s missing bloom filter stats for primary field %d",
					segment.GetSegmentID(), segment.GetManifest(), pkField.GetFieldID())
				return nil, err
			}

			pkStats, err := compaction.LoadStatsFromPaths(ctx, t.cm, segment.GetSegmentID(), paths, pkField)
			if err != nil {
				mlog.Warn(ctx, "failed to load segment stats log",
					mlog.Int64("planID", t.plan.GetPlanID()),
					mlog.String("type", t.plan.GetType().String()),
					mlog.Int64("segmentID", segment.GetSegmentID()),
					mlog.Err(err))
				return nil, err
			}
			bf := pkoracle.NewBloomFilterSet(pkStats...)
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
