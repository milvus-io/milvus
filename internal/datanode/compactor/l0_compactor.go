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
	"cmp"
	"context"
	"math"
	"slices"
	"sync"
	"unsafe"

	"github.com/samber/lo"
	"go.opentelemetry.io/otel"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/flushcommon/io"
	"github.com/milvus-io/milvus/internal/flushcommon/metacache/pkoracle"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storage/deltacodec"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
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
	mlog.Info(context.TODO(), "L0 compaction", mlog.Duration("wait in queue elapse", t.tr.RecordSpan()))

	if !funcutil.CheckCtxValid(ctx) {
		mlog.Warn(context.TODO(), "compact wrong, task context done or timeout")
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
		mlog.Warn(context.TODO(), "compact wrong, not target sealed segments")
		// The plan is produced by datacoord, so a malformed plan is an internal
		// protocol violation, not user input.
		return nil, merr.WrapErrServiceInternalMsg("illegal compaction plan with empty target segments")
	}
	err = binlog.DecompressCompactionBinlogsWithRootPath(t.compactionParams.StorageConfig.GetRootPath(), l0Segments)
	if err != nil {
		mlog.Warn(context.TODO(), "DecompressCompactionBinlogs failed", mlog.Err(err))
		return nil, err
	}

	resultSegments, err := t.process(ctx, targetSegments, l0Segments)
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

	mlog.Info(context.TODO(), "L0 compaction finished", mlog.Duration("elapse", t.tr.ElapseSpan()))

	return result, nil
}

// A target needs both the stats paths and their size. Keep only those values
// from a V3 manifest so loading the batch does not have to reopen it.
type l0Target struct {
	*datapb.CompactionSegmentBinlogs
	paths   []string
	bfBytes int64
}

type l0ScopeBudget struct {
	deletes, updates uint64
	probeKeys        uint64
}

// Only one probe's hit masks are live at a time. Both output buffers may
// survive until the end of the batch, even across input files.
func (b l0ScopeBudget) targetBytes(all l0ScopeBudget, limit uint64) uint64 {
	return max(b.probeKeys, all.probeKeys) +
		min(b.deletes+all.deletes, limit) + min(b.updates+all.updates, limit)
}

func getMaxBatchSize(targets []l0Target, budgets map[int64]l0ScopeBudget, available, limit uint64) int {
	if maxBatch := paramtable.Get().DataNodeCfg.L0CompactionMaxBatchSize.GetAsInt(); maxBatch > 0 && len(targets) > maxBatch {
		targets = targets[:maxBatch]
	}
	all := budgets[common.AllPartitionsID]
	for i, target := range targets {
		// Unknown BF sizes are not free. Isolate them and allow a single
		// oversized target, as the output estimates assume every key hits.
		cost := budgets[target.GetPartitionID()].targetBytes(all, limit)
		if target.bfBytes <= 0 || cost > available || uint64(target.bfBytes) > available-cost {
			return max(i, 1)
		}
		available -= cost + uint64(target.bfBytes)
	}
	return len(targets)
}

// Each target owns two independent buffers for the lifetime of its input scan.
type l0Output struct {
	target      *datapb.CompactionSegmentBinlogs
	result      *datapb.CompactionSegment
	deletes     storage.DeleteData
	updates     storage.MutationDelta
	fields      map[int64]deltacodec.Field
	updateBytes int64
}

func newL0Output(target *datapb.CompactionSegmentBinlogs, channel string) *l0Output {
	return &l0Output{target: target, result: &datapb.CompactionSegment{SegmentID: target.GetSegmentID(), Channel: channel}}
}

func (out *l0Output) addLog(file *datapb.Binlog) {
	if len(out.result.Deltalogs) == 0 {
		out.result.Deltalogs = []*datapb.FieldBinlog{{}}
	}
	field := out.result.Deltalogs[0]
	field.Binlogs = append(field.Binlogs, file)
}

func (t *LevelZeroCompactionTask) distributeDeletes(ctx context.Context, data *storage.DeleteData, bfs map[int64]*pkoracle.BloomFilterSet, outputs map[int64]*l0Output, pkType schemapb.DataType) error {
	hits, err := t.applyBFInParallel(ctx, data.Pks, bfs)
	if err != nil {
		return err
	}
	for id, matches := range hits {
		out := outputs[id]
		for i, match := range matches {
			if !match {
				continue
			}
			out.deletes.Append(data.Pks[i], data.Tss[i])
			if uint64(out.deletes.Size()) >= t.compactionParams.BinLogMaxSize {
				if err := t.flushDeletes(ctx, out, pkType); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (t *LevelZeroCompactionTask) flushDeletes(ctx context.Context, out *l0Output, pkType schemapb.DataType) error {
	if out.deletes.RowCount == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	segment := out.target
	logID, err := t.allocator.AllocOne()
	if err != nil {
		return err
	}
	storageVersion := storage.StorageV1
	if segment.GetManifest() != "" {
		storageVersion = storage.StorageV2
	}
	path, err := t.deltaPath(segment, logID)
	if err != nil {
		return err
	}
	record, tsFrom, tsTo, err := storage.BuildDeleteRecord(out.deletes.Pks, out.deletes.Tss)
	if err != nil {
		return err
	}
	defer record.Release()
	writer, err := storage.NewDeltalogWriter(ctx,
		segment.GetCollectionID(), segment.GetPartitionID(), segment.GetSegmentID(),
		logID, pkType, path,
		storage.WithUploader(t.Upload),
		storage.WithStorageConfig(t.compactionParams.StorageConfig),
		storage.WithVersion(storageVersion),
	)
	if err != nil {
		return err
	}
	if err := writer.Write(record); err != nil {
		return err
	}
	if err := writer.Close(); err != nil {
		return err
	}
	file := &datapb.Binlog{
		LogID: logID, LogPath: path, MemorySize: int64(writer.GetWrittenUncompressed()),
		EntriesNum: out.deletes.RowCount, TimestampFrom: tsFrom, TimestampTo: tsTo,
	}
	if segment.GetManifest() == "" {
		file.LogSize = file.MemorySize
	}
	out.addLog(file)
	out.result.NumOfRows += out.deletes.RowCount
	out.deletes = storage.DeleteData{}
	return nil
}

// Workers fill disjoint ranges. Every target reuses the same hash locations
// for a batch and hits remain in PK order regardless of completion order.
func (t *LevelZeroCompactionTask) applyBFInParallel(ctx context.Context, pks []storage.PrimaryKey, bfs map[int64]*pkoracle.BloomFilterSet) (map[int64][]bool, error) {
	ctx, span := otel.Tracer(typeutil.DataNodeRole).Start(ctx, "L0Compact applyBFInParallel")
	defer span.End()
	batchSize := t.compactionParams.BloomFilterApplyBatchSize
	if batchSize <= 0 {
		return nil, merr.WrapErrServiceInternalMsg("invalid L0 Bloom filter batch size")
	}
	hits := make(map[int64][]bool, len(bfs))
	for id := range bfs {
		hits[id] = make([]bool, len(pks))
	}
	pool := io.GetBFApplyPool()
	var futures []*conc.Future[any]
	for start := 0; start < len(pks); start += batchSize {
		end := min(len(pks), start+batchSize)
		futures = append(futures, pool.Submit(func() (any, error) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			locations := storage.NewBatchLocationsCache(pks[start:end])
			for id, bf := range bfs {
				bf.BatchPkExistWithHits(locations, hits[id][start:end])
			}
			return nil, nil
		}))
	}
	return hits, conc.BlockOnAll(futures...)
}

func (t *LevelZeroCompactionTask) process(ctx context.Context, targetSegments []*datapb.CompactionSegmentBinlogs,
	l0Segments []*datapb.CompactionSegmentBinlogs,
) ([]*datapb.CompactionSegment, error) {
	_, span := otel.Tracer(typeutil.DataNodeRole).Start(ctx, "L0Compact process")
	defer span.End()

	pkField, err := typeutil.GetPrimaryFieldSchema(t.plan.GetSchema())
	if err != nil {
		return nil, err
	}
	plugin, err := hookutil.GetCPluginContext(t.plan.GetPluginContext(), t.GetCollection())
	if err != nil {
		return nil, err
	}
	if t.compactionParams.BinLogMaxSize == 0 {
		return nil, merr.WrapErrServiceInternalMsg("invalid L0 binlog size threshold")
	}
	memLimit := float64(hardware.GetFreeMemoryCount()) * paramtable.Get().DataNodeCfg.L0BatchMemoryRatio.GetAsFloat()
	var inputBytes int64
	for _, source := range l0Segments {
		inputBytes += compaction.L0DeltaMemorySize(source.GetDeltalogs())
	}
	if float64(inputBytes) > memLimit {
		return nil, merr.Wrapf(merr.ErrServiceMemoryLimitExceeded, "L0 inputs require %d bytes, limit %.0f", inputBytes, memLimit)
	}

	deletes, updates, err := t.loadDeltas(ctx, l0Segments, pkField.GetDataType(), plugin)
	if err != nil {
		return nil, err
	}
	// Charge decoded inputs once for the whole task. A legacy DELETE may
	// have only a compressed log size in its metadata.
	budgets := make(map[int64]l0ScopeBudget, len(deletes))
	var resident uint64
	for part, data := range deletes {
		if len(data.Pks) == 0 {
			continue
		}
		size := uint64(data.Size())
		resident += size
		budgets[part] = l0ScopeBudget{deletes: size, probeKeys: uint64(len(data.Pks))}
	}
	for _, d := range updates {
		b := budgets[d.Layout.PartitionID]
		b.updates += uint64(d.bytes)
		b.probeKeys = max(b.probeKeys, uint64(len(d.keys)))
		budgets[d.Layout.PartitionID] = b
		resident += uint64(d.bytes) + uint64(len(d.keys))*uint64(unsafe.Sizeof(storage.PrimaryKey(nil))) +
			uint64(len(d.offsets))*uint64(unsafe.Sizeof(int(0)))
	}
	results := make([]*datapb.CompactionSegment, 0, len(targetSegments))
	if _, all := budgets[common.AllPartitionsID]; !all {
		// Dropped fields can leave a partition with no mutations to probe.
		targetSegments = lo.Filter(targetSegments, func(target *datapb.CompactionSegmentBinlogs, _ int) bool {
			if _, ok := budgets[target.GetPartitionID()]; ok {
				return true
			}
			results = append(results, &datapb.CompactionSegment{
				SegmentID: target.GetSegmentID(), Channel: t.plan.GetChannel(),
				Stats: buildCompactionOutputStats(nil, nil, nil, 0),
			})
			return false
		})
		if len(targetSegments) == 0 {
			return results, nil
		}
	}
	if float64(resident) >= memLimit {
		return nil, merr.Wrapf(merr.ErrServiceMemoryLimitExceeded, "decoded L0 inputs require %d bytes, limit %.0f", resident, memLimit)
	}
	targets, err := t.resolveTargets(ctx, targetSegments, pkField.GetFieldID())
	if err != nil {
		return nil, err
	}
	available := uint64(memLimit) - resident
	for len(targets) > 0 {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		n := getMaxBatchSize(targets, budgets, available, t.compactionParams.BinLogMaxSize)
		batch := targets[:n]
		targets = targets[n:]
		bfs, err := t.loadBF(ctx, batch)
		if err != nil {
			return nil, err
		}
		outputs := make(map[int64]*l0Output, len(batch))
		scoped := map[int64]map[int64]*pkoracle.BloomFilterSet{common.AllPartitionsID: bfs}
		for _, target := range batch {
			id, part := target.GetSegmentID(), target.GetPartitionID()
			outputs[id] = newL0Output(target.CompactionSegmentBinlogs, t.plan.GetChannel())
			if scoped[part] == nil {
				scoped[part] = make(map[int64]*pkoracle.BloomFilterSet)
			}
			scoped[part][id] = bfs[id]
		}
		for part, filters := range scoped {
			if data := deletes[part]; data != nil {
				if err := t.distributeDeletes(ctx, data, filters, outputs, pkField.GetDataType()); err != nil {
					return nil, err
				}
			}
		}
		for _, d := range updates {
			if filters := scoped[d.Layout.PartitionID]; len(filters) > 0 {
				if err := t.distributeUpdates(ctx, d, filters, outputs, plugin); err != nil {
					return nil, err
				}
			}
		}
		for _, target := range batch {
			out := outputs[target.GetSegmentID()]
			if err := t.flushDeletes(ctx, out, pkField.GetDataType()); err != nil {
				return nil, err
			}
			if err := t.flushUpdates(ctx, out, plugin); err != nil {
				return nil, err
			}
			out.result.Stats = buildCompactionOutputStats(nil, out.result.Deltalogs, nil, 0)
			results = append(results, out.result)
		}
	}
	return results, nil
}

func (t *LevelZeroCompactionTask) loadDeltas(ctx context.Context, l0Segments []*datapb.CompactionSegmentBinlogs, pkType schemapb.DataType, plugin *indexcgopb.StoragePluginContext) (map[int64]*storage.DeleteData, []*l0UpdateBatch, error) {
	// Read the selected prefix once. Keep UPDATE batches in plan order even
	// when private and ALL_PARTITIONS files feed the same output buffer.
	deleteSources := make(map[int64][]*datapb.CompactionSegmentBinlogs)
	var updates []*l0UpdateBatch
	for _, source := range l0Segments {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		part := source.GetPartitionID()

		var files []*datapb.Binlog
		hasUpdates := false
		for _, field := range source.GetDeltalogs() {
			for _, file := range field.GetBinlogs() {
				if file.GetUpdateKeys() <= 0 {
					files = append(files, file)
					continue
				}
				hasUpdates = true
				scope := deltacodec.Layout{CollectionID: source.GetCollectionID(), VChannel: t.plan.GetChannel(), PartitionID: part, PKType: pkType}
				err := storage.ReadMutationDelta(ctx, file, scope, t.plan.GetSchema(), t.compactionParams.StorageConfig, plugin, func(d storage.MutationDelta) error {
					updates = append(updates, prepareL0Updates(d))
					return nil
				})
				if err != nil {
					return nil, nil, err
				}
			}
		}
		if !hasUpdates {
			deleteSources[part] = append(deleteSources[part], source)
		} else if len(files) > 0 {
			deleteSources[part] = append(deleteSources[part], &datapb.CompactionSegmentBinlogs{Deltalogs: []*datapb.FieldBinlog{{Binlogs: files}}})
		}
	}
	deletes := make(map[int64]*storage.DeleteData, len(deleteSources))

	for part, sources := range deleteSources {
		data, err := compaction.ComposeDeleteDataFromSegments(ctx, pkType, sources,
			storage.WithDownloader(t.Download), storage.WithStorageConfig(t.compactionParams.StorageConfig))
		if err != nil {
			return nil, nil, err
		}
		deletes[part] = data
	}
	return deletes, updates, nil
}

// An UPDATE batch is shared across all target BF batches. Keep the row
// boundaries so fan-out only projects keys, never duplicates assignments.
type l0UpdateBatch struct {
	storage.MutationDelta
	keys    []storage.PrimaryKey
	offsets []int
	fields  map[int64]deltacodec.Field
	bytes   int64
}

func prepareL0Updates(d storage.MutationDelta) *l0UpdateBatch {
	b := &l0UpdateBatch{
		MutationDelta: d,
		bytes:         d.MemorySize(),
		offsets:       make([]int, len(d.Rows)+1),
		fields:        make(map[int64]deltacodec.Field, len(d.Layout.Fields)),
	}
	for _, f := range d.Layout.Fields {
		b.fields[f.ID] = f
	}
	for i, row := range d.Rows {
		b.offsets[i+1] = b.offsets[i] + typeutil.GetSizeOfIDs(row.PrimaryKeys)
	}
	b.keys = make([]storage.PrimaryKey, 0, b.offsets[len(d.Rows)])
	for i, row := range d.Rows {
		for _, pk := range row.PrimaryKeys.GetIntId().GetData() {
			b.keys = append(b.keys, storage.NewInt64PrimaryKey(pk))
		}
		// Decode already copied strings out of Arrow, so the BF keys can own them directly.
		for _, pk := range row.PrimaryKeys.GetStrId().GetData() {
			b.keys = append(b.keys, &storage.VarCharPrimaryKey{Value: pk})
		}
		b.Rows[i].PrimaryKeys = nil
	}
	return b
}

func (t *LevelZeroCompactionTask) distributeUpdates(ctx context.Context, d *l0UpdateBatch, bfs map[int64]*pkoracle.BloomFilterSet, outputs map[int64]*l0Output, plugin *indexcgopb.StoragePluginContext) error {
	hits, err := t.applyBFInParallel(ctx, d.keys, bfs)
	if err != nil {
		return err
	}
	var matched []storage.PrimaryKey
	for id, matches := range hits {
		if err := ctx.Err(); err != nil {
			return err
		}
		out := outputs[id]
		for i, row := range d.Rows {
			matched = matched[:0]
			for j := d.offsets[i]; j < d.offsets[i+1]; j++ {
				if matches[j] {
					matched = append(matched, d.keys[j])
				}
			}
			if len(matched) == 0 {
				continue
			}
			if len(out.updates.Rows) == 0 {
				out.updates.Layout = d.Layout
				out.updates.Layout.PartitionID = out.target.GetPartitionID()
				out.updates.Layout.Fields = nil
				out.fields = make(map[int64]deltacodec.Field)
			}
			for _, a := range row.Assignments {
				out.fields[a.GetFieldId()] = d.fields[a.GetFieldId()]
			}
			row.PrimaryKeys = storage.ParsePrimaryKeys2IDs(matched)
			out.updates.Rows = append(out.updates.Rows, row)
			out.updateBytes += row.MemorySize()
			if uint64(out.updateBytes) >= t.compactionParams.BinLogMaxSize {
				if err := t.flushUpdates(ctx, out, plugin); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (t *LevelZeroCompactionTask) flushUpdates(ctx context.Context, out *l0Output, plugin *indexcgopb.StoragePluginContext) error {
	if len(out.updates.Rows) == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	id, err := t.allocator.AllocOne()
	if err != nil {
		return err
	}
	path, err := t.deltaPath(out.target, id)
	if err != nil {
		return err
	}
	layout := &out.updates.Layout
	for _, f := range out.fields {
		layout.Fields = append(layout.Fields, f)
	}
	slices.SortFunc(layout.Fields, func(a, b deltacodec.Field) int { return cmp.Compare(a.ID, b.ID) })
	from, to := uint64(math.MaxUint64), uint64(0)
	var count int64
	for _, row := range out.updates.Rows {
		from = min(from, row.TimeTick)
		to = max(to, row.TimeTick)
		count += int64(typeutil.GetSizeOfIDs(row.PrimaryKeys))
	}
	size, err := storage.WriteMutationDelta(ctx, path, out.updates, t.compactionParams.StorageConfig, plugin)
	if err != nil {
		return err
	}
	out.addLog(&datapb.Binlog{
		LogID: id, LogPath: path, LogSize: size, MemorySize: out.updateBytes,
		EntriesNum: int64(len(out.updates.Rows)), UpdateKeys: count, TimestampFrom: from, TimestampTo: to,
	})
	out.updates = storage.MutationDelta{}
	out.updateBytes = 0
	out.fields = nil
	return nil
}

func (t *LevelZeroCompactionTask) deltaPath(segment *datapb.CompactionSegmentBinlogs, id int64) (string, error) {
	if segment.GetManifest() != "" {
		base, _, err := packed.UnmarshalManifestPath(segment.GetManifest())
		if err != nil {
			return "", err
		}
		return metautil.BuildDeltaLogPathV3(base, id), nil
	}
	return metautil.BuildDeltaLogPath(t.compactionParams.StorageConfig.GetRootPath(), segment.GetCollectionID(), segment.GetPartitionID(), segment.GetSegmentID(), id), nil
}

func (t *LevelZeroCompactionTask) resolveTargets(ctx context.Context, segments []*datapb.CompactionSegmentBinlogs, pkID int64) ([]l0Target, error) {
	targets := make([]l0Target, len(segments))
	var futures []*conc.Future[any]
	for i, segment := range segments {
		target := &targets[i]
		target.CompactionSegmentBinlogs = segment
		if segment.GetManifest() == "" {
			// V2 carries the stats metadata in the plan.
			resolver := packed.NewStatsResolver("", nil).WithStatslogs(segment.GetField2StatslogPaths())
			size, err := resolver.BloomFilterMemorySize(ctx, pkID)
			if err != nil {
				conc.BlockOnAll(futures...)
				return nil, err
			}
			if size > 0 {
				target.bfBytes = size
			} else {
				for _, field := range segment.GetField2StatslogPaths() {
					if field.GetFieldID() == pkID {
						for _, file := range field.GetBinlogs() {
							target.bfBytes += file.GetLogSize()
						}
					}
				}
			}
			continue
		}
		futures = append(futures, io.GetOrCreateStatsPool().Submit(func() (any, error) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			resolver := packed.NewStatsResolver(segment.GetManifest(), t.compactionParams.StorageConfig)
			var err error
			target.paths, err = resolver.BloomFilterPaths(ctx, pkID)
			if err != nil {
				return nil, err
			}
			target.bfBytes, err = resolver.BloomFilterMemorySize(ctx, pkID)
			return nil, err
		}))
	}
	return targets, conc.BlockOnAll(futures...)
}

func (t *LevelZeroCompactionTask) loadBF(ctx context.Context, targets []l0Target) (map[int64]*pkoracle.BloomFilterSet, error) {
	_, span := otel.Tracer(typeutil.DataNodeRole).Start(ctx, "L0Compact loadBF")
	defer span.End()

	pkField, err := typeutil.GetPrimaryFieldSchema(t.plan.GetSchema())
	if err != nil {
		return nil, err
	}
	var (
		futures = make([]*conc.Future[any], 0, len(targets))
		pool    = io.GetOrCreateStatsPool()
		mu      sync.Mutex
		bfs     = make(map[int64]*pkoracle.BloomFilterSet, len(targets))
	)

	for i := range targets {
		segment := &targets[i]
		future := pool.Submit(func() (any, error) {
			paths := segment.paths
			if segment.GetManifest() == "" {
				err := binlog.DecompressBinLogWithRootPath(t.compactionParams.StorageConfig.GetRootPath(),
					storage.StatsBinlog, segment.GetCollectionID(), segment.GetPartitionID(), segment.GetSegmentID(), segment.GetField2StatslogPaths())
				if err != nil {
					return nil, err
				}
				resolver := packed.NewStatsResolver("", nil).WithStatslogs(segment.GetField2StatslogPaths())
				paths, err = resolver.BloomFilterPaths(ctx, pkField.GetFieldID())
				if err != nil {
					return nil, err
				}
			}
			if len(paths) == 0 {
				err := merr.WrapErrDataIntegrityMsg(
					"L0 compaction target segment %d manifest %s missing bloom filter stats for primary field %d",
					segment.GetSegmentID(), segment.GetManifest(), pkField.GetFieldID())
				return err, err
			}

			pkStats, err := compaction.LoadStatsFromPaths(ctx, t.cm, segment.GetSegmentID(), paths, pkField)
			if err != nil {
				mlog.Warn(ctx, "failed to load segment stats log",
					mlog.Int64("planID", t.plan.GetPlanID()),
					mlog.String("type", t.plan.GetType().String()),
					mlog.Int64("segmentID", segment.GetSegmentID()),
					mlog.Err(err))
				return err, err
			}
			bf := pkoracle.NewBloomFilterSet(pkStats...)
			mu.Lock()
			defer mu.Unlock()
			bfs[segment.GetSegmentID()] = bf
			return nil, nil
		})
		futures = append(futures, future)
	}

	return bfs, conc.BlockOnAll(futures...)
}

func (t *LevelZeroCompactionTask) GetSlotUsage() int64 {
	return t.plan.GetSlotUsage()
}

func (t *LevelZeroCompactionTask) GetStorageConfig() *indexpb.StorageConfig {
	return t.compactionParams.StorageConfig
}
