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
	stdIo "io"
	"math"
	"slices"
	"strings"
	"sync"

	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"
	"google.golang.org/protobuf/proto"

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
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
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

// BatchSize refers to the L1/L2 segments count that in one batch, batchSize controls the expansion ratio
// of deltadata in memory.
func getMaxBatchSize(baseMemSize, memLimit float64) int {
	batchSize := 1
	if memLimit > baseMemSize {
		batchSize = int(memLimit / baseMemSize)
	}

	maxSizeLimit := paramtable.Get().DataNodeCfg.L0CompactionMaxBatchSize.GetAsInt()
	// Set batch size to maxSizeLimit if it is larger than maxSizeLimit.
	// When maxSizeLimit <= 0, it means no limit.
	if maxSizeLimit > 0 && batchSize > maxSizeLimit {
		return maxSizeLimit
	}

	return batchSize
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
	// Bound target fan-out by the read window and both per-target buffers.
	if t.compactionParams.BinLogMaxSize == 0 {
		return nil, merr.WrapErrServiceInternalMsg("invalid L0 binlog size threshold")
	}
	const readWindow = 32 * 1024 * 1024
	memLimit := float64(hardware.GetFreeMemoryCount()) * paramtable.Get().DataNodeCfg.L0BatchMemoryRatio.GetAsFloat()
	batchSize := getMaxBatchSize(readWindow+2*float64(t.compactionParams.BinLogMaxSize), memLimit)
	var results []*datapb.CompactionSegment
	for begin := 0; begin < len(targetSegments); begin += batchSize {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		batch := targetSegments[begin:min(begin+batchSize, len(targetSegments))]
		bfs, err := t.loadBF(ctx, batch)
		if err != nil {
			return nil, err
		}
		outputs := make(map[int64]*l0Output, len(batch))
		for _, target := range batch {
			outputs[target.GetSegmentID()] = newL0Output(target, t.plan.GetChannel())
		}
		for _, source := range l0Segments {
			scoped := make(map[int64]*pkoracle.BloomFilterSet)
			for _, target := range batch {
				if source.GetPartitionID() == common.AllPartitionsID || source.GetPartitionID() == target.GetPartitionID() {
					scoped[target.GetSegmentID()] = bfs[target.GetSegmentID()]
				}
			}
			if len(scoped) == 0 {
				continue
			}
			files := source.GetDeltalogs()
			version := storage.StorageV1
			if source.GetManifest() != "" {
				paths, err := packed.GetDeltaLogPathsFromManifest(source.GetManifest(), t.compactionParams.StorageConfig)
				if err != nil {
					return nil, err
				}
				logs := make([]*datapb.Binlog, 0, len(paths))
				for _, path := range paths {
					logs = append(logs, &datapb.Binlog{LogPath: path})
				}
				files = []*datapb.FieldBinlog{{Binlogs: logs}}
				version = storage.StorageV3
			}
			for _, field := range files {
				for _, file := range field.GetBinlogs() {
					if err := ctx.Err(); err != nil {
						return nil, err
					}
					if file.GetUpdateKeys() > 0 {
						scope := deltacodec.Layout{CollectionID: source.GetCollectionID(), VChannel: t.plan.GetChannel(), PartitionID: source.GetPartitionID(), PKType: pkField.GetDataType()}
						err = storage.ReadMutationDelta(ctx, file.GetLogPath(), scope, t.plan.GetSchema(), t.compactionParams.StorageConfig, plugin, func(d storage.MutationDelta) error {
							return t.distributeUpdates(ctx, d, scoped, outputs, plugin)
						})
					} else {
						err = t.visitDeletes(ctx, file.GetLogPath(), pkField.GetDataType(), version, func(d *storage.DeleteData) error {
							return t.distributeDeletes(ctx, d, scoped, outputs, pkField.GetDataType())
						})
					}
					if err != nil {
						return nil, err
					}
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

// visitDeletes keeps only one legacy file and one decoded batch alive at a time.
func (t *LevelZeroCompactionTask) visitDeletes(ctx context.Context, path string, pkType schemapb.DataType, version int64, visit func(*storage.DeleteData) error) error {
	r, err := storage.NewDeltalogReader(ctx, pkType, []string{path}, storage.WithDownloader(t.Download), storage.WithStorageConfig(t.compactionParams.StorageConfig), storage.WithVersion(version), storage.WithBufferSize(32*1024*1024))
	if err != nil {
		return err
	}
	defer r.Close()
	d := &storage.DeleteData{}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		rec, err := r.Next()
		if err == stdIo.EOF {
			if len(d.Pks) != 0 {
				return visit(d)
			}
			return nil
		}
		if err != nil {
			return err
		}
		for i := 0; i < rec.Len(); i++ {
			var pk storage.PrimaryKey
			if pkType == schemapb.DataType_Int64 {
				pk = storage.NewInt64PrimaryKey(rec.Column(0).(*array.Int64).Value(i))
			} else {
				pk = storage.NewVarCharPrimaryKey(strings.Clone(rec.Column(0).(*array.String).Value(i)))
			}
			d.Append(pk, uint64(rec.Column(1).(*array.Int64).Value(i)))
			if d.Size() >= 32*1024*1024 {
				if err := ctx.Err(); err != nil {
					return err
				}
				if err := visit(d); err != nil {
					return err
				}
				d = &storage.DeleteData{}
			}
		}
	}
}

func (t *LevelZeroCompactionTask) distributeUpdates(ctx context.Context, d storage.MutationDelta, bfs map[int64]*pkoracle.BloomFilterSet, outputs map[int64]*l0Output, plugin *indexcgopb.StoragePluginContext) error {
	// A BF batch can cut through a shared-assignment row. Keep row boundaries
	// so each target emits its matched keys with the assignments only once.
	offsets := make([]int, len(d.Rows)+1)
	var pks []storage.PrimaryKey
	for i, row := range d.Rows {
		pks = append(pks, storage.ParseIDs2PrimaryKeys(row.PrimaryKeys)...)
		offsets[i+1] = len(pks)
	}
	hits, err := t.applyBFInParallel(ctx, pks, bfs)
	if err != nil {
		return err
	}
	fields := make(map[int64]deltacodec.Field, len(d.Layout.Fields))
	for _, f := range d.Layout.Fields {
		fields[f.ID] = f
	}
	var matched []storage.PrimaryKey
	for id, matches := range hits {
		if err := ctx.Err(); err != nil {
			return err
		}
		out := outputs[id]
		for i, row := range d.Rows {
			matched = matched[:0]
			for j := offsets[i]; j < offsets[i+1]; j++ {
				if matches[j] {
					matched = append(matched, pks[j])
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
				out.fields[a.GetFieldId()] = fields[a.GetFieldId()]
			}
			row.PrimaryKeys = storage.ParsePrimaryKeys2IDs(matched)
			out.updates.Rows = append(out.updates.Rows, row)
			// Input MemorySize charges the protobuf UPDATE blocks, including
			// the shared assignments. Charge only the matched body here.
			out.updateBytes += int64(proto.Size(&messagespb.UpdateMessageBody{PrimaryKeys: row.PrimaryKeys, Assignments: row.Assignments}))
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

func (t *LevelZeroCompactionTask) loadBF(ctx context.Context, targetSegments []*datapb.CompactionSegmentBinlogs,
) (map[int64]*pkoracle.BloomFilterSet, error) {
	_, span := otel.Tracer(typeutil.DataNodeRole).Start(ctx, "L0Compact loadBF")
	defer span.End()

	var (
		futures = make([]*conc.Future[any], 0, len(targetSegments))
		pool    = io.GetOrCreateStatsPool()

		mu  = &sync.Mutex{}
		bfs = make(map[int64]*pkoracle.BloomFilterSet)
	)

	for _, segment := range targetSegments {
		segment := segment
		innerCtx := ctx
		future := pool.Submit(func() (any, error) {
			// Decompress fills in LogPath from LogID for legacy segments; no-op for V3.
			err := binlog.DecompressBinLogWithRootPath(
				t.compactionParams.StorageConfig.GetRootPath(),
				storage.StatsBinlog,
				segment.GetCollectionID(),
				segment.GetPartitionID(),
				segment.GetSegmentID(),
				segment.GetField2StatslogPaths())
			if err != nil {
				mlog.Warn(context.TODO(), "failed to decompress segment stats log",
					mlog.Int64("planID", t.plan.GetPlanID()),
					mlog.String("type", t.plan.GetType().String()),
					mlog.Err(err))
				return err, err
			}

			pkField, err := typeutil.GetPrimaryFieldSchema(t.plan.GetSchema())
			if err != nil {
				return err, err
			}

			resolver := packed.NewStatsResolver(segment.GetManifest(), t.compactionParams.StorageConfig).
				WithStatslogs(segment.GetField2StatslogPaths())
			paths, err := resolver.BloomFilterPaths(innerCtx, pkField.GetFieldID())
			if err != nil {
				return err, err
			}
			if len(paths) == 0 {
				err := merr.WrapErrDataIntegrityMsg(
					"L0 compaction target segment %d manifest %s missing bloom filter stats for primary field %d",
					segment.GetSegmentID(), segment.GetManifest(), pkField.GetFieldID())
				return err, err
			}

			pks, err := compaction.LoadStatsFromPaths(innerCtx, t.cm, segment.GetSegmentID(), paths)
			if err != nil {
				mlog.Warn(context.TODO(), "failed to load segment stats log",
					mlog.Int64("planID", t.plan.GetPlanID()),
					mlog.String("type", t.plan.GetType().String()),
					mlog.Int64("segmentID", segment.GetSegmentID()),
					mlog.Err(err))
				return err, err
			}
			bf := pkoracle.NewBloomFilterSet(pks...)
			mu.Lock()
			defer mu.Unlock()
			bfs[segment.GetSegmentID()] = bf
			return nil, nil
		})
		futures = append(futures, future)
	}

	err := conc.AwaitAll(futures...)
	return bfs, err
}

func (t *LevelZeroCompactionTask) GetSlotUsage() int64 {
	return t.plan.GetSlotUsage()
}

func (t *LevelZeroCompactionTask) GetStorageConfig() *indexpb.StorageConfig {
	return t.compactionParams.StorageConfig
}
