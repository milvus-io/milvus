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
	"fmt"
	"math"
	"sync"

	"github.com/samber/lo"
	"go.opentelemetry.io/otel"

	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/flushcommon/io"
	"github.com/milvus-io/milvus/internal/flushcommon/metacache/pkoracle"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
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

	var memorySize int64
	for _, s := range l0Segments {
		for _, d := range s.GetDeltalogs() {
			for _, l := range d.GetBinlogs() {
				memorySize += l.GetMemorySize()
			}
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

func (t *LevelZeroCompactionTask) splitAndWrite(
	ctx context.Context,
	allDelta *storage.DeleteData,
	segmentBfs map[int64]*pkoracle.BloomFilterSet,
) ([]*datapb.CompactionSegment, error) {
	traceCtx, span := otel.Tracer(typeutil.DataNodeRole).Start(ctx, "L0Compact splitAndWrite")
	defer span.End()

	allSeg := lo.Associate(t.plan.GetSegmentBinlogs(),
		func(segment *datapb.CompactionSegmentBinlogs) (int64, *datapb.CompactionSegmentBinlogs) {
			return segment.GetSegmentID(), segment
		})

	pkField, err := typeutil.GetPrimaryFieldSchema(t.plan.GetSchema())
	if err != nil {
		return nil, err
	}

	// spilt all delete data to segments
	retMap := t.applyBFInParallel(traceCtx, allDelta, io.GetBFApplyPool(), segmentBfs)

	// Collect deletes for each segment
	type segmentDeletes struct {
		pks []storage.PrimaryKey
		tss []typeutil.Timestamp
	}
	segmentData := make(map[int64]*segmentDeletes)

	retMap.Range(func(key int, value *BatchApplyRet) bool {
		startIdx := value.StartIdx
		pk2SegmentIDs := value.Segment2Hits

		for segmentID, hits := range pk2SegmentIDs {
			for i, hit := range hits {
				if hit {
					if _, ok := segmentData[segmentID]; !ok {
						segmentData[segmentID] = &segmentDeletes{
							pks: make([]storage.PrimaryKey, 0),
							tss: make([]typeutil.Timestamp, 0),
						}
					}
					pk := allDelta.Pks[startIdx+i]
					ts := allDelta.Tss[startIdx+i]

					segmentData[segmentID].pks = append(segmentData[segmentID].pks, pk)
					segmentData[segmentID].tss = append(segmentData[segmentID].tss, ts)
				}
			}
		}
		return true
	})

	// Write collected deletes for each segment
	var commits storage.OutputCommits[*datapb.CompactionSegment]
	defer commits.Wait()
	for segmentID, deletes := range segmentData {
		if len(deletes.pks) == 0 {
			continue
		}

		err := func() error {
			segment := allSeg[segmentID]
			logID, err := t.allocator.AllocOne()
			if err != nil {
				mlog.Warn(context.TODO(), "L0 compaction allocate log ID fail", mlog.Int64("segmentID", segmentID), mlog.Err(err))
				return err
			}

			// Use V2 storage for segments with manifest, V1 otherwise
			storageVersion := storage.StorageV1
			var path string
			if segment.GetManifest() != "" {
				storageVersion = storage.StorageV2
				// V3: build deltalog path under basePath/_delta/
				basePath, _, err := packed.UnmarshalManifestPath(segment.GetManifest())
				if err != nil {
					mlog.Warn(context.TODO(), "L0 compaction failed to parse manifest path", mlog.Int64("segmentID", segmentID), mlog.Err(err))
					return err
				}
				path = metautil.BuildDeltaLogPathV3(basePath, logID)
			} else {
				path = metautil.BuildDeltaLogPath(
					t.compactionParams.StorageConfig.GetRootPath(), segment.GetCollectionID(), segment.GetPartitionID(), segment.GetSegmentID(), logID)
			}

			writer, err := storage.NewDeltalogWriter(ctx,
				segment.GetCollectionID(), segment.GetPartitionID(), segment.GetSegmentID(),
				logID, pkField.GetDataType(), path,
				storage.WithUploader(t.Upload),
				storage.WithStorageConfig(t.compactionParams.StorageConfig),
				storage.WithVersion(storageVersion),
			)
			if err != nil {
				mlog.Warn(context.TODO(), "L0 compaction create deltalog writer fail", mlog.Int64("segmentID", segmentID), mlog.Err(err))
				return err
			}

			// Create Arrow record from collected deletes
			record, tsFrom, tsTo, err := storage.BuildDeleteRecord(deletes.pks, deletes.tss)
			if err != nil {
				mlog.Warn(context.TODO(), "L0 compaction build delete record fail", mlog.Int64("segmentID", segmentID), mlog.Err(err))
				return err
			}
			defer record.Release()

			// Write the entire record at once
			if err := writer.Write(record); err != nil {
				mlog.Warn(context.TODO(), "L0 compaction write record fail", mlog.Int64("segmentID", segmentID), mlog.Err(err))
				return err
			}

			rows := int64(len(deletes.pks))
			finish := func() (*datapb.CompactionSegment, error) {
				if err := writer.Close(); err != nil {
					mlog.Warn(context.TODO(), "L0 compaction close writer fail", mlog.Int64("segmentID", segmentID), mlog.Err(err))
					return nil, err
				}

				mlog.Info(context.TODO(), "L0 compaction write record success", mlog.String("path", path), mlog.Int64("entries", rows))

				// Check if this is a manifest segment
				if segment.GetManifest() != "" {
					deltalogs := []*datapb.FieldBinlog{{
						Binlogs: []*datapb.Binlog{{
							LogID:         logID,
							LogPath:       path,
							EntriesNum:    rows,
							MemorySize:    int64(writer.GetWrittenUncompressed()),
							TimestampFrom: tsFrom,
							TimestampTo:   tsTo,
						}},
					}}
					return &datapb.CompactionSegment{
						SegmentID: segmentID,
						Channel:   t.plan.GetChannel(),
						NumOfRows: rows,
						// Delta summary for compaction trigger decisions and datacoord manifest commit.
						Deltalogs: deltalogs,
						// L0 output: only delta side has data; no stats blobs
						// are written so statsBlobSize is 0. Insert aggregates
						// are zero by construction since insertLogs is nil.
						Stats: buildCompactionOutputStats(nil, deltalogs, nil, 0),
					}, nil
				}
				// V1: Return deltalog in FieldBinlog format
				deltalogs := []*datapb.FieldBinlog{
					{
						Binlogs: []*datapb.Binlog{
							{
								LogPath:       path,
								LogID:         logID,
								LogSize:       int64(writer.GetWrittenUncompressed()),
								MemorySize:    int64(writer.GetWrittenUncompressed()),
								EntriesNum:    rows,
								TimestampFrom: tsFrom,
								TimestampTo:   tsTo,
							},
						},
					},
				}
				return &datapb.CompactionSegment{
					SegmentID: segmentID,
					Channel:   t.plan.GetChannel(),
					Deltalogs: deltalogs,
					NumOfRows: rows,
					// L0 output: only delta side has data; no stats blobs
					// are written so statsBlobSize is 0. Insert aggregates
					// are zero by construction since insertLogs is nil.
					Stats: buildCompactionOutputStats(nil, deltalogs, nil, 0),
				}, nil
			}
			if segment.GetManifest() == "" {
				result, err := finish()
				if err != nil {
					return err
				}
				commits.Seal(func() (*datapb.CompactionSegment, error) { return result, nil })
			} else {
				commits.Seal(finish)
			}
			return nil
		}()
		if err != nil {
			return nil, err
		}
	}

	return commits.Wait()
}

type BatchApplyRet = struct {
	StartIdx     int
	Segment2Hits map[int64][]bool
}

func (t *LevelZeroCompactionTask) applyBFInParallel(
	ctx context.Context,
	deltaData *storage.DeleteData,
	pool *conc.Pool[any],
	segmentBfs map[int64]*pkoracle.BloomFilterSet,
) *typeutil.ConcurrentMap[int, *BatchApplyRet] {
	_, span := otel.Tracer(typeutil.DataNodeRole).Start(ctx, "L0Compact applyBFInParallel")
	defer span.End()
	batchSize := t.compactionParams.BloomFilterApplyBatchSize

	batchPredict := func(pks []storage.PrimaryKey) map[int64][]bool {
		segment2Hits := make(map[int64][]bool, 0)
		lc := storage.NewBatchLocationsCache(pks)
		for segmentID, bf := range segmentBfs {
			hits := bf.BatchPkExist(lc)
			segment2Hits[segmentID] = hits
		}
		return segment2Hits
	}

	retIdx := 0
	retMap := typeutil.NewConcurrentMap[int, *BatchApplyRet]()
	var futures []*conc.Future[any]
	pks := deltaData.Pks
	for idx := 0; idx < len(pks); idx += batchSize {
		startIdx := idx
		endIdx := startIdx + batchSize
		if endIdx > len(pks) {
			endIdx = len(pks)
		}

		retIdx += 1
		tmpRetIndex := retIdx
		future := pool.Submit(func() (any, error) {
			ret := batchPredict(pks[startIdx:endIdx])
			retMap.Insert(tmpRetIndex, &BatchApplyRet{
				StartIdx:     startIdx,
				Segment2Hits: ret,
			})
			return nil, nil
		})
		futures = append(futures, future)
	}
	conc.AwaitAll(futures...)
	return retMap
}

func (t *LevelZeroCompactionTask) process(ctx context.Context, l0MemSize int64, targetSegments []*datapb.CompactionSegmentBinlogs,
	l0Segments []*datapb.CompactionSegmentBinlogs,
) ([]*datapb.CompactionSegment, error) {
	_, span := otel.Tracer(typeutil.DataNodeRole).Start(ctx, "L0Compact process")
	defer span.End()

	ratio := paramtable.Get().DataNodeCfg.L0BatchMemoryRatio.GetAsFloat()
	memLimit := float64(hardware.GetFreeMemoryCount()) * ratio
	if float64(l0MemSize) > memLimit {
		return nil, merr.Wrap(merr.ErrServiceMemoryLimitExceeded, fmt.Sprintf("L0 compaction failed, not enough memory, request memory size: %v, memory limit: %v", l0MemSize, memLimit))
	}

	mlog.Info(context.TODO(), "L0 compaction process start")
	pkField, err := typeutil.GetPrimaryFieldSchema(t.plan.GetSchema())
	if err != nil {
		return nil, err
	}

	allDelta, err := compaction.ComposeDeleteDataFromSegments(ctx, pkField.DataType, l0Segments,
		storage.WithDownloader(t.Download),
		storage.WithStorageConfig(t.compactionParams.StorageConfig))
	if err != nil {
		mlog.Warn(context.TODO(), "L0 compaction compose delete data fail", mlog.Err(err))
		return nil, err
	}

	batchSize := getMaxBatchSize(float64(allDelta.Size()), memLimit)
	batch := int(math.Ceil(float64(len(targetSegments)) / float64(batchSize)))
	results := make([]*datapb.CompactionSegment, 0)
	for i := 0; i < batch; i++ {
		left, right := i*batchSize, (i+1)*batchSize
		if right >= len(targetSegments) {
			right = len(targetSegments)
		}
		batchSegments := targetSegments[left:right]
		segmentBFs, err := t.loadBF(ctx, batchSegments)
		if err != nil {
			mlog.Warn(context.TODO(), "L0 compaction loadBF fail", mlog.Err(err))
			return nil, err
		}

		batchResults, err := t.splitAndWrite(ctx, allDelta, segmentBFs)
		if err != nil {
			mlog.Warn(context.TODO(), "L0 compaction splitAndWrite fail", mlog.Err(err))
			return nil, err
		}
		// A successful BF pass also certifies targets with no matching Delete.
		// Report those exact plan targets so Coord can advance their replay
		// cursors without resampling a possibly changed segment collection.
		for _, result := range batchResults {
			delete(segmentBFs, result.GetSegmentID())
		}
		for _, segment := range batchSegments {
			if _, noMatch := segmentBFs[segment.GetSegmentID()]; noMatch {
				batchResults = append(batchResults, &datapb.CompactionSegment{SegmentID: segment.GetSegmentID()})
			}
		}

		mlog.Info(context.TODO(), "L0 compaction finished one batch",
			mlog.Int("batch no.", i),
			mlog.Int64("total deltaRowCount", allDelta.RowCount),
			mlog.Int("batch segment count", len(batchResults)))
		results = append(results, batchResults...)
	}

	mlog.Info(context.TODO(), "L0 compaction process done")
	return results, nil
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
			if segment.GetManifest() != "" && len(paths) == 0 {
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
