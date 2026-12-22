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

package index

import (
	"context"
	"fmt"
	"runtime/debug"
	"strconv"
	"time"

	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/datanode/taskcost"
	"github.com/milvus-io/milvus/internal/datanode/util"
	"github.com/milvus-io/milvus/internal/flushcommon/io"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/indexcgowrapper"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	_ "github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

var _ Task = (*statsTask)(nil)

const statsBatchSize = 100

type statsTask struct {
	ident  string
	ctx    context.Context
	cancel context.CancelFunc
	req    *workerpb.CreateStatsRequest

	tr       *timerecord.TimeRecorder
	queueDur time.Duration
	manager  *TaskManager
	info     *StatsTaskInfo
	binlogIO io.BinlogIO
	cm       storage.ChunkManager

	pluginContext *indexcgopb.StoragePluginContext

	resource taskcommon.Resource

	logIDOffset int64
	currentTime time.Time
}

func NewStatsTask(ctx context.Context,
	cancel context.CancelFunc,
	req *workerpb.CreateStatsRequest,
	manager *TaskManager,
	info *StatsTaskInfo,
	cm storage.ChunkManager,
	pluginContext *indexcgopb.StoragePluginContext,
	resource taskcommon.Resource,
) *statsTask {
	return &statsTask{
		ident:         fmt.Sprintf("%s/%d", req.GetClusterID(), req.GetTaskID()),
		ctx:           ctx,
		cancel:        cancel,
		req:           req,
		manager:       manager,
		info:          info,
		binlogIO:      io.NewBinlogIO(cm),
		cm:            cm,
		pluginContext: pluginContext,
		tr:            timerecord.NewTimeRecorder(fmt.Sprintf("ClusterID: %s, TaskID: %d", req.GetClusterID(), req.GetTaskID())),
		currentTime:   tsoutil.PhysicalTime(req.GetCurrentTs()),
		logIDOffset:   0,
		resource:      resource,
	}
}

func (st *statsTask) Ctx() context.Context {
	return st.ctx
}

func (st *statsTask) Name() string {
	return st.ident
}

func (st *statsTask) OnEnqueue(ctx context.Context) error {
	st.queueDur = 0
	st.tr.RecordSpan()
	mlog.Info(ctx,
		"statsTask enqueue",
		mlog.FieldTaskID(st.req.GetTaskID()),
		mlog.FieldCollectionID(st.req.GetCollectionID()),
		mlog.FieldPartitionID(st.req.GetPartitionID()),
		mlog.FieldSegmentID(st.req.GetSegmentID()))
	return nil
}

func (st *statsTask) SetState(state indexpb.JobState, failReason string) {
	st.manager.StoreStatsTaskState(st.req.GetClusterID(), st.req.GetTaskID(), st.info, state, failReason)
}

func (st *statsTask) GetState() indexpb.JobState {
	return st.manager.GetStatsTaskState(st.req.GetClusterID(), st.req.GetTaskID())
}

func (st *statsTask) GetSlot() int64 {
	return st.req.GetTaskSlot()
}

func (st *statsTask) GetResource() taskcommon.Resource {
	return st.resource
}

func (st *statsTask) IsVectorIndex() bool {
	return false
}

func redactStorageCredentialsForLog(accessKeyID, secretAccessKey, sslCACert, gcpCredentialJSON *string) {
	for _, secret := range []*string{accessKeyID, secretAccessKey, sslCACert, gcpCredentialJSON} {
		if *secret != "" {
			*secret = "<redacted>"
		}
	}
}

func redactStorageConfigForLog(config *indexpb.StorageConfig) *indexpb.StorageConfig {
	if config == nil {
		return nil
	}

	redacted := proto.Clone(config).(*indexpb.StorageConfig)
	redactStorageCredentialsForLog(
		&redacted.AccessKeyID,
		&redacted.SecretAccessKey,
		&redacted.SslCACert,
		&redacted.GcpCredentialJSON,
	)
	return redacted
}

func (st *statsTask) PreExecute(ctx context.Context) error {
	ctx, span := otel.Tracer(typeutil.IndexNodeRole).Start(ctx, fmt.Sprintf("Stats-PreExecute-%s-%d", st.req.GetClusterID(), st.req.GetTaskID()))
	defer span.End()

	st.queueDur = st.tr.RecordSpan()
	mlog.Info(ctx,
		"Begin to PreExecute stats task",
		mlog.String("clusterID", st.req.GetClusterID()),
		mlog.FieldTaskID(st.req.GetTaskID()),
		mlog.FieldCollectionID(st.req.GetCollectionID()),
		mlog.FieldPartitionID(st.req.GetPartitionID()),
		mlog.FieldSegmentID(st.req.GetSegmentID()),
		mlog.Int64("queue duration(ms)", st.queueDur.Milliseconds()),
	)

	if err := binlog.DecompressBinLogWithRootPath(st.req.GetStorageConfig().GetRootPath(), storage.InsertBinlog, st.req.GetCollectionID(), st.req.GetPartitionID(),
		st.req.GetSegmentID(), st.req.GetInsertLogs()); err != nil {
		mlog.Warn(ctx,
			"Decompress insert binlog error", mlog.Err(err))
		return err
	}

	if err := binlog.DecompressBinLogWithRootPath(st.req.GetStorageConfig().GetRootPath(), storage.DeleteBinlog, st.req.GetCollectionID(), st.req.GetPartitionID(),
		st.req.GetSegmentID(), st.req.GetDeltaLogs()); err != nil {
		mlog.Warn(ctx,
			"Decompress delta binlog error", mlog.Err(err))
		return err
	}

	preExecuteRecordSpan := st.tr.RecordSpan()
	mlog.Info(ctx,
		"successfully PreExecute stats task",
		mlog.String("clusterID", st.req.GetClusterID()),
		mlog.FieldTaskID(st.req.GetTaskID()),
		mlog.FieldCollectionID(st.req.GetCollectionID()),
		mlog.FieldPartitionID(st.req.GetPartitionID()),
		mlog.FieldSegmentID(st.req.GetSegmentID()),
		mlog.Int64("storageVersion", st.req.GetStorageVersion()),
		mlog.Int64("preExecuteRecordSpan(ms)", preExecuteRecordSpan.Milliseconds()),
		mlog.Any("storageConfig", redactStorageConfigForLog(st.req.GetStorageConfig())),
	)
	return nil
}

func (st *statsTask) sort(ctx context.Context, build *util.FieldIndexBuild, columns util.SortedTextColumns) error {
	numRows := st.req.GetNumRows()
	pkField, err := typeutil.GetPrimaryFieldSchema(st.req.GetSchema())
	if err != nil {
		return err
	}

	alloc := allocator.NewLocalAllocator(st.req.StartLogID, st.req.EndLogID)
	inputBytes := st.req.GetReadBasisBytes()
	if inputBytes <= 0 {
		inputBytes = taskcost.InputBytes(taskcost.BinlogBytes(st.req.GetInsertLogs()), st.req.GetNumRows(), st.req.GetSchema())
	}
	budget := taskcost.NewBudget(inputBytes)
	writeBytes := budget.WriteBufferBytes(1)
	srw, err := storage.NewBinlogRecordWriter(ctx,
		st.req.GetCollectionID(),
		st.req.GetPartitionID(),
		st.req.GetTargetSegmentID(),
		st.req.GetSchema(),
		alloc,
		st.req.GetBinlogMaxSize(),
		numRows,
		storage.WithBufferSize(writeBytes),
		storage.WithUploader(func(ctx context.Context, kvs map[string][]byte) error {
			return st.binlogIO.Upload(ctx, kvs)
		}),
		storage.WithVersion(st.req.GetStorageVersion()),
		storage.WithStorageConfig(st.req.GetStorageConfig()),
	)
	if err != nil {
		mlog.Warn(ctx,
			"sort segment wrong, unable to init segment writer",
			mlog.FieldTaskID(st.req.GetTaskID()), mlog.Err(err))
		return err
	}

	closed := false
	defer func() {
		if !closed {
			storage.AbortBinlogWriter(srw)
		}
	}()
	log := mlog.With(
		mlog.String("clusterID", st.req.GetClusterID()),
		mlog.FieldTaskID(st.req.GetTaskID()),
		mlog.FieldCollectionID(st.req.GetCollectionID()),
		mlog.FieldPartitionID(st.req.GetPartitionID()),
		mlog.FieldSegmentID(st.req.GetSegmentID()),
	)

	deletePKs, err := compaction.ComposeDeleteFromDeltalogsV1(ctx, pkField.DataType, st.req.GetDeltaLogs(),
		storage.WithDownloader(st.binlogIO.Download),
		storage.WithStorageConfig(st.req.GetStorageConfig()))
	if err != nil {
		log.Warn(ctx, "load deletePKs failed", mlog.Err(err))
		return err
	}

	entityFilter := compaction.NewEntityFilter(deletePKs, st.req.GetCollectionTtl(), st.currentTime, 0)

	var predicate func(r storage.Record, ri, i int) bool
	switch pkField.DataType {
	case schemapb.DataType_Int64:
		predicate = func(r storage.Record, ri, i int) bool {
			pk := r.Column(pkField.FieldID).(*array.Int64).Value(i)
			ts := r.Column(common.TimeStampField).(*array.Int64).Value(i)
			return !entityFilter.Filtered(pk, uint64(ts), -1)
		}
	case schemapb.DataType_VarChar:
		predicate = func(r storage.Record, ri, i int) bool {
			pk := r.Column(pkField.FieldID).(*array.String).Value(i)
			ts := r.Column(common.TimeStampField).(*array.Int64).Value(i)
			return !entityFilter.Filtered(pk, uint64(ts), -1)
		}
	default:
		log.Warn(ctx, "sort task only support int64 and varchar pk field")
	}

	rr, err := storage.NewBinlogRecordReader(ctx, st.req.InsertLogs, st.req.Schema,
		storage.WithBufferSize(budget.ReadBatchBytes(1)),
		storage.WithCollectionID(st.req.CollectionID),
		storage.WithVersion(st.req.StorageVersion),
		storage.WithDownloader(st.binlogIO.Download),
		storage.WithStorageConfig(st.req.GetStorageConfig()),
	)
	if err != nil {
		log.Warn(ctx, "error creating insert binlog reader", mlog.Err(err))
		return err
	}
	defer rr.Close()

	rrs := []storage.RecordReader{rr}
	numValidRows, _, err := storage.Sort(uint64(writeBytes), st.req.GetSchema(), rrs, srw, predicate, []int64{pkField.FieldID}, columns.Capture(st.req.GetSchema()))
	if err != nil {
		log.Warn(ctx, "sort failed", mlog.FieldTaskID(st.req.GetTaskID()), mlog.Err(err))
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := srw.Close(); err != nil {
		return err
	}
	closed = true
	if err := ctx.Err(); err != nil {
		return err
	}

	binlogs, stats, bm25stats, manifestPath, _ := srw.GetLogs()
	insertLogs := storage.SortFieldBinlogs(binlogs)
	if err := binlog.CompressFieldBinlogs(insertLogs); err != nil {
		return err
	}
	build.Rows = int64(numValidRows)
	build.InsertLogs = insertLogs
	build.Manifest = manifestPath

	// For V3 segments, register bloom filter and BM25 stats in manifest.
	// After registration, stats/bm25stats are set to nil so the legacy
	// binlog-compress path below is skipped for these fields.
	if build.Manifest != "" {
		var statEntries []packed.StatEntry
		if stats != nil {
			statEntries = append(statEntries, packed.FieldBinlogStatEntry("bloom_filter", stats.GetFieldID(), stats))
		}
		for fieldID, bm25stat := range bm25stats {
			statEntries = append(statEntries, packed.FieldBinlogStatEntry("bm25", fieldID, bm25stat))
		}

		if len(statEntries) > 0 {
			newManifest, err := packed.AddStatsToManifest(
				build.Manifest, st.req.GetStorageConfig(), statEntries)
			if err != nil {
				return merr.Wrap(err, "failed to add stats to manifest")
			}
			build.Manifest = newManifest
		}
		stats = nil
		bm25stats = nil
	}

	var statsLogs []*datapb.FieldBinlog
	if stats != nil {
		statsLogs = []*datapb.FieldBinlog{stats}
		if err := binlog.CompressFieldBinlogs(statsLogs); err != nil {
			return err
		}
	}

	var bm25StatsLogs []*datapb.FieldBinlog
	if len(bm25stats) > 0 {
		bm25StatsLogs = lo.Values(bm25stats)
		if err := binlog.CompressFieldBinlogs(bm25StatsLogs); err != nil {
			return err
		}
	}

	st.manager.StorePKSortStatsResult(st.req.GetClusterID(),
		st.req.GetTaskID(),
		st.info,
		st.req.GetCollectionID(),
		st.req.GetPartitionID(),
		st.req.GetTargetSegmentID(),
		st.req.GetInsertChannel(),
		int64(numValidRows), insertLogs, statsLogs, bm25StatsLogs,
		build.Manifest)

	debug.FreeOSMemory()
	elapse := st.tr.RecordSpan()
	log.Info(ctx, "sort segment end",
		mlog.String("clusterID", st.req.GetClusterID()),
		mlog.FieldTaskID(st.req.GetTaskID()),
		mlog.FieldCollectionID(st.req.GetCollectionID()),
		mlog.FieldPartitionID(st.req.GetPartitionID()),
		mlog.FieldSegmentID(st.req.GetSegmentID()),
		mlog.String("subTaskType", st.req.GetSubJobType().String()),
		mlog.Int64("target segmentID", st.req.GetTargetSegmentID()),
		mlog.Int64("old rows", numRows),
		mlog.Int("valid rows", numValidRows),
		mlog.Duration("elapse", elapse),
	)
	return nil
}

func (st *statsTask) Execute(ctx context.Context) error {
	ctx, span := otel.Tracer(typeutil.IndexNodeRole).Start(ctx, fmt.Sprintf("Stats-Execute-%s-%d", st.req.GetClusterID(), st.req.GetTaskID()))
	defer span.End()

	if err := ctx.Err(); err != nil {
		return err
	}
	build := st.fieldIndexBuild()
	job := st.req.GetSubJobType()
	var columns util.SortedTextColumns
	if job == indexpb.StatsSubJob_Sort {
		columns = make(util.SortedTextColumns)
		defer columns.Release()
		if err := st.sort(ctx, build, columns); err != nil {
			return err
		}
		if build.Rows == 0 {
			return nil
		}
	}
	if len(build.InsertLogs) == 0 && build.Manifest == "" {
		return nil
	}
	if job == indexpb.StatsSubJob_Sort || job == indexpb.StatsSubJob_TextIndexJob {
		if err := st.createTextIndex(ctx, build, columns); err != nil {
			return err
		}
	}
	buildJSON := job == indexpb.StatsSubJob_JsonKeyIndexJob ||
		(job == indexpb.StatsSubJob_Sort && st.req.GetEnableJsonKeyStatsInSort())
	if buildJSON && st.req.GetEnableJsonKeyStats() {
		return st.createJSONKeyStats(ctx, build)
	}
	return nil
}

func (st *statsTask) PostExecute(ctx context.Context) error {
	return nil
}

func (st *statsTask) Reset() {
	st.ident = ""
	st.ctx = nil
	st.req = nil
	st.cancel = nil
	st.tr = nil
	st.manager = nil
	st.pluginContext = nil
}

func (st *statsTask) fieldIndexBuild() *util.FieldIndexBuild {
	req := st.req
	return &util.FieldIndexBuild{
		IndexSource: util.IndexSource{
			StorageVersion: req.GetStorageVersion(),
			Manifest:       req.GetManifestPath(),
			InsertLogs:     req.GetInsertLogs(),
			StorageConfig:  req.GetStorageConfig(),
			CollectionID:   req.GetCollectionID(),
			PartitionID:    req.GetPartitionID(),
			SegmentID:      req.GetTargetSegmentID(),
			PluginContext:  st.pluginContext,
		},
		Schema:         req.GetSchema(),
		Resources:      req.GetFileResources(),
		BuildID:        req.GetTaskID(),
		Version:        req.GetTaskVersion(),
		Rows:           req.GetNumRows(),
		ScalarVersion:  req.GetCurrentScalarIndexVersion(),
		MemoryBytes:    st.resource.Memory,
		ReadBasisBytes: req.GetReadBasisBytes(),
	}
}

// Sort owns the new output manifest. Standalone jobs with manifest deltas
// leave the transaction to DataCoord so it can rebase on the latest version.
func (st *statsTask) commitsStats(build *util.FieldIndexBuild) bool {
	return build.Manifest != "" && (!st.req.GetEnableManifestDelta() || st.req.GetSubJobType() == indexpb.StatsSubJob_Sort)
}

func (st *statsTask) createTextIndex(ctx context.Context, build *util.FieldIndexBuild, columns util.SortedTextColumns) error {
	req := st.req
	textIndexLogs, err := build.BuildText(ctx, st.cm, util.TextIndexFields(req.GetSchema()), columns)
	if err != nil {
		return err
	}
	baseManifest := req.GetManifestPath()
	if st.commitsStats(build) && len(textIndexLogs) > 0 {
		statEntries := packed.TextIndexStatEntries(textIndexLogs, st.req.GetCurrentScalarIndexVersion())
		newManifest, err := packed.AddStatsToManifest(
			build.Manifest, st.req.GetStorageConfig(), statEntries)
		if err != nil {
			return merr.Wrap(err, "failed to add text index stats to manifest")
		}
		build.Manifest = newManifest
	}

	// Keep the segment metadata populated so older coordinators see the index.
	st.manager.StoreStatsTextIndexResult(st.req.GetClusterID(),
		st.req.GetTaskID(),
		st.info,
		st.req.GetCollectionID(),
		st.req.GetPartitionID(),
		st.req.GetTargetSegmentID(),
		st.req.GetInsertChannel(),
		textIndexLogs,
		baseManifest,
		build.Manifest)
	totalElapse := st.tr.RecordSpan()
	mlog.Info(ctx, "create text index done",
		mlog.Int64("target segmentID", st.req.GetTargetSegmentID()),
		mlog.Duration("total elapse", totalElapse),
	)
	return nil
}

func (st *statsTask) createJSONKeyStats(ctx context.Context, build *util.FieldIndexBuild) error {
	req := st.req
	if req.GetJsonKeyStatsDataFormat() != common.JSONStatsDataFormatVersion {
		mlog.Warn(ctx, "unsupported JSON statistics format", mlog.Int64("version", req.GetJsonKeyStatsDataFormat()))
		return nil
	}
	baseManifest := req.GetManifestPath()
	fields := lo.Filter(req.GetSchema().GetFields(), func(field *schemapb.FieldSchema, _ int) bool {
		return typeutil.CreateFieldSchemaHelper(field).EnableJSONKeyStatsIndex()
	})
	requests, err := build.Requests(ctx, fields, nil)
	if err != nil {
		return err
	}
	results := make([]*datapb.JsonKeyStats, len(requests))
	voeFiles := make([][]string, len(requests))
	group, buildCtx := errgroup.WithContext(ctx)
	group.SetLimit(taskcost.DictionaryConcurrency(st.resource.Memory, len(fields)))
	for i, info := range requests {
		if buildCtx.Err() != nil {
			break
		}
		info.JsonStatsMaxShreddingColumns = req.GetJsonStatsMaxShreddingColumns()
		info.JsonStatsShreddingRatioThreshold = req.GetJsonStatsShreddingRatioThreshold()
		info.JsonStatsWriteBatchSize = req.GetJsonStatsWriteBatchSize()
		group.Go(func() error {
			if err := buildCtx.Err(); err != nil {
				return err
			}
			result, err := indexcgowrapper.CreateJSONKeyStats(buildCtx, info)
			if err != nil {
				return err
			}
			var size int64
			for _, n := range result.Files {
				size += n
			}
			voeFiles[i] = result.VoeFiles
			results[i] = &datapb.JsonKeyStats{
				FieldID:                info.GetFieldSchema().GetFieldID(),
				Version:                info.GetIndexVersion(),
				BuildID:                info.GetBuildID(),
				Files:                  lo.Keys(result.Files),
				JsonKeyStatsDataFormat: req.GetJsonKeyStatsDataFormat(),
				MemorySize:             result.MemSize,
				LogSize:                size,
			}
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	jsonKeyIndexStats := make(map[int64]*datapb.JsonKeyStats, len(results))
	var voeGroups []packed.VoeGroup
	for i, stats := range results {
		jsonKeyIndexStats[stats.GetFieldID()] = stats
		if requests[i].GetManifest() != "" && requests[i].GetExternalSource() == "" {
			voeGroups = append(voeGroups, packed.VoeGroup{
				Fields: []int64{stats.GetFieldID()}, Files: voeFiles[i], Replace: true,
			})
		}
	}

	// Keep relative paths in segment metadata. The manifest transaction
	// takes absolute paths, so rewrite only its private copy.
	if st.commitsStats(build) && len(jsonKeyIndexStats) > 0 {
		manifestStats := make(map[int64]*datapb.JsonKeyStats, len(jsonKeyIndexStats))
		for i, stats := range results {
			cloned := proto.Clone(stats).(*datapb.JsonKeyStats)
			for j, file := range cloned.GetFiles() {
				cloned.Files[j] = requests[i].GetStatsBasePath() + "/" + file
			}
			manifestStats[stats.GetFieldID()] = cloned
		}
		newManifest, err := packed.CommitManifestUpdates(
			build.Manifest, st.req.GetStorageConfig(), &packed.ManifestUpdates{
				Stats: packed.JSONKeyStatEntries(manifestStats), VoeGroups: voeGroups,
			})
		if err != nil {
			return merr.Wrap(err, "failed to add JSON key stats to manifest")
		}
		build.Manifest = newManifest
		voeGroups = nil
		// Dual-write: keep jsonKeyIndexStats populated so it is stored in segment metadata as a
		// placeholder. This prevents stats_inspector from re-triggering JsonKeyIndexJob for V3
		// segments that already have JSON key stats in the manifest.
	}

	totalElapse := st.tr.RecordSpan()

	st.manager.StoreJSONKeyStatsResult(st.req.GetClusterID(),
		st.req.GetTaskID(),
		st.info,
		st.req.GetCollectionID(),
		st.req.GetPartitionID(),
		st.req.GetTargetSegmentID(),
		st.req.GetInsertChannel(),
		jsonKeyIndexStats,
		packed.VoeGroupsToProto(voeGroups),
		baseManifest,
		build.Manifest)

	metrics.DataNodeBuildJSONStatsLatency.WithLabelValues(strconv.FormatInt(paramtable.GetNodeID(), 10)).Observe(totalElapse.Seconds())
	mlog.Info(ctx, "create json key index done",
		mlog.Int64("target segmentID", st.req.GetTargetSegmentID()),
		mlog.Duration("total elapse", totalElapse))
	return nil
}
