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
	sio "io"
	"maps"
	"slices"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/analyzecgowrapper"
	"github.com/milvus-io/milvus/internal/util/clusteringindex"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

var _ Task = (*vectorClusterRefreshTask)(nil)

type vectorClusterRefreshTask struct {
	ident         string
	ctx           context.Context
	cancel        context.CancelFunc
	req           *workerpb.VectorClusterRefreshRequest
	tr            *timerecord.TimeRecorder
	cm            storage.ChunkManager
	manager       *TaskManager
	info          *VectorClusterRefreshTaskInfo
	pluginContext *indexcgopb.StoragePluginContext
	resource      taskcommon.Resource
}

func NewVectorClusterRefreshTask(
	ctx context.Context,
	cancel context.CancelFunc,
	req *workerpb.VectorClusterRefreshRequest,
	cm storage.ChunkManager,
	manager *TaskManager,
	info *VectorClusterRefreshTaskInfo,
	pluginContext *indexcgopb.StoragePluginContext,
	resource taskcommon.Resource,
) *vectorClusterRefreshTask {
	return &vectorClusterRefreshTask{
		ident:         fmt.Sprintf("%s/%d", req.GetClusterID(), req.GetTaskID()),
		ctx:           ctx,
		cancel:        cancel,
		req:           req,
		cm:            cm,
		manager:       manager,
		info:          info,
		pluginContext: pluginContext,
		resource:      resource,
		tr:            timerecord.NewTimeRecorder(fmt.Sprintf("VectorClusterRefresh ClusterID: %s, TaskID: %d", req.GetClusterID(), req.GetTaskID())),
	}
}

func (t *vectorClusterRefreshTask) Ctx() context.Context            { return t.ctx }
func (t *vectorClusterRefreshTask) Name() string                    { return t.ident }
func (t *vectorClusterRefreshTask) GetSlot() int64                  { return t.req.GetTaskSlot() }
func (t *vectorClusterRefreshTask) GetResource() taskcommon.Resource { return t.resource }
func (t *vectorClusterRefreshTask) IsVectorIndex() bool             { return false }

func (t *vectorClusterRefreshTask) OnEnqueue(ctx context.Context) error {
	t.tr.RecordSpan()
	mlog.Info(ctx, "vectorClusterRefreshTask enqueued",
		mlog.String("clusterID", t.req.GetClusterID()),
		mlog.Int64("TaskID", t.req.GetTaskID()))
	return nil
}

func (t *vectorClusterRefreshTask) PreExecute(ctx context.Context) error {
	t.tr.RecordSpan()
	scope := t.req.GetExpectedSnapshot().GetScope()
	mlog.Info(ctx, "Begin to prepare vector cluster refresh task",
		mlog.String("clusterID", t.req.GetClusterID()),
		mlog.Int64("TaskID", t.req.GetTaskID()),
		mlog.Int64("Collection", scope.GetCollectionId()),
		mlog.FieldPartitionID(scope.GetPartitionId()),
		mlog.FieldFieldID(scope.GetFieldId()))
	return nil
}

func (t *vectorClusterRefreshTask) Execute(ctx context.Context) error {
	if err := t.executeVectorClusterRefresh(ctx); err != nil {
		mlog.Error(ctx, "failed to refresh vector cluster stats",
			mlog.Int64("TaskID", t.req.GetTaskID()), mlog.Err(err))
		return err
	}
	mlog.Info(ctx, "vector cluster refresh done",
		mlog.Int64("TaskID", t.req.GetTaskID()),
		mlog.Int64("costMs", t.tr.RecordSpan().Milliseconds()))
	return nil
}

func (t *vectorClusterRefreshTask) PostExecute(ctx context.Context) error {
	t.tr.Elapse("vector cluster refresh task done")
	return nil
}

func (t *vectorClusterRefreshTask) SetState(state indexpb.JobState, failReason string) {
	t.manager.StoreVectorClusterRefreshTaskState(t.req.GetClusterID(), t.req.GetTaskID(), t.info, state, failReason)
}

func (t *vectorClusterRefreshTask) GetState() indexpb.JobState {
	return t.manager.LoadVectorClusterRefreshTaskState(t.req.GetClusterID(), t.req.GetTaskID())
}

func (t *vectorClusterRefreshTask) Reset() {
	t.ident = ""
	t.ctx = nil
	t.cancel = nil
	t.req = nil
	t.tr = nil
	t.manager = nil
	t.cm = nil
	t.pluginContext = nil
}

func resolveTTLField(schema *schemapb.CollectionSchema) *schemapb.FieldSchema {
	if schema == nil {
		return nil
	}
	ttlFieldName := ""
	for _, pair := range schema.GetProperties() {
		if pair.GetKey() == common.CollectionTTLFieldKey {
			ttlFieldName = pair.GetValue()
			break
		}
	}
	if ttlFieldName == "" {
		return nil
	}
	for _, f := range schema.GetFields() {
		if f.GetName() == ttlFieldName {
			return f
		}
	}
	return nil
}

type chunkManagerBlobWriter struct {
	cm storage.ChunkManager
}

func (w chunkManagerBlobWriter) Write(ctx context.Context, key string, data []byte) error {
	return w.cm.Write(ctx, key, data)
}

// executeVectorClusterRefresh executes pure positive-only group-level centroid & MCCC refresh:
//   - Only L2 segments belonging to changed_group_ids are scanned (cold groups are inherited with 0 I/O).
//   - Surviving rows (after deltalog + collection/entity TTL) are accumulated positively into ClusterRefresh.
//   - Tiered publish:
//     1) Centroids moved -> write MCCN + MCCC + head/* + ClusterStatsSnapshot, compute cumulative drift & drifted_group_ids.
//     2) Only MCCC counts changed -> reuse old MCCN & head/*, write only new MCCC + ClusterStatsSnapshot.
//     3) Neither changed -> no-op publish.
func (at *vectorClusterRefreshTask) executeVectorClusterRefresh(ctx context.Context) error {
	if at.cm == nil {
		return merr.WrapErrServiceInternalMsg("missing object store for RefreshStats task")
	}
	expected := at.req.GetExpectedSnapshot()
	candidate := at.req.GetCandidateSnapshot()
	scope := expected.GetScope()
	if scope == nil || candidate == nil || !proto.Equal(scope, candidate.GetScope()) || candidate.GetVersion() <= expected.GetVersion() {
		return merr.WrapErrDataIntegrityMsg("invalid RefreshStats expected/candidate snapshot pair")
	}
	root := at.req.GetStorageConfig().GetRootPath()
	if parsedScope, parsedVer, ok := metautil.ParseClusterStatsSnapshotPath(root, expected.GetPath()); !ok || parsedVer != expected.GetVersion() || !proto.Equal(parsedScope, scope) {
		return merr.WrapErrDataIntegrityMsg("RefreshStats expected snapshot path %q is outside storage root", expected.GetPath())
	}
	if parsedScope, parsedVer, ok := metautil.ParseClusterStatsSnapshotPath(root, candidate.GetPath()); !ok || parsedVer != candidate.GetVersion() || !proto.Equal(parsedScope, scope) {
		return merr.WrapErrDataIntegrityMsg("RefreshStats candidate snapshot path %q is outside storage root", candidate.GetPath())
	}

	rawSnap, err := at.cm.Read(ctx, expected.GetPath())
	if err != nil {
		return err
	}
	snapshot, err := clusterutil.UnmarshalSnapshot(rawSnap)
	if err != nil {
		return err
	}
	prevMeta := snapshot.Metadata()
	if err := clusterutil.ValidateSnapshotBinding(prevMeta, expected); err != nil {
		return merr.WrapErrDataIntegrity(err, "mismatched RefreshStats expected snapshot")
	}
	prevVec := prevMeta.GetVector()
	if prevVec == nil {
		return merr.WrapErrDataIntegrityMsg("RefreshStats requires a vector cluster snapshot")
	}
	schema := at.req.GetSchema()
	if schema == nil {
		return merr.WrapErrDataIntegrityMsg("RefreshStats missing collection schema")
	}
	pkField, err := typeutil.GetPrimaryFieldSchema(schema)
	if err != nil {
		return err
	}
	vecField := typeutil.GetField(schema, scope.GetFieldId())
	if vecField == nil || !clusterutil.IsVectorClusterDataType(vecField.GetDataType()) {
		return merr.WrapErrDataIntegrityMsg("RefreshStats invalid vector field %d", scope.GetFieldId())
	}
	dim, err := typeutil.GetDim(vecField)
	if err != nil || dim != prevVec.GetDim() || vecField.GetDataType() != prevMeta.GetDataType() {
		return merr.WrapErrDataIntegrityMsg("RefreshStats vector schema differs from snapshot")
	}

	baseCentroidsMCCN, err := at.cm.Read(ctx, prevVec.GetCentroidsFile())
	if err != nil {
		return err
	}
	if int64(len(baseCentroidsMCCN)) != prevVec.GetCentroidsFileSize() {
		return merr.WrapErrDataIntegrityMsg("RefreshStats base centroids size mismatch")
	}
	baseCountsRaw, err := at.cm.Read(ctx, prevVec.GetClusterCountFile())
	if err != nil {
		return err
	}
	k := len(prevVec.GetClusterIds())
	baseCounts, err := clusterutil.UnmarshalVectorClusterCounts(baseCountsRaw, k)
	if err != nil {
		return err
	}

	changedGroups := make(map[int64]struct{}, len(at.req.GetChangedGroupIds()))
	for _, gid := range at.req.GetChangedGroupIds() {
		changedGroups[gid] = struct{}{}
	}
	changedMask := make([]bool, k)
	for i, gid := range prevVec.GetClusterGroupIds() {
		if len(changedGroups) == 0 {
			changedMask[i] = true
		} else if _, ok := changedGroups[gid]; ok {
			changedMask[i] = true
		}
	}

	refresher, err := analyzecgowrapper.OpenClusterRefresh(
		baseCentroidsMCCN,
		prevMeta.GetDataType(),
		prevVec.GetMetricType(),
		paramtable.Get().KnowhereConfig.ClusterType.GetValue(),
	)
	if err != nil {
		return err
	}
	defer refresher.Close()

	segments := at.req.GetVectorSegments()
	if err := binlog.DecompressCompactionBinlogsWithRootPath(root, segments); err != nil {
		return err
	}
	vecByteWidth := int(dim) * clusterutil.MCCNElementBytes(prevMeta.GetDataType())
	ttlDuration := time.Duration(at.req.GetCollectionTtlSeconds()) * time.Second
	ttlField := resolveTTLField(schema)
	now := time.Now()

	// Only scan segments belonging to changedGroups; cold groups are never read and their
	// base centroids/counts are carried forward directly inside refresher.Finalize().
	for _, seg := range segments {
		if err := ctx.Err(); err != nil {
			return err
		}
		if len(changedGroups) > 0 {
			if _, ok := changedGroups[seg.GetClusterGroupId()]; !ok {
				continue
			}
		}
		if err := at.accumulateRefreshSegment(ctx, seg, schema, pkField, vecField, ttlField, ttlDuration, now, snapshot, vecByteWidth, refresher); err != nil {
			return err
		}
	}

	res, err := refresher.Finalize(ctx, changedMask, baseCounts)
	if err != nil {
		return err
	}

	// Build updated group_live_rows from next MCCC.
	nextGroupLiveRows := make(map[int64]int64)
	for i, gid := range prevVec.GetClusterGroupIds() {
		if i < len(res.NextCounts) {
			nextGroupLiveRows[gid] += res.NextCounts[i]
		} else if _, ok := nextGroupLiveRows[gid]; !ok {
			nextGroupLiveRows[gid] = 0
		}
	}

	// Tiered publish decision:
	//   - No centroid movement and identical counts -> skip publish completely (no-op).
	//   - Counts changed only -> write new MCCC + snapshot while reusing base MCCN and head index.
	//   - Centroids moved -> write MCCN + MCCC + rebuilt head index + snapshot, and advance
	//     per-group cumulative drift to flag groups needing MeasureClusterScore.
	countsChanged := !slices.Equal(res.NextCounts, baseCounts) || !maps.Equal(nextGroupLiveRows, prevMeta.GetGroupLiveRows())
	if !res.CentroidsMoved && !countsChanged {
		mlog.Info(ctx, "RefreshStats detected no centroid or count change, skipping publish",
			mlog.Int64("taskID", at.req.GetTaskID()),
			mlog.Int64("collectionID", scope.GetCollectionId()),
			mlog.Int64("partitionID", scope.GetPartitionId()))
		at.manager.StoreVectorClusterRefreshResult(at.req.GetClusterID(), at.req.GetTaskID(), at.info, nil, false, nil)
		return nil
	}

	artifactPrefix := metautil.BuildClusterStatsSnapshotDir(root, scope.GetCollectionId(), scope.GetPartitionId(), scope.GetChannel(), scope.GetFieldId(), candidate.GetVersion())
	nextMeta := proto.Clone(prevMeta).(*clusteringpb.ClusterStatsSnapshot)
	nextMeta.Version = candidate.GetVersion()
	nextMeta.TopologyVersion = clusterutil.EffectiveTopologyVersion(prevMeta)
	nextMeta.GroupLiveRows = nextGroupLiveRows
	nextVec := nextMeta.GetVector()

	rawCounts, err := clusterutil.MarshalVectorClusterCounts(res.NextCounts)
	if err != nil {
		return err
	}
	nextVec.ClusterCountFile = artifactPrefix + "cluster_counts.bin"
	if err := at.cm.Write(ctx, nextVec.ClusterCountFile, rawCounts); err != nil {
		return err
	}

	var driftedGroupIDs []int64
	if res.CentroidsMoved {
		tolerance := paramtable.Get().DataCoordCfg.ClusterIndexVectorScoreDriftTolerance.GetAsFloat()
		groupDrift, err := analyzecgowrapper.ComputeGroupCentroidDriftMCCN(baseCentroidsMCCN, res.CentroidsMCCN, prevVec.GetClusterGroupIds())
		if err != nil {
			return err
		}
		nextCumDrift, drifted := analyzecgowrapper.AdvanceGroupCumulativeDrift(prevMeta, groupDrift, prevVec.GetClusterGroupIds(), tolerance)
		driftedGroupIDs = drifted

		nextVec.CentroidsVersion = nextMeta.Version
		nextVec.CentroidsFile = artifactPrefix + common.Centroids
		nextVec.CentroidsFileSize = int64(len(res.CentroidsMCCN))
		nextVec.HeadIndexVersion = clusteringindex.DefaultHeadVersion()
		nextVec.HeadIndexParams = maps.Clone(paramtable.Get().KnowhereConfig.GetClusterIndexParams())
		nextVec.HeadIndexFiles = nil
		nextVec.GroupCumulativeDrift = nextCumDrift

		if err := at.cm.Write(ctx, nextVec.CentroidsFile, res.CentroidsMCCN); err != nil {
			return err
		}
		nextVec.HeadIndexFiles, err = clusteringindex.Build(ctx, chunkManagerBlobWriter{cm: at.cm}, nextMeta, res.CentroidsMCCN, artifactPrefix)
		if err != nil {
			return err
		}
	} else {
		// Counts-only refresh: reuse base MCCN + head index files untouched!
		nextVec.CentroidsVersion = clusterutil.EffectiveCentroidsVersion(prevMeta)
	}

	// Verify monotonic version, unchanged TopologyVersion, and immutable artifact paths before writing.
	if err := snapshot.ValidateSuccessor(nextMeta); err != nil {
		return err
	}
	if err := clusterutil.ValidatePublicationArtifacts(nextMeta, prevMeta, candidate, root); err != nil {
		return err
	}
	nextSnap, err := clusterutil.NewSnapshot(nextMeta)
	if err != nil {
		return err
	}
	snapBytes, err := nextSnap.MarshalBinary()
	if err != nil {
		return err
	}
	if err := at.cm.Write(ctx, candidate.GetPath(), snapBytes); err != nil {
		return err
	}

	published := proto.Clone(candidate).(*clusteringpb.ClusterSnapshotRef)
	published.TopologyVersion = nextMeta.GetTopologyVersion()
	at.manager.StoreVectorClusterRefreshResult(at.req.GetClusterID(), at.req.GetTaskID(), at.info, published, res.CentroidsMoved, driftedGroupIDs)
	mlog.Info(ctx, "RefreshStats published candidate snapshot",
		mlog.Int64("taskID", at.req.GetTaskID()),
		mlog.Int64("version", published.GetVersion()),
		mlog.Bool("centroidsUpdated", res.CentroidsMoved),
		mlog.Int64s("driftedGroupIDs", driftedGroupIDs))
	return nil
}

func (at *vectorClusterRefreshTask) accumulateRefreshSegment(
	ctx context.Context,
	seg *datapb.CompactionSegmentBinlogs,
	schema *schemapb.CollectionSchema,
	pkField, vecField, ttlField *schemapb.FieldSchema,
	ttlDuration time.Duration,
	now time.Time,
	snapshot *clusterutil.Snapshot,
	vecByteWidth int,
	refresher *analyzecgowrapper.ClusterRefresh,
) error {
	storageCfg := at.req.GetStorageConfig()
	root := storageCfg.GetRootPath()

	delta, err := compaction.ComposeDeleteFromDeltalogs(ctx, pkField.GetDataType(), seg,
		storage.WithDownloader(at.cm.MultiRead),
		storage.WithStorageConfig(storageCfg))
	if err != nil {
		return err
	}
	entityFilter := compaction.NewEntityFilter(delta, ttlDuration.Nanoseconds(), now, seg.GetCommitTimestamp())

	var manifestBase string
	if manifest := seg.GetManifest(); manifest != "" {
		manifestBase, _, err = packed.UnmarshalManifestPath(manifest)
		if err != nil {
			return err
		}
	}
	paths, rows, err := packed.NewStatsResolver(seg.GetManifest(), storageCfg).
		WithVectorClusterLogs(seg.GetVectorClusterLogs()).
		VectorClusterLogs(vecField.GetFieldID(), root, seg.GetCollectionID(), seg.GetPartitionID(), seg.GetSegmentID())
	if err != nil {
		return err
	}
	if !metautil.MatchesVectorClusterLogPaths(root, manifestBase, seg.GetCollectionID(), seg.GetPartitionID(), seg.GetSegmentID(), vecField.GetFieldID(), paths) {
		return merr.WrapErrDataIntegrityMsg("foreign cluster stats on RefreshStats segment %d", seg.GetSegmentID())
	}

	neededFields := typeutil.NewSet[int64](common.RowIDField, common.TimeStampField, pkField.GetFieldID(), vecField.GetFieldID())
	if ttlField != nil {
		neededFields.Insert(ttlField.GetFieldID())
	}
	readSchema := proto.Clone(schema).(*schemapb.CollectionSchema)
	filteredFields := make([]*schemapb.FieldSchema, 0, neededFields.Len())
	for _, f := range schema.GetFields() {
		if neededFields.Contain(f.GetFieldID()) {
			filteredFields = append(filteredFields, f)
		}
	}
	readSchema.Fields = filteredFields
	readSchema.StructArrayFields = nil

	opts := []storage.RwOption{
		storage.WithDownloader(at.cm.MultiRead),
		storage.WithCollectionID(seg.GetCollectionID()),
		storage.WithVersion(seg.GetStorageVersion()),
		storage.WithStorageConfig(storageCfg),
		storage.WithNeededFields(neededFields),
	}

	var reader storage.RecordReader
	if seg.GetManifest() != "" {
		reader, err = storage.NewManifestRecordReader(ctx, seg.GetManifest(), readSchema, opts...)
	} else {
		fieldBinlogs := seg.GetFieldBinlogs()
		if seg.GetStorageVersion() == storage.StorageV1 {
			v1 := make([]*datapb.FieldBinlog, 0, len(fieldBinlogs))
			for _, fb := range fieldBinlogs {
				if neededFields.Contain(fb.GetFieldID()) {
					v1 = append(v1, fb)
				}
			}
			fieldBinlogs = v1
		}
		reader, err = storage.NewBinlogRecordReader(ctx, fieldBinlogs, readSchema, opts...)
	}
	if err != nil {
		if err == sio.EOF {
			return nil
		}
		return err
	}
	reader, err = storage.WithVectorClusterLogReader(ctx, reader, vecField.GetFieldID(), seg.GetClusterGroupId(), paths, rows, opts...)
	if err != nil {
		return err
	}
	defer reader.Close()

	batchCap := max(1, min(4096, (4<<20)/max(vecByteWidth, 1)))
	vecBatch := make([]byte, 0, min(1024, batchCap)*vecByteWidth)
	offBatch := make([]uint32, 0, min(1024, batchCap))

	flushBatch := func() error {
		if len(offBatch) == 0 {
			return nil
		}
		if err := refresher.Accumulate(ctx, vecBatch, offBatch); err != nil {
			return err
		}
		vecBatch = vecBatch[:0]
		offBatch = offBatch[:0]
		return nil
	}

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		r, err := reader.Next()
		if err != nil {
			if err == sio.EOF {
				break
			}
			return err
		}
		if r.Len() == 0 {
			continue
		}
		clusterData := storage.GetRecordVectorClusterData(r)
		if clusterData == nil || len(clusterData.Stats.ClusterIDs) != r.Len() {
			return merr.WrapErrDataIntegrityMsg("missing MCLV cluster rows on RefreshStats segment %d", seg.GetSegmentID())
		}
		col, exists := storage.TryRecordColumn(r, vecField.GetFieldID())
		vecCol, ok := col.(*array.FixedSizeBinary)
		if !exists || !ok || vecCol.NullN() != 0 || vecCol.DataType().(*arrow.FixedSizeBinaryType).ByteWidth != vecByteWidth {
			return merr.WrapErrDataIntegrityMsg("invalid vector column on RefreshStats segment %d", seg.GetSegmentID())
		}
		pkCol, _ := storage.TryRecordColumn(r, pkField.GetFieldID())
		tsColRaw, tsExists := storage.TryRecordColumn(r, common.TimeStampField)
		tsCol, tsOK := tsColRaw.(*array.Int64)
		if !tsExists || !tsOK {
			return merr.WrapErrServiceInternalMsg("missing int64 timestamp column on RefreshStats segment %d", seg.GetSegmentID())
		}
		var ttlCol arrow.Array
		if ttlField != nil {
			ttlCol, _ = storage.TryRecordColumn(r, ttlField.GetFieldID())
		}

		for row := 0; row < r.Len(); row++ {
			var pk any
			switch pkField.GetDataType() {
			case schemapb.DataType_Int64:
				pk = pkCol.(*array.Int64).Value(row)
			case schemapb.DataType_VarChar:
				pk = pkCol.(*array.String).Value(row)
			default:
				return merr.WrapErrServiceInternalMsg("unsupported primary key type %s", pkField.GetDataType())
			}
			expireTs := int64(-1)
			if ttlCol != nil && !ttlCol.IsNull(row) {
				if arr, ok := ttlCol.(*array.Int64); ok {
					expireTs = arr.Value(row)
				}
			}
			tsVal := uint64(tsCol.Value(row))
			if seg.GetCommitTimestamp() > 0 {
				tsVal = seg.GetCommitTimestamp()
			}
			if entityFilter.Filtered(pk, tsVal, expireTs) {
				continue
			}
			off, ok := snapshot.Offset(clusterData.Stats.ClusterIDs[row])
			if !ok {
				return merr.WrapErrDataIntegrityMsg("unknown cluster ID %d on RefreshStats segment %d", clusterData.Stats.ClusterIDs[row], seg.GetSegmentID())
			}
			vecBatch = append(vecBatch, vecCol.Value(row)...)
			offBatch = append(offBatch, uint32(off))
			if len(offBatch) >= batchCap {
				if err := flushBatch(); err != nil {
					return err
				}
			}
		}
	}
	return flushBatch()
}
