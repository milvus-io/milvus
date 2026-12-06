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
	"math"
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/analyzecgowrapper"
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

var _ Task = (*vectorClusterScoreTask)(nil)

type vectorClusterScoreTask struct {
	ident         string
	ctx           context.Context
	cancel        context.CancelFunc
	req           *workerpb.VectorClusterScoreRequest
	tr            *timerecord.TimeRecorder
	cm            storage.ChunkManager
	manager       *TaskManager
	info          *VectorClusterScoreTaskInfo
	pluginContext *indexcgopb.StoragePluginContext
	resource      taskcommon.Resource
}

func NewVectorClusterScoreTask(
	ctx context.Context,
	cancel context.CancelFunc,
	req *workerpb.VectorClusterScoreRequest,
	cm storage.ChunkManager,
	manager *TaskManager,
	info *VectorClusterScoreTaskInfo,
	pluginContext *indexcgopb.StoragePluginContext,
	resource taskcommon.Resource,
) *vectorClusterScoreTask {
	return &vectorClusterScoreTask{
		ident:         fmt.Sprintf("%s/%d", req.GetClusterID(), req.GetTaskID()),
		ctx:           ctx,
		cancel:        cancel,
		req:           req,
		cm:            cm,
		manager:       manager,
		info:          info,
		pluginContext: pluginContext,
		resource:      resource,
		tr:            timerecord.NewTimeRecorder(fmt.Sprintf("VectorClusterScore ClusterID: %s, TaskID: %d", req.GetClusterID(), req.GetTaskID())),
	}
}

func (t *vectorClusterScoreTask) Ctx() context.Context            { return t.ctx }
func (t *vectorClusterScoreTask) Name() string                    { return t.ident }
func (t *vectorClusterScoreTask) GetSlot() int64                  { return t.req.GetTaskSlot() }
func (t *vectorClusterScoreTask) GetResource() taskcommon.Resource { return t.resource }
func (t *vectorClusterScoreTask) IsVectorIndex() bool             { return false }

func (t *vectorClusterScoreTask) OnEnqueue(ctx context.Context) error {
	t.tr.RecordSpan()
	mlog.Info(ctx, "vectorClusterScoreTask enqueued",
		mlog.String("clusterID", t.req.GetClusterID()),
		mlog.Int64("TaskID", t.req.GetTaskID()))
	return nil
}

func (t *vectorClusterScoreTask) PreExecute(ctx context.Context) error {
	t.tr.RecordSpan()
	scope := t.req.GetExpectedSnapshot().GetScope()
	mlog.Info(ctx, "Begin to prepare vector cluster score task",
		mlog.String("clusterID", t.req.GetClusterID()),
		mlog.Int64("TaskID", t.req.GetTaskID()),
		mlog.Int64("Collection", scope.GetCollectionId()),
		mlog.FieldPartitionID(scope.GetPartitionId()),
		mlog.FieldFieldID(scope.GetFieldId()))
	return nil
}

func (t *vectorClusterScoreTask) Execute(ctx context.Context) error {
	if err := t.executeVectorClusterScore(ctx); err != nil {
		mlog.Error(ctx, "failed to measure vector cluster score",
			mlog.Int64("TaskID", t.req.GetTaskID()), mlog.Err(err))
		return err
	}
	mlog.Info(ctx, "vector cluster score done",
		mlog.Int64("TaskID", t.req.GetTaskID()),
		mlog.Int64("costMs", t.tr.RecordSpan().Milliseconds()))
	return nil
}

func (t *vectorClusterScoreTask) PostExecute(ctx context.Context) error {
	t.tr.Elapse("vector cluster score task done")
	return nil
}

func (t *vectorClusterScoreTask) SetState(state indexpb.JobState, failReason string) {
	t.manager.StoreVectorClusterScoreTaskState(t.req.GetClusterID(), t.req.GetTaskID(), t.info, state, failReason)
}

func (t *vectorClusterScoreTask) GetState() indexpb.JobState {
	return t.manager.LoadVectorClusterScoreTaskState(t.req.GetClusterID(), t.req.GetTaskID())
}

func (t *vectorClusterScoreTask) Reset() {
	t.ident = ""
	t.ctx = nil
	t.cancel = nil
	t.req = nil
	t.tr = nil
	t.manager = nil
	t.cm = nil
	t.pluginContext = nil
}

// executeVectorClusterScore evaluates group-level clusterScore (centroid ownership hit ratio)
// by sampling a small fraction (default 1%) of vectors from target L2 segments and measuring
// whether each row's historical centroid offset still matches its nearest live centroid.
func (at *vectorClusterScoreTask) executeVectorClusterScore(ctx context.Context) error {
	if at.cm == nil {
		return merr.WrapErrServiceInternalMsg("missing object store for MeasureClusterScore task")
	}
	ref := at.req.GetExpectedSnapshot()
	scope := ref.GetScope()
	if scope == nil || scope.GetCollectionId() <= 0 || scope.GetFieldId() <= 0 {
		return merr.WrapErrDataIntegrityMsg("MeasureClusterScore missing valid snapshot scope")
	}
	root := at.req.GetStorageConfig().GetRootPath()
	parsedScope, parsedVer, ok := metautil.ParseClusterStatsSnapshotPath(root, ref.GetPath())
	if !ok || parsedVer != ref.GetVersion() || !proto.Equal(parsedScope, scope) {
		return merr.WrapErrDataIntegrityMsg("MeasureClusterScore snapshot path %q is outside storage root", ref.GetPath())
	}
	raw, err := at.cm.Read(ctx, ref.GetPath())
	if err != nil {
		return err
	}
	snapshot, err := clusterutil.UnmarshalSnapshot(raw)
	if err != nil {
		return err
	}
	md := snapshot.Metadata()
	if err = clusterutil.ValidateSnapshotBinding(md, ref); err != nil {
		return merr.WrapErrDataIntegrity(err, "mismatched MeasureClusterScore snapshot")
	}
	vec := md.GetVector()
	if vec == nil {
		return merr.WrapErrDataIntegrityMsg("MeasureClusterScore requires a vector cluster snapshot")
	}
	var field *schemapb.FieldSchema
	if at.req.GetSchema() != nil {
		field = typeutil.GetField(at.req.GetSchema(), scope.GetFieldId())
	}
	if field == nil || field.GetNullable() || !clusterutil.IsVectorClusterDataType(field.GetDataType()) {
		return merr.WrapErrDataIntegrityMsg("MeasureClusterScore vector field is invalid or nullable")
	}
	dim, err := typeutil.GetDim(field)
	if err != nil || dim != vec.GetDim() || field.GetDataType() != md.GetDataType() {
		return merr.WrapErrDataIntegrityMsg("MeasureClusterScore vector schema differs from snapshot")
	}
	if centScope, _, rel, ok := metautil.ParseClusterSnapshotObject(root, vec.GetCentroidsFile()); !ok || rel == metautil.ClusterSnapshotFile || !proto.Equal(centScope, scope) {
		return merr.WrapErrDataIntegrityMsg("MeasureClusterScore centroid file %q is outside cluster snapshot scope", vec.GetCentroidsFile())
	}
	keySize, err := at.cm.Size(ctx, vec.GetCentroidsFile())
	if err != nil {
		return err
	}
	if keySize <= 0 || keySize != vec.GetCentroidsFileSize() {
		return merr.WrapErrDataIntegrityMsg("MeasureClusterScore centroid file size differs from snapshot")
	}
	mccnBytes, err := at.cm.Read(ctx, vec.GetCentroidsFile())
	if err != nil {
		return err
	}
	owner, err := analyzecgowrapper.OpenClusterOwnership(mccnBytes, md.GetDataType(), vec.GetMetricType(), paramtable.Get().KnowhereConfig.ClusterType.GetValue())
	if err != nil {
		return err
	}
	defer owner.Close()

	elemBytes := clusterutil.MCCNElementBytes(md.GetDataType())
	if dim <= 0 || dim > int64(math.MaxInt32/elemBytes) {
		return merr.WrapErrDataIntegrityMsg("invalid vector width")
	}
	width := int(dim) * elemBytes
	sampleRatio := at.req.GetSampleRatio()
	if sampleRatio <= 0 {
		sampleRatio = paramtable.Get().DataCoordCfg.ClusterIndexVectorScoreSampleRatio.GetAsFloat()
	}

	type groupAcc struct {
		hits    int64
		samples int64
	}
	perGroup := make(map[int64]*groupAcc)

	segments := at.req.GetVectorSegments()
	if err := binlog.DecompressCompactionBinlogsWithRootPath(root, segments); err != nil {
		return err
	}
	for _, seg := range segments {
		if err := ctx.Err(); err != nil {
			return err
		}
		segID := seg.GetSegmentID()
		gid := seg.GetClusterGroupId()
		if gid <= 0 {
			continue
		}
		numRows := at.req.GetSegmentNumRows()[segID]
		if numRows <= 0 {
			continue
		}
		var manifestBase string
		if manifest := seg.GetManifest(); manifest != "" {
			manifestBase, _, err = packed.UnmarshalManifestPath(manifest)
			if err != nil {
				return err
			}
		}
		paths, rows, err := packed.NewStatsResolver(seg.GetManifest(), at.req.GetStorageConfig()).
			WithVectorClusterLogs(seg.GetVectorClusterLogs()).
			VectorClusterLogs(scope.GetFieldId(), root, seg.GetCollectionID(), seg.GetPartitionID(), segID)
		if err != nil {
			return err
		}
		if err := clusterutil.ValidateVectorRowStatsChunks(paths, rows, numRows); err != nil {
			return merr.WrapErrDataIntegrity(err, "invalid cluster score row statistics for segment %d", segID)
		}
		if !metautil.MatchesVectorClusterLogPaths(root, manifestBase, seg.GetCollectionID(), seg.GetPartitionID(), segID, scope.GetFieldId(), paths) {
			return merr.WrapErrDataIntegrityMsg("foreign cluster score row statistics for segment %d", segID)
		}
		n, err := clusterutil.VectorScoreSampleCount(numRows, sampleRatio)
		if err != nil {
			return err
		}
		info, err := at.scoreSegmentInfo(scope, seg, numRows, field, dim)
		if err != nil {
			return err
		}
		cursor := scoreMembershipReader{paths: paths, rows: rows, cm: at.cm, snapshot: snapshot, group: gid}
		// Deterministic per-(segment, snapshotVersion) seed: reproducible within one measurement
		// while drawing a fresh sample whenever centroids advance to a new snapshot version.
		seed := uint64(segID) ^ (uint64(ref.GetVersion()) * 0x9e3779b97f4a7c15)
		acc := perGroup[gid]
		if acc == nil {
			acc = &groupAcc{}
			perGroup[gid] = acc
		}
		err = analyzecgowrapper.VisitClusterSample(ctx, info, at.pluginContext, n, seed, func(first int64, data []byte) error {
			batchRows := len(data) / width
			offsets, err := cursor.offsets(ctx, first, batchRows)
			if err != nil {
				return err
			}
			hits, err := owner.Measure(data, offsets)
			if err != nil {
				return err
			}
			for _, hit := range hits {
				acc.hits += int64(hit)
			}
			acc.samples += int64(batchRows)
			return nil
		})
		if err != nil {
			return err
		}
	}

	scores := make(map[int64]float64, len(perGroup))
	for gid, acc := range perGroup {
		if acc.samples > 0 {
			scores[gid] = float64(acc.hits) / float64(acc.samples)
		}
	}
	at.manager.StoreVectorClusterScoreResult(at.req.GetClusterID(), at.req.GetTaskID(), at.info, scores)
	return nil
}

func (at *vectorClusterScoreTask) scoreSegmentInfo(scope *clusteringpb.ClusterScope, seg *datapb.CompactionSegmentBinlogs, numRows int64, f *schemapb.FieldSchema, dim int64) (*clusteringpb.AnalyzeInfo, error) {
	segID := seg.GetSegmentID()
	source := &indexpb.SegmentStats{ID: segID, NumRows: numRows, ManifestPath: seg.GetManifest()}
	if seg.GetManifest() == "" {
		var matched *indexpb.AnalyzeColumnGroup
		for _, g := range seg.GetFieldBinlogs() {
			if g.GetFieldID() == f.GetFieldID() || slices.Contains(g.GetChildFields(), f.GetFieldID()) {
				ids := make([]int64, 0, len(g.GetBinlogs()))
				for _, b := range g.GetBinlogs() {
					id := b.GetLogID()
					if id == 0 && b.GetLogPath() != "" {
						var err error
						id, err = binlog.GetLogIDFromBingLogPath(b.GetLogPath())
						if err != nil {
							return nil, err
						}
					}
					ids = append(ids, id)
				}
				matched = &indexpb.AnalyzeColumnGroup{GroupId: g.GetFieldID(), LogIds: ids}
				break
			}
		}
		if matched == nil || len(matched.LogIds) == 0 {
			return nil, merr.WrapErrDataIntegrityMsg("missing cluster score vector input for segment %d", segID)
		}
		if seg.GetStorageVersion() == storage.StorageV2 {
			source.PackedLog = matched
		} else {
			source.LogIDs = matched.LogIds
		}
	}
	return buildAnalyzeInfo(&workerpb.AnalyzeRequest{
		TaskID:        at.req.GetTaskID(),
		CollectionID:  scope.GetCollectionId(),
		PartitionID:   scope.GetPartitionId(),
		Version:       at.req.GetVersion(),
		StorageConfig: at.req.GetStorageConfig(),
		FieldID:       f.GetFieldID(),
		Field:         f,
		Dim:           dim,
		FieldType:     f.GetDataType(),
		Mode:          clusteringpb.AnalyzeMode_VectorClusterScore,
		SegmentStats:  map[int64]*indexpb.SegmentStats{segID: source},
	}), nil
}

// Sample callbacks arrive in physical row order. Only row-stat chunks touched
// by the sample are read, and one decoded chunk is retained at any time.
type scoreMembershipReader struct {
	paths       []string
	rows        []int64
	cm          storage.ChunkManager
	snapshot    *clusterutil.Snapshot
	group, base int64
	stats       *clusterutil.VectorRowStats
}

func (r *scoreMembershipReader) offsets(ctx context.Context, first int64, count int) ([]uint32, error) {
	out := make([]uint32, 0, count)
	for len(out) < count {
		for len(r.rows) > 0 && first-r.base >= r.rows[0] {
			r.base += r.rows[0]
			r.paths = r.paths[1:]
			r.rows = r.rows[1:]
			r.stats = nil
		}
		if len(r.rows) == 0 || first < r.base {
			return nil, merr.WrapErrDataIntegrityMsg("cluster score row outside membership stats")
		}
		if r.stats == nil {
			raw, err := r.cm.Read(ctx, r.paths[0])
			if err != nil {
				return nil, err
			}
			r.stats, err = clusterutil.UnmarshalVectorRowStats(raw, r.rows[0])
			if err != nil {
				return nil, err
			}
		}
		off := int(first - r.base)
		take := min(count-len(out), len(r.stats.ClusterIDs)-off)
		for _, id := range r.stats.ClusterIDs[off : off+take] {
			group, ok := r.snapshot.Group(id)
			if !ok || group != r.group {
				return nil, merr.WrapErrDataIntegrityMsg("cluster score row %d belongs to group %d, expected %d", id, group, r.group)
			}
			pos, ok := r.snapshot.Offset(id)
			if !ok {
				return nil, merr.WrapErrDataIntegrityMsg("cluster score row %d has no offset", id)
			}
			out = append(out, uint32(pos))
		}
		first += int64(take)
	}
	return out, nil
}
