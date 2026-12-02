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
	"strings"
	"time"

	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/analyzecgowrapper"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
)

var _ Task = (*analyzeTask)(nil)

type analyzeTask struct {
	ident  string
	ctx    context.Context
	cancel context.CancelFunc
	req    *workerpb.AnalyzeRequest

	tr                    *timerecord.TimeRecorder
	queueDur              time.Duration
	cm                    storage.ChunkManager
	expectedCentroidsFile string
	expectedCentroidBytes int64
	manager               *TaskManager
	info                  *AnalyzeTaskInfo
	analyze               analyzecgowrapper.CodecAnalyze
	resource              taskcommon.Resource

	pluginContext *indexcgopb.StoragePluginContext
}

func NewAnalyzeTask(ctx context.Context,
	cancel context.CancelFunc,
	req *workerpb.AnalyzeRequest,
	cm storage.ChunkManager,
	manager *TaskManager,
	info *AnalyzeTaskInfo,
	pluginContext *indexcgopb.StoragePluginContext,
	resource taskcommon.Resource,
) *analyzeTask {
	return &analyzeTask{
		ident:         fmt.Sprintf("%s/%d", req.GetClusterID(), req.GetTaskID()),
		ctx:           ctx,
		cancel:        cancel,
		req:           req,
		manager:       manager,
		cm:            cm,
		info:          info,
		pluginContext: pluginContext,
		resource:      resource,
		tr:            timerecord.NewTimeRecorder(fmt.Sprintf("ClusterID: %s, TaskID: %d", req.GetClusterID(), req.GetTaskID())),
	}
}

func (at *analyzeTask) Ctx() context.Context {
	return at.ctx
}

func (at *analyzeTask) Name() string {
	return at.ident
}

func (at *analyzeTask) GetSlot() int64 {
	return at.req.GetTaskSlot()
}

func (at *analyzeTask) GetResource() taskcommon.Resource {
	return at.resource
}

func (at *analyzeTask) IsVectorIndex() bool {
	return false
}

func (at *analyzeTask) PreExecute(ctx context.Context) error {
	at.queueDur = at.tr.RecordSpan()
	log := mlog.With(mlog.String("clusterID", at.req.GetClusterID()),
		mlog.Int64("TaskID", at.req.GetTaskID()), mlog.Int64("Collection", at.req.GetCollectionID()),
		mlog.FieldPartitionID(at.req.GetPartitionID()), mlog.FieldFieldID(at.req.GetFieldID()))
	log.Info(ctx, "Begin to prepare analyze task")

	log.Info(ctx, "Successfully prepare analyze task, nothing to do...")
	return nil
}

func (at *analyzeTask) Execute(ctx context.Context) error {
	log := mlog.With(mlog.String("clusterID", at.req.GetClusterID()),
		mlog.Int64("TaskID", at.req.GetTaskID()), mlog.Int64("Collection", at.req.GetCollectionID()),
		mlog.FieldPartitionID(at.req.GetPartitionID()), mlog.FieldFieldID(at.req.GetFieldID()))

	log.Info(ctx, "Begin to build analyze task")

	analyzeInfo, err := at.prepareAnalyzeInfo(ctx)
	if err != nil {
		return err
	}

	at.analyze, err = analyzecgowrapper.Analyze(ctx, analyzeInfo, at.pluginContext)
	if err != nil {
		log.Error(ctx, "failed to analyze data", mlog.Err(err))
		return err
	}

	analyzeLatency := at.tr.RecordSpan()
	log.Info(ctx, "analyze done", mlog.Int64("analyze cost", analyzeLatency.Milliseconds()))
	return nil
}

func (at *analyzeTask) PostExecute(ctx context.Context) error {
	log := mlog.With(mlog.String("clusterID", at.req.GetClusterID()),
		mlog.Int64("TaskID", at.req.GetTaskID()), mlog.Int64("Collection", at.req.GetCollectionID()),
		mlog.FieldPartitionID(at.req.GetPartitionID()), mlog.FieldFieldID(at.req.GetFieldID()))
	gc := func() {
		if err := at.analyze.Delete(); err != nil {
			log.Error(ctx, "indexBuildTask Execute CIndexDelete failed", mlog.Err(err))
		}
	}
	defer gc()

	centroidsFile, centroidsBytes, err := at.analyze.GetCentroidsMeta()
	if err != nil {
		log.Error(ctx, "failed to get analyze centroids meta", mlog.Err(err))
		return err
	}
	if at.req.GetMode() == clusteringpb.AnalyzeMode_AssignOnly && (centroidsFile != at.expectedCentroidsFile || centroidsBytes != at.expectedCentroidBytes) {
		return merr.WrapErrDataIntegrityMsg("AssignOnly centroids meta differs from frozen snapshot")
	}
	log.Info(ctx, "analyze result", mlog.String("centroidsFile", centroidsFile))

	at.manager.StoreAnalyzeFilesAndStatistic(at.req.GetClusterID(),
		at.req.GetTaskID(),
		at.info,
		centroidsFile)
	at.tr.Elapse("index building all done")
	log.Info(ctx, "Successfully save analyze files")
	return nil
}

func (at *analyzeTask) OnEnqueue(ctx context.Context) error {
	at.queueDur = 0
	at.tr.RecordSpan()

	mlog.Info(ctx, "analyzeTask enqueued", mlog.String("clusterID", at.req.GetClusterID()),
		mlog.Int64("TaskID", at.req.GetTaskID()))
	return nil
}

func (at *analyzeTask) SetState(state indexpb.JobState, failReason string) {
	at.manager.StoreAnalyzeTaskState(at.req.GetClusterID(), at.req.GetTaskID(), at.info, state, failReason)
}

func (at *analyzeTask) GetState() indexpb.JobState {
	return at.manager.LoadAnalyzeTaskState(at.req.GetClusterID(), at.req.GetTaskID())
}

func (at *analyzeTask) Reset() {
	// Reset runs from processTask's deferred cleanup on every exit path, including
	// the canceled one where PostExecute -- the only other place that releases the
	// analyze object -- is skipped. Delete is idempotent.
	if at.analyze != nil {
		if err := at.analyze.Delete(); err != nil {
			mlog.Warn(at.ctx, "failed to release analyze object on task reset", mlog.Err(err))
		}
		at.analyze = nil
	}
	at.ident = ""
	at.ctx = nil
	at.cancel = nil
	at.req = nil
	at.tr = nil
	at.queueDur = 0
	at.manager = nil
	at.cm = nil
	at.expectedCentroidsFile = ""
	at.expectedCentroidBytes = 0
	at.pluginContext = nil
}

func (at *analyzeTask) prepareAnalyzeInfo(ctx context.Context) (*clusteringpb.AnalyzeInfo, error) {
	req := at.req
	if mode := req.GetMode(); mode != clusteringpb.AnalyzeMode_TrainAndAssign && mode != clusteringpb.AnalyzeMode_AssignOnly {
		return nil, merr.WrapErrDataIntegrityMsg("unsupported Analyze mode %s", mode)
	}
	info := buildAnalyzeInfo(req)
	if req.GetMode() == clusteringpb.AnalyzeMode_AssignOnly {
		if at.cm == nil {
			return nil, merr.WrapErrServiceInternalMsg("missing object store for AssignOnly Analyze task")
		}
		ref := req.GetExpectedSnapshot()
		root := at.cm.RootPath()
		if _, _, ok := metautil.ParseClusterStatsSnapshotPath(root, ref.GetPath()); !ok {
			return nil, merr.WrapErrDataIntegrityMsg("Analyze snapshot is outside configured storage root")
		}
		data, err := at.cm.Read(ctx, ref.GetPath())
		if err != nil {
			return nil, merr.Wrap(err, "read frozen Analyze snapshot")
		}
		snapshot, err := clusterutil.UnmarshalSnapshot(data)
		if err != nil {
			return nil, err
		}
		m := snapshot.Metadata()
		if err := clusterutil.ValidateSnapshotBinding(m, ref); err != nil {
			return nil, merr.WrapErrDataIntegrity(err, "mismatched frozen Analyze snapshot")
		}
		if scope := m.GetScope(); scope.GetCollectionId() != req.GetCollectionID() || scope.GetPartitionId() != req.GetPartitionID() || scope.GetFieldId() != req.GetFieldID() {
			return nil, merr.WrapErrDataIntegrityMsg("AssignOnly snapshot scope differs from Analyze request")
		}
		if root != "" && !strings.HasPrefix(m.GetCentroidsFile(), strings.TrimSuffix(root, "/")+"/") {
			return nil, merr.WrapErrDataIntegrityMsg("AssignOnly centroids file is outside configured storage root")
		}
		if int64(len(m.GetClusterIds())) != req.GetNumClusters() || m.GetMetricType() != req.GetMetricType() || m.GetDataType() != info.GetFieldSchema().GetDataType() || m.GetDim() != info.GetDim() {
			return nil, merr.WrapErrDataIntegrityMsg("AssignOnly input differs from frozen centroid geometry")
		}
		info.CentroidsFile = m.GetCentroidsFile()
		at.expectedCentroidsFile = m.GetCentroidsFile()
		at.expectedCentroidBytes = m.GetCentroidsFileSize()
	}
	return info, nil
}
