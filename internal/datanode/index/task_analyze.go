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
	"time"

	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/analyzecgowrapper"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
)

var _ Task = (*analyzeTask)(nil)

type analyzeTask struct {
	ident  string
	ctx    context.Context
	cancel context.CancelFunc
	req    *workerpb.AnalyzeRequest

	tr       *timerecord.TimeRecorder
	queueDur time.Duration
	cm       storage.ChunkManager
	manager  *TaskManager
	info     *AnalyzeTaskInfo
	analyze  analyzecgowrapper.CodecAnalyze
	resource taskcommon.Resource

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
	mlog.Info(ctx, "Begin to prepare analyze task",
		mlog.String("clusterID", at.req.GetClusterID()),
		mlog.Int64("TaskID", at.req.GetTaskID()),
		mlog.Int64("Collection", at.req.GetCollectionID()),
		mlog.FieldPartitionID(at.req.GetPartitionID()),
		mlog.FieldFieldID(at.req.GetFieldID()),
		mlog.String("mode", at.req.GetMode().String()))
	return nil
}

func (at *analyzeTask) Execute(ctx context.Context) error {
	log := mlog.With(mlog.String("clusterID", at.req.GetClusterID()),
		mlog.Int64("TaskID", at.req.GetTaskID()), mlog.Int64("Collection", at.req.GetCollectionID()),
		mlog.FieldPartitionID(at.req.GetPartitionID()), mlog.FieldFieldID(at.req.GetFieldID()),
		mlog.String("mode", at.req.GetMode().String()))

	log.Info(ctx, "Begin to execute analyze task")

	switch at.req.GetMode() {
	case clusteringpb.AnalyzeMode_TrainAndAssign:
		analyzeInfo := buildAnalyzeInfo(at.req)
		var err error
		at.analyze, err = analyzecgowrapper.Analyze(ctx, analyzeInfo, at.pluginContext)
		if err != nil {
			log.Error(ctx, "failed to analyze data", mlog.Err(err))
			return err
		}
	case clusteringpb.AnalyzeMode_RefreshStats:
		if err := at.executeRefreshStats(ctx); err != nil {
			log.Error(ctx, "failed to refresh cluster stats", mlog.Err(err))
			return err
		}
	case clusteringpb.AnalyzeMode_MeasureClusterScore:
		if err := at.executeMeasureClusterScore(ctx); err != nil {
			log.Error(ctx, "failed to measure cluster score", mlog.Err(err))
			return err
		}
	default:
		return merr.WrapErrDataIntegrityMsg("unsupported Analyze mode %s", at.req.GetMode())
	}

	analyzeLatency := at.tr.RecordSpan()
	log.Info(ctx, "analyze done", mlog.Int64("analyze cost", analyzeLatency.Milliseconds()))
	return nil
}

func (at *analyzeTask) PostExecute(ctx context.Context) error {
	if at.req.GetMode() != clusteringpb.AnalyzeMode_TrainAndAssign {
		at.tr.Elapse("cluster stats task done")
		return nil
	}
	log := mlog.With(mlog.String("clusterID", at.req.GetClusterID()),
		mlog.Int64("TaskID", at.req.GetTaskID()), mlog.Int64("Collection", at.req.GetCollectionID()),
		mlog.FieldPartitionID(at.req.GetPartitionID()), mlog.FieldFieldID(at.req.GetFieldID()))
	gc := func() {
		if at.analyze != nil {
			if err := at.analyze.Delete(); err != nil {
				log.Error(ctx, "analyzeTask Delete failed", mlog.Err(err))
			}
		}
	}
	defer gc()

	centroidsFile, _, err := at.analyze.GetCentroidsMeta()
	if err != nil {
		log.Error(ctx, "failed to get analyze centroids meta", mlog.Err(err))
		return err
	}
	log.Info(ctx, "analyze result", mlog.String("centroidsFile", centroidsFile))

	at.manager.StoreAnalyzeFilesAndStatistic(at.req.GetClusterID(),
		at.req.GetTaskID(),
		at.info,
		centroidsFile)
	at.tr.Elapse("analyze task all done")
	log.Info(ctx, "Successfully save analyze files")
	return nil
}

func (at *analyzeTask) OnEnqueue(ctx context.Context) error {
	at.queueDur = 0
	at.tr.RecordSpan()

	mlog.Info(ctx, "analyzeTask enqueued", mlog.String("clusterID", at.req.GetClusterID()),
		mlog.Int64("TaskID", at.req.GetTaskID()),
		mlog.String("mode", at.req.GetMode().String()))
	return nil
}

func (at *analyzeTask) SetState(state indexpb.JobState, failReason string) {
	at.manager.StoreAnalyzeTaskState(at.req.GetClusterID(), at.req.GetTaskID(), at.info, state, failReason)
}

func (at *analyzeTask) GetState() indexpb.JobState {
	return at.manager.LoadAnalyzeTaskState(at.req.GetClusterID(), at.req.GetTaskID())
}

func (at *analyzeTask) Reset() {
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
	at.pluginContext = nil
}
