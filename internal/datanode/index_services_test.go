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

package datanode

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datanode/importv2"
	"github.com/milvus-io/milvus/internal/datanode/importv3"
	"github.com/milvus-io/milvus/internal/datanode/index"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/analyzecgowrapper"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/internal/util/indexcgowrapper"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/cgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestIndexTaskWhenStoppingNode(t *testing.T) {
	ctx := context.TODO()
	paramtable.Init()
	manager := index.NewTaskManager(ctx)

	attempt := &index.IndexTaskInfo{
		State: commonpb.IndexState_InProgress,
	}
	manager.LoadOrStoreIndexTask("cluster-1", 1, attempt)
	manager.LoadOrStoreIndexTask("cluster-2", 2, &index.IndexTaskInfo{
		State: commonpb.IndexState_Finished,
	})

	assert.True(t, manager.HasInProgressTask())
	go func() {
		time.Sleep(2 * time.Second)
		manager.StoreIndexTaskState("cluster-1", 1, attempt, commonpb.IndexState_Finished, "")
	}()
	noTaskChan := make(chan struct{})
	go func() {
		manager.WaitTaskFinish()
		close(noTaskChan)
	}()
	select {
	case <-noTaskChan:
	case <-time.After(5 * time.Second):
		assert.Fail(t, "timeout task chan")
	}
}

func TestDataNodeStopWaitsForIndexTasksBeforeClosingSegcore(t *testing.T) {
	paramtable.Init()
	node := NewDataNode(context.Background())

	entered := make(chan context.Context, 1)
	release := make(chan struct{})
	buildMock := mockey.Mock(indexcgowrapper.CreateIndexBuilder).To(
		func(ctx context.Context, _ *indexcgopb.BuildIndexInfo) (indexcgowrapper.PreparedIndex, error) {
			entered <- ctx
			<-release // A native call can outlive cancellation.
			return nil, context.Canceled
		}).Build()
	defer buildMock.UnPatch()
	segcoreClosed := make(chan struct{})
	closeMock := mockey.Mock(index.CloseSegcore).To(func() { close(segcoreClosed) }).Build()
	defer closeMock.UnPatch()

	require.NoError(t, node.taskScheduler.Start())
	releaseTask := sync.OnceFunc(func() { close(release) })
	defer func() {
		releaseTask()
		node.Stop()
		node.taskScheduler.Wait()
	}()

	status, err := node.createIndexTask(node.ctx, &workerpb.CreateJobRequest{
		ClusterID: "cluster", BuildID: 1, CollectionID: 1, TaskSlot: 1,
		Field:         &schemapb.FieldSchema{FieldID: 101, DataType: schemapb.DataType_FloatVector},
		IndexParams:   []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "FLAT"}},
		StorageConfig: &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()},
	}, taskcommon.Resource{})
	require.NoError(t, err)
	require.NoError(t, merr.Error(status))

	select {
	case ctx := <-entered:
		go node.Stop()
		select {
		case <-ctx.Done():
		case <-time.After(5 * time.Second):
			t.Fatal("shutdown did not cancel the index task")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("index task did not enter the native call")
	}
	select {
	case <-segcoreClosed:
		t.Fatal("Segcore closed while the index task was still in the native call")
	case <-time.After(100 * time.Millisecond):
	}
	releaseTask()
	select {
	case <-segcoreClosed:
	case <-time.After(5 * time.Second):
		t.Fatal("Segcore did not close after the index task exited")
	}
}

type fakeServiceIndex struct{}

func (fakeServiceIndex) Delete() error { return nil }
func (fakeServiceIndex) UpLoad() (*cgopb.IndexStats, error) {
	return &cgopb.IndexStats{SerializedIndexInfos: []*cgopb.SerializedIndexFileInfo{{FileName: "text-index", FileSize: 10}}}, nil
}

type waitingServiceIndex struct {
	fakeServiceIndex
	admitted atomic.Bool
	notified sync.Once
	waiting  chan struct{}
	building chan struct{}
	release  chan struct{}
}

func (*waitingServiceIndex) LoadData() error { return nil }
func (i *waitingServiceIndex) TryReserveBuild() (bool, error) {
	i.notified.Do(func() { close(i.waiting) })
	return i.admitted.Load(), nil
}

func (i *waitingServiceIndex) Build() error {
	close(i.building)
	<-i.release
	return nil
}

type loadCountingServiceIndex struct {
	waitingServiceIndex
	loads, deletes atomic.Int32
}

func (i *loadCountingServiceIndex) LoadData() error { i.loads.Add(1); return nil }
func (i *loadCountingServiceIndex) Delete() error   { i.deletes.Add(1); return nil }

func TestDataNodeStopDoesNotLoadCanceledIndexTasks(t *testing.T) {
	paramtable.Init()
	node := NewDataNode(context.Background())
	builder := &loadCountingServiceIndex{}
	entered := make(chan struct{})
	create := mockey.Mock(indexcgowrapper.CreateIndexBuilder).To(
		func(ctx context.Context, _ *indexcgopb.BuildIndexInfo) (indexcgowrapper.PreparedIndex, error) {
			close(entered)
			<-ctx.Done() // The native call returns its builder only after shutdown canceled the task.
			return builder, nil
		}).Build()
	defer create.UnPatch()
	closeMock := mockey.Mock(index.CloseSegcore).Return().Build()
	defer closeMock.UnPatch()

	require.NoError(t, node.taskScheduler.Start())
	status, err := node.createIndexTask(node.ctx, &workerpb.CreateJobRequest{
		ClusterID: "cluster", BuildID: 1, CollectionID: 1, TaskSlot: 1,
		Field:         &schemapb.FieldSchema{FieldID: 101, DataType: schemapb.DataType_FloatVector},
		IndexParams:   []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "FLAT"}},
		StorageConfig: &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()},
	}, taskcommon.Resource{CPU: 1, Memory: 64})
	require.NoError(t, merr.CheckRPCCall(status, err))
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("index task did not enter the native call")
	}
	queue := node.taskScheduler.TaskQueue
	require.EqualValues(t, 1, queue.GetUsingSlot())
	require.Equal(t, taskcommon.Resource{CPU: 1, Memory: 64}, queue.GetUsingResource())

	require.NoError(t, node.Stop())
	require.Zero(t, builder.loads.Load())
	require.EqualValues(t, 1, builder.deletes.Load())
	require.Nil(t, node.taskManager.GetIndexTaskInfo("cluster", 1))
	require.Zero(t, queue.GetUsingSlot())
	require.True(t, queue.GetUsingResource().IsZero())
}

func TestQuerySlotCountsTaskWaitingForBuildAdmission(t *testing.T) {
	paramtable.Init()
	slots := mockey.Mock(index.CalculateNodeSlots).Return(int64(128)).Build()
	defer slots.UnPatch()
	builder := &waitingServiceIndex{
		waiting: make(chan struct{}), building: make(chan struct{}), release: make(chan struct{}),
	}
	create := mockey.Mock(indexcgowrapper.CreateIndexBuilder).Return(builder, nil).Build()
	defer create.UnPatch()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	node := NewDataNode(ctx)
	defer node.cancel()
	node.importScheduler = importv2.NewScheduler(importv2.NewTaskManager())
	node.importV3Scheduler = importv3.NewScheduler(ctx, nodeTaskCapacity, importv3.NewMetrics(1))
	defer node.importV3Scheduler.Close()
	node.UpdateStateCode(commonpb.StateCode_Healthy)
	require.NoError(t, node.taskScheduler.Start())
	var release sync.Once
	defer func() {
		release.Do(func() { close(builder.release) })
		node.taskScheduler.Close()
		node.taskScheduler.Wait()
	}()
	query := func() int64 {
		resp, err := node.QuerySlot(ctx, &datapb.QuerySlotRequest{})
		require.NoError(t, err)
		require.NoError(t, merr.Error(resp.GetStatus()))
		return resp.GetAvailableSlots()
	}
	require.EqualValues(t, 128, query())
	taskCtx, taskCancel := context.WithCancel(ctx)
	defer taskCancel()
	task := index.NewIndexBuildTask(taskCtx, taskCancel, &workerpb.CreateJobRequest{
		ClusterID: "waiting-slots", BuildID: 900, TaskSlot: 64,
		CollectionID: 1, PartitionID: 2, SegmentID: 3, NumRows: 1, Dim: 4,
		Field:         &schemapb.FieldSchema{FieldID: 100, DataType: schemapb.DataType_FloatVector},
		IndexParams:   []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "FLAT"}},
		TypeParams:    []*commonpb.KeyValuePair{{Key: "dim", Value: "4"}},
		StorageConfig: &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()},
	}, nil, node.taskManager, nil, nil, taskcommon.Resource{})
	require.NoError(t, node.taskScheduler.TaskQueue.Enqueue(task))
	select {
	case <-builder.waiting:
	case <-time.After(5 * time.Second):
		t.Fatal("task never reached build admission")
	}
	used, queued := node.taskScheduler.TaskQueue.GetSlotUsage()
	require.EqualValues(t, 64, used)
	require.Zero(t, queued)
	require.EqualValues(t, 64, query())
	builder.admitted.Store(true)
	select {
	case <-builder.building:
	case <-time.After(5 * time.Second):
		t.Fatal("task never started building")
	}
	require.EqualValues(t, 64, query())
	release.Do(func() { close(builder.release) })
	require.Eventually(t, func() bool { return query() == 128 }, 5*time.Second, time.Millisecond)
}

func TestCreateAnalyzeTaskPropagatesPluginContext(t *testing.T) {
	paramtable.Init()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	node := NewDataNode(ctx)
	node.importScheduler = importv2.NewScheduler(importv2.NewTaskManager())
	defer node.cancel()

	requestContext := []*commonpb.KeyValuePair{{Key: "cipher-context", Value: "opaque"}}
	expected := &indexcgopb.StoragePluginContext{
		EncryptionZoneId: 17,
		CollectionId:     1,
		EncryptionKey:    "unsafe-key",
	}
	parseMock := mockey.Mock(hookutil.GetCPluginContext).To(
		func(got []*commonpb.KeyValuePair, collectionID int64) (*indexcgopb.StoragePluginContext, error) {
			require.Equal(t, requestContext, got)
			require.Equal(t, expected.GetCollectionId(), collectionID)
			return expected, nil
		}).Build()
	defer parseMock.UnPatch()

	var captured *indexcgopb.StoragePluginContext
	analyzeMock := mockey.Mock(analyzecgowrapper.Analyze).To(
		func(_ context.Context, _ *clusteringpb.AnalyzeInfo, pluginContext *indexcgopb.StoragePluginContext) (analyzecgowrapper.CodecAnalyze, error) {
			captured = pluginContext
			return nil, nil
		}).Build()
	defer analyzeMock.UnPatch()

	status, err := node.createAnalyzeTask(ctx, &workerpb.AnalyzeRequest{
		ClusterID:     "cluster",
		TaskID:        100,
		CollectionID:  expected.GetCollectionId(),
		PartitionID:   2,
		FieldID:       101,
		FieldName:     "vector",
		FieldType:     schemapb.DataType_FloatVector,
		Dim:           8,
		PluginContext: requestContext,
		StorageConfig: &indexpb.StorageConfig{RootPath: t.TempDir(), StorageType: "local"},
	}, taskcommon.Resource{})
	require.NoError(t, err)
	require.NoError(t, merr.Error(status))

	task := node.taskScheduler.TaskQueue.PopUnissuedTask(true)
	require.NotNil(t, task)
	require.NoError(t, task.Execute(ctx))
	require.Equal(t, expected, captured)
}

func TestCreateAnalyzeTaskPluginContextErrorDoesNotRegisterTask(t *testing.T) {
	paramtable.Init()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	node := NewDataNode(ctx)
	node.importScheduler = importv2.NewScheduler(importv2.NewTaskManager())
	defer node.cancel()
	parseMock := mockey.Mock(hookutil.GetCPluginContext).Return(nil, assert.AnError).Build()
	defer parseMock.UnPatch()

	const taskID = int64(100)
	status, err := node.createAnalyzeTask(ctx, &workerpb.AnalyzeRequest{
		ClusterID:    "cluster",
		TaskID:       taskID,
		CollectionID: 1,
	}, taskcommon.Resource{})
	require.NoError(t, err)
	taskErr := merr.Error(status)
	require.Error(t, taskErr)
	require.Nil(t, node.taskManager.GetAnalyzeTaskInfo("cluster", taskID))
}

func TestCreateStatsTaskPropagatesPluginContext(t *testing.T) {
	paramtable.Init()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	node := NewDataNode(ctx)
	node.importScheduler = importv2.NewScheduler(importv2.NewTaskManager())
	defer node.cancel()

	requestContext := []*commonpb.KeyValuePair{{Key: "cipher-context", Value: "opaque"}}
	expected := &indexcgopb.StoragePluginContext{
		EncryptionZoneId: 17,
		CollectionId:     1,
		EncryptionKey:    "unsafe-key",
	}
	parseMock := mockey.Mock(hookutil.GetCPluginContext).To(
		func(got []*commonpb.KeyValuePair, collectionID int64) (*indexcgopb.StoragePluginContext, error) {
			require.Equal(t, requestContext, got)
			require.Equal(t, expected.GetCollectionId(), collectionID)
			return expected, nil
		}).Build()
	defer parseMock.UnPatch()

	var captured *indexcgopb.BuildIndexInfo
	buildMock := mockey.Mock(indexcgowrapper.CreateIndex).To(
		func(_ context.Context, info *indexcgopb.BuildIndexInfo) (indexcgowrapper.CodecIndex, error) {
			captured = info
			return fakeServiceIndex{}, nil
		}).Build()
	defer buildMock.UnPatch()

	const fieldID = int64(101)
	status, err := node.createStatsTask(ctx, &workerpb.CreateStatsRequest{
		ClusterID:       "cluster",
		TaskID:          100,
		CollectionID:    expected.GetCollectionId(),
		PartitionID:     2,
		SegmentID:       3,
		TargetSegmentID: 4,
		SubJobType:      indexpb.StatsSubJob_TextIndexJob,
		StorageVersion:  storage.StorageV2,
		PluginContext:   requestContext,
		StorageConfig:   &indexpb.StorageConfig{RootPath: t.TempDir(), StorageType: "local"},
		Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
			{
				FieldID:  fieldID,
				Name:     "text",
				DataType: schemapb.DataType_VarChar,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: "enable_match", Value: "true"},
				},
			},
		}},
		InsertLogs: []*datapb.FieldBinlog{{
			FieldID: fieldID,
			Binlogs: []*datapb.Binlog{{LogID: 1}},
		}},
	}, taskcommon.Resource{})
	require.NoError(t, err)
	require.NoError(t, merr.Error(status))

	task := node.taskScheduler.TaskQueue.PopUnissuedTask(true)
	require.NotNil(t, task)
	require.NoError(t, task.Execute(ctx))
	require.NotNil(t, captured)
	require.Equal(t, expected, captured.GetStoragePluginContext())
}

func TestCreateStatsTaskPluginContextErrorDoesNotRegisterTask(t *testing.T) {
	paramtable.Init()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	node := NewDataNode(ctx)
	node.importScheduler = importv2.NewScheduler(importv2.NewTaskManager())
	defer node.cancel()
	parseMock := mockey.Mock(hookutil.GetCPluginContext).Return(nil, assert.AnError).Build()
	defer parseMock.UnPatch()

	const taskID = int64(100)
	status, err := node.createStatsTask(ctx, &workerpb.CreateStatsRequest{
		ClusterID:    "cluster",
		TaskID:       taskID,
		CollectionID: 1,
	}, taskcommon.Resource{})
	require.NoError(t, err)
	taskErr := merr.Error(status)
	require.Error(t, taskErr)
	require.Nil(t, node.taskManager.GetStatsTaskInfo("cluster", taskID))
}

func TestCreateIndexTaskPluginContextErrorRollsBackRegistration(t *testing.T) {
	paramtable.Init()
	node := NewDataNode(context.Background())
	defer node.cancel()
	mock := mockey.Mock(hookutil.GetCPluginContext).Return(nil, assert.AnError).Build()
	defer mock.UnPatch()

	req := &workerpb.CreateJobRequest{
		ClusterID: "cluster", BuildID: 1, CollectionID: 1,
		StorageConfig: &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()},
	}
	status, err := node.createIndexTask(node.ctx, req, taskcommon.Resource{})
	require.NoError(t, err)
	require.Error(t, merr.Error(status))
	require.Nil(t, node.taskManager.GetIndexTaskInfo(req.GetClusterID(), req.GetBuildID()))
}

func TestCreateIndexTaskInitializesIndexStorePathVersion(t *testing.T) {
	t.Run("createIndexTask", func(t *testing.T) {
		ctx := context.Background()
		paramtable.Init()
		node := NewDataNode(ctx)
		node.importScheduler = importv2.NewScheduler(importv2.NewTaskManager())
		node.UpdateStateCode(commonpb.StateCode_Healthy)

		req := &workerpb.CreateJobRequest{
			ClusterID:             "cluster-1",
			BuildID:               1,
			StorageConfig:         &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()},
			IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_COLLECTION_ROOTED,
		}
		status, err := node.createIndexTask(ctx, req, taskcommon.Resource{})
		require.NoError(t, err)
		require.NoError(t, merr.Error(status))

		info := node.taskManager.GetIndexTaskInfo(req.GetClusterID(), req.GetBuildID())
		require.NotNil(t, info)
		assert.Equal(t, req.GetIndexStorePathVersion(), info.IndexStorePathVersion)
	})
}

type IndexServiceSuite struct {
	suite.Suite

	collID        int64
	partID        int64
	segID         int64
	fieldID       int64
	logID         int64
	numRows       int64
	data          []*storage.Blob
	deleteData    []*storage.Blob
	node          *DataNode
	storageConfig *indexpb.StorageConfig
	cm            storage.ChunkManager
}

func TestIndexServiceSuite(t *testing.T) {
	suite.Run(t, new(IndexServiceSuite))
}

func (s *IndexServiceSuite) SetupTest() {
	s.collID = 1
	s.partID = 2
	s.segID = 3
	s.fieldID = 111
	s.logID = 10000
	s.numRows = 3000
	paramtable.Init()
	paramtable.Get().MinioCfg.RootPath.SwapTempValue("index-service-ut")

	var err error
	s.data, err = generateTestData(s.collID, s.partID, s.segID, int(s.numRows))
	s.NoError(err)

	s.deleteData, err = generateDeleteData(s.collID, s.partID, s.segID, int(s.numRows))
	s.NoError(err)

	s.storageConfig = &indexpb.StorageConfig{
		Address:           paramtable.Get().MinioCfg.Address.GetValue(),
		AccessKeyID:       paramtable.Get().MinioCfg.AccessKeyID.GetValue(),
		SecretAccessKey:   paramtable.Get().MinioCfg.SecretAccessKey.GetValue(),
		UseSSL:            paramtable.Get().MinioCfg.UseSSL.GetAsBool(),
		SslCACert:         paramtable.Get().MinioCfg.SslCACert.GetValue(),
		BucketName:        paramtable.Get().MinioCfg.BucketName.GetValue(),
		RootPath:          paramtable.Get().MinioCfg.RootPath.GetValue(),
		UseIAM:            paramtable.Get().MinioCfg.UseIAM.GetAsBool(),
		IAMEndpoint:       paramtable.Get().MinioCfg.IAMEndpoint.GetValue(),
		StorageType:       paramtable.Get().CommonCfg.StorageType.GetValue(),
		Region:            paramtable.Get().MinioCfg.Region.GetValue(),
		UseVirtualHost:    paramtable.Get().MinioCfg.UseVirtualHost.GetAsBool(),
		CloudProvider:     paramtable.Get().MinioCfg.CloudProvider.GetValue(),
		RequestTimeoutMs:  paramtable.Get().MinioCfg.RequestTimeoutMs.GetAsInt64(),
		GcpCredentialJSON: paramtable.Get().MinioCfg.GcpCredentialJSON.GetValue(),
	}

	ctx := context.TODO()

	s.node = NewDataNode(ctx)

	err = s.node.Init()
	s.NoError(err)

	err = s.node.Start()
	s.NoError(err)

	s.cm, err = s.node.storageFactory.NewChunkManager(context.Background(), s.storageConfig)
	s.NoError(err)
	logID := int64(10000)
	for i, blob := range s.data {
		fID, _ := strconv.ParseInt(blob.GetKey(), 10, 64)
		filePath, err := binlog.BuildLogPath(storage.InsertBinlog, s.collID, s.partID, s.segID, fID, logID+int64(i))
		s.NoError(err)
		err = s.cm.Write(context.Background(), filePath, blob.GetValue())
		s.NoError(err)
	}
	for i, blob := range s.deleteData {
		fID, _ := strconv.ParseInt(blob.GetKey(), 10, 64)
		filePath, err := binlog.BuildLogPath(storage.DeleteBinlog, s.collID, s.partID, s.segID, fID, logID+int64(i))
		s.NoError(err)
		err = s.cm.Write(context.Background(), filePath, blob.GetValue())
		s.NoError(err)
	}
}

func (s *IndexServiceSuite) TearDownSuite() {
	err := s.cm.RemoveWithPrefix(context.Background(), "index-service-ut")
	s.NoError(err)
	paramtable.Get().MinioCfg.RootPath.SwapTempValue("files")

	err = s.node.Stop()
	s.NoError(err)
}

func (s *IndexServiceSuite) Test_CreateIndexJob_Compatibility() {
	s.Run("create vec index", func() {
		ctx := context.Background()

		s.Run("v2.3.x", func() {
			buildID := int64(1)
			dataPath, err := binlog.BuildLogPath(storage.InsertBinlog, s.collID, s.partID, s.segID, s.fieldID, s.logID+13)
			s.NoError(err)
			req := &workerpb.CreateJobRequest{
				ClusterID:       "cluster1",
				IndexFilePrefix: "index-service-ut/index_files",
				BuildID:         buildID,
				DataPaths:       []string{dataPath},
				IndexVersion:    1,
				StorageConfig:   s.storageConfig,
				IndexParams: []*commonpb.KeyValuePair{
					{
						Key: "index_type", Value: "HNSW",
					},
					{
						Key: "metric_type", Value: "L2",
					},
					{
						Key: "M", Value: "4",
					},
					{
						Key: "efConstruction", Value: "16",
					},
				},
				TypeParams: []*commonpb.KeyValuePair{
					{
						Key: "dim", Value: "8",
					},
				},
				NumRows: s.numRows,
			}

			status, err := s.node.createIndexTask(ctx, req, taskcommon.Resource{})
			s.NoError(err)
			err = merr.Error(status)
			s.NoError(err)

			for {
				state := s.node.taskManager.LoadIndexTaskState("cluster1", buildID)
				if state == commonpb.IndexState_Finished {
					break
				}
				require.Equal(s.T(), commonpb.IndexState_InProgress, state)
				time.Sleep(time.Second)
			}

			status, err = s.node.DropJobsV2(ctx, &workerpb.DropJobsV2Request{
				JobType:   indexpb.JobType_JobTypeIndexJob,
				ClusterID: "cluster1",
				TaskIDs:   []int64{buildID},
			})
			s.NoError(err)
			err = merr.Error(status)
			s.NoError(err)
		})

		s.Run("v2.4.x", func() {
			buildID := int64(2)
			req := &workerpb.CreateJobRequest{
				ClusterID:       "cluster1",
				IndexFilePrefix: "index-service-ut/index_files",
				BuildID:         buildID,
				DataPaths:       nil,
				IndexVersion:    1,
				StorageConfig:   s.storageConfig,
				IndexParams: []*commonpb.KeyValuePair{
					{
						Key: "index_type", Value: "HNSW",
					},
					{
						Key: "metric_type", Value: "L2",
					},
					{
						Key: "M", Value: "4",
					},
					{
						Key: "efConstruction", Value: "16",
					},
				},
				TypeParams: []*commonpb.KeyValuePair{
					{
						Key: "dim", Value: "8",
					},
				},
				NumRows:             s.numRows,
				CurrentIndexVersion: 0,
				CollectionID:        s.collID,
				PartitionID:         s.partID,
				SegmentID:           s.segID,
				FieldID:             s.fieldID,
				// v2.4.x does not fill the field type
				Dim:     8,
				DataIds: []int64{s.logID + 13},
			}

			status, err := s.node.createIndexTask(ctx, req, taskcommon.Resource{})
			s.NoError(err)
			err = merr.Error(status)
			s.NoError(err)

			for {
				state := s.node.taskManager.LoadIndexTaskState("cluster1", buildID)
				if state == commonpb.IndexState_Finished {
					break
				}
				require.Equal(s.T(), commonpb.IndexState_InProgress, state)
				time.Sleep(time.Second)
			}

			status, err = s.node.DropJobsV2(ctx, &workerpb.DropJobsV2Request{
				JobType:   indexpb.JobType_JobTypeIndexJob,
				ClusterID: "cluster1",
				TaskIDs:   []int64{buildID},
			})
			s.NoError(err)
			err = merr.Error(status)
			s.NoError(err)
		})

		s.Run("v2.5.x", func() {
			buildID := int64(3)
			req := &workerpb.CreateJobRequest{
				ClusterID:       "cluster1",
				IndexFilePrefix: "index-service-ut/index_files",
				BuildID:         buildID,
				IndexVersion:    1,
				StorageConfig:   s.storageConfig,
				IndexParams: []*commonpb.KeyValuePair{
					{
						Key: "index_type", Value: "HNSW",
					},
					{
						Key: "metric_type", Value: "L2",
					},
					{
						Key: "M", Value: "4",
					},
					{
						Key: "efConstruction", Value: "16",
					},
				},
				TypeParams: []*commonpb.KeyValuePair{
					{
						Key: "dim", Value: "8",
					},
				},
				NumRows:                   s.numRows,
				CurrentIndexVersion:       0,
				CurrentScalarIndexVersion: 1,
				CollectionID:              s.collID,
				PartitionID:               s.partID,
				SegmentID:                 s.segID,
				FieldID:                   s.fieldID,
				FieldName:                 "floatVector",
				FieldType:                 schemapb.DataType_FloatVector,
				Dim:                       8,
				DataIds:                   []int64{s.logID + 13},
				Field: &schemapb.FieldSchema{
					FieldID:  s.fieldID,
					Name:     "floatVector",
					DataType: schemapb.DataType_FloatVector,
				},
			}

			status, err := s.node.createIndexTask(ctx, req, taskcommon.Resource{})
			s.NoError(err)
			err = merr.Error(status)
			s.NoError(err)

			for {
				state := s.node.taskManager.LoadIndexTaskState("cluster1", buildID)
				if state == commonpb.IndexState_Finished {
					break
				}
				require.Equal(s.T(), commonpb.IndexState_InProgress, state)
				time.Sleep(time.Second)
			}

			status, err = s.node.DropJobsV2(ctx, &workerpb.DropJobsV2Request{
				JobType:   indexpb.JobType_JobTypeIndexJob,
				ClusterID: "cluster1",
				TaskIDs:   []int64{buildID},
			})
			s.NoError(err)
			err = merr.Error(status)
			s.NoError(err)
		})
	})
}

func (s *IndexServiceSuite) Test_CreateIndexJob_ScalarIndex() {
	ctx := context.Background()

	s.Run("int64 inverted", func() {
		buildID := int64(10)
		fieldID := int64(103)
		dataPath, err := binlog.BuildLogPath(storage.InsertBinlog, s.collID, s.partID, s.segID, fieldID, s.logID+5)
		s.NoError(err)
		req := &workerpb.CreateJobRequest{
			ClusterID:       "cluster1",
			IndexFilePrefix: "index-service-ut/index_files",
			BuildID:         buildID,
			DataPaths:       []string{dataPath},
			IndexVersion:    1,
			StorageConfig:   s.storageConfig,
			IndexParams: []*commonpb.KeyValuePair{
				{
					Key: "index_type", Value: "INVERTED",
				},
			},
			TypeParams: nil,
			NumRows:    s.numRows,
			DataIds:    []int64{s.logID + 5},
			Field: &schemapb.FieldSchema{
				FieldID:  fieldID,
				Name:     "int64",
				DataType: schemapb.DataType_Int64,
			},
			CurrentScalarIndexVersion: 1,
		}

		status, err := s.node.createIndexTask(ctx, req, taskcommon.Resource{})
		s.NoError(err)
		err = merr.Error(status)
		s.NoError(err)

		for {
			state := s.node.taskManager.LoadIndexTaskState("cluster1", buildID)
			if state == commonpb.IndexState_Finished {
				break
			}
			require.Equal(s.T(), commonpb.IndexState_InProgress, state)
			time.Sleep(time.Second)
		}

		status, err = s.node.DropJobsV2(ctx, &workerpb.DropJobsV2Request{
			JobType:   indexpb.JobType_JobTypeIndexJob,
			ClusterID: "cluster1",
			TaskIDs:   []int64{buildID},
		})
		s.NoError(err)
		err = merr.Error(status)
		s.NoError(err)
	})
}

func (s *IndexServiceSuite) Test_CreateAnalyzeTask() {
	ctx := context.Background()

	s.Run("normal case", func() {
		taskID := int64(200)
		req := &workerpb.AnalyzeRequest{
			ClusterID:    "cluster1",
			TaskID:       taskID,
			CollectionID: s.collID,
			PartitionID:  s.partID,
			FieldID:      s.fieldID,
			FieldName:    "floatVector",
			FieldType:    schemapb.DataType_FloatVector,
			SegmentStats: map[int64]*indexpb.SegmentStats{
				s.segID: {
					ID:      s.segID,
					NumRows: s.numRows,
					LogIDs:  []int64{s.logID + 13},
				},
			},
			Version:             1,
			StorageConfig:       s.storageConfig,
			Dim:                 8,
			MaxTrainSizeRatio:   0.8,
			NumClusters:         1,
			MinClusterSizeRatio: 0.01,
			MaxClusterSizeRatio: 10,
			MaxClusterSize:      5 * 1024 * 1024 * 1024,
		}

		status, err := s.node.createAnalyzeTask(ctx, req, taskcommon.Resource{})
		s.NoError(err)
		err = merr.Error(status)
		s.NoError(err)

		for {
			resp, err := s.node.queryAnalyzeTask(ctx, &workerpb.QueryJobsRequest{
				ClusterID: "cluster1",
				TaskIDs:   []int64{taskID},
			})
			s.NoError(err)
			err = merr.Error(resp.GetStatus())
			s.NoError(err)
			s.Equal(1, len(resp.GetAnalyzeJobResults().GetResults()))
			result := resp.GetAnalyzeJobResults().GetResults()[0]
			if result.GetState() == indexpb.JobState_JobStateFinished {
				centroidsFile := result.GetCentroidsFile()
				s.NotEmpty(centroidsFile)
				s.Contains(centroidsFile, "/"+common.Centroids)
				break
			}
			s.Equal(indexpb.JobState_JobStateInProgress, result.GetState())
			time.Sleep(time.Second)
		}

		status, err = s.node.DropJobsV2(ctx, &workerpb.DropJobsV2Request{
			ClusterID: "cluster1",
			TaskIDs:   []int64{taskID},
			JobType:   indexpb.JobType_JobTypeAnalyzeJob,
		})
		s.NoError(err)
		err = merr.Error(status)
		s.NoError(err)
	})
}

func (s *IndexServiceSuite) Test_CreateStatsTask() {
	ctx := context.Background()

	fieldBinlogs := make([]*datapb.FieldBinlog, 0)
	for i, field := range generateTestSchema().GetFields() {
		fieldBinlogs = append(fieldBinlogs, &datapb.FieldBinlog{
			FieldID: field.GetFieldID(),
			Binlogs: []*datapb.Binlog{{
				LogID: s.logID + int64(i),
			}},
		})
	}
	s.Run("normal case", func() {
		taskID := int64(100)
		req := &workerpb.CreateStatsRequest{
			ClusterID:          "cluster2",
			TaskID:             taskID,
			CollectionID:       s.collID,
			PartitionID:        s.partID,
			InsertChannel:      "ch1",
			SegmentID:          s.segID,
			InsertLogs:         fieldBinlogs,
			DeltaLogs:          nil,
			StorageConfig:      s.storageConfig,
			Schema:             generateTestSchema(),
			TargetSegmentID:    s.segID + 1,
			StartLogID:         s.logID + 100,
			EndLogID:           s.logID + 200,
			NumRows:            s.numRows,
			BinlogMaxSize:      131000,
			SubJobType:         indexpb.StatsSubJob_Sort,
			EnableJsonKeyStats: false,
		}

		status, err := s.node.createStatsTask(ctx, req, taskcommon.Resource{})
		s.NoError(err)
		err = merr.Error(status)
		s.NoError(err)

		for {
			resp, err := s.node.queryStatsTask(ctx, &workerpb.QueryJobsRequest{
				ClusterID: "cluster2",
				TaskIDs:   []int64{taskID},
			})
			s.NoError(err)
			err = merr.Error(resp.GetStatus())
			s.NoError(err)
			s.Equal(1, len(resp.GetStatsJobResults().GetResults()))
			if resp.GetStatsJobResults().GetResults()[0].GetState() == indexpb.JobState_JobStateFinished {
				s.NotZero(len(resp.GetStatsJobResults().GetResults()[0].GetInsertLogs()))
				s.NotZero(len(resp.GetStatsJobResults().GetResults()[0].GetStatsLogs()))
				s.Equal(s.numRows, resp.GetStatsJobResults().GetResults()[0].GetNumRows())
				break
			}
			s.Equal(indexpb.JobState_JobStateInProgress, resp.GetStatsJobResults().GetResults()[0].GetState())
			time.Sleep(time.Second)
		}

		slotResp, err := s.node.QuerySlot(ctx, &datapb.QuerySlotRequest{})
		s.NoError(err)
		err = merr.Error(slotResp.GetStatus())
		s.NoError(err)

		status, err = s.node.DropJobsV2(ctx, &workerpb.DropJobsV2Request{
			ClusterID: "cluster2",
			TaskIDs:   []int64{taskID},
			JobType:   indexpb.JobType_JobTypeStatsJob,
		})
		s.NoError(err)
		err = merr.Error(status)
		s.NoError(err)
	})

	s.Run("all deleted", func() {
		deltaLogs := make([]*datapb.FieldBinlog, 0)
		for i := range s.deleteData {
			deltaLogs = append(deltaLogs, &datapb.FieldBinlog{
				Binlogs: []*datapb.Binlog{{
					EntriesNum:    s.numRows,
					LogSize:       int64(len(s.deleteData[0].GetValue())),
					MemorySize:    s.deleteData[0].GetMemorySize(),
					LogID:         s.logID + int64(i),
					TimestampFrom: 1,
					TimestampTo:   3001,
				}},
			})
		}
		taskID := int64(200)
		req := &workerpb.CreateStatsRequest{
			ClusterID:       "cluster2",
			TaskID:          taskID,
			CollectionID:    s.collID,
			PartitionID:     s.partID,
			InsertChannel:   "ch1",
			SegmentID:       s.segID,
			InsertLogs:      fieldBinlogs,
			DeltaLogs:       deltaLogs,
			StorageConfig:   s.storageConfig,
			Schema:          generateTestSchema(),
			TargetSegmentID: s.segID + 1,
			StartLogID:      s.logID + 100,
			EndLogID:        s.logID + 200,
			NumRows:         s.numRows,
			BinlogMaxSize:   131000,
			SubJobType:      indexpb.StatsSubJob_Sort,
		}

		status, err := s.node.createStatsTask(ctx, req, taskcommon.Resource{})
		s.NoError(err)
		err = merr.Error(status)
		s.NoError(err)

		for {
			resp, err := s.node.queryStatsTask(ctx, &workerpb.QueryJobsRequest{
				ClusterID: "cluster2",
				TaskIDs:   []int64{taskID},
			})
			s.NoError(err)
			err = merr.Error(resp.GetStatus())
			s.NoError(err)
			s.Equal(1, len(resp.GetStatsJobResults().GetResults()))
			if resp.GetStatsJobResults().GetResults()[0].GetState() == indexpb.JobState_JobStateFinished {
				s.Zero(len(resp.GetStatsJobResults().GetResults()[0].GetInsertLogs()))
				s.Equal(int64(0), resp.GetStatsJobResults().GetResults()[0].GetNumRows())
				break
			}
			s.Equal(indexpb.JobState_JobStateInProgress, resp.GetStatsJobResults().GetResults()[0].GetState())
			time.Sleep(time.Second)
		}

		slotResp, err := s.node.QuerySlot(ctx, &datapb.QuerySlotRequest{})
		s.NoError(err)
		err = merr.Error(slotResp.GetStatus())
		s.NoError(err)

		status, err = s.node.DropJobsV2(ctx, &workerpb.DropJobsV2Request{
			ClusterID: "cluster2",
			TaskIDs:   []int64{taskID},
			JobType:   indexpb.JobType_JobTypeStatsJob,
		})
		s.NoError(err)
		err = merr.Error(status)
		s.NoError(err)
	})
}

func generateTestSchema() *schemapb.CollectionSchema {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: common.TimeStampField, Name: "ts", DataType: schemapb.DataType_Int64},
		{FieldID: common.RowIDField, Name: "rowid", DataType: schemapb.DataType_Int64},
		{FieldID: 100, Name: "bool", DataType: schemapb.DataType_Bool},
		{FieldID: 101, Name: "int8", DataType: schemapb.DataType_Int8},
		{FieldID: 102, Name: "int16", DataType: schemapb.DataType_Int16},
		{FieldID: 103, Name: "int64", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 104, Name: "float", DataType: schemapb.DataType_Float},
		{FieldID: 105, Name: "double", DataType: schemapb.DataType_Double},
		{FieldID: 106, Name: "varchar", DataType: schemapb.DataType_VarChar},
		{FieldID: 107, Name: "string", DataType: schemapb.DataType_String},
		{FieldID: 108, Name: "array", DataType: schemapb.DataType_Array},
		{FieldID: 109, Name: "json", DataType: schemapb.DataType_JSON},
		{FieldID: 110, Name: "int32", DataType: schemapb.DataType_Int32},
		{FieldID: 111, Name: "floatVector", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{
			{Key: common.DimKey, Value: "8"},
		}},
		{FieldID: 112, Name: "binaryVector", DataType: schemapb.DataType_BinaryVector, TypeParams: []*commonpb.KeyValuePair{
			{Key: common.DimKey, Value: "8"},
		}},
		{FieldID: 113, Name: "float16Vector", DataType: schemapb.DataType_Float16Vector, TypeParams: []*commonpb.KeyValuePair{
			{Key: common.DimKey, Value: "8"},
		}},
		{FieldID: 114, Name: "bf16Vector", DataType: schemapb.DataType_BFloat16Vector, TypeParams: []*commonpb.KeyValuePair{
			{Key: common.DimKey, Value: "8"},
		}},
		{FieldID: 115, Name: "sparseFloatVector", DataType: schemapb.DataType_SparseFloatVector, TypeParams: []*commonpb.KeyValuePair{
			{Key: common.DimKey, Value: "28433"},
		}},
	}}

	return schema
}

func generateTestData(collID, partID, segID int64, num int) ([]*storage.Blob, error) {
	insertCodec := storage.NewInsertCodecWithSchema(&etcdpb.CollectionMeta{ID: collID, Schema: generateTestSchema()})

	var (
		field0 []int64
		field1 []int64

		field10 []bool
		field11 []int8
		field12 []int16
		field13 []int64
		field14 []float32
		field15 []float64
		field16 []string
		field17 []string
		field18 []*schemapb.ScalarField
		field19 [][]byte

		field101 []int32
		field102 []float32
		field103 []byte

		field104 []byte
		field105 []byte
		field106 [][]byte
	)

	for i := 1; i <= num; i++ {
		field0 = append(field0, int64(i))
		field1 = append(field1, int64(i))
		field10 = append(field10, true)
		field11 = append(field11, int8(i))
		field12 = append(field12, int16(i))
		field13 = append(field13, int64(i))
		field14 = append(field14, float32(i))
		field15 = append(field15, float64(i))
		field16 = append(field16, fmt.Sprint(i))
		field17 = append(field17, fmt.Sprint(i))

		arr := &schemapb.ScalarField{
			Data: &schemapb.ScalarField_IntData{
				IntData: &schemapb.IntArray{Data: []int32{int32(i), int32(i), int32(i)}},
			},
		}
		field18 = append(field18, arr)

		field19 = append(field19, []byte{byte(i)})
		field101 = append(field101, int32(i))

		f102 := make([]float32, 8)
		for j := range f102 {
			f102[j] = float32(i)
		}

		field102 = append(field102, f102...)
		field103 = append(field103, 0xff)

		f104 := make([]byte, 16)
		for j := range f104 {
			f104[j] = byte(i)
		}
		field104 = append(field104, f104...)
		field105 = append(field105, f104...)

		field106 = append(field106, typeutil.CreateSparseFloatRow([]uint32{0, uint32(18 * i), uint32(284 * i)}, []float32{1.1, 0.3, 2.4}))
	}

	data := &storage.InsertData{Data: map[int64]storage.FieldData{
		common.RowIDField:     &storage.Int64FieldData{Data: field0},
		common.TimeStampField: &storage.Int64FieldData{Data: field1},

		100: &storage.BoolFieldData{Data: field10},
		101: &storage.Int8FieldData{Data: field11},
		102: &storage.Int16FieldData{Data: field12},
		103: &storage.Int64FieldData{Data: field13},
		104: &storage.FloatFieldData{Data: field14},
		105: &storage.DoubleFieldData{Data: field15},
		106: &storage.StringFieldData{Data: field16},
		107: &storage.StringFieldData{Data: field17},
		108: &storage.ArrayFieldData{Data: field18},
		109: &storage.JSONFieldData{Data: field19},
		110: &storage.Int32FieldData{Data: field101},
		111: &storage.FloatVectorFieldData{
			Data: field102,
			Dim:  8,
		},
		112: &storage.BinaryVectorFieldData{
			Data: field103,
			Dim:  8,
		},
		113: &storage.Float16VectorFieldData{
			Data: field104,
			Dim:  8,
		},
		114: &storage.BFloat16VectorFieldData{
			Data: field105,
			Dim:  8,
		},
		115: &storage.SparseFloatVectorFieldData{
			SparseFloatArray: schemapb.SparseFloatArray{
				Dim:      28433,
				Contents: field106,
			},
		},
	}}

	blobs, err := insertCodec.Serialize(partID, segID, data)
	return blobs, err
}

func generateDeleteData(collID, partID, segID int64, num int) ([]*storage.Blob, error) {
	pks := make([]storage.PrimaryKey, 0, num)
	tss := make([]storage.Timestamp, 0, num)
	for i := 1; i <= num; i++ {
		pks = append(pks, storage.NewInt64PrimaryKey(int64(i)))
		tss = append(tss, storage.Timestamp(i+1))
	}

	deleteCodec := storage.NewDeleteCodec()
	blob, err := deleteCodec.Serialize(collID, partID, segID, &storage.DeleteData{
		Pks:      pks,
		Tss:      tss,
		RowCount: int64(num),
	})
	return []*storage.Blob{blob}, err
}

func TestLegacyJobRPCs(t *testing.T) {
	ctx := context.Background()
	node := &DataNode{}
	t.Run("CreateJob", func(t *testing.T) {
		resp, err := node.CreateJob(ctx, &workerpb.CreateJobRequest{})
		require.NoError(t, err)
		require.ErrorIs(t, merr.Error(resp), merr.ErrServiceUnimplemented)
	})
	t.Run("QueryJobs", func(t *testing.T) {
		resp, err := node.QueryJobs(ctx, &workerpb.QueryJobsRequest{})
		require.NoError(t, err)
		require.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrServiceUnimplemented)
	})
	t.Run("DropJobs", func(t *testing.T) {
		resp, err := node.DropJobs(ctx, &workerpb.DropJobsRequest{})
		require.NoError(t, err)
		require.ErrorIs(t, merr.Error(resp), merr.ErrServiceUnimplemented)
	})
	t.Run("GetJobStats", func(t *testing.T) {
		resp, err := node.GetJobStats(ctx, &workerpb.GetJobStatsRequest{})
		require.NoError(t, err)
		require.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrServiceUnimplemented)
	})
	t.Run("createIndexTask", func(t *testing.T) {
		resp, err := node.CreateJobV2(ctx, &workerpb.CreateJobV2Request{})
		require.NoError(t, err)
		require.ErrorIs(t, merr.Error(resp), merr.ErrServiceUnimplemented)
	})
	t.Run("QueryJobsV2", func(t *testing.T) {
		resp, err := node.QueryJobsV2(ctx, &workerpb.QueryJobsV2Request{})
		require.NoError(t, err)
		require.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrServiceUnimplemented)
	})
	t.Run("queryIndexTask", func(t *testing.T) {
		resp, err := node.queryIndexTask(ctx, &workerpb.QueryJobsRequest{})
		require.NoError(t, err)
		require.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrServiceUnimplemented)
	})
}
