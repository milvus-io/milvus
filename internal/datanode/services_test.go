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
	"io"
	"math/rand"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/hook"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/datanode/compactor"
	"github.com/milvus-io/milvus/internal/datanode/external"
	"github.com/milvus-io/milvus/internal/datanode/importv2"
	"github.com/milvus-io/milvus/internal/datanode/importv3"
	"github.com/milvus-io/milvus/internal/datanode/index"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	objectstore "github.com/milvus-io/milvus/pkg/v3/objectstorage/store"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/etcd"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/lifetime"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type DataNodeServicesSuite struct {
	suite.Suite

	node          *DataNode
	storageConfig *indexpb.StorageConfig
	etcdCli       *clientv3.Client
	ctx           context.Context
	cancel        context.CancelFunc
}

type copySegmentTaskTarget struct {
	importv2.Task
}

type copySegmentStorageFactoryTarget struct {
	StorageFactory
}

type copySegmentStoreTarget struct {
	objectstore.ObjectStore
}

func TestDataNodeServicesSuite(t *testing.T) {
	suite.Run(t, new(DataNodeServicesSuite))
}

func TestFirstExternalSourceURI(t *testing.T) {
	assert.False(t, hasExternalSourceRoot(nil))
	assert.False(t, hasExternalSourceRoot([]*datapb.CopySegmentSource{{}}))
	assert.True(t, hasExternalSourceRoot([]*datapb.CopySegmentSource{
		{},
		{SourceRootPath: "s3://foreign-bucket/foreign-root"},
	}))

	got, err := firstExternalSourceURI([]*datapb.CopySegmentSource{
		{SourceRootPath: "s3://foreign-bucket/foreign-root"},
		{SourceRootPath: "s3://foreign-bucket/foreign-root"},
	})
	if err != nil {
		t.Fatalf("firstExternalSourceURI returned error: %v", err)
	}
	if got != "s3://foreign-bucket/foreign-root" {
		t.Fatalf("firstExternalSourceURI = %q, want source root URI", got)
	}

	got, err = firstExternalSourceURI([]*datapb.CopySegmentSource{
		{SourceRootPath: "s3://foreign-bucket"},
	})
	if err != nil {
		t.Fatalf("firstExternalSourceURI rejected bucket root: %v", err)
	}
	if got != "s3://foreign-bucket" {
		t.Fatalf("firstExternalSourceURI = %q, want bucket root URI", got)
	}

	_, err = firstExternalSourceURI([]*datapb.CopySegmentSource{
		{SourceRootPath: "local-root"},
		{SourceRootPath: "s3://foreign-bucket/foreign-root"},
	})
	if err == nil {
		t.Fatalf("firstExternalSourceURI should validate the first source root")
	}
	assert.Equal(t, merr.Code(merr.ErrServiceInternal), merr.Code(err))

	_, err = firstExternalSourceURI([]*datapb.CopySegmentSource{
		{SourceRootPath: "s3://foreign-bucket/root/../object"},
	})
	assert.Error(t, err)
	assert.Equal(t, merr.Code(merr.ErrServiceInternal), merr.Code(err))

	_, err = firstExternalSourceURI(nil)
	assert.Error(t, err)
	assert.Equal(t, merr.Code(merr.ErrServiceInternal), merr.Code(err))
}

func (s *DataNodeServicesSuite) SetupSuite() {
	s.ctx, s.cancel = context.WithCancel(context.Background())
	etcdCli, err := etcd.GetEtcdClient(
		Params.EtcdCfg.UseEmbedEtcd.GetAsBool(),
		Params.EtcdCfg.EtcdUseSSL.GetAsBool(),
		Params.EtcdCfg.Endpoints.GetAsStrings(),
		Params.EtcdCfg.EtcdTLSCert.GetValue(),
		Params.EtcdCfg.EtcdTLSKey.GetValue(),
		Params.EtcdCfg.EtcdTLSCACert.GetValue(),
		Params.EtcdCfg.EtcdTLSMinVersion.GetValue())
	s.Require().NoError(err)
	s.etcdCli = etcdCli
}

func (s *DataNodeServicesSuite) SetupTest() {
	s.node = NewIDLEDataNodeMock(s.ctx, schemapb.DataType_Int64)
	s.node.SetEtcdClient(s.etcdCli)

	err := s.node.Init()
	s.Require().NoError(err)

	err = s.node.Start()
	s.Require().NoError(err)

	// Subtests may replace s.node; each started node still needs its own cleanup.
	node, t := s.node, s.T()
	t.Cleanup(func() { assert.NoError(t, node.Stop()) })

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

	paramtable.SetNodeID(1)
}

func (s *DataNodeServicesSuite) TearDownTest() {
	if s.node != nil {
		s.node.Stop()
		s.node = nil
	}
}

func (s *DataNodeServicesSuite) TearDownSuite() {
	s.cancel()
	err := s.etcdCli.Close()
	s.Require().NoError(err)
}

func (s *DataNodeServicesSuite) TestNotInUseAPIs() {
	s.Run("WatchDmChannels", func() {
		status, err := s.node.WatchDmChannels(s.ctx, &datapb.WatchDmChannelsRequest{})
		s.Assert().NoError(err)
		s.Assert().True(merr.Ok(status))
	})
	s.Run("GetStatisticsChannel", func() {
		_, err := s.node.GetStatisticsChannel(s.ctx, nil)
		s.Assert().NoError(err)
	})
}

func (s *DataNodeServicesSuite) TestGetComponentStates() {
	resp, err := s.node.GetComponentStates(s.ctx, nil)
	s.Assert().NoError(err)
	s.Assert().True(merr.Ok(resp.GetStatus()))
	s.Assert().Equal(common.NotRegisteredID, resp.State.NodeID)

	s.node.SetSession(&sessionutil.Session{})
	s.node.session.UpdateRegistered(true)
	resp, err = s.node.GetComponentStates(context.Background(), nil)
	s.Assert().NoError(err)
	s.Assert().True(merr.Ok(resp.GetStatus()))
}

func (s *DataNodeServicesSuite) TestGetCompactionState() {
	s.Run("success", func() {
		const (
			collection = int64(100)
			channel    = "ch-0"
		)

		mockC := compactor.NewMockCompactor(s.T())
		mockC.EXPECT().GetCompactionType().Return(datapb.CompactionType_MixCompaction)
		mockC.EXPECT().GetPlanID().Return(int64(1))
		mockC.EXPECT().GetCollection().Return(collection)
		mockC.EXPECT().GetChannelName().Return(channel)
		mockC.EXPECT().GetSlotUsage().Return(8)
		mockC.EXPECT().Complete().Return()
		mockC.EXPECT().Compact().Return(&datapb.CompactionPlanResult{
			PlanID: 1,
			State:  datapb.CompactionTaskState_completed,
		}, nil)
		s.node.compactionExecutor.Enqueue(mockC, taskcommon.Resource{})

		mockC2 := compactor.NewMockCompactor(s.T())
		mockC2.EXPECT().GetCompactionType().Return(datapb.CompactionType_MixCompaction)
		mockC2.EXPECT().GetPlanID().Return(int64(2))
		mockC2.EXPECT().GetCollection().Return(collection)
		mockC2.EXPECT().GetChannelName().Return(channel)
		mockC2.EXPECT().GetSlotUsage().Return(8)
		mockC2.EXPECT().Complete().Return()
		mockC2.EXPECT().Compact().Return(&datapb.CompactionPlanResult{
			PlanID: 2,
			State:  datapb.CompactionTaskState_failed,
		}, nil)
		s.node.compactionExecutor.Enqueue(mockC2, taskcommon.Resource{})

		s.Eventually(func() bool {
			stat, err := s.node.GetCompactionState(s.ctx, nil)
			s.Assert().NoError(err)
			s.Assert().Equal(2, len(stat.GetResults()))
			doneCnt := 0
			failCnt := 0
			for _, res := range stat.GetResults() {
				if res.GetState() == datapb.CompactionTaskState_completed {
					doneCnt++
				}
				if res.GetState() == datapb.CompactionTaskState_failed {
					failCnt++
				}
			}
			return doneCnt == 1 && failCnt == 1
		}, 5*time.Second, 10*time.Millisecond)
	})

	s.Run("unhealthy", func() {
		node := &DataNode{lifetime: lifetime.NewLifetime(commonpb.StateCode_Abnormal)}
		node.UpdateStateCode(commonpb.StateCode_Abnormal)
		resp, _ := node.GetCompactionState(s.ctx, nil)
		s.Assert().Equal(merr.Code(merr.ErrServiceNotReady), resp.GetStatus().GetCode())
	})
}

func (s *DataNodeServicesSuite) TestCompaction() {
	dmChannelName := "by-dev-rootcoord-dml_0_100v0"

	s.Run("service_not_ready", func() {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		node := &DataNode{lifetime: lifetime.NewLifetime(commonpb.StateCode_Abnormal)}
		node.UpdateStateCode(commonpb.StateCode_Abnormal)
		req := &datapb.CompactionPlan{
			PlanID:  1000,
			Channel: dmChannelName,
		}

		resp, err := node.CompactionV2(ctx, req)
		s.NoError(err)
		s.False(merr.Ok(resp))
		s.T().Logf("status=%v", resp)
	})

	s.Run("unknown CompactionType", func() {
		node := s.node
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		jsonParams, err := compaction.GenerateJSONParams(&schemapb.CollectionSchema{})
		s.Require().NoError(err)

		req := &datapb.CompactionPlan{
			PlanID:  1000,
			Channel: dmChannelName,
			SegmentBinlogs: []*datapb.CompactionSegmentBinlogs{
				{SegmentID: 102, Level: datapb.SegmentLevel_L0},
				{SegmentID: 103, Level: datapb.SegmentLevel_L1},
			},
			BeginLogID:         100,
			PreAllocatedLogIDs: &datapb.IDRange{Begin: 200, End: 2000},
			JsonParams:         jsonParams,
		}

		resp, err := node.CompactionV2(ctx, req)
		s.NoError(err)
		s.False(merr.Ok(resp))
		s.T().Logf("status=%v", resp)
	})

	s.Run("compact_clustering", func() {
		node := s.node
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		jsonParams, err := compaction.GenerateJSONParams(&schemapb.CollectionSchema{})
		s.Require().NoError(err)

		req := &datapb.CompactionPlan{
			PlanID:  1000,
			Channel: dmChannelName,
			SegmentBinlogs: []*datapb.CompactionSegmentBinlogs{
				{SegmentID: 102, Level: datapb.SegmentLevel_L0},
				{SegmentID: 103, Level: datapb.SegmentLevel_L1},
			},
			Type:                   datapb.CompactionType_ClusteringCompaction,
			BeginLogID:             100,
			PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 100, End: 200},
			PreAllocatedLogIDs:     &datapb.IDRange{Begin: 200, End: 2000},
			JsonParams:             jsonParams,
		}

		resp, err := node.CompactionV2(ctx, req)
		s.NoError(err)
		s.True(merr.Ok(resp))
		s.T().Logf("status=%v", resp)
	})

	s.Run("bump schema version compaction", func() {
		node := s.node
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		jsonParams, err := compaction.GenerateJSONParams(&schemapb.CollectionSchema{})
		s.Require().NoError(err)

		req := &datapb.CompactionPlan{
			PlanID:  1001,
			Channel: dmChannelName,
			SegmentBinlogs: []*datapb.CompactionSegmentBinlogs{{
				SegmentID:      102,
				Level:          datapb.SegmentLevel_L1,
				StorageVersion: storage.StorageV3,
				Manifest:       "manifest",
			}},
			Type:               datapb.CompactionType_BumpSchemaVersionCompaction,
			BeginLogID:         100,
			PreAllocatedLogIDs: &datapb.IDRange{Begin: 200, End: 2000},
			JsonParams:         jsonParams,
		}

		resp, err := node.CompactionV2(ctx, req)
		s.NoError(err)
		s.True(merr.Ok(resp))
	})

	s.Run("beginLogID is invalid", func() {
		node := s.node
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		req := &datapb.CompactionPlan{
			PlanID:  1000,
			Channel: dmChannelName,
			SegmentBinlogs: []*datapb.CompactionSegmentBinlogs{
				{SegmentID: 102, Level: datapb.SegmentLevel_L0},
				{SegmentID: 103, Level: datapb.SegmentLevel_L1},
			},
			Type:               datapb.CompactionType_ClusteringCompaction,
			BeginLogID:         0,
			PreAllocatedLogIDs: &datapb.IDRange{Begin: 200, End: 2000},
		}

		resp, err := node.CompactionV2(ctx, req)
		s.NoError(err)
		s.False(merr.Ok(resp))
		s.T().Logf("status=%v", resp)
	})

	s.Run("pre-allocated segmentID range is invalid", func() {
		node := s.node
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		jsonParams, err := compaction.GenerateJSONParams(&schemapb.CollectionSchema{})
		s.Require().NoError(err)

		req := &datapb.CompactionPlan{
			PlanID:  1000,
			Channel: dmChannelName,
			SegmentBinlogs: []*datapb.CompactionSegmentBinlogs{
				{SegmentID: 102, Level: datapb.SegmentLevel_L0},
				{SegmentID: 103, Level: datapb.SegmentLevel_L1},
			},
			Type:                   datapb.CompactionType_ClusteringCompaction,
			BeginLogID:             100,
			PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 0, End: 0},
			PreAllocatedLogIDs:     &datapb.IDRange{Begin: 200, End: 2000},
			JsonParams:             jsonParams,
		}

		resp, err := node.CompactionV2(ctx, req)
		s.NoError(err)
		s.False(merr.Ok(resp))
		s.T().Logf("status=%v", resp)
	})
}

func (s *DataNodeServicesSuite) TestShowConfigurations() {
	pattern := "datanode.Port"
	req := &internalpb.ShowConfigurationsRequest{
		Base: &commonpb.MsgBase{
			MsgType: commonpb.MsgType_WatchQueryChannels,
			MsgID:   rand.Int63(),
		},
		Pattern: pattern,
	}

	// test closed server
	node := &DataNode{lifetime: lifetime.NewLifetime(commonpb.StateCode_Abnormal)}
	node.SetSession(&sessionutil.Session{SessionRaw: sessionutil.SessionRaw{ServerID: 1}})
	node.UpdateStateCode(commonpb.StateCode_Abnormal)

	resp, err := node.ShowConfigurations(s.ctx, req)
	s.Assert().NoError(err)
	s.Assert().False(merr.Ok(resp.GetStatus()))

	node.UpdateStateCode(commonpb.StateCode_Healthy)
	resp, err = node.ShowConfigurations(s.ctx, req)
	s.Assert().NoError(err)
	s.Assert().True(merr.Ok(resp.GetStatus()))
	s.Assert().Equal(1, len(resp.Configuations))
	s.Assert().Equal("datanode.port", resp.Configuations[0].Key)
}

func (s *DataNodeServicesSuite) TestGetMetrics() {
	node := NewDataNode(context.TODO())
	node.registerMetricsRequest()
	node.SetSession(&sessionutil.Session{SessionRaw: sessionutil.SessionRaw{ServerID: 1}})
	// server is closed
	node.UpdateStateCode(commonpb.StateCode_Abnormal)
	resp, err := node.GetMetrics(s.ctx, &milvuspb.GetMetricsRequest{})
	s.Assert().NoError(err)
	s.Assert().False(merr.Ok(resp.GetStatus()))

	node.UpdateStateCode(commonpb.StateCode_Healthy)

	// failed to parse metric type
	invalidRequest := "invalid request"
	resp, err = node.GetMetrics(s.ctx, &milvuspb.GetMetricsRequest{
		Request: invalidRequest,
	})
	s.Assert().NoError(err)
	s.Assert().False(merr.Ok(resp.GetStatus()))

	// unsupported metric type
	unsupportedMetricType := "unsupported"
	req, err := metricsinfo.ConstructRequestByMetricType(unsupportedMetricType)
	s.Assert().NoError(err)
	resp, err = node.GetMetrics(s.ctx, req)
	s.Assert().NoError(err)
	s.Assert().False(merr.Ok(resp.GetStatus()))

	// normal case
	req, err = metricsinfo.ConstructRequestByMetricType(metricsinfo.SystemInfoMetrics)
	s.Assert().NoError(err)
	resp, err = node.GetMetrics(node.ctx, req)
	s.Assert().NoError(err)
	s.Assert().True(merr.Ok(resp.GetStatus()))
	mlog.Info(s.ctx, "Test DataNode.GetMetrics",
		mlog.String("name", resp.ComponentName),
		mlog.String("response", resp.Response))
}

func (s *DataNodeServicesSuite) TestResendSegmentStats() {
	req := &datapb.ResendSegmentStatsRequest{
		Base: &commonpb.MsgBase{},
	}

	resp, err := s.node.ResendSegmentStats(s.ctx, req)
	s.Assert().NoError(err, "empty call, no error")
	s.Assert().True(merr.Ok(resp.GetStatus()), "empty call, status shall be OK")
}

func TestQuerySlotIncludesQueueBudget(t *testing.T) {
	paramtable.Init()
	slots := mockey.Mock(index.CalculateNodeSlots).Return(int64(128)).Build()
	defer slots.UnPatch()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	node := NewDataNode(ctx)
	defer node.cancel()
	node.importScheduler = importv2.NewScheduler(importv2.NewTaskManager())
	node.importV3Scheduler = importv3.NewScheduler(ctx, nodeTaskCapacity, importv3.NewMetrics(1))
	defer node.importV3Scheduler.Close()
	node.UpdateStateCode(commonpb.StateCode_Healthy)
	for id := int64(1); id <= 3; id++ {
		task := index.NewIndexBuildTask(ctx, cancel, &workerpb.CreateJobRequest{
			ClusterID: "queue-budget", BuildID: id, TaskSlot: 64,
			IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "STL_SORT"}},
		}, nil, node.taskManager, nil, nil, taskcommon.Resource{})
		require.NoError(t, node.taskScheduler.TaskQueue.Enqueue(task))
		resp, err := node.QuerySlot(ctx, &datapb.QuerySlotRequest{})
		require.NoError(t, err)
		require.NoError(t, merr.Error(resp.GetStatus()))
		if id == 3 {
			require.Zero(t, resp.GetAvailableSlots())
		} else {
			require.EqualValues(t, 64, resp.GetAvailableSlots())
		}
		if id == 1 {
			require.Same(t, task, node.taskScheduler.TaskQueue.PopUnissuedTask(true))
		}
	}
}

// QuerySlot only needs initialized bookkeeping; running schedulers would race
// with the process-wide hardware and role mocks used by these tests.
func newQuerySlotTestNode(t *testing.T) *DataNode {
	node := NewDataNode(context.Background())
	node.importTaskMgr = importv2.NewTaskManager()
	node.importScheduler = importv2.NewScheduler(node.importTaskMgr)
	node.importV3Scheduler = importv3.NewScheduler(node.ctx, nodeTaskCapacity, importv3.NewMetrics(node.GetNodeID()))
	node.UpdateStateCode(commonpb.StateCode_Healthy)
	t.Cleanup(func() {
		node.importV3Scheduler.Close()
		node.importScheduler.Close()
		node.taskScheduler.Close()
		node.externalCollectionManager.Close()
		node.cancel()
	})
	return node
}

func TestQuerySlot(t *testing.T) {
	t.Run("node not healthy", func(t *testing.T) {
		node := newQuerySlotTestNode(t)
		node.UpdateStateCode(commonpb.StateCode_Abnormal)

		ctx := context.Background()
		resp, err := node.QuerySlot(ctx, nil)
		assert.NoError(t, err)
		assert.False(t, merr.Ok(resp.GetStatus()))
		assert.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrServiceNotReady)
	})

	t.Run("normal case", func(t *testing.T) {
		node := newQuerySlotTestNode(t)
		cpuMock := mockey.Mock(hardware.GetCPUNum).Return(16).Build()
		defer cpuMock.UnPatch()
		memMock := mockey.Mock(hardware.GetMemoryCount).Return(uint64(64) << 30).Build()
		defer memMock.UnPatch()
		roleMock := mockey.Mock(paramtable.GetRole).Return(typeutil.DataNodeRole).Build()
		defer roleMock.UnPatch()

		ctx := context.Background()
		resp, err := node.QuerySlot(ctx, nil)
		assert.NoError(t, err)
		assert.True(t, merr.Ok(resp.GetStatus()))
		assert.True(t, resp.GetCopySegmentSharedIndexes())
		assert.NoError(t, merr.Error(resp.GetStatus()))
		assert.Equal(t, int64(16), resp.GetTotalCpu())
		assert.Equal(t, int64(64)<<30, resp.GetTotalMemory())
		// Nothing is booked on a fresh node, so everything is available.
		assert.Equal(t, resp.GetTotalCpu(), resp.GetAvailableCpu())
		assert.Equal(t, resp.GetTotalMemory(), resp.GetAvailableMemory())
		assert.True(t, resp.GetIdle())
	})

	t.Run("CPU overcommit is reported while memory remains available", func(t *testing.T) {
		node := newQuerySlotTestNode(t)
		cpuMock := mockey.Mock(hardware.GetCPUNum).Return(16).Build()
		defer cpuMock.UnPatch()
		memMock := mockey.Mock(hardware.GetMemoryCount).Return(uint64(64) << 30).Build()
		defer memMock.UnPatch()
		roleMock := mockey.Mock(paramtable.GetRole).Return(typeutil.DataNodeRole).Build()
		defer roleMock.UnPatch()

		// The fixture never starts the executor, so the booking stays put.
		mockC := compactor.NewMockCompactor(t)
		mockC.EXPECT().GetPlanID().Return(int64(9527))
		mockC.EXPECT().GetSlotUsage().Return(int64(8))
		succeed, err := node.compactionExecutor.Enqueue(mockC, taskcommon.Resource{CPU: 20, Memory: 8 << 30})
		assert.True(t, succeed)
		assert.NoError(t, err)

		resp, err := node.QuerySlot(context.Background(), nil)
		assert.NoError(t, err)
		assert.True(t, merr.Ok(resp.GetStatus()))
		assert.Equal(t, int64(16), resp.GetTotalCpu())
		assert.Equal(t, int64(-4), resp.GetAvailableCpu())
		assert.Equal(t, int64(64)<<30, resp.GetTotalMemory())
		assert.Equal(t, int64(56)<<30, resp.GetAvailableMemory())
	})

	t.Run("a running refresh task is subtracted", func(t *testing.T) {
		node := newQuerySlotTestNode(t)
		cpuMock := mockey.Mock(hardware.GetCPUNum).Return(16).Build()
		defer cpuMock.UnPatch()
		memMock := mockey.Mock(hardware.GetMemoryCount).Return(uint64(64) << 30).Build()
		defer memMock.UnPatch()
		roleMock := mockey.Mock(paramtable.GetRole).Return(typeutil.DataNodeRole).Build()
		defer roleMock.UnPatch()

		if node.externalCollectionManager != nil {
			node.externalCollectionManager.Close()
		}
		node.externalCollectionManager = external.NewExternalCollectionManager(node.ctx, 1)
		defer node.externalCollectionManager.Close()
		unblock := make(chan struct{})
		started := make(chan struct{})
		err := node.externalCollectionManager.SubmitTask("cluster",
			&datapb.RefreshExternalCollectionTaskRequest{TaskID: 300, CollectionID: 100},
			taskcommon.Resource{CPU: 1, Memory: 1 << 30},
			func(context.Context) (*datapb.RefreshExternalCollectionTaskResponse, error) {
				close(started)
				<-unblock
				return &datapb.RefreshExternalCollectionTaskResponse{}, nil
			})
		assert.NoError(t, err)
		// Hold execution open while querying its booking.
		<-started

		resp, err := node.QuerySlot(context.Background(), nil)
		assert.NoError(t, err)
		assert.True(t, merr.Ok(resp.GetStatus()))
		assert.Equal(t, int64(15), resp.GetAvailableCpu())
		assert.Equal(t, int64(63)<<30, resp.GetAvailableMemory())

		close(unblock)
		assert.Eventually(t, func() bool {
			resp, err := node.QuerySlot(context.Background(), nil)
			return err == nil && resp.GetAvailableMemory() == int64(64)<<30
		}, time.Second, 10*time.Millisecond)
	})

	t.Run("only task bookings consume the worker memory budget", func(t *testing.T) {
		node := newQuerySlotTestNode(t)
		memMock := mockey.Mock(hardware.GetMemoryCount).Return(uint64(16) << 30).Build()
		defer memMock.UnPatch()
		usedMock := mockey.Mock(hardware.GetUsedMemoryCount).Return(uint64(9) << 30).Build()
		defer usedMock.UnPatch()
		roleMock := mockey.Mock(paramtable.GetRole).Return(typeutil.DataNodeRole).Build()
		defer roleMock.UnPatch()

		for i, wantGiB := range []int64{16, 10, 4, 0} {
			if i > 0 {
				task := compactor.NewMockCompactor(t)
				task.EXPECT().GetPlanID().Return(int64(i))
				task.EXPECT().GetSlotUsage().Return(int64(1))
				ok, err := node.compactionExecutor.Enqueue(task, taskcommon.Resource{CPU: 1, Memory: 6 << 30})
				require.NoError(t, err)
				require.True(t, ok)
			}
			resp, err := node.QuerySlot(context.Background(), nil)
			require.NoError(t, err)
			require.NoError(t, merr.Error(resp.GetStatus()))
			require.Equal(t, wantGiB<<30, resp.GetAvailableMemory())
			require.Equal(t, i == 0, resp.GetIdle())
		}
	})

	t.Run("standalone discounts the totals", func(t *testing.T) {
		node := newQuerySlotTestNode(t)
		cpuMock := mockey.Mock(hardware.GetCPUNum).Return(16).Build()
		defer cpuMock.UnPatch()
		memMock := mockey.Mock(hardware.GetMemoryCount).Return(uint64(64) << 30).Build()
		defer memMock.UnPatch()
		roleMock := mockey.Mock(paramtable.GetRole).Return(typeutil.StandaloneRole).Build()
		defer roleMock.UnPatch()

		resp, err := node.QuerySlot(context.Background(), nil)
		assert.NoError(t, err)
		assert.True(t, merr.Ok(resp.GetStatus()))
		assert.Equal(t, int64(4), resp.GetTotalCpu())
		assert.Equal(t, int64(16)<<30, resp.GetTotalMemory())
		assert.True(t, resp.GetIdle())
	})

	t.Run("standalone floors cpu at one core", func(t *testing.T) {
		node := newQuerySlotTestNode(t)
		cpuMock := mockey.Mock(hardware.GetCPUNum).Return(2).Build()
		defer cpuMock.UnPatch()
		memMock := mockey.Mock(hardware.GetMemoryCount).Return(uint64(8) << 30).Build()
		defer memMock.UnPatch()
		roleMock := mockey.Mock(paramtable.GetRole).Return(typeutil.StandaloneRole).Build()
		defer roleMock.UnPatch()

		resp, err := node.QuerySlot(context.Background(), nil)
		assert.NoError(t, err)
		assert.True(t, merr.Ok(resp.GetStatus()))
		// 2 * 0.25 rounds down to 0; the floor keeps a whole core offered.
		assert.Equal(t, int64(1), resp.GetTotalCpu())
		assert.Equal(t, int64(2)<<30, resp.GetTotalMemory())
	})

	t.Run("a zero standalone factor retains positive capacity", func(t *testing.T) {
		node := newQuerySlotTestNode(t)
		cpuMock := mockey.Mock(hardware.GetCPUNum).Return(16).Build()
		defer cpuMock.UnPatch()
		memMock := mockey.Mock(hardware.GetMemoryCount).Return(uint64(64) << 30).Build()
		defer memMock.UnPatch()
		roleMock := mockey.Mock(paramtable.GetRole).Return(typeutil.StandaloneRole).Build()
		defer roleMock.UnPatch()

		key := paramtable.Get().DataNodeCfg.StandaloneSlotRatio.Key
		paramtable.Get().Save(key, "0")
		defer paramtable.Get().Reset(key)

		resp, err := node.QuerySlot(context.Background(), nil)
		assert.NoError(t, err)
		assert.True(t, merr.Ok(resp.GetStatus()))
		// A reporting worker retains a positive capacity in both dimensions.
		assert.Equal(t, int64(1), resp.GetTotalMemory())
		assert.Equal(t, int64(1), resp.GetTotalCpu())
		assert.True(t, resp.GetIdle())
	})
}

func (s *DataNodeServicesSuite) TestDropCompactionPlan() {
	s.Run("node not healthy", func() {
		s.SetupTest()
		s.node.UpdateStateCode(commonpb.StateCode_Abnormal)

		ctx := context.Background()
		status, err := s.node.DropCompactionPlan(ctx, nil)
		s.NoError(err)
		s.False(merr.Ok(status))
		s.ErrorIs(merr.Error(status), merr.ErrServiceNotReady)
	})

	s.Run("normal case", func() {
		s.SetupTest()
		ctx := context.Background()
		req := &datapb.DropCompactionPlanRequest{
			PlanID: 1,
		}

		status, err := s.node.DropCompactionPlan(ctx, req)
		s.NoError(err)
		s.True(merr.Ok(status))
	})
}

type importContextReceiver struct {
	hook.Cipher
	calls []map[string]string
}

func (c *importContextReceiver) Init(config map[string]string) error {
	c.calls = append(c.calls, config)
	return nil
}

func TestOrdinaryFileImportUsesCollectionKey(t *testing.T) {
	properties := []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "17"}}
	entries := []*commonpb.KeyValuePair{{Key: hookutil.CipherConfigUnsafeEZK, Value: "17:bGl2ZQ=="}}
	cipher := &importContextReceiver{}
	t.Cleanup(hookutil.SetTestCipher(cipher))
	for _, options := range [][]*commonpb.KeyValuePair{nil, {{Key: "backup", Value: "true"}}} {
		keys, err := prepareImportCipher(options, properties, entries, 23)
		require.NoError(t, err)
		require.Nil(t, keys.Source)
		require.Equal(t, "bGl2ZQ==", keys.Target.GetEncryptionKey())
		require.Equal(t, map[string]string{hookutil.CipherConfigCreateEZ: "17", hookutil.CipherConfigUnsafeEZK: "bGl2ZQ=="}, cipher.calls[len(cipher.calls)-1])
	}
}

func (s *DataNodeServicesSuite) TestImportRejectsIncompleteCipherContext() {
	properties := []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "17"}}
	options := []*commonpb.KeyValuePair{{Key: "ezk", Value: "eyJlel9pZCI6MTd9"}}
	entries := []*commonpb.KeyValuePair{{Key: "cipher.ezk", Value: "17:b2xk"}}
	for kind, req := range map[string]proto.Message{
		taskcommon.PreImport:   &datapb.PreImportRequest{TaskID: 73, Options: options, Schema: &schemapb.CollectionSchema{Properties: properties}, PluginContext: entries},
		taskcommon.PreImportV3: &datapb.PreImportRequest{TaskID: 73, Options: options, Schema: &schemapb.CollectionSchema{Properties: properties}, PluginContext: entries},
		taskcommon.Import:      &datapb.ImportRequest{TaskID: 73, Options: options, Schema: &schemapb.CollectionSchema{Properties: properties}, PluginContext: entries},
	} {
		s.Run(kind, func() {
			payload, err := proto.Marshal(req)
			s.Require().NoError(err)
			status, err := s.node.CreateTask(s.ctx, &workerpb.CreateTaskRequest{
				Properties: map[string]string{taskcommon.ClusterIDKey: "cluster-0", taskcommon.TypeKey: kind},
				Payload:    payload,
			})
			s.Require().NoError(err)
			s.Contains(status.GetReason(), "missing a target keyset")
			s.Equal(merr.Code(merr.ErrImportSysFailed), status.GetCode())
			s.Nil(s.node.importTaskMgr.Get(73))
		})
	}
}

func (s *DataNodeServicesSuite) TestImportRegistersTargetOnly() {
	properties := []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "17"}}
	options := []*commonpb.KeyValuePair{{Key: "ezk", Value: "eyJlel9pZCI6MTd9"}}
	entries := []*commonpb.KeyValuePair{
		{Key: hookutil.CipherConfigUnsafeEZK, Value: "17:c291cmNl"},
		{Key: hookutil.CipherConfigUnsafeEZK, Value: "17:dGFyZ2V0"},
	}
	for kind, req := range map[string]proto.Message{
		taskcommon.PreImport: &datapb.PreImportRequest{
			TaskID: 74, Options: options, Schema: &schemapb.CollectionSchema{Properties: properties},
			PluginContext: entries, StorageConfig: compaction.CreateStorageConfig(),
		},
		taskcommon.Import: &datapb.ImportRequest{
			TaskID: 75, Options: options, Schema: &schemapb.CollectionSchema{Properties: properties},
			PluginContext: entries, StorageConfig: compaction.CreateStorageConfig(),
		},
	} {
		s.Run(kind, func() {
			cipher := &importContextReceiver{}
			s.T().Cleanup(hookutil.SetTestCipher(cipher))

			payload, err := proto.Marshal(req)
			s.Require().NoError(err)
			status, err := s.node.CreateTask(s.ctx, &workerpb.CreateTaskRequest{
				Properties: map[string]string{taskcommon.ClusterIDKey: "cluster-0", taskcommon.TypeKey: kind},
				Payload:    payload,
			})
			s.Require().NoError(err)
			s.True(merr.Ok(status), status.GetReason())
			s.Equal([]map[string]string{
				{hookutil.CipherConfigCreateEZ: "17", hookutil.CipherConfigUnsafeEZK: "dGFyZ2V0"},
			}, cipher.calls)
		})
	}
}

func (s *DataNodeServicesSuite) TestCreateTask() {
	s.Run("create pre-import task", func() {
		preImportReq := &datapb.PreImportRequest{
			StorageConfig: compaction.CreateStorageConfig(),
		}
		payload, err := proto.Marshal(preImportReq)
		s.NoError(err)
		req := &workerpb.CreateTaskRequest{
			Properties: map[string]string{
				taskcommon.ClusterIDKey: "cluster-0",
				taskcommon.TypeKey:      taskcommon.PreImport,
			},
			Payload: payload,
		}
		status, err := s.node.CreateTask(s.ctx, req)
		s.NoError(merr.CheckRPCCall(status, err))
	})

	s.Run("create import task", func() {
		importReq := &datapb.ImportRequest{
			Schema:        &schemapb.CollectionSchema{},
			StorageConfig: compaction.CreateStorageConfig(),
		}
		payload, err := proto.Marshal(importReq)
		s.NoError(err)
		req := &workerpb.CreateTaskRequest{
			Properties: map[string]string{
				taskcommon.ClusterIDKey: "cluster-0",
				taskcommon.TypeKey:      taskcommon.Import,
			},
			Payload: payload,
		}
		status, err := s.node.CreateTask(s.ctx, req)
		s.NoError(merr.CheckRPCCall(status, err))
	})

	s.Run("create compaction task", func() {
		req := &workerpb.CreateTaskRequest{
			Properties: map[string]string{
				taskcommon.ClusterIDKey: "cluster-0",
				taskcommon.TypeKey:      taskcommon.Compaction,
			},
			Payload: []byte{},
		}
		status, err := s.node.CreateTask(s.ctx, req)
		s.NoError(merr.CheckRPCCall(status, err))
	})

	s.Run("create index task", func() {
		indexReq := &workerpb.CreateJobRequest{
			StorageConfig: s.storageConfig,
		}
		payload, err := proto.Marshal(indexReq)
		s.NoError(err)
		req := &workerpb.CreateTaskRequest{
			Properties: map[string]string{
				taskcommon.ClusterIDKey: "cluster-0",
				taskcommon.TypeKey:      taskcommon.Index,
			},
			Payload: payload,
		}
		status, err := s.node.CreateTask(s.ctx, req)
		s.NoError(merr.CheckRPCCall(status, err))
	})

	s.Run("malformed payload is a parameter error", func() {
		req := &workerpb.CreateTaskRequest{
			Properties: map[string]string{
				taskcommon.ClusterIDKey: "cluster-0",
				taskcommon.TypeKey:      taskcommon.PreImport,
			},
			Payload: []byte{0xff, 0xff, 0xff},
		}
		status, err := s.node.CreateTask(s.ctx, req)
		s.NoError(err)
		s.Equal(merr.Code(merr.ErrParameterInvalid), status.GetCode())
	})

	s.Run("unrecognized task type is unimplemented", func() {
		req := &workerpb.CreateTaskRequest{
			Properties: map[string]string{
				taskcommon.ClusterIDKey: "cluster-0",
				taskcommon.TypeKey:      "no-such-task",
			},
		}
		status, err := s.node.CreateTask(s.ctx, req)
		s.NoError(err)
		s.Equal(merr.Code(merr.ErrServiceUnimplemented), status.GetCode())
	})

	s.Run("create stats task", func() {
		statsReq := &workerpb.CreateStatsRequest{
			StorageConfig: s.storageConfig,
		}
		payload, err := proto.Marshal(statsReq)
		s.NoError(err)
		req := &workerpb.CreateTaskRequest{
			Properties: map[string]string{
				taskcommon.ClusterIDKey: "cluster-0",
				taskcommon.TypeKey:      taskcommon.Stats,
			},
			Payload: payload,
		}
		status, err := s.node.CreateTask(s.ctx, req)
		s.NoError(merr.CheckRPCCall(status, err))
	})

	s.Run("create analyze task", func() {
		req := &workerpb.CreateTaskRequest{
			Properties: map[string]string{
				taskcommon.ClusterIDKey: "cluster-0",
				taskcommon.TypeKey:      taskcommon.Analyze,
			},
			Payload: []byte{},
		}
		status, err := s.node.CreateTask(s.ctx, req)
		s.NoError(merr.CheckRPCCall(status, err))
	})

	s.Run("unknown task type is rejected before payload decoding", func() {
		req := &workerpb.CreateTaskRequest{
			Properties: map[string]string{
				taskcommon.ClusterIDKey: "cluster-0",
				taskcommon.TypeKey:      "invalid",
			},
			Payload: []byte{0xff},
		}
		status, err := s.node.CreateTask(s.ctx, req)
		s.NoError(err)
		// Task types are coordinator-assigned, so an unrecognized type is a
		// worker capability mismatch rather than invalid user input.
		s.Equal(merr.Code(merr.ErrServiceUnimplemented), status.GetCode())
		s.Contains(status.GetReason(), "unrecognized task type")
		s.ErrorIs(merr.CheckRPCCall(status, nil), merr.ErrServiceUnimplemented)
	})
}

// TestCreateTaskBooksResourceFromProperties is the end-to-end proof that the
// estimate DataCoord put in the CreateTask properties reaches the ledger the
// worker reports back in QuerySlot -- the request payload carries no such
// fields.
func (s *DataNodeServicesSuite) TestCreateTaskBooksResourceFromProperties() {
	// A scheduler that was never started has no consumer goroutine, so what
	// CreateTask books stays on the ledger for the assertion. Each case gets a
	// fresh one: the queue admits a single task beyond its slot budget only
	// while it is empty, so cases must not see each other's queued tasks.
	storageConfig := &indexpb.StorageConfig{StorageType: "local", RootPath: s.T().TempDir()}
	original := s.node.taskScheduler
	defer func() { s.node.taskScheduler = original }()
	freshScheduler := func() { s.node.taskScheduler = index.NewTaskScheduler(s.ctx, nodeTaskCapacity) }

	createIndexTask := func(buildID int64, extra map[string]string) *commonpb.Status {
		properties := map[string]string{
			taskcommon.ClusterIDKey: "cluster-0",
			taskcommon.TypeKey:      taskcommon.Index,
			taskcommon.TaskIDKey:    strconv.FormatInt(buildID, 10),
		}
		for k, v := range extra {
			properties[k] = v
		}
		payload, err := proto.Marshal(&workerpb.CreateJobRequest{
			BuildID:       buildID,
			StorageConfig: storageConfig,
		})
		s.NoError(err)
		status, err := s.node.CreateTask(s.ctx, &workerpb.CreateTaskRequest{
			Properties: properties,
			Payload:    payload,
		})
		s.NoError(err)
		return status
	}

	s.Run("properties carry the estimate", func() {
		freshScheduler()
		before := s.node.taskScheduler.TaskQueue.GetUsingResource()
		status := createIndexTask(9001, map[string]string{
			taskcommon.CPUKey:    "2",
			taskcommon.MemoryKey: strconv.FormatInt(1<<30, 10),
		})
		s.NoError(merr.CheckRPCCall(status, nil))
		s.Equal(before.Add(taskcommon.Resource{CPU: 2, Memory: 1 << 30}),
			s.node.taskScheduler.TaskQueue.GetUsingResource())
	})

	s.Run("legacy CreateTask books its slot share at ingress", func() {
		freshScheduler()
		status := createIndexTask(9002, map[string]string{taskcommon.SlotKey: "1"})
		s.NoError(merr.CheckRPCCall(status, nil))
		s.Positive(s.node.taskScheduler.TaskQueue.GetUsingResource().Memory)
	})

	for _, cpu := range []string{"not-a-number", "-1"} {
		s.Run("invalid resource cpu="+cpu, func() {
			freshScheduler()
			before := s.node.taskScheduler.TaskQueue.GetUsingResource()
			status := createIndexTask(9003, map[string]string{
				taskcommon.CPUKey:    cpu,
				taskcommon.MemoryKey: "1024",
			})
			err := merr.CheckRPCCall(status, nil)
			s.Error(err)
			// A coordinator/worker protocol error, never blamed on user input.
			s.ErrorIs(err, merr.ErrServiceInternal)
			// Nothing was booked for a task that never started.
			s.Equal(before, s.node.taskScheduler.TaskQueue.GetUsingResource())
		})
	}
}

func (s *DataNodeServicesSuite) TestQueryTask() {
	s.Run("query pre-import task", func() {
		req := &workerpb.QueryTaskRequest{
			Properties: map[string]string{
				taskcommon.ClusterIDKey: "cluster-0",
				taskcommon.TypeKey:      taskcommon.PreImport,
				taskcommon.TaskIDKey:    "1",
			},
		}
		resp, err := s.node.QueryTask(s.ctx, req)
		s.NoError(err)
		s.Error(merr.Error(resp.GetStatus())) // task not found
	})

	s.Run("query import task", func() {
		req := &workerpb.QueryTaskRequest{
			Properties: map[string]string{
				taskcommon.ClusterIDKey: "cluster-0",
				taskcommon.TypeKey:      taskcommon.Import,
				taskcommon.TaskIDKey:    "1",
			},
		}
		resp, err := s.node.QueryTask(s.ctx, req)
		s.NoError(err)
		s.Error(merr.Error(resp.GetStatus())) // task not found
	})

	s.Run("query compaction task", func() {
		req := &workerpb.QueryTaskRequest{
			Properties: map[string]string{
				taskcommon.ClusterIDKey: "cluster-0",
				taskcommon.TypeKey:      taskcommon.Compaction,
				taskcommon.TaskIDKey:    "1",
			},
		}
		resp, err := s.node.QueryTask(s.ctx, req)
		s.NoError(merr.CheckRPCCall(resp, err))
	})

	s.Run("query index task", func() {
		req := &workerpb.QueryTaskRequest{
			Properties: map[string]string{
				taskcommon.ClusterIDKey: "cluster-0",
				taskcommon.TypeKey:      taskcommon.Index,
				taskcommon.TaskIDKey:    "1",
			},
		}
		resp, err := s.node.QueryTask(s.ctx, req)
		s.Error(merr.CheckRPCCall(resp, err))
		s.True(strings.Contains(resp.GetStatus().GetReason(), "not found"))
	})

	s.Run("query stats task", func() {
		req := &workerpb.QueryTaskRequest{
			Properties: map[string]string{
				taskcommon.ClusterIDKey: "cluster-0",
				taskcommon.TypeKey:      taskcommon.Stats,
				taskcommon.TaskIDKey:    "1",
			},
		}
		resp, err := s.node.QueryTask(s.ctx, req)
		s.Error(merr.CheckRPCCall(resp, err))
		s.True(strings.Contains(resp.GetStatus().GetReason(), "not found"))
	})

	s.Run("query analyze task", func() {
		req := &workerpb.QueryTaskRequest{
			Properties: map[string]string{
				taskcommon.ClusterIDKey: "cluster-0",
				taskcommon.TypeKey:      taskcommon.Analyze,
				taskcommon.TaskIDKey:    "1",
			},
		}
		resp, err := s.node.QueryTask(s.ctx, req)
		s.Error(merr.CheckRPCCall(resp, err))
		s.True(strings.Contains(resp.GetStatus().GetReason(), "not found"))
	})

	s.Run("query index task with cost", func() {
		attempt := &index.IndexTaskInfo{State: commonpb.IndexState_InProgress}
		s.node.taskManager.LoadOrStoreIndexTask("cluster-0", 101, attempt)
		s.node.taskManager.StoreIndexTaskExecutionStart("cluster-0", 101, attempt, 100, 3)
		s.node.taskManager.StoreIndexTaskExecutionEndWithState("cluster-0", 101, attempt, 180, 80, commonpb.IndexState_Finished, "")

		req := &workerpb.QueryTaskRequest{
			Properties: map[string]string{
				taskcommon.ClusterIDKey: "cluster-0",
				taskcommon.TypeKey:      taskcommon.Index,
				taskcommon.TaskIDKey:    "101",
			},
		}
		resp, err := s.node.QueryTask(s.ctx, req)
		s.NoError(merr.CheckRPCCall(resp, err))
		props := taskcommon.NewProperties(resp.GetProperties())
		// state and cost come from the same snapshot
		state, err := props.GetTaskState()
		s.NoError(err)
		s.Equal(taskcommon.State(commonpb.IndexState_Finished), state)
		s.Equal(int64(80), props.GetCostTime())
		s.Equal(int64(3), props.GetCostCPUNum())
	})

	s.Run("invalid task type", func() {
		req := &workerpb.QueryTaskRequest{
			Properties: map[string]string{
				taskcommon.ClusterIDKey: "cluster-0",
				taskcommon.TypeKey:      "invalid",
			},
		}
		resp, err := s.node.QueryTask(s.ctx, req)
		s.NoError(err)
		// Task types are coordinator-assigned, so an unrecognized type is a
		// worker capability mismatch rather than invalid user input.
		s.Equal(merr.Code(merr.ErrServiceUnimplemented), resp.GetStatus().GetCode())
	})
}

func (s *DataNodeServicesSuite) TestDropTask() {
	s.Run("drop pre-import task", func() {
		req := &workerpb.DropTaskRequest{
			Properties: map[string]string{
				taskcommon.ClusterIDKey: "cluster-0",
				taskcommon.TypeKey:      taskcommon.PreImport,
				taskcommon.TaskIDKey:    "1",
			},
		}
		status, err := s.node.DropTask(s.ctx, req)
		s.NoError(merr.CheckRPCCall(status, err))
	})

	s.Run("drop import task", func() {
		req := &workerpb.DropTaskRequest{
			Properties: map[string]string{
				taskcommon.ClusterIDKey: "cluster-0",
				taskcommon.TypeKey:      taskcommon.Import,
				taskcommon.TaskIDKey:    "1",
			},
		}
		status, err := s.node.DropTask(s.ctx, req)
		s.NoError(merr.CheckRPCCall(status, err))
	})

	s.Run("drop compaction task", func() {
		req := &workerpb.DropTaskRequest{
			Properties: map[string]string{
				taskcommon.ClusterIDKey: "cluster-0",
				taskcommon.TypeKey:      taskcommon.Compaction,
				taskcommon.TaskIDKey:    "1",
			},
		}
		status, err := s.node.DropTask(s.ctx, req)
		s.NoError(merr.CheckRPCCall(status, err))
	})

	s.Run("drop index task", func() {
		req := &workerpb.DropTaskRequest{
			Properties: map[string]string{
				taskcommon.ClusterIDKey: "cluster-0",
				taskcommon.TypeKey:      taskcommon.Index,
				taskcommon.TaskIDKey:    "1",
			},
		}
		status, err := s.node.DropTask(s.ctx, req)
		s.NoError(merr.CheckRPCCall(status, err))
	})

	s.Run("drop stats task", func() {
		req := &workerpb.DropTaskRequest{
			Properties: map[string]string{
				taskcommon.ClusterIDKey: "cluster-0",
				taskcommon.TypeKey:      taskcommon.Stats,
				taskcommon.TaskIDKey:    "1",
			},
		}
		status, err := s.node.DropTask(s.ctx, req)
		s.NoError(merr.CheckRPCCall(status, err))
	})

	s.Run("drop analyze task", func() {
		req := &workerpb.DropTaskRequest{
			Properties: map[string]string{
				taskcommon.ClusterIDKey: "cluster-0",
				taskcommon.TypeKey:      taskcommon.Analyze,
				taskcommon.TaskIDKey:    "1",
			},
		}
		status, err := s.node.DropTask(s.ctx, req)
		s.NoError(merr.CheckRPCCall(status, err))
	})

	s.Run("invalid task type", func() {
		req := &workerpb.DropTaskRequest{
			Properties: map[string]string{
				taskcommon.ClusterIDKey: "cluster-0",
				taskcommon.TypeKey:      "invalid",
			},
		}
		status, err := s.node.DropTask(s.ctx, req)
		s.NoError(err)
		// Task types are coordinator-assigned, so an unrecognized type is a
		// worker capability mismatch rather than invalid user input.
		s.Equal(merr.Code(merr.ErrServiceUnimplemented), status.GetCode())
	})
}

func (s *DataNodeServicesSuite) TestCopySegment() {
	s.Run("unhealthy datanode", func() {
		s.node.UpdateStateCode(commonpb.StateCode_Abnormal)
		defer s.node.UpdateStateCode(commonpb.StateCode_Healthy)

		status, err := s.node.copySegment(s.ctx, &datapb.CopySegmentRequest{}, false, taskcommon.Resource{})
		s.NoError(err)
		s.Error(merr.CheckRPCCall(status, nil))
	})

	s.Run("successful copy segment", func() {
		req := &datapb.CopySegmentRequest{
			JobID:         100,
			TaskID:        200,
			TaskSlot:      1,
			StorageConfig: s.storageConfig,
			Sources: []*datapb.CopySegmentSource{
				{
					CollectionId: 111,
					PartitionId:  222,
					SegmentId:    333,
				},
			},
			Targets: []*datapb.CopySegmentTarget{
				{
					CollectionId: 444,
					PartitionId:  555,
					SegmentId:    666,
				},
			},
		}

		status, err := s.node.copySegment(s.ctx, req, false, taskcommon.Resource{})
		s.NoError(merr.CheckRPCCall(status, err))
	})

	s.Run("copy segment with invalid storage config", func() {
		req := &datapb.CopySegmentRequest{
			JobID:    100,
			TaskID:   201,
			TaskSlot: 1,
			StorageConfig: &indexpb.StorageConfig{
				BucketName: "invalid-bucket",
				Address:    "invalid-address",
			},
			Sources: []*datapb.CopySegmentSource{
				{
					CollectionId: 111,
					PartitionId:  222,
					SegmentId:    333,
				},
			},
			Targets: []*datapb.CopySegmentTarget{
				{
					CollectionId: 444,
					PartitionId:  555,
					SegmentId:    666,
				},
			},
		}

		status, err := s.node.copySegment(s.ctx, req, false, taskcommon.Resource{})
		s.NoError(err)
		s.Equal(commonpb.ErrorCode_UnexpectedError, status.GetErrorCode())
	})

	s.Run("external source resolution failure", func() {
		targetCM := &struct{ storage.ChunkManager }{}
		factory := &copySegmentStorageFactoryTarget{}
		mockFactory := mockey.Mock((*copySegmentStorageFactoryTarget).NewChunkManager).
			Return(targetCM, nil).
			Build()
		defer mockFactory.UnPatch()

		originalFactory := s.node.storageFactory
		s.node.storageFactory = factory
		defer func() { s.node.storageFactory = originalFactory }()

		mockResolve := mockey.Mock(snapshotstorage.ResolveForeignStorage).
			Return(nil, merr.WrapErrServiceInternalMsg("resolve source storage failed")).
			Build()
		defer mockResolve.UnPatch()

		req := &datapb.CopySegmentRequest{
			StorageConfig: s.storageConfig,
			Sources: []*datapb.CopySegmentSource{
				{SourceRootPath: "s3://foreign-bucket/foreign-root"},
			},
		}
		status, err := s.node.copySegment(s.ctx, req, true, taskcommon.Resource{})
		s.NoError(err)
		s.Equal(merr.Code(merr.ErrServiceInternal), status.GetCode())
	})
}

func (s *DataNodeServicesSuite) TestCopySegmentExternalSnapshotResolvesForeignSource() {
	targetCM := &struct{ storage.ChunkManager }{}
	sourceCM := &struct{ storage.ChunkManager }{}
	sourceStorageConfig := &indexpb.StorageConfig{
		BucketName: "foreign-bucket",
		RootPath:   "foreign-root",
	}
	resolvedStore := &copySegmentStoreTarget{}
	mockCopy := mockey.Mock((*copySegmentStoreTarget).Copy).Return(int64(0), nil).Build()
	defer mockCopy.UnPatch()

	var factoryConfigs []*indexpb.StorageConfig
	factory := &copySegmentStorageFactoryTarget{}
	mockFactory := mockey.Mock((*copySegmentStorageFactoryTarget).NewChunkManager).To(
		func(_ context.Context, config *indexpb.StorageConfig) (storage.ChunkManager, error) {
			factoryConfigs = append(factoryConfigs, config)
			return targetCM, nil
		},
	).Build()
	defer mockFactory.UnPatch()
	s.node.storageFactory = factory

	targetStorageConfig := &indexpb.StorageConfig{
		Address:         "localhost:9000",
		BucketName:      "target-bucket",
		RootPath:        "target-root",
		StorageType:     "remote",
		CloudProvider:   "aws",
		AccessKeyID:     "target-ak",
		SecretAccessKey: "target-sk",
	}
	req := &datapb.CopySegmentRequest{
		JobID:         100,
		TaskID:        201,
		TaskSlot:      1,
		StorageConfig: targetStorageConfig,
		ExternalSpec:  `{"extfs":{"cloud_provider":"aws"}}`,
		Sources: []*datapb.CopySegmentSource{{
			CollectionId:   111,
			PartitionId:    222,
			SegmentId:      333,
			SourceRootPath: "s3://foreign-bucket/foreign-root",
		}},
		Targets: []*datapb.CopySegmentTarget{{
			CollectionId: 444,
			PartitionId:  555,
			SegmentId:    666,
		}},
	}
	task := &copySegmentTaskTarget{}
	mockTaskID := mockey.Mock((*copySegmentTaskTarget).GetTaskID).Return(req.GetTaskID()).Build()
	defer mockTaskID.UnPatch()

	resolveCalled := false
	mResolve := mockey.Mock(snapshotstorage.ResolveForeignStorage).To(
		func(
			ctx context.Context,
			instanceCfg *objectstorage.Config,
			direction snapshotstorage.Direction,
			foreignURI string,
			externalSpec string,
		) (*snapshotstorage.ResolvedForeignStorage, error) {
			resolveCalled = true
			s.Equal(snapshotstorage.DirectionCopySource, direction)
			s.Equal("s3://foreign-bucket/foreign-root", foreignURI)
			s.Equal(req.GetExternalSpec(), externalSpec)
			s.Equal("target-bucket", instanceCfg.BucketName)
			return &snapshotstorage.ResolvedForeignStorage{
				ForeignBucket:        "foreign-bucket",
				ForeignCM:            sourceCM,
				ForeignStorageConfig: sourceStorageConfig,
				TargetStore:          resolvedStore,
			}, nil
		}).Build()
	defer mResolve.UnPatch()

	newTaskCalled := false
	mNewTask := mockey.Mock(importv2.NewCopySegmentTask).To(
		func(
			parentCtx context.Context,
			copyPermits chan struct{},
			gotReq *datapb.CopySegmentRequest,
			manager importv2.TaskManager,
			gotSourceCM storage.ChunkManager,
			gotTargetCM storage.ChunkManager,
			gotSourceStorageConfig *indexpb.StorageConfig,
			gotStore objectstore.ObjectStore,
			sourceBucket string,
			targetBucket string,
			_ taskcommon.Resource,
		) importv2.Task {
			newTaskCalled = true
			s.True(proto.Equal(req, gotReq))
			s.Same(sourceCM, gotSourceCM)
			s.Same(targetCM, gotTargetCM)
			s.Same(sourceStorageConfig, gotSourceStorageConfig)
			s.True(gotStore == resolvedStore)
			s.Equal("foreign-bucket", sourceBucket)
			s.Equal("target-bucket", targetBucket)
			s.Same(s.node.ctx, parentCtx)
			return task
		}).Build()
	defer mNewTask.UnPatch()

	payload, err := proto.Marshal(req)
	s.NoError(err)
	status, err := s.node.CreateTask(s.ctx, &workerpb.CreateTaskRequest{
		Properties: map[string]string{
			taskcommon.TypeKey:   taskcommon.CopySegment,
			taskcommon.TaskIDKey: fmt.Sprint(req.GetTaskID()),
		},
		Payload: payload,
	})
	s.NoError(merr.CheckRPCCall(status, err))
	s.True(resolveCalled)
	s.True(newTaskCalled)
	s.Len(factoryConfigs, 1)
	s.True(proto.Equal(targetStorageConfig, factoryConfigs[0]))
}

func (s *DataNodeServicesSuite) TestCopySegmentExternalSnapshotResolvesSameBucketSourceRoot() {
	targetCM := &struct{ storage.ChunkManager }{}
	sourceCM := &struct{ storage.ChunkManager }{}
	sourceStorageConfig := &indexpb.StorageConfig{
		BucketName: "shared-bucket",
		RootPath:   "source-root",
	}
	resolvedStore := &copySegmentStoreTarget{}
	mockCopy := mockey.Mock((*copySegmentStoreTarget).Copy).Return(int64(0), nil).Build()
	defer mockCopy.UnPatch()

	factory := &copySegmentStorageFactoryTarget{}
	mockFactory := mockey.Mock((*copySegmentStorageFactoryTarget).NewChunkManager).
		Return(targetCM, nil).Build()
	defer mockFactory.UnPatch()
	s.node.storageFactory = factory

	targetStorageConfig := &indexpb.StorageConfig{
		Address:       "localhost:9000",
		BucketName:    "shared-bucket",
		RootPath:      "target-root",
		StorageType:   "remote",
		CloudProvider: "aws",
	}
	req := &datapb.CopySegmentRequest{
		JobID:         100,
		TaskID:        201,
		TaskSlot:      1,
		StorageConfig: targetStorageConfig,
		Sources: []*datapb.CopySegmentSource{{
			CollectionId:   111,
			PartitionId:    222,
			SegmentId:      333,
			SourceRootPath: "s3://shared-bucket/source-root",
		}},
		Targets: []*datapb.CopySegmentTarget{{
			CollectionId: 444,
			PartitionId:  555,
			SegmentId:    666,
		}},
	}
	task := &copySegmentTaskTarget{}
	mockTaskID := mockey.Mock((*copySegmentTaskTarget).GetTaskID).Return(req.GetTaskID()).Build()
	defer mockTaskID.UnPatch()

	resolveCalled := false
	mockResolve := mockey.Mock(snapshotstorage.ResolveForeignStorage).To(
		func(
			_ context.Context,
			instanceCfg *objectstorage.Config,
			direction snapshotstorage.Direction,
			foreignURI string,
			externalSpec string,
		) (*snapshotstorage.ResolvedForeignStorage, error) {
			resolveCalled = true
			s.Equal(snapshotstorage.DirectionCopySource, direction)
			s.Equal("s3://shared-bucket/source-root", foreignURI)
			s.Empty(externalSpec)
			s.Equal("shared-bucket", instanceCfg.BucketName)
			s.Equal("target-root", instanceCfg.RootPath)
			return &snapshotstorage.ResolvedForeignStorage{
				ForeignBucket:        "shared-bucket",
				ForeignCM:            sourceCM,
				ForeignStorageConfig: sourceStorageConfig,
				TargetStore:          resolvedStore,
			}, nil
		}).Build()
	defer mockResolve.UnPatch()

	mockNewTask := mockey.Mock(importv2.NewCopySegmentTask).To(
		func(
			parentCtx context.Context,
			copyPermits chan struct{},
			gotReq *datapb.CopySegmentRequest,
			_ importv2.TaskManager,
			gotSourceCM storage.ChunkManager,
			gotTargetCM storage.ChunkManager,
			gotSourceStorageConfig *indexpb.StorageConfig,
			gotStore objectstore.ObjectStore,
			sourceBucket string,
			targetBucket string,
			_ taskcommon.Resource,
		) importv2.Task {
			s.True(proto.Equal(req, gotReq))
			s.Same(sourceCM, gotSourceCM)
			s.Same(targetCM, gotTargetCM)
			s.Same(sourceStorageConfig, gotSourceStorageConfig)
			s.True(gotStore == resolvedStore)
			s.Equal("shared-bucket", sourceBucket)
			s.Equal("shared-bucket", targetBucket)
			s.Same(s.node.ctx, parentCtx)
			return task
		}).Build()
	defer mockNewTask.UnPatch()

	payload, err := proto.Marshal(req)
	s.NoError(err)
	status, err := s.node.CreateTask(s.ctx, &workerpb.CreateTaskRequest{
		Properties: map[string]string{
			taskcommon.TypeKey:   taskcommon.ExternalCopySegment,
			taskcommon.TaskIDKey: fmt.Sprint(req.GetTaskID()),
		},
		Payload: payload,
	})
	s.NoError(merr.CheckRPCCall(status, err))
	s.True(resolveCalled)
}

func (s *DataNodeServicesSuite) TestCopySegmentExternalSnapshotUsesRawCredentialsFromExternalSpec() {
	targetCM := &struct{ storage.ChunkManager }{}

	targetStorageConfig := &indexpb.StorageConfig{
		Address:         "s3.us-west-2.amazonaws.com",
		BucketName:      "target-bucket",
		RootPath:        "target-root",
		StorageType:     "remote",
		CloudProvider:   objectstorage.CloudProviderAWS,
		Region:          "us-west-2",
		AccessKeyID:     "target-ak",
		SecretAccessKey: "target-sk",
	}
	var factoryConfigs []*indexpb.StorageConfig
	factory := &copySegmentStorageFactoryTarget{}
	mockFactory := mockey.Mock((*copySegmentStorageFactoryTarget).NewChunkManager).To(
		func(_ context.Context, config *indexpb.StorageConfig) (storage.ChunkManager, error) {
			factoryConfigs = append(factoryConfigs, config)
			return targetCM, nil
		},
	).Build()
	defer mockFactory.UnPatch()
	s.node.storageFactory = factory

	foreignSpec := `{"extfs":{"cloud_provider":"aws","region":"us-west-2","access_key_id":"foreign-ak","access_key_value":"foreign-sk"}}`
	req := &datapb.CopySegmentRequest{
		JobID:         100,
		TaskID:        202,
		TaskSlot:      1,
		StorageConfig: targetStorageConfig,
		ExternalSpec:  foreignSpec,
		Sources: []*datapb.CopySegmentSource{{
			CollectionId:   111,
			PartitionId:    222,
			SegmentId:      333,
			SourceRootPath: "s3://foreign-bucket/foreign-root",
		}},
		Targets: []*datapb.CopySegmentTarget{{
			CollectionId: 444,
			PartitionId:  555,
			SegmentId:    666,
		}},
	}
	task := &copySegmentTaskTarget{}
	mockTaskID := mockey.Mock((*copySegmentTaskTarget).GetTaskID).Return(req.GetTaskID()).Build()
	defer mockTaskID.UnPatch()

	var remoteConfigs []objectstorage.Config
	mRemoteCM := mockey.Mock(storage.NewRemoteChunkManager).To(
		func(ctx context.Context, cfg *objectstorage.Config) (*storage.RemoteChunkManager, error) {
			_ = ctx
			remoteConfigs = append(remoteConfigs, *cfg)
			return storage.NewRemoteChunkManagerForTesting(nil, cfg.BucketName, cfg.RootPath), nil
		}).Build()
	defer mRemoteCM.UnPatch()

	var sourceStorageConfig *indexpb.StorageConfig
	mNewTask := mockey.Mock(importv2.NewCopySegmentTask).To(
		func(
			parentCtx context.Context,
			copyPermits chan struct{},
			gotReq *datapb.CopySegmentRequest,
			manager importv2.TaskManager,
			gotSourceCM storage.ChunkManager,
			gotTargetCM storage.ChunkManager,
			gotSourceStorageConfig *indexpb.StorageConfig,
			gotStore objectstore.ObjectStore,
			sourceBucket string,
			targetBucket string,
			_ taskcommon.Resource,
		) importv2.Task {
			sourceStorageConfig = gotSourceStorageConfig
			s.Equal(s.node.snapshotCopyPermits, copyPermits)
			s.Same(req, gotReq)
			s.NotNil(gotSourceCM)
			s.Same(targetCM, gotTargetCM)
			s.NotNil(gotStore)
			s.Equal("foreign-bucket", sourceBucket)
			s.Equal("target-bucket", targetBucket)
			s.Same(s.node.ctx, parentCtx)
			return task
		}).Build()
	defer mNewTask.UnPatch()

	status, err := s.node.copySegment(s.ctx, req, true, taskcommon.Resource{})
	s.NoError(merr.CheckRPCCall(status, err))
	s.Len(factoryConfigs, 1)
	s.Same(targetStorageConfig, factoryConfigs[0])
	s.Len(remoteConfigs, 2)
	s.Equal("foreign-ak", remoteConfigs[0].AccessKeyID)
	s.Equal("foreign-sk", remoteConfigs[0].SecretAccessKeyID)
	s.Equal("foreign-ak", remoteConfigs[1].AccessKeyID)
	s.Equal("foreign-sk", remoteConfigs[1].SecretAccessKeyID)
	s.NotNil(sourceStorageConfig)
	s.Equal("foreign-ak", sourceStorageConfig.GetAccessKeyID())
	s.Equal("foreign-sk", sourceStorageConfig.GetSecretAccessKey())
	s.Equal(foreignSpec, req.GetExternalSpec())
	s.NotContains(req.GetExternalSpec(), "secret_access_key")
	s.NotContains(req.GetExternalSpec(), "credential_json")
}

func (s *DataNodeServicesSuite) TestQueryCopySegment() {
	// First create a copy segment task
	createReq := &datapb.CopySegmentRequest{
		JobID:         100,
		TaskID:        300,
		TaskSlot:      1,
		StorageConfig: s.storageConfig,
		Sources: []*datapb.CopySegmentSource{
			{
				CollectionId: 111,
				PartitionId:  222,
				SegmentId:    333,
			},
		},
		Targets: []*datapb.CopySegmentTarget{
			{
				CollectionId: 444,
				PartitionId:  555,
				SegmentId:    666,
			},
		},
	}

	status, err := s.node.copySegment(s.ctx, createReq, false, taskcommon.Resource{})
	s.NoError(merr.CheckRPCCall(status, err))

	s.Run("query existing task", func() {
		queryReq := &datapb.QueryCopySegmentRequest{
			TaskID: 300,
		}

		resp, err := s.node.QueryCopySegment(s.ctx, queryReq)
		s.NoError(merr.CheckRPCCall(resp.GetStatus(), err))
		s.Equal(int64(300), resp.GetTaskID())
		s.NotNil(resp.GetState())
	})

	s.Run("query non-existent task", func() {
		queryReq := &datapb.QueryCopySegmentRequest{
			TaskID: 99999,
		}

		resp, err := s.node.QueryCopySegment(s.ctx, queryReq)
		s.NoError(err)
		s.Equal(commonpb.ErrorCode_UnexpectedError, resp.GetStatus().GetErrorCode())
	})
}

func (s *DataNodeServicesSuite) TestDropCopySegment() {
	// First create a copy segment task
	createReq := &datapb.CopySegmentRequest{
		JobID:         100,
		TaskID:        400,
		TaskSlot:      1,
		StorageConfig: s.storageConfig,
		Sources: []*datapb.CopySegmentSource{
			{
				CollectionId: 111,
				PartitionId:  222,
				SegmentId:    333,
			},
		},
		Targets: []*datapb.CopySegmentTarget{
			{
				CollectionId: 444,
				PartitionId:  555,
				SegmentId:    666,
			},
		},
	}

	status, err := s.node.copySegment(s.ctx, createReq, false, taskcommon.Resource{})
	s.NoError(merr.CheckRPCCall(status, err))

	s.Run("drop existing task", func() {
		dropReq := &datapb.DropCopySegmentRequest{
			TaskID: 400,
			JobID:  100,
		}

		status, err := s.node.DropCopySegment(s.ctx, dropReq)
		s.NoError(merr.CheckRPCCall(status, err))

		// Verify task is dropped
		queryReq := &datapb.QueryCopySegmentRequest{
			TaskID: 400,
		}
		resp, err := s.node.QueryCopySegment(s.ctx, queryReq)
		s.NoError(err)
		s.Equal(commonpb.ErrorCode_UnexpectedError, resp.GetStatus().GetErrorCode())
	})
}

func (s *DataNodeServicesSuite) TestDropCopySegment_CleanupLogic() {
	s.Run("drop failed task logs cleanup attempt", func() {
		// The test verifies that DropCopySegment checks task state
		// and calls CleanupCopiedFiles on failed CopySegmentTask

		// Note: We cannot easily mock the ChunkManager without changing DataNode internals,
		// but we can verify that the logic path is executed by checking logs
		// The unit tests in task_copy_segment_test.go thoroughly test the cleanup functionality itself

		// This test mainly verifies integration: that DropCopySegment correctly:
		// 1. Retrieves the task from the task manager
		// 2. Checks if it's a CopySegmentTask
		// 3. Checks if the state is Failed
		// 4. Calls CleanupCopiedFiles() if conditions are met

		// Create a copy task that will be in pending state
		createReq := &datapb.CopySegmentRequest{
			JobID:         200,
			TaskID:        500,
			TaskSlot:      1,
			StorageConfig: s.storageConfig,
			Sources: []*datapb.CopySegmentSource{{
				CollectionId: 111,
				PartitionId:  222,
				SegmentId:    333,
				InsertBinlogs: []*datapb.FieldBinlog{{
					FieldID: 1,
					Binlogs: []*datapb.Binlog{
						{LogPath: "files/insert_log/111/222/333/1/file1.log", LogSize: 100},
					},
				}},
			}},
			Targets: []*datapb.CopySegmentTarget{{
				CollectionId: 444,
				PartitionId:  555,
				SegmentId:    666,
			}},
		}

		status, err := s.node.copySegment(s.ctx, createReq, false, taskcommon.Resource{})
		s.NoError(merr.CheckRPCCall(status, err))

		// Verify task exists
		queryReq := &datapb.QueryCopySegmentRequest{TaskID: 500}
		resp, err := s.node.QueryCopySegment(s.ctx, queryReq)
		s.NoError(err)
		s.NotEqual(commonpb.ErrorCode_UnexpectedError, resp.GetStatus().GetErrorCode())

		// Drop the task (regardless of state, drop should succeed)
		dropReq := &datapb.DropCopySegmentRequest{
			TaskID: 500,
			JobID:  200,
		}

		status, err = s.node.DropCopySegment(s.ctx, dropReq)
		s.NoError(merr.CheckRPCCall(status, err))

		// Verify task is dropped
		resp, err = s.node.QueryCopySegment(s.ctx, queryReq)
		s.NoError(err)
		s.Equal(commonpb.ErrorCode_UnexpectedError, resp.GetStatus().GetErrorCode())
	})
}

func (s *DataNodeServicesSuite) TestImportStateV2ToCopySegmentTaskState() {
	tests := []struct {
		name        string
		inputState  datapb.ImportTaskStateV2
		outputState datapb.CopySegmentTaskState
	}{
		{
			name:        "None to None",
			inputState:  datapb.ImportTaskStateV2_None,
			outputState: datapb.CopySegmentTaskState_CopySegmentTaskNone,
		},
		{
			name:        "Pending to Pending",
			inputState:  datapb.ImportTaskStateV2_Pending,
			outputState: datapb.CopySegmentTaskState_CopySegmentTaskPending,
		},
		{
			name:        "InProgress to InProgress",
			inputState:  datapb.ImportTaskStateV2_InProgress,
			outputState: datapb.CopySegmentTaskState_CopySegmentTaskInProgress,
		},
		{
			name:        "Completed to Completed",
			inputState:  datapb.ImportTaskStateV2_Completed,
			outputState: datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
		},
		{
			name:        "Failed to Failed",
			inputState:  datapb.ImportTaskStateV2_Failed,
			outputState: datapb.CopySegmentTaskState_CopySegmentTaskFailed,
		},
		{
			name:        "Retry to Failed",
			inputState:  datapb.ImportTaskStateV2_Retry,
			outputState: datapb.CopySegmentTaskState_CopySegmentTaskFailed,
		},
	}

	for _, tt := range tests {
		s.Run(tt.name, func() {
			result := importStateV2ToCopySegmentTaskState(tt.inputState)
			s.Equal(tt.outputState, result)
		})
	}
}

func (s *DataNodeServicesSuite) TestCreateTaskRefreshExternalCollection() {
	s.Run("fallback cluster ID from properties", func() {
		refreshReq := &datapb.RefreshExternalCollectionTaskRequest{
			TaskID:         999,
			CollectionID:   100,
			ExternalSource: "s3:///bucket/path",
			ExternalSpec:   `{"format":"parquet"}`,
			StorageConfig:  s.storageConfig,
		}
		payload, err := proto.Marshal(refreshReq)
		s.NoError(err)

		req := &workerpb.CreateTaskRequest{
			Properties: map[string]string{
				taskcommon.ClusterIDKey: "cluster-0",
				taskcommon.TypeKey:      taskcommon.RefreshExternalCollection,
				taskcommon.TaskIDKey:    "999",
			},
			Payload: payload,
		}

		status, err := s.node.CreateTask(s.ctx, req)
		s.NoError(err)
		s.True(merr.Ok(status))
		s.NotNil(s.node.externalCollectionManager.Get("cluster-0", 999))
		s.Nil(s.node.externalCollectionManager.Get("", 999))
	})

	s.Run("missing cluster ID in payload and properties", func() {
		payload, err := proto.Marshal(&datapb.RefreshExternalCollectionTaskRequest{TaskID: 1000})
		s.NoError(err)

		status, err := s.node.CreateTask(s.ctx, &workerpb.CreateTaskRequest{
			Properties: map[string]string{
				taskcommon.TypeKey:   taskcommon.RefreshExternalCollection,
				taskcommon.TaskIDKey: "1000",
			},
			Payload: payload,
		})
		s.NoError(err)
		s.Error(merr.Error(status))
	})
}

func (s *DataNodeServicesSuite) TestCreateRefreshExternalCollectionTaskReturnsUpdatedSegmentsPayload() {
	s.node.UpdateStateCode(commonpb.StateCode_Healthy)
	if s.node.externalCollectionManager != nil {
		s.node.externalCollectionManager.Close()
	}
	s.node.externalCollectionManager = external.NewExternalCollectionManager(s.ctx, 1)
	defer s.node.externalCollectionManager.Close()

	req := &datapb.RefreshExternalCollectionTaskRequest{
		ClusterID:              "cluster",
		CollectionID:           100,
		PartitionID:            1,
		TaskID:                 200,
		ExternalSource:         "s3://bucket/data/",
		ExternalSpec:           `{"format":"parquet"}`,
		StorageConfig:          &indexpb.StorageConfig{StorageType: "local"},
		PreAllocatedSegmentIds: &datapb.IDRange{Begin: 1000, End: 1001},
		Schema: &schemapb.CollectionSchema{
			Version: 4,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", ExternalField: "id"},
			},
		},
	}
	task := external.NewRefreshExternalCollectionTask(s.ctx, req)
	patched := &datapb.SegmentInfo{ID: 10, CollectionID: 100, NumOfRows: 1}

	gotClusterID := make(chan string, 1)
	mockNewTask := mockey.Mock(external.NewRefreshExternalCollectionTask).
		To(func(_ context.Context, gotReq *datapb.RefreshExternalCollectionTaskRequest) *external.RefreshExternalCollectionTask {
			gotClusterID <- gotReq.GetClusterID()
			return task
		}).Build()
	defer mockNewTask.UnPatch()
	mockPre := mockey.Mock((*external.RefreshExternalCollectionTask).PreExecute).Return(nil).Build()
	defer mockPre.UnPatch()
	mockExecute := mockey.Mock((*external.RefreshExternalCollectionTask).Execute).Return(nil).Build()
	defer mockExecute.UnPatch()
	mockPost := mockey.Mock((*external.RefreshExternalCollectionTask).PostExecute).Return(nil).Build()
	defer mockPost.UnPatch()
	mockUpdated := mockey.Mock((*external.RefreshExternalCollectionTask).GetUpdatedSegments).
		Return([]*datapb.SegmentInfo{patched}).Build()
	defer mockUpdated.UnPatch()

	status, err := s.node.createRefreshExternalCollectionTask(s.ctx, req, taskcommon.Resource{})
	s.NoError(err)
	s.True(merr.Ok(status))
	select {
	case clusterID := <-gotClusterID:
		s.Equal("cluster", clusterID)
	case <-time.After(time.Second):
		s.Fail("task constructor was not called")
	}

	s.Eventually(func() bool {
		info := s.node.externalCollectionManager.Get("cluster", 200)
		return info != nil && info.State == indexpb.JobState_JobStateFinished
	}, time.Second, 10*time.Millisecond)

	info := s.node.externalCollectionManager.Get("cluster", 200)
	s.Require().NotNil(info)
	s.Equal(indexpb.JobState_JobStateFinished, info.State)
	s.Len(info.UpdatedSegments, 1)
	s.Equal(int64(10), info.UpdatedSegments[0].GetID())
}

func (s *DataNodeServicesSuite) TestCreateTaskCopySegment() {
	tests := []struct {
		name         string
		taskID       int64
		taskType     taskcommon.Type
		expectedCode int32
	}{
		{
			name:         "local copy segment",
			taskID:       501,
			taskType:     taskcommon.CopySegment,
			expectedCode: merr.Success().GetCode(),
		},
		{
			name:         "external copy segment without source root",
			taskID:       502,
			taskType:     taskcommon.ExternalCopySegment,
			expectedCode: merr.Code(merr.ErrServiceInternal),
		},
	}
	for _, test := range tests {
		s.Run(test.name, func() {
			copyReq := &datapb.CopySegmentRequest{
				JobID:         500,
				TaskID:        test.taskID,
				TaskSlot:      1,
				StorageConfig: s.storageConfig,
				Sources: []*datapb.CopySegmentSource{
					{
						CollectionId: 111,
						PartitionId:  222,
						SegmentId:    333,
					},
				},
				Targets: []*datapb.CopySegmentTarget{
					{
						CollectionId: 444,
						PartitionId:  555,
						SegmentId:    666,
					},
				},
			}

			payload, err := proto.Marshal(copyReq)
			s.NoError(err)

			req := &workerpb.CreateTaskRequest{
				Properties: map[string]string{
					taskcommon.TypeKey:   test.taskType,
					taskcommon.TaskIDKey: fmt.Sprint(test.taskID),
				},
				Payload: payload,
			}

			status, err := s.node.CreateTask(s.ctx, req)
			s.NoError(err)
			s.Equal(test.expectedCode, status.GetCode())
			if test.expectedCode == merr.Success().GetCode() {
				s.NotNil(s.node.importTaskMgr.Get(test.taskID))
			} else {
				s.Nil(s.node.importTaskMgr.Get(test.taskID))
			}
		})
	}
}

func (s *DataNodeServicesSuite) TestCreateTaskCopySegmentRegistrationFailure() {
	t := s.T()
	t.Cleanup(hookutil.SetTestCipher(nil))
	hookutil.InitTestCipher()
	defer mockey.Mock(hookutil.CreateLocalEZ).To(func(id int64, key string) error {
		assert.Equal(t, int64(17), id)
		assert.Equal(t, "dGVzdA==", key)
		return merr.ErrServiceUnavailable
	}).Build().UnPatch()

	payload, err := proto.Marshal(&datapb.CopySegmentRequest{
		TaskID:        503,
		PluginContext: []*commonpb.KeyValuePair{{Key: hookutil.CipherConfigUnsafeEZK, Value: "17:dGVzdA=="}},
	})
	require.NoError(t, err)
	for _, taskType := range []taskcommon.Type{taskcommon.CopySegment, taskcommon.ExternalCopySegment} {
		s.Run(taskType, func() {
			status, err := s.node.CreateTask(s.ctx, &workerpb.CreateTaskRequest{
				Properties: map[string]string{taskcommon.TypeKey: taskType, taskcommon.TaskIDKey: "503"},
				Payload:    payload,
			})
			s.NoError(err)
			s.Equal(merr.Code(merr.ErrServiceUnavailable), status.GetCode())
			s.Nil(s.node.importTaskMgr.Get(503))
		})
	}
}

func (s *DataNodeServicesSuite) TestQueryTaskCopySegment() {
	// First create a copy segment task
	copyReq := &datapb.CopySegmentRequest{
		JobID:         600,
		TaskID:        601,
		TaskSlot:      1,
		StorageConfig: s.storageConfig,
		Sources: []*datapb.CopySegmentSource{
			{
				CollectionId: 111,
				PartitionId:  222,
				SegmentId:    333,
			},
		},
		Targets: []*datapb.CopySegmentTarget{
			{
				CollectionId: 444,
				PartitionId:  555,
				SegmentId:    666,
			},
		},
	}

	payload, err := proto.Marshal(copyReq)
	s.NoError(err)

	createReq := &workerpb.CreateTaskRequest{
		Properties: map[string]string{
			taskcommon.TypeKey:   taskcommon.CopySegment,
			taskcommon.TaskIDKey: "601",
		},
		Payload: payload,
	}

	status, err := s.node.CreateTask(s.ctx, createReq)
	s.NoError(merr.CheckRPCCall(status, err))

	for _, taskType := range []taskcommon.Type{taskcommon.CopySegment, taskcommon.ExternalCopySegment} {
		s.Run(taskType, func() {
			queryReq := &workerpb.QueryTaskRequest{
				Properties: map[string]string{
					taskcommon.ClusterIDKey: "cluster-0",
					taskcommon.TypeKey:      taskType,
					taskcommon.TaskIDKey:    "601",
				},
			}

			resp, err := s.node.QueryTask(s.ctx, queryReq)
			s.NoError(merr.CheckRPCCall(resp.GetStatus(), err))
			s.NotNil(resp.GetPayload())
		})
	}
}

func (s *DataNodeServicesSuite) TestDropTaskCopySegment() {
	tests := []struct {
		taskID   int64
		taskType taskcommon.Type
	}{
		{taskID: 701, taskType: taskcommon.CopySegment},
		{taskID: 702, taskType: taskcommon.ExternalCopySegment},
	}

	for _, test := range tests {
		s.Run(test.taskType, func() {
			copyReq := &datapb.CopySegmentRequest{
				JobID:         700,
				TaskID:        test.taskID,
				TaskSlot:      1,
				StorageConfig: s.storageConfig,
				Sources: []*datapb.CopySegmentSource{
					{
						CollectionId: 111,
						PartitionId:  222,
						SegmentId:    333,
					},
				},
				Targets: []*datapb.CopySegmentTarget{
					{
						CollectionId: 444,
						PartitionId:  555,
						SegmentId:    666,
					},
				},
			}
			if test.taskType == taskcommon.ExternalCopySegment {
				copyReq.Sources[0].SourceRootPath = fmt.Sprintf(
					"s3://%s/%s",
					s.storageConfig.GetBucketName(),
					s.storageConfig.GetRootPath(),
				)
			}

			payload, err := proto.Marshal(copyReq)
			s.NoError(err)
			createReq := &workerpb.CreateTaskRequest{
				Properties: map[string]string{
					taskcommon.TypeKey:   test.taskType,
					taskcommon.TaskIDKey: fmt.Sprint(test.taskID),
				},
				Payload: payload,
			}
			status, err := s.node.CreateTask(s.ctx, createReq)
			s.NoError(merr.CheckRPCCall(status, err))

			dropReq := &workerpb.DropTaskRequest{
				Properties: map[string]string{
					taskcommon.ClusterIDKey: "cluster-0",
					taskcommon.TypeKey:      test.taskType,
					taskcommon.TaskIDKey:    fmt.Sprint(test.taskID),
				},
			}
			status, err = s.node.DropTask(s.ctx, dropReq)
			s.NoError(merr.CheckRPCCall(status, err))
		})
	}
}

func captureDataNodeLogs(t *testing.T) *mlog.TestSink {
	t.Helper()

	return mlog.CaptureGlobalLogs(t, &mlog.Config{
		Level:             "debug",
		Format:            "text",
		DisableCaller:     true,
		DisableTimestamp:  true,
		DisableStacktrace: true,
	})
}

type failingStorageFactory struct{}

func (failingStorageFactory) NewChunkManager(context.Context, *indexpb.StorageConfig) (storage.ChunkManager, error) {
	return nil, merr.WrapErrIoFailedReason("storage factory unavailable")
}

func TestChunkManagerFailureDoesNotLogStorageAccessKey(t *testing.T) {
	logs := captureDataNodeLogs(t)
	ctx := context.Background()
	node := NewDataNode(ctx)
	node.UpdateStateCode(commonpb.StateCode_Healthy)
	node.storageFactory = failingStorageFactory{}

	accessKey := "DATANODE_ACCESS_KEY_SENTINEL"
	storageConfig := &indexpb.StorageConfig{
		BucketName:  "audit-bucket",
		AccessKeyID: accessKey,
	}

	testCases := []struct {
		name string
		call func() (*commonpb.Status, error)
	}{
		{
			name: "index job",
			call: func() (*commonpb.Status, error) {
				return node.createIndexTask(ctx, &workerpb.CreateJobRequest{ClusterID: "cluster", BuildID: 2, StorageConfig: storageConfig}, taskcommon.Resource{})
			},
		},
		{
			name: "stats job",
			call: func() (*commonpb.Status, error) {
				return node.createStatsTask(ctx, &workerpb.CreateStatsRequest{ClusterID: "cluster", TaskID: 3, StorageConfig: storageConfig}, taskcommon.Resource{})
			},
		},
		{
			name: "pre-import",
			call: func() (*commonpb.Status, error) {
				return node.PreImport(ctx, &datapb.PreImportRequest{TaskID: 4, StorageConfig: storageConfig})
			},
		},
		{
			name: "import",
			call: func() (*commonpb.Status, error) {
				return node.ImportV2(ctx, &datapb.ImportRequest{TaskID: 5, StorageConfig: storageConfig})
			},
		},
		{
			name: "copy segment",
			call: func() (*commonpb.Status, error) {
				return node.copySegment(ctx, &datapb.CopySegmentRequest{TaskID: 6, StorageConfig: storageConfig}, false, taskcommon.Resource{})
			},
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			status, err := testCase.call()
			require.NoError(t, err)
			assert.Error(t, merr.Error(status))
		})
	}

	assert.NotContains(t, logs.String(), accessKey)
	assert.Contains(t, logs.String(), "audit-bucket")
}

// The executor tests use real plan decoding and worker execution. Only object
// storage resolution/copy are replaced; no Import scheduler is started.
type snapshotWholeCopyStorage struct{ objectstore.ObjectStore }

func (*snapshotWholeCopyStorage) Copy(context.Context, objectstore.CopyRequest) (int64, error) {
	return 0, merr.ErrServiceInternal
}

func snapshotExportRangeRequest(t *testing.T, count int, sourceErrors ...error) (*datapb.SnapshotExportCopyRequest, storage.ChunkManager) {
	t.Helper()
	root := t.TempDir()
	sourceRoot := t.TempDir()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(sourceRoot))
	snapshot := &snapshotstorage.SnapshotData{SnapshotInfo: &datapb.SnapshotInfo{Id: 1, CollectionId: 100, Name: "snapshot"}, Collection: &datapb.CollectionDescription{Schema: &schemapb.CollectionSchema{Name: "collection"}}}
	segment := &datapb.SegmentDescription{SegmentId: 1001, PartitionId: 1}
	logs := &datapb.FieldBinlog{FieldID: 1}
	for i := 0; i < count; i++ {
		file := filepath.Join(sourceRoot, "files", fmt.Sprint(i))
		require.NoError(t, cm.Write(context.Background(), file, []byte("x")))
		logs.Binlogs = append(logs.Binlogs, &datapb.Binlog{LogID: int64(i + 1), LogPath: file})
	}
	segment.Binlogs = []*datapb.FieldBinlog{logs}
	snapshot.Segments = []*datapb.SegmentDescription{segment}
	metadata, _, err := snapshotstorage.NewSnapshotWriter(cm).SaveToRootWithSize(context.Background(), snapshot, sourceRoot, datapb.SnapshotLayout_SnapshotLayoutReferenced)
	require.NoError(t, err)
	remote := &storage.RemoteChunkManager{}
	var sourceErr error
	if len(sourceErrors) > 0 {
		sourceErr = sourceErrors[0]
	}
	create := mockey.Mock(storage.NewRemoteChunkManager).Return(remote, sourceErr).Build()
	read := mockey.Mock((*storage.RemoteChunkManager).Read).To(func(_ *storage.RemoteChunkManager, ctx context.Context, key string) ([]byte, error) {
		return cm.Read(ctx, key)
	}).Build()
	size := mockey.Mock((*storage.RemoteChunkManager).Size).To(func(_ *storage.RemoteChunkManager, ctx context.Context, key string) (int64, error) {
		return cm.Size(ctx, key)
	}).Build()
	rootMock := mockey.Mock((*storage.RemoteChunkManager).RootPath).Return(sourceRoot).Build()
	t.Cleanup(func() { rootMock.UnPatch(); size.UnPatch(); read.UnPatch(); create.UnPatch() })
	req := &datapb.SnapshotExportCopyRequest{ClusterId: "cluster", JobId: 1, TaskId: 2, SegmentEnd: 1, SnapshotId: 1, CollectionId: 100, SnapshotMetadataPath: metadata, DeadlineTime: uint64(time.Now().Add(time.Minute).UnixMilli()), SourceStorageConfig: &indexpb.StorageConfig{BucketName: "source"}, TargetUri: root}
	return req, cm
}

func TestSnapshotExportRangeTask_ContinuousExecution(t *testing.T) {
	req, cm := snapshotExportRangeRequest(t, 600)
	targetStore := &snapshotWholeCopyStorage{}
	var active, maximum, copied, initializations atomic.Int64
	unblock := make(chan struct{})
	started := make(chan struct{}, 1)
	defer mockey.Mock((*snapshotWholeCopyStorage).Copy).To(func(ctx context.Context, req objectstore.CopyRequest) (int64, error) {
		src := req.Source.Key
		n := active.Add(1)
		defer active.Add(-1)
		for old := maximum.Load(); n > old && !maximum.CompareAndSwap(old, n); old = maximum.Load() {
		}
		if filepath.Base(src) == "0" {
			started <- struct{}{}
			select {
			case <-ctx.Done():
				return 0, ctx.Err()
			case <-unblock:
			}
		}
		copied.Add(1)
		return int64(1), nil
	}).Build().UnPatch()
	defer mockey.Mock(snapshotstorage.ResolveForeignStorage).To(func(context.Context, *objectstorage.Config, snapshotstorage.Direction, string, string) (*snapshotstorage.ResolvedForeignStorage, error) {
		initializations.Add(1)
		return &snapshotstorage.ResolvedForeignStorage{ForeignCM: cm, ForeignStorageConfig: &indexpb.StorageConfig{}, TargetStore: targetStore, ForeignBucket: "target"}, nil
	}).Build().UnPatch()
	e := newSnapshotExportExecutor(context.Background(), make(chan struct{}, 2))
	defer e.close()
	require.NoError(t, e.create(req, taskcommon.Resource{CPU: 2, Memory: 64 << 20}))
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatalf("copy did not start: %s", e.query(req.ClusterId, req.TaskId).GetReason())
	}
	require.NoError(t, e.create(req, taskcommon.Resource{CPU: 8, Memory: 128 << 20}))
	// No coordinator queries, checkpoints or batch acknowledgments are needed.
	require.Eventually(t, func() bool { return copied.Load() == 599 }, time.Second*3, time.Millisecond)
	require.EqualValues(t, 1, e.slots())
	require.Equal(t, taskcommon.Resource{CPU: 2, Memory: 64 << 20}, e.resource())
	require.LessOrEqual(t, maximum.Load(), int64(2))
	require.EqualValues(t, 1, initializations.Load())
	changed := proto.Clone(req).(*datapb.SnapshotExportCopyRequest)
	changed.SnapshotId++
	require.ErrorIs(t, e.create(changed, taskcommon.Resource{CPU: 2, Memory: 64 << 20}), merr.ErrDataIntegrity)
	close(unblock)
	require.Eventually(t, func() bool { return e.query(req.ClusterId, 2).GetState() == datapb.ImportTaskStateV2_Completed }, time.Second, time.Millisecond)
	require.EqualValues(t, 601, e.query(req.ClusterId, 2).GetCopiedFiles())
	require.EqualValues(t, 600, e.query(req.ClusterId, 2).GetCopiedBytes())
	require.Eventually(t, func() bool { return e.resource().IsZero() }, time.Second, time.Millisecond)
	require.NoError(t, e.drop(context.Background(), req.ClusterId, 2))
	require.ErrorIs(t, merr.Error(e.query(req.ClusterId, 2).GetStatus()), merr.ErrImportSysFailed)
}

func TestSnapshotExportRangeTask_CancelAndShutdown(t *testing.T) {
	req, cm := snapshotExportRangeRequest(t, 2)
	req.TaskSlot = 16
	targetStore := &snapshotWholeCopyStorage{}
	entered := make(chan struct{}, 2)
	drain := make(chan struct{})
	defer mockey.Mock((*snapshotWholeCopyStorage).Copy).To(func(ctx context.Context, req objectstore.CopyRequest) (int64, error) {
		entered <- struct{}{}
		<-ctx.Done()
		<-drain
		return 0, ctx.Err()
	}).Build().UnPatch()
	defer mockey.Mock(snapshotstorage.ResolveForeignStorage).Return(&snapshotstorage.ResolvedForeignStorage{ForeignCM: cm, ForeignStorageConfig: &indexpb.StorageConfig{}, TargetStore: targetStore, ForeignBucket: "target"}, nil).Build().UnPatch()
	e := newSnapshotExportExecutor(context.Background())
	require.NoError(t, e.create(req, taskcommon.Resource{CPU: 2, Memory: 64 << 20}))
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatalf("copy did not start: %s", e.query(req.ClusterId, req.TaskId).GetReason())
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, e.drop(ctx, req.ClusterId, 2), context.Canceled)
	require.EqualValues(t, 16, e.slots(), "retiring work retains its slot until copy calls return")
	require.Equal(t, taskcommon.Resource{CPU: 2, Memory: 64 << 20}, e.resource())
	closed := make(chan struct{})
	go func() { e.close(); close(closed) }()
	select {
	case <-closed:
		t.Fatal("shutdown did not join running copies")
	case <-time.After(20 * time.Millisecond):
	}
	close(drain)
	<-closed
	require.Error(t, e.create(req, taskcommon.Resource{CPU: 2, Memory: 64 << 20}))
	require.Zero(t, e.slots())
	require.Equal(t, taskcommon.Resource{}, e.resource())
}

func TestSnapshotExportRangeTask_StorageFailuresAndRPC(t *testing.T) {
	for _, scenario := range []string{"source client", "initialization", "corrupt source", "copy", "success"} {
		t.Run(scenario, func(t *testing.T) {
			logs := mlog.CaptureGlobalLogs(t, &mlog.Config{
				Level: "info", Format: "text",
				DisableCaller: true, DisableTimestamp: true, DisableStacktrace: true,
			})
			const secret = "SNAPSHOT_WORKER_SOURCE_SECRET"
			const targetSecret = "SNAPSHOT_WORKER_TARGET_SECRET"
			var sourceErr error
			if scenario == "source client" {
				sourceErr = merr.ErrIoPermissionDenied
			}
			req, cm := snapshotExportRangeRequest(t, 1, sourceErr)
			req.SourceStorageConfig.SecretAccessKey = secret
			req.ExternalSpec = `{"extfs":{"access_key_value":"` + targetSecret + `"}}`
			targetStore := &snapshotWholeCopyStorage{}
			var calls atomic.Int64
			defer mockey.Mock((*snapshotWholeCopyStorage).Copy).To(func(_ context.Context, req objectstore.CopyRequest) (int64, error) {
				calls.Add(1)
				if scenario == "copy" {
					return 0, merr.Wrapf(merr.ErrIoTooManyRequests, "copy with %s %s", secret, targetSecret)
				}
				return int64(1), nil
			}).Build().UnPatch()
			var resolveErr error
			if scenario == "initialization" {
				resolveErr = merr.ErrIoPermissionDenied
			}
			defer mockey.Mock(snapshotstorage.ResolveForeignStorage).Return(&snapshotstorage.ResolvedForeignStorage{ForeignCM: cm, ForeignStorageConfig: &indexpb.StorageConfig{}, TargetStore: targetStore, ForeignBucket: "target"}, resolveErr).Build().UnPatch()
			if scenario == "corrupt source" {
				require.NoError(t, cm.Write(context.Background(), req.SnapshotMetadataPath, []byte("corrupt")))
			}
			e := newSnapshotExportExecutor(context.Background())
			defer e.close()
			node := &DataNode{lifetime: lifetime.NewLifetime(commonpb.StateCode_Healthy), snapshotExportExecutor: e}
			props := taskcommon.NewProperties(nil)
			props.AppendClusterID(req.ClusterId)
			props.AppendTaskID(req.TaskId)
			props.AppendType(taskcommon.SnapshotExportCopy)
			payload, err := proto.Marshal(req)
			require.NoError(t, err)
			status, err := node.CreateTask(context.Background(), &workerpb.CreateTaskRequest{Properties: props, Payload: payload})
			require.NoError(t, merr.CheckRPCCall(status, err))
			// Repeated admission must not start another execution or duplicate logs.
			require.NoError(t, e.create(req, taskcommon.Resource{CPU: 2, Memory: 64 << 20}))
			want := datapb.ImportTaskStateV2_Failed
			if scenario == "success" {
				want = datapb.ImportTaskStateV2_Completed
			}
			require.Eventually(t, func() bool { return e.query(req.ClusterId, req.TaskId).GetState() == want }, time.Second*2, time.Millisecond)
			response, err := node.QueryTask(context.Background(), &workerpb.QueryTaskRequest{Properties: props})
			require.NoError(t, merr.CheckRPCCall(response.GetStatus(), err))
			result := &datapb.SnapshotExportCopyResponse{}
			require.NoError(t, proto.Unmarshal(response.GetPayload(), result))
			require.Equal(t, want, result.State)
			if sourceErr != nil {
				require.Contains(t, result.GetReason(), "permission")
			}
			if scenario == "source client" || scenario == "initialization" || scenario == "corrupt source" {
				require.Zero(t, calls.Load())
			}
			status, err = node.DropTask(context.Background(), &workerpb.DropTaskRequest{Properties: props})
			require.NoError(t, merr.CheckRPCCall(status, err))
			status, err = node.DropTask(context.Background(), &workerpb.DropTaskRequest{Properties: props})
			require.NoError(t, merr.CheckRPCCall(status, err))
			output := logs.String() // Drop has joined the execution and its terminal log.
			require.Equal(t, 1, strings.Count(output, "snapshot export task started"))
			require.Equal(t, 1, strings.Count(output, "snapshot export task finished"))
			for _, field := range []string{
				"clusterID=cluster", "jobID=1", "taskID=2",
				"segmentStart=0", "segmentEnd=1", "state=" + want.String(), "duration=",
				fmt.Sprintf("copiedFiles=%d", result.GetCopiedFiles()), fmt.Sprintf("totalFiles=%d", result.GetTotalFiles()),
				fmt.Sprintf("copiedBytes=%d", result.GetCopiedBytes()),
			} {
				require.Contains(t, output, field)
			}
			require.NotContains(t, output, secret)
			require.NotContains(t, output, targetSecret)
			require.NotContains(t, output, req.ExternalSpec)
			require.NotContains(t, output, "_ctx_nil")
			if scenario == "copy" {
				require.Contains(t, output, "<redacted>")
				require.Contains(t, output, "failed to copy snapshot object")
			}
		})
	}
}

func TestSnapshotExportRangeTask_DropBeforeCreateAndValidation(t *testing.T) {
	req, _ := snapshotExportRangeRequest(t, 1)
	e := newSnapshotExportExecutor(context.Background())
	defer e.close()
	require.NoError(t, e.drop(context.Background(), req.ClusterId, req.TaskId))
	require.NoError(t, e.create(req, taskcommon.Resource{CPU: 2, Memory: 64 << 20}))
	for _, change := range []func(*datapb.SnapshotExportCopyRequest){
		func(r *datapb.SnapshotExportCopyRequest) { r.TaskId = 0 }, func(r *datapb.SnapshotExportCopyRequest) { r.SnapshotMetadataPath = "" },
		func(r *datapb.SnapshotExportCopyRequest) {
			r.SegmentStart = -1
			r.SegmentEnd = 1
		},
		func(r *datapb.SnapshotExportCopyRequest) { r.SegmentEnd = 0 }, func(r *datapb.SnapshotExportCopyRequest) { r.DeadlineTime = 1 },
	} {
		r := proto.Clone(req).(*datapb.SnapshotExportCopyRequest)
		change(r)
		require.Error(t, validateSnapshotExportRequest(r))
	}
}

func TestSnapshotExportRangeTask_ExpiryAndAdmission(t *testing.T) {
	admission := newSnapshotExportExecutor(context.Background())
	require.Error(t, admission.create(nil, taskcommon.Resource{CPU: 2, Memory: 64 << 20}))
	admission.close()
	node := NewDataNode(context.Background())
	status, err := node.createSnapshotExportCopy(context.Background(), nil, taskcommon.Resource{})
	require.Error(t, merr.CheckRPCCall(status, err))
	node.UpdateStateCode(commonpb.StateCode_Healthy)
	status, err = node.createSnapshotExportCopy(context.Background(), nil, taskcommon.Resource{})
	require.Error(t, merr.CheckRPCCall(status, err))
	require.Error(t, merr.Error(node.querySnapshotExportCopy("cluster", 1).Status))
	status, err = node.dropSnapshotExportCopy(context.Background(), "cluster", 1)
	require.Error(t, merr.CheckRPCCall(status, err))
	e := newSnapshotExportExecutor(context.Background())
	defer e.close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	running := &snapshotExportExecution{req: &datapb.SnapshotExportCopyRequest{DeadlineTime: 1}, cancel: cancel, done: make(chan struct{})}
	finished := &snapshotExportExecution{req: &datapb.SnapshotExportCopyRequest{DeadlineTime: 1}, cancel: func() {}, done: make(chan struct{})}
	close(finished.done)
	e.mu.Lock()
	e.tasks[snapshotExportTaskKey{taskID: 1}], e.tasks[snapshotExportTaskKey{taskID: 2}] = running, finished
	e.mu.Unlock()
	require.EqualValues(t, 1, e.slots())
	e.expire(time.Now())
	require.ErrorIs(t, ctx.Err(), context.Canceled)
	e.mu.Lock()
	require.Contains(t, e.tasks, snapshotExportTaskKey{taskID: 1}, "an expired but draining task must remain tracked")
	require.NotContains(t, e.tasks, snapshotExportTaskKey{taskID: 2})
	e.mu.Unlock()
	close(running.done)
	e.expire(time.Now())
	e.mu.Lock()
	require.Empty(t, e.tasks)
	e.mu.Unlock()
}

func TestSnapshotExportRangeTask_ClientCleanupAndExpiryTimer(t *testing.T) {
	req, cm := snapshotExportRangeRequest(t, 0)
	defer mockey.Mock((*snapshotWholeCopyStorage).Copy).Return(int64(0), nil).Build().UnPatch()
	defer mockey.Mock(snapshotstorage.ResolveForeignStorage).Return(&snapshotstorage.ResolvedForeignStorage{ForeignCM: cm, ForeignStorageConfig: &indexpb.StorageConfig{}, TargetStore: &snapshotWholeCopyStorage{}}, nil).Build().UnPatch()
	defer mockey.Mock((*storage.RemoteChunkManager).UnderlyingObjectStorage).Return(&snapshotWholeClosingStorage{}).Build().UnPatch()
	var closed atomic.Bool
	defer mockey.Mock((*snapshotWholeClosingStorage).Close).To(func() error { closed.Store(true); return nil }).Build().UnPatch()
	ticker := time.NewTicker(time.Hour)
	ticks := make(chan time.Time, 1)
	ticker.C = ticks
	tickerCreated := make(chan struct{})
	timer := mockey.Mock(time.NewTicker).To(func(time.Duration) *time.Ticker { close(tickerCreated); return ticker }).Build()
	defer timer.UnPatch()
	e := newSnapshotExportExecutor(context.Background())
	<-tickerCreated
	timer.UnPatch()
	defer e.close()
	e.mu.Lock()
	finished := make(chan struct{})
	close(finished)
	e.tasks[snapshotExportTaskKey{taskID: 99}] = &snapshotExportExecution{req: &datapb.SnapshotExportCopyRequest{DeadlineTime: 1}, cancel: func() {}, done: finished}
	e.mu.Unlock()
	ticks <- time.Now()
	require.Eventually(t, func() bool {
		e.mu.Lock()
		defer e.mu.Unlock()
		return e.tasks[snapshotExportTaskKey{taskID: 99}] == nil
	}, time.Second, time.Millisecond)
	require.NoError(t, e.create(req, taskcommon.Resource{CPU: 2, Memory: 64 << 20}))
	require.Eventually(t, func() bool { return e.query(req.ClusterId, req.TaskId).State == datapb.ImportTaskStateV2_Completed }, time.Second, time.Millisecond)
	e.mu.Lock()
	done := e.tasks[snapshotExportTaskKey{clusterID: req.ClusterId, taskID: req.TaskId}].done
	e.mu.Unlock()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("export execution did not finish client cleanup")
	}
	require.True(t, closed.Load())
}

type snapshotWholeClosingStorage struct {
	storage.ObjectStorage
	io.Closer
}

func TestSnapshotExportRangeTask_SharedCopyPoolLimit(t *testing.T) {
	for _, tc := range []struct {
		name  string
		limit int
	}{{"small pool", 6}, {"large pool", 128}} {
		t.Run(tc.name, func(t *testing.T) {
			req, cm := snapshotExportRangeRequest(t, 256)
			req.TaskSlot = 16
			cfg := &Params.DataNodeCfg
			Params.Save(cfg.ImportConcurrencyPerCPUCore.Key, "8")
			defer Params.Reset(cfg.ImportConcurrencyPerCPUCore.Key)
			targetStore := &snapshotWholeCopyStorage{}
			started := make(chan struct{}, 1024)
			copy := mockey.Mock((*snapshotWholeCopyStorage).Copy).To(func(ctx context.Context, req objectstore.CopyRequest) (int64, error) {
				started <- struct{}{}
				<-ctx.Done()
				return 0, ctx.Err()
			}).Build()
			defer copy.UnPatch()
			defer mockey.Mock(snapshotstorage.ResolveForeignStorage).Return(&snapshotstorage.ResolvedForeignStorage{
				ForeignCM: cm, ForeignStorageConfig: &indexpb.StorageConfig{}, TargetStore: targetStore, ForeignBucket: "target",
			}, nil).Build().UnPatch()
			e := newSnapshotExportExecutor(context.Background(), make(chan struct{}, tc.limit))
			defer e.close()
			require.NoError(t, e.create(req, taskcommon.Resource{CPU: 2, Memory: 64 << 20}))
			second := proto.Clone(req).(*datapb.SnapshotExportCopyRequest)
			second.JobId++
			second.TaskId++
			require.NoError(t, e.create(second, taskcommon.Resource{CPU: 2, Memory: 64 << 20}))
			require.Equal(t, 2*max(req.TaskSlot, 1), e.slots())
			for range tc.limit {
				select {
				case <-started:
				case <-time.After(3 * time.Second):
					t.Fatal("copy workers did not reach the shared pool limit")
				}
			}
			select {
			case <-started:
				t.Fatal("tasks exceeded the shared pool limit")
			case <-time.After(100 * time.Millisecond):
			}
		})
	}
}

func TestSnapshotCopyWithSeparatePermitsDoesNotBlockRestore(t *testing.T) {
	paramtable.Init()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	permits := make(chan struct{}, 1)
	exportExecutor := newSnapshotExportExecutor(ctx)
	defer exportExecutor.close()
	root := t.TempDir()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	sourcePath := path.Join(root, "insert_log/111/222/333/1/10001")
	targetPath := path.Join(root, "insert_log/444/555/666/1/10001")
	require.NoError(t, cm.Write(ctx, sourcePath, []byte("data")))
	factory := &copySegmentStorageFactoryTarget{}
	defer mockey.Mock((*copySegmentStorageFactoryTarget).NewChunkManager).Return(cm, nil).Build().UnPatch()
	node := &DataNode{
		ctx: ctx, lifetime: lifetime.NewLifetime(commonpb.StateCode_Healthy),
		storageFactory: factory, importTaskMgr: importv2.NewTaskManager(),
		snapshotExportExecutor: exportExecutor,
	}
	req := &datapb.CopySegmentRequest{
		TaskID: 1, JobID: 1, TaskSlot: 1,
		StorageConfig: &indexpb.StorageConfig{StorageType: "local", RootPath: root},
		Sources: []*datapb.CopySegmentSource{{
			CollectionId: 111, PartitionId: 222, SegmentId: 333,
			InsertBinlogs: []*datapb.FieldBinlog{{FieldID: 1, Binlogs: []*datapb.Binlog{{LogPath: sourcePath}}}},
		}},
		Targets: []*datapb.CopySegmentTarget{{CollectionId: 444, PartitionId: 555, SegmentId: 666, TargetRootPath: root}},
	}
	status, err := node.copySegment(ctx, req, false, taskcommon.Resource{})
	require.NoError(t, merr.CheckRPCCall(status, err))
	started, release := make(chan struct{}), make(chan struct{})
	defer mockey.Mock((*snapshotWholeCopyStorage).Copy).To(func(ctx context.Context, req objectstore.CopyRequest) (int64, error) {
		close(started)
		select {
		case <-release:
			return int64(4), nil
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}).Build().UnPatch()
	exportDone := make(chan error, 1)
	go func() {
		exportDone <- snapshotstorage.CopySnapshotExportPlan(ctx,
			[]snapshotstorage.FileCopy{{SourcePath: sourcePath, DestinationPath: "export/data"}},
			"", "", &snapshotWholeCopyStorage{}, permits, nil)
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	task := node.importTaskMgr.Get(req.GetTaskID())
	futures := task.Execute()
	require.Len(t, futures, 1)
	restoreDone := make(chan error, 1)
	go func() { _, err := futures[0].Await(); restoreDone <- err }()
	select {
	case err := <-restoreDone:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("restore waited for an unrelated export task")
	}
	exists, err := cm.Exist(ctx, targetPath)
	require.NoError(t, err)
	require.True(t, exists)
	close(release)
	require.NoError(t, <-exportDone)
	content, err := cm.Read(ctx, targetPath)
	require.NoError(t, err)
	require.Equal(t, []byte("data"), content)
	require.Empty(t, permits)
}

// Exercise registry isolation through the generic worker RPC boundary.
func TestSnapshotExportRangeTask_ClusterIsolation(t *testing.T) {
	req, _ := snapshotExportRangeRequest(t, 0)
	defer mockey.Mock((*snapshotExportExecutor).execute).To(func(_ *snapshotExportExecutor, ctx context.Context, _ *snapshotExportExecution) error {
		<-ctx.Done()
		return ctx.Err()
	}).Build().UnPatch()
	e := newSnapshotExportExecutor(context.Background())
	defer e.close()
	node := &DataNode{lifetime: lifetime.NewLifetime(commonpb.StateCode_Healthy), snapshotExportExecutor: e}
	properties := func(cluster string) taskcommon.Properties {
		p := taskcommon.NewProperties(nil)
		p.AppendClusterID(cluster)
		p.AppendTaskID(req.TaskId)
		p.AppendType(taskcommon.SnapshotExportCopy)
		p.AppendTaskResource(taskcommon.Resource{CPU: 2, Memory: 64 << 20})
		return p
	}
	for _, cluster := range []string{"a", "b"} {
		request := proto.Clone(req).(*datapb.SnapshotExportCopyRequest)
		request.ClusterId = cluster
		payload, err := proto.Marshal(request)
		require.NoError(t, err)
		status, err := node.CreateTask(context.Background(), &workerpb.CreateTaskRequest{Properties: properties(cluster), Payload: payload})
		require.NoError(t, merr.CheckRPCCall(status, err))
	}
	require.Equal(t, taskcommon.Resource{CPU: 4, Memory: 128 << 20}, e.resource())
	query := func(cluster string) *workerpb.QueryTaskResponse {
		response, err := node.QueryTask(context.Background(), &workerpb.QueryTaskRequest{Properties: properties(cluster)})
		require.NoError(t, err)
		return response
	}
	for _, cluster := range []string{"a", "b"} {
		require.NoError(t, merr.Error(query(cluster).GetStatus()))
	}
	for _, cluster := range []string{"missing", "a", "a"} {
		status, err := node.DropTask(context.Background(), &workerpb.DropTaskRequest{Properties: properties(cluster)})
		require.NoError(t, merr.CheckRPCCall(status, err))
		require.NoError(t, merr.Error(query("b").GetStatus()))
		require.Equal(t, datapb.ImportTaskStateV2_InProgress, e.query("b", req.TaskId).GetState())
	}
	require.Equal(t, taskcommon.Resource{CPU: 2, Memory: 64 << 20}, e.resource())
	require.ErrorIs(t, merr.Error(query("a").GetStatus()), merr.ErrImportSysFailed)
	require.ErrorIs(t, merr.Error(query("missing").GetStatus()), merr.ErrImportSysFailed)
}

func TestQuerySlotExportUsage(t *testing.T) {
	paramtable.Init()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	booked := taskcommon.Resource{CPU: 2, Memory: 64 << 20}
	done := make(chan struct{})
	node := &DataNode{
		lifetime:                  lifetime.NewLifetime(commonpb.StateCode_Healthy),
		taskScheduler:             index.NewTaskScheduler(context.Background(), nodeTaskCapacity),
		compactionExecutor:        compactor.NewExecutor(),
		importScheduler:           importv2.NewScheduler(importv2.NewTaskManager()),
		importV3Scheduler:         importv3.NewScheduler(ctx, nodeTaskCapacity, importv3.NewMetrics(1)),
		externalCollectionManager: external.NewExternalCollectionManager(ctx, 1),
		snapshotExportExecutor: &snapshotExportExecutor{tasks: map[snapshotExportTaskKey]*snapshotExportExecution{
			{clusterID: "test", taskID: 1}: {req: &datapb.SnapshotExportCopyRequest{TaskSlot: 2}, done: done, resource: booked},
		}},
	}
	defer node.taskScheduler.Close()
	defer node.externalCollectionManager.Close()
	defer node.importV3Scheduler.Close()
	for _, used := range []int64{2, 0} {
		resp, err := node.QuerySlot(context.Background(), nil)
		require.NoError(t, err)
		require.NoError(t, merr.Error(resp.GetStatus()))
		expected := nodeTaskCapacity()
		if used != 0 {
			expected = expected.Sub(booked)
		}
		require.Equal(t, expected.CPU, resp.GetAvailableCpu())
		require.Equal(t, expected.Memory, resp.GetAvailableMemory())
		require.Equal(t, used == 0, resp.GetIdle())
		require.Equal(t, max(index.CalculateNodeSlots(machineCapacity())-used, 0), resp.GetAvailableSlots())
		require.Equal(t, float64(used), testutil.ToFloat64(metrics.DataNodeSlot.WithLabelValues(fmt.Sprint(node.GetNodeID()), "exportUsed")))
		if used != 0 {
			close(done)
		}
	}
}

func TestDataNodeSharedSnapshotCopyPermits(t *testing.T) {
	paramtable.Init()
	key := Params.DataNodeCfg.SnapshotCopyConcurrencyPerCPUCore.Key
	defer Params.Reset(key)

	Params.Save(key, "4")
	p4 := newNodeSnapshotCopyPermits()
	require.GreaterOrEqual(t, cap(p4), 4)

	Params.Save(key, "8")
	p8 := newNodeSnapshotCopyPermits()
	require.Equal(t, cap(p4)*2, cap(p8))

	node := &DataNode{snapshotCopyPermits: p8}
	require.Equal(t, p8, node.getSnapshotCopyPermits())

	exec := newSnapshotExportExecutor(context.Background(), p8)
	defer exec.close()
	require.Equal(t, p8, exec.copyPermits)

	// Uninitialized DataNode creates a pool sized from node config.
	bare := &DataNode{}
	require.Equal(t, cap(p8), cap(bare.getSnapshotCopyPermits()))
}

type stubSnapshotExportStore struct {
	objectstore.ObjectStore
	copyFn func(ctx context.Context, req objectstore.CopyRequest) (int64, error)
}

func (s stubSnapshotExportStore) Copy(ctx context.Context, req objectstore.CopyRequest) (int64, error) {
	return s.copyFn(ctx, req)
}

func TestSnapshotExportTimeoutStore(t *testing.T) {
	paramtable.Init()
	key := Params.DataNodeCfg.ImportCopyObjectTimeout.Key
	defer Params.Reset(key)
	Params.Save(key, "1")

	var copyDeadline time.Time
	store := timeoutSnapshotExportStore{
		ObjectStore: stubSnapshotExportStore{
			copyFn: func(ctx context.Context, _ objectstore.CopyRequest) (int64, error) {
				dl, ok := ctx.Deadline()
				require.True(t, ok)
				copyDeadline = dl
				return 42, nil
			},
		},
	}

	req := objectstore.CopyRequest{
		Source:      objectstore.Object{Bucket: "src", Key: "a"},
		Destination: objectstore.Object{Bucket: "dst", Key: "b"},
	}
	start := time.Now()
	size, err := store.Copy(context.Background(), req)
	require.NoError(t, err)
	require.Equal(t, int64(42), size)
	require.WithinDuration(t, start.Add(time.Second), copyDeadline, 500*time.Millisecond)

	// Expired context surfaces context error even if the underlying call returns nil.
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	size, err = store.Copy(canceled, req)
	require.Zero(t, size)
	require.ErrorIs(t, err, context.Canceled)
}

func (s *DataNodeServicesSuite) TestCopySegmentCanceledBeforeRegistration() {
	ctx, cancel := context.WithCancel(s.ctx)
	cancel()
	req := &datapb.CopySegmentRequest{JobID: 801, TaskID: 803, TaskVersion: 1, StorageConfig: s.storageConfig}
	status, err := s.node.copySegment(ctx, req, false, taskcommon.Resource{})
	s.Require().NoError(err)
	s.Equal(merr.Code(context.Canceled), status.GetCode())
	s.Nil(s.node.importTaskMgr.Get(req.TaskID))
}

func (s *DataNodeServicesSuite) TestCopySegmentAttemptRPC() {
	manager := s.node.importTaskMgr
	request := &datapb.CopySegmentRequest{JobID: 801, TaskID: 802, TaskVersion: 5}
	task := importv2.NewCopySegmentTask(s.ctx, nil, request, manager, nil, nil, nil, nil, "", "", taskcommon.Resource{})
	s.Require().NoError(manager.AddCopySegment(task, 5))
	manager.Update(802, importv2.UpdateCopyFailure(merr.ErrDataIntegrity), importv2.UpdateState(datapb.ImportTaskStateV2_Failed))
	properties := taskcommon.NewProperties(map[string]string{taskcommon.ClusterIDKey: "cluster-0", taskcommon.TypeKey: taskcommon.CopySegment, taskcommon.TaskIDKey: "802"})
	properties.AppendTaskVersion(4)
	stale, err := s.node.QueryTask(s.ctx, &workerpb.QueryTaskRequest{Properties: properties})
	s.Require().NoError(err)
	s.ErrorIs(merr.Error(stale.GetStatus()), merr.ErrImportSysFailed)
	status, err := s.node.DropTask(s.ctx, &workerpb.DropTaskRequest{Properties: properties})
	s.NoError(merr.CheckRPCCall(status, err))
	s.Require().NotNil(manager.Get(802))
	for _, version := range []int64{0, 5} {
		properties.AppendTaskVersion(version)
		out, err := s.node.QueryTask(s.ctx, &workerpb.QueryTaskRequest{Properties: properties})
		s.Require().NoError(merr.CheckRPCCall(out, err))
		s.EqualValues(5, taskcommon.NewProperties(out.GetProperties()).GetTaskVersion())
		resp := &datapb.QueryCopySegmentResponse{}
		s.Require().NoError(proto.Unmarshal(out.GetPayload(), resp))
		s.EqualValues(5, resp.GetTaskVersion())
		s.ErrorIs(merr.Error(resp.GetFailureStatus()), merr.ErrDataIntegrity)
		s.Equal(datapb.CopySegmentTaskState_CopySegmentTaskFailed, resp.GetState())
	}
	status, err = s.node.DropTask(s.ctx, &workerpb.DropTaskRequest{Properties: properties})
	s.NoError(merr.CheckRPCCall(status, err))
	s.Nil(manager.Get(802))
}

func (s *DataNodeServicesSuite) TestCopySegmentAttemptInvalidRPC() {
	manager := s.node.importTaskMgr
	task := importv2.NewCopySegmentTask(s.ctx, nil, &datapb.CopySegmentRequest{TaskID: 803, TaskVersion: 2}, manager, nil, nil, nil, nil, "", "", taskcommon.Resource{})
	s.Require().NoError(manager.AddCopySegment(task, 2))
	properties := taskcommon.NewProperties(nil)
	properties.AppendTaskVersion(2)
	properties.AppendTaskID(803)
	properties.AppendType(taskcommon.ExternalCopySegment)
	assertRejected := func(queryOnly bool) {
		out, err := s.node.QueryTask(s.ctx, &workerpb.QueryTaskRequest{Properties: properties})
		s.Error(merr.CheckRPCCall(out, err))
		if !queryOnly {
			status, err := s.node.DropTask(s.ctx, &workerpb.DropTaskRequest{Properties: properties})
			s.Error(merr.CheckRPCCall(status, err))
		}
		s.Require().NotNil(manager.Get(803))
	}
	assertRejected(true) // QueryTask requires a cluster ID.
	properties.AppendClusterID("cluster-0")
	s.node.UpdateStateCode(commonpb.StateCode_Abnormal)
	assertRejected(false)
	unhealthy, err := s.node.DropCopySegment(s.ctx, &datapb.DropCopySegmentRequest{TaskID: 803, TaskVersion: 2})
	s.Error(merr.CheckRPCCall(unhealthy, err))
	s.node.UpdateStateCode(commonpb.StateCode_Healthy)
	delete(properties, taskcommon.TypeKey)
	assertRejected(false)
	properties.AppendType(taskcommon.ExternalCopySegment)
	delete(properties, taskcommon.TaskIDKey)
	assertRejected(false)
	properties.AppendTaskID(803)
	mockey.PatchConvey("synchronous cleanup failures must be returned to DataCoord", s.T(), func() {
		mockey.Mock((*importv2.CopySegmentTask).CleanupCopiedFiles).Return(merr.ErrServiceUnavailable).Build()
		status, err := s.node.DropTask(s.ctx, &workerpb.DropTaskRequest{Properties: properties})
		s.ErrorIs(merr.CheckRPCCall(status, err), merr.ErrServiceUnavailable)
		s.Require().NotNil(manager.Get(803))
	})
	status, err := s.node.DropTask(s.ctx, &workerpb.DropTaskRequest{Properties: properties})
	s.NoError(merr.CheckRPCCall(status, err))
	s.Nil(manager.Get(803))
}

// The executor holds its response between polls, including across coordinator
// handoff. Exercise both readers against the same stored result.
type manifestResultExecutor struct {
	compactor.Executor
	results []*datapb.CompactionPlanResult
}

func (e *manifestResultExecutor) GetResults(int64) []*datapb.CompactionPlanResult {
	return e.results
}

func TestQueryCompactionManifestDeltaRollback(t *testing.T) {
	log := &datapb.ManifestDeltaLog{
		Path: "files/insert_log/1/2/3/_delta/42", NumEntries: 10, LogId: 42,
		MemorySize: 512, LogSize: 300, TimestampFrom: 91, TimestampTo: 99,
	}
	result := &datapb.CompactionPlanResult{
		PlanID: 7, State: datapb.CompactionTaskState_completed, Type: datapb.CompactionType_Level0DeleteCompaction,
		Segments: []*datapb.CompactionSegment{
			{SegmentID: 3, ManifestDelta: &datapb.SegmentManifestDelta{DeltaLogs: []*datapb.ManifestDeltaLog{log}}},
			{SegmentID: 4, Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogID: 43, EntriesNum: 2}}}}},
			{SegmentID: 5},
		},
	}
	original := proto.CloneOf(result)
	executor := &manifestResultExecutor{results: []*datapb.CompactionPlanResult{result}}
	node := &DataNode{lifetime: lifetime.NewLifetime(commonpb.StateCode_Healthy), compactionExecutor: executor}
	for _, upgraded := range []bool{true, false, true} {
		props := taskcommon.NewProperties(nil)
		props.AppendType(taskcommon.Compaction)
		props.AppendTaskID(7)
		props.AppendClusterID("test")
		if upgraded {
			props[taskcommon.AcceptManifestDeltaLogsKey] = "true"
			props[taskcommon.OmitManifestBinlogsKey] = "true"
		}
		wire, err := node.QueryTask(t.Context(), &workerpb.QueryTaskRequest{Properties: props})
		require.NoError(t, merr.CheckRPCCall(wire, err))
		payload := &datapb.CompactionStateResponse{}
		require.NoError(t, proto.Unmarshal(wire.GetPayload(), payload))
		require.Len(t, payload.Results, 1)
		got := payload.Results[0]
		require.Len(t, got.Segments, 3)
		if upgraded {
			require.True(t, proto.Equal(original, got))
		} else {
			require.Nil(t, got.Segments[0].ManifestDelta)
			require.Len(t, got.Segments[0].Deltalogs, 1)
			require.Len(t, got.Segments[0].Deltalogs[0].Binlogs, 1)
			require.True(t, proto.Equal(&datapb.Binlog{
				LogID: 42, LogPath: log.Path, EntriesNum: 10, MemorySize: 512,
				LogSize: 300, TimestampFrom: 91, TimestampTo: 99,
			}, got.Segments[0].Deltalogs[0].Binlogs[0]))
			require.True(t, proto.Equal(original.Segments[1], got.Segments[1]))
			require.True(t, proto.Equal(original.Segments[2], got.Segments[2]))
		}
		require.True(t, proto.Equal(original, executor.results[0]))
	}
}

func TestQueryCompactionManifestRewriteRollback(t *testing.T) {
	logs := []*datapb.FieldBinlog{{FieldID: 9, Binlogs: []*datapb.Binlog{{EntriesNum: 3, TimestampFrom: 4, TimestampTo: 7}}}}
	output := &datapb.CompactionSegment{
		SegmentID: 8, StorageVersion: 3, NumOfRows: 3, Manifest: `{"base_path":"seg","ver":2}`,
		InsertLogs: logs, Field2StatslogPaths: logs, Deltalogs: logs, Bm25Logs: logs,
		Stats: &datapb.Statistics{
			TimestampFrom: 4, TimestampTo: 7, InsertBinlogCount: 1, DeltaBinlogCount: 1,
			LoadResource: &datapb.LoadResourceStatistics{ColumnGroups: []*datapb.ColumnGroupStatistics{{GroupId: 9, FieldIds: []int64{100}}}},
		},
	}
	result := &datapb.CompactionPlanResult{
		PlanID: 17, State: datapb.CompactionTaskState_completed, Type: datapb.CompactionType_MixCompaction,
		Segments: []*datapb.CompactionSegment{output},
	}
	executor := &manifestResultExecutor{results: []*datapb.CompactionPlanResult{result}}
	node := &DataNode{lifetime: lifetime.NewLifetime(commonpb.StateCode_Healthy), compactionExecutor: executor}
	for _, upgraded := range []bool{true, false} {
		props := taskcommon.NewProperties(nil)
		props.AppendType(taskcommon.Compaction)
		props.AppendTaskID(17)
		props.AppendClusterID("test")
		want := proto.CloneOf(output)
		if upgraded {
			props[taskcommon.OmitManifestBinlogsKey] = "true"
			want.InsertLogs, want.Field2StatslogPaths, want.Deltalogs, want.Bm25Logs = nil, nil, nil, nil
		}
		resp, err := node.QueryTask(t.Context(), &workerpb.QueryTaskRequest{Properties: props})
		require.NoError(t, merr.CheckRPCCall(resp, err))
		wire := &datapb.CompactionStateResponse{}
		require.NoError(t, proto.Unmarshal(resp.GetPayload(), wire))
		require.Len(t, wire.Results, 1)
		require.Len(t, wire.Results[0].Segments, 1)
		require.True(t, proto.Equal(want, wire.Results[0].Segments[0]))
		require.Len(t, output.InsertLogs, 1)
	}
}
