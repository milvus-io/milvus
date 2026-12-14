// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package querynodev2

import (
	"context"
	"math/rand"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/json"
	"github.com/milvus-io/milvus/internal/mocks/distributed/mock_streaming"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/dependency"
	"github.com/milvus-io/milvus/internal/util/streamingutil/util"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/etcd"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type ServiceSuite struct {
	suite.Suite
	// Dependency
	node                *QueryNode
	etcdClient          *clientv3.Client
	rootPath            string
	chunkManagerFactory *storage.ChunkManagerFactory

	// Mock
	factory *dependency.MockFactory
}

func (suite *ServiceSuite) SetupSuite() {
	// init param
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().CommonCfg.GCEnabled.Key, "false")

	suite.rootPath = suite.T().Name()
}

func (suite *ServiceSuite) SetupTest() {
	ctx := context.Background()
	// init mock
	suite.factory = dependency.NewMockFactory(suite.T())
	// TODO:: cpp chunk manager not support local chunk manager
	paramtable.Get().Save(paramtable.Get().LocalStorageCfg.Path.Key, suite.T().TempDir())
	// suite.chunkManagerFactory = storage.NewChunkManagerFactory("local", storage.RootPath("/tmp/milvus-test"))
	suite.chunkManagerFactory = storage.NewTestChunkManagerFactory(paramtable.Get(), suite.rootPath)
	suite.factory.EXPECT().Init(mock.Anything).Return()
	suite.factory.EXPECT().NewPersistentStorageChunkManager(mock.Anything).Return(suite.chunkManagerFactory.NewPersistentStorageChunkManager(ctx))

	var err error
	suite.node = NewQueryNode(ctx, suite.factory)
	// init etcd
	suite.etcdClient, err = etcd.GetEtcdClient(
		paramtable.Get().EtcdCfg.UseEmbedEtcd.GetAsBool(),
		paramtable.Get().EtcdCfg.EtcdUseSSL.GetAsBool(),
		paramtable.Get().EtcdCfg.Endpoints.GetAsStrings(),
		paramtable.Get().EtcdCfg.EtcdTLSCert.GetValue(),
		paramtable.Get().EtcdCfg.EtcdTLSKey.GetValue(),
		paramtable.Get().EtcdCfg.EtcdTLSCACert.GetValue(),
		paramtable.Get().EtcdCfg.EtcdTLSMinVersion.GetValue())
	suite.NoError(err)
	suite.node.SetEtcdClient(suite.etcdClient)
	// init node
	err = suite.node.Init()
	suite.NoError(err)
	// start node
	err = suite.node.Start()
	suite.NoError(err)
}

func (suite *ServiceSuite) TearDownTest() {
	ctx := context.Background()
	suite.node.chunkManager.RemoveWithPrefix(ctx, paramtable.Get().LocalStorageCfg.Path.GetValue())
	suite.node.Stop()
	suite.etcdClient.Close()
	paramtable.Get().Reset(paramtable.Get().LocalStorageCfg.Path.Key)
}

func (suite *ServiceSuite) TestGetComponentStatesNormal() {
	ctx := context.Background()
	suite.node.session.UpdateRegistered(true)
	rsp, err := suite.node.GetComponentStates(ctx, nil)
	suite.NoError(err)
	suite.Equal(commonpb.ErrorCode_Success, rsp.GetStatus().GetErrorCode())
	suite.Equal(commonpb.StateCode_Healthy, rsp.State.StateCode)

	// after update
	suite.node.UpdateStateCode(commonpb.StateCode_Abnormal)
	rsp, err = suite.node.GetComponentStates(ctx, nil)
	suite.NoError(err)
	suite.Equal(commonpb.ErrorCode_Success, rsp.GetStatus().GetErrorCode())
	suite.Equal(commonpb.StateCode_Abnormal, rsp.State.StateCode)
}

func (suite *ServiceSuite) TestGetTimeTiclChannel_Normal() {
	ctx := context.Background()
	rsp, err := suite.node.GetTimeTickChannel(ctx, nil)
	suite.NoError(err)
	suite.Equal(commonpb.ErrorCode_Success, rsp.GetStatus().GetErrorCode())
}

func (suite *ServiceSuite) TestGetStatisChannel_Normal() {
	ctx := context.Background()
	rsp, err := suite.node.GetStatisticsChannel(ctx, nil)
	suite.NoError(err)
	suite.Equal(commonpb.ErrorCode_Success, rsp.GetStatus().GetErrorCode())
}

func (suite *ServiceSuite) TestShowConfigurations_Normal() {
	ctx := context.Background()
	req := &internalpb.ShowConfigurationsRequest{
		Base: &commonpb.MsgBase{
			MsgID:    rand.Int63(),
			TargetID: suite.node.session.ServerID,
		},
		Pattern: "mmap.growingMmapEnabled",
	}

	resp, err := suite.node.ShowConfigurations(ctx, req)
	suite.NoError(err)
	suite.Equal(commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	suite.Equal(1, len(resp.Configuations))
}

func (suite *ServiceSuite) TestShowConfigurations_Failed() {
	ctx := context.Background()
	req := &internalpb.ShowConfigurationsRequest{
		Base: &commonpb.MsgBase{
			MsgID:    rand.Int63(),
			TargetID: suite.node.session.ServerID,
		},
		Pattern: "mmap.growingMmapEnabled",
	}

	// node not healthy
	suite.node.UpdateStateCode(commonpb.StateCode_Abnormal)
	resp, err := suite.node.ShowConfigurations(ctx, req)
	suite.NoError(err)
	suite.Equal(commonpb.ErrorCode_NotReadyServe, resp.Status.GetErrorCode())
}

func (suite *ServiceSuite) TestGetMetric_Normal() {
	ctx := context.Background()
	req, err := metricsinfo.ConstructRequestByMetricType(metricsinfo.SystemInfoMetrics)
	suite.NoError(err)

	resp, err := suite.node.GetMetrics(ctx, req)
	err = merr.CheckRPCCall(resp, err)
	suite.NoError(err)

	info := &metricsinfo.QueryNodeInfos{}
	err = metricsinfo.UnmarshalComponentInfos(resp.GetResponse(), info)
	suite.NoError(err)

	suite.NotNil(info.QuotaMetrics)
}

func (suite *ServiceSuite) TestGetMetric_Failed() {
	ctx := context.Background()
	// invalid metric type
	metricReq := make(map[string]string)
	metricReq[metricsinfo.MetricTypeKey] = "invalidType"
	mReq, err := json.Marshal(metricReq)
	suite.NoError(err)

	req := &milvuspb.GetMetricsRequest{
		Base: &commonpb.MsgBase{
			MsgID:    rand.Int63(),
			TargetID: suite.node.session.ServerID,
		},
		Request: string(mReq),
	}

	resp, err := suite.node.GetMetrics(ctx, req)
	suite.NoError(err)
	err = merr.Error(resp.GetStatus())
	suite.Contains(err.Error(), metricsinfo.MsgUnimplementedMetric)

	// metric parse failed
	req.Request = "---"
	resp, err = suite.node.GetMetrics(ctx, req)
	suite.NoError(err)
	suite.Equal(commonpb.ErrorCode_IllegalArgument, resp.GetStatus().GetErrorCode())

	// node unhealthy
	suite.node.UpdateStateCode(commonpb.StateCode_Abnormal)
	resp, err = suite.node.GetMetrics(ctx, req)
	suite.NoError(err)
	suite.Equal(commonpb.ErrorCode_NotReadyServe, resp.GetStatus().GetErrorCode())
}

func TestQueryNodeService(t *testing.T) {
	wal := mock_streaming.NewMockWALAccesser(t)
	local := mock_streaming.NewMockLocal(t)
	local.EXPECT().GetMetricsIfLocal(mock.Anything).Return(&types.StreamingNodeMetrics{}, nil).Maybe()
	wal.EXPECT().Local().Return(local).Maybe()
	paramtable.SetRole(typeutil.StandaloneRole)
	paramtable.Get().MQCfg.Type.SwapTempValue(message.WALNameRocksmq.String())
	util.InitAndSelectWALName()

	streaming.SetWALForTest(wal)
	defer streaming.RecoverWALForTest()

	suite.Run(t, new(ServiceSuite))
}

func TestRetiredQueryNodeRPCs(t *testing.T) {
	node := &QueryNode{}
	t.Run("ClearReadTaskQueue", func(t *testing.T) {
		resp, err := node.ClearReadTaskQueue(t.Context(), nil)
		require.NoError(t, err)
		require.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrServiceUnimplemented)
	})
	t.Run("WatchDmChannels", func(t *testing.T) {
		resp, err := node.WatchDmChannels(t.Context(), nil)
		require.NoError(t, err)
		require.ErrorIs(t, merr.Error(resp), merr.ErrServiceUnimplemented)
	})
	t.Run("UnsubDmChannel", func(t *testing.T) {
		resp, err := node.UnsubDmChannel(t.Context(), nil)
		require.NoError(t, err)
		require.ErrorIs(t, merr.Error(resp), merr.ErrServiceUnimplemented)
	})
	t.Run("LoadPartitions", func(t *testing.T) {
		resp, err := node.LoadPartitions(t.Context(), nil)
		require.NoError(t, err)
		require.ErrorIs(t, merr.Error(resp), merr.ErrServiceUnimplemented)
	})
	t.Run("LoadSegments", func(t *testing.T) {
		resp, err := node.LoadSegments(t.Context(), nil)
		require.NoError(t, err)
		require.ErrorIs(t, merr.Error(resp), merr.ErrServiceUnimplemented)
	})
	t.Run("UpdateSchema", func(t *testing.T) {
		resp, err := node.UpdateSchema(t.Context(), nil)
		require.NoError(t, err)
		require.ErrorIs(t, merr.Error(resp), merr.ErrServiceUnimplemented)
	})
	t.Run("ReleaseCollection", func(t *testing.T) {
		resp, err := node.ReleaseCollection(t.Context(), nil)
		require.NoError(t, err)
		require.ErrorIs(t, merr.Error(resp), merr.ErrServiceUnimplemented)
	})
	t.Run("ReleasePartitions", func(t *testing.T) {
		resp, err := node.ReleasePartitions(t.Context(), nil)
		require.NoError(t, err)
		require.ErrorIs(t, merr.Error(resp), merr.ErrServiceUnimplemented)
	})
	t.Run("ReleaseSegments", func(t *testing.T) {
		resp, err := node.ReleaseSegments(t.Context(), nil)
		require.NoError(t, err)
		require.ErrorIs(t, merr.Error(resp), merr.ErrServiceUnimplemented)
	})
	t.Run("GetSegmentInfo", func(t *testing.T) {
		resp, err := node.GetSegmentInfo(t.Context(), nil)
		require.NoError(t, err)
		require.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrServiceUnimplemented)
	})
	t.Run("GetStatistics", func(t *testing.T) {
		resp, err := node.GetStatistics(t.Context(), nil)
		require.NoError(t, err)
		require.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrServiceUnimplemented)
	})
	t.Run("SearchSegments", func(t *testing.T) {
		resp, err := node.SearchSegments(t.Context(), nil)
		require.NoError(t, err)
		require.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrServiceUnimplemented)
	})
	t.Run("Search", func(t *testing.T) {
		resp, err := node.Search(t.Context(), nil)
		require.NoError(t, err)
		require.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrServiceUnimplemented)
	})
	t.Run("QuerySegments", func(t *testing.T) {
		resp, err := node.QuerySegments(t.Context(), nil)
		require.NoError(t, err)
		require.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrServiceUnimplemented)
	})
	t.Run("Materialize", func(t *testing.T) {
		resp, err := node.Materialize(t.Context(), nil)
		require.NoError(t, err)
		require.ErrorIs(t, merr.Error(resp.GetHeader().GetStatus()), merr.ErrServiceUnimplemented)
	})
	t.Run("MaterializeSegments", func(t *testing.T) {
		resp, err := node.MaterializeSegments(t.Context(), nil)
		require.NoError(t, err)
		require.ErrorIs(t, merr.Error(resp.GetHeader().GetStatus()), merr.ErrServiceUnimplemented)
	})
	t.Run("Query", func(t *testing.T) {
		resp, err := node.Query(t.Context(), nil)
		require.NoError(t, err)
		require.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrServiceUnimplemented)
	})
	t.Run("QueryStream", func(t *testing.T) {
		srv := &captureQueryStreamServer{}
		require.NoError(t, node.QueryStream(nil, srv))
		require.Len(t, srv.sent, 1)
		require.ErrorIs(t, merr.Error(srv.sent[0].GetStatus()), merr.ErrServiceUnimplemented)
	})
	t.Run("QueryStreamSegments", func(t *testing.T) {
		srv := &captureQueryStreamServer{}
		require.NoError(t, node.QueryStreamSegments(nil, srv))
		require.Len(t, srv.sent, 1)
		require.ErrorIs(t, merr.Error(srv.sent[0].GetStatus()), merr.ErrServiceUnimplemented)
	})
	t.Run("SyncReplicaSegments", func(t *testing.T) {
		resp, err := node.SyncReplicaSegments(t.Context(), nil)
		require.NoError(t, err)
		require.ErrorIs(t, merr.Error(resp), merr.ErrServiceUnimplemented)
	})
	t.Run("GetDataDistribution", func(t *testing.T) {
		resp, err := node.GetDataDistribution(t.Context(), nil)
		require.NoError(t, err)
		require.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrServiceUnimplemented)
	})
	t.Run("SyncDistribution", func(t *testing.T) {
		resp, err := node.SyncDistribution(t.Context(), nil)
		require.NoError(t, err)
		require.ErrorIs(t, merr.Error(resp), merr.ErrServiceUnimplemented)
	})
	t.Run("Delete", func(t *testing.T) {
		resp, err := node.Delete(t.Context(), nil)
		require.NoError(t, err)
		require.ErrorIs(t, merr.Error(resp), merr.ErrServiceUnimplemented)
	})
	t.Run("DeleteBatch", func(t *testing.T) {
		resp, err := node.DeleteBatch(t.Context(), nil)
		require.NoError(t, err)
		require.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrServiceUnimplemented)
	})
	t.Run("ValidateAnalyzer", func(t *testing.T) {
		resp, err := node.ValidateAnalyzer(t.Context(), nil)
		require.NoError(t, err)
		require.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrServiceUnimplemented)
	})
	t.Run("UpdateIndex", func(t *testing.T) {
		resp, err := node.UpdateIndex(t.Context(), nil)
		require.NoError(t, err)
		require.ErrorIs(t, merr.Error(resp), merr.ErrServiceUnimplemented)
	})
	t.Run("GetHighlight", func(t *testing.T) {
		resp, err := node.GetHighlight(t.Context(), nil)
		require.NoError(t, err)
		require.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrServiceUnimplemented)
	})
}

func (suite *ServiceSuite) TestRunAnalyzer() {
	ctx := suite.T().Context()
	resp, err := suite.node.RunAnalyzer(ctx, &querypb.RunAnalyzerRequest{Channel: "v0"})
	suite.Require().NoError(err)
	suite.Require().ErrorIs(merr.Error(resp.GetStatus()), merr.ErrServiceUnimplemented)

	resp, err = suite.node.RunAnalyzer(ctx, &querypb.RunAnalyzerRequest{
		AnalyzerParams: `{"tokenizer":"standard"}`, Placeholder: [][]byte{[]byte("hello world")},
		WithDetail: true, WithHash: true,
	})
	suite.Require().NoError(merr.CheckRPCCall(resp, err))
	suite.Require().Len(resp.GetResults(), 1)
	suite.Require().Len(resp.GetResults()[0].GetTokens(), 2)
}

type captureQueryStreamServer struct {
	grpc.ServerStream
	sent []*internalpb.RetrieveResults
}

func (s *captureQueryStreamServer) Send(resp *internalpb.RetrieveResults) error {
	s.sent = append(s.sent, resp)
	return nil
}
