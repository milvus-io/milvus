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

package proxy

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	grpcmixcoordclient "github.com/milvus-io/milvus/internal/distributed/mixcoord/client"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	mhttp "github.com/milvus-io/milvus/internal/http"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/mocks/distributed/mock_streaming"
	"github.com/milvus-io/milvus/internal/proxy/channelmgr"
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	"github.com/milvus-io/milvus/internal/proxy/privilege"
	"github.com/milvus-io/milvus/internal/proxy/scheduler"
	"github.com/milvus-io/milvus/internal/proxy/taskmodel"
	"github.com/milvus-io/milvus/internal/util/dependency"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/extension"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/proxypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/rootcoordpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	pulsar2 "github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/pulsar"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/interceptor"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/ratelimitutil"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// TestProxy_InvalidateCollectionMetaCache_AliasScanGating locks in the
// holder-scan fallback fingerprint: ONLY Create/AlterAlias broadcasts WITHOUT
// target ids (an old rootcoord) may scan. DropAlias legitimately carries no id
// in every version -- scanning there would reintroduce a permanent O(N) stall
// on the normal drop path -- and id-carrying broadcasts never scan. The strict
// mock fails the test on any unexpected RemoveAliasHolders call.
func TestProxy_InvalidateCollectionMetaCache_AliasScanGating(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	const ts = uint64(42)

	newNode := func(t *testing.T) (*Proxy, *MockCache) {
		cache := NewMockCache(t)
		node := &Proxy{metaCache: cache}
		node.UpdateStateCode(commonpb.StateCode_Healthy)
		return node, cache
	}
	req := func(mt commonpb.MsgType, id int64) *proxypb.InvalidateCollMetaCacheRequest {
		return &proxypb.InvalidateCollMetaCacheRequest{
			Base:           &commonpb.MsgBase{MsgType: mt, Timestamp: ts},
			DbName:         "db",
			CollectionName: "a",
			CollectionID:   id,
		}
	}

	t.Run("DropAlias without id must NOT scan", func(t *testing.T) {
		node, cache := newNode(t)
		cache.EXPECT().InvalidateCollectionMeta(mock.Anything, "db", "a", int64(0), true).Return(nil)
		// no RemoveAliasHolders expectation: the strict mock fails on a call
		status, err := node.InvalidateCollectionMetaCache(ctx, req(commonpb.MsgType_DropAlias, 0))
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, status.GetErrorCode())
	})

	for _, mt := range []commonpb.MsgType{commonpb.MsgType_CreateAlias, commonpb.MsgType_AlterAlias} {
		t.Run(mt.String()+" without id (old rootcoord) must scan", func(t *testing.T) {
			node, cache := newNode(t)
			cache.EXPECT().InvalidateCollectionMeta(mock.Anything, "db", "a", int64(0), true).Return(nil)
			cache.EXPECT().RemoveAliasHolders(mock.Anything, "db", "a").Return().Once()
			status, err := node.InvalidateCollectionMetaCache(ctx, req(mt, 0))
			assert.NoError(t, err)
			assert.Equal(t, commonpb.ErrorCode_Success, status.GetErrorCode())
		})
	}

	t.Run("AlterAlias WITH id (new rootcoord) must NOT scan", func(t *testing.T) {
		node, cache := newNode(t)
		cache.EXPECT().InvalidateCollectionMeta(mock.Anything, "db", "a", int64(7), true).Return(nil)
		status, err := node.InvalidateCollectionMetaCache(ctx, req(commonpb.MsgType_AlterAlias, 7))
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, status.GetErrorCode())
	})
}

func TestProxy_InvalidateCollectionMetaCache_DatabaseInvalidationScope(t *testing.T) {
	paramtable.Init()

	t.Run("alter database removes database info only", func(t *testing.T) {
		cache := NewMockCache(t)
		cache.EXPECT().RemoveDatabaseInfo(mock.Anything, "db").Return().Once()

		node := &Proxy{metaCache: cache}
		node.UpdateStateCode(commonpb.StateCode_Healthy)
		status, err := node.InvalidateCollectionMetaCache(context.Background(), &proxypb.InvalidateCollMetaCacheRequest{
			Base:   &commonpb.MsgBase{MsgType: commonpb.MsgType_AlterDatabase},
			DbName: "db",
		})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, status.GetErrorCode())
	})

	t.Run("drop database still removes all database metadata", func(t *testing.T) {
		cache := NewMockCache(t)
		cache.EXPECT().RemoveDatabase(mock.Anything, "db").Return().Once()
		node := &Proxy{metaCache: cache}
		assert.NoError(t, node.initRateCollector())
		node.UpdateStateCode(commonpb.StateCode_Healthy)
		status, err := node.InvalidateCollectionMetaCache(context.Background(), &proxypb.InvalidateCollMetaCacheRequest{
			Base:   &commonpb.MsgBase{MsgType: commonpb.MsgType_DropDatabase},
			DbName: "db",
		})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, status.GetErrorCode())
	})
}

func TestProxy_InvalidateCollectionMetaCache_EmptyPartitionNameReturnsTypedStatus(t *testing.T) {
	paramtable.Init()
	cache := NewMockCache(t)

	node := &Proxy{metaCache: cache}
	node.UpdateStateCode(commonpb.StateCode_Healthy)
	status, err := node.InvalidateCollectionMetaCache(context.Background(), &proxypb.InvalidateCollMetaCacheRequest{
		Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreatePartition},
		DbName:         "db",
		CollectionName: "collection",
		CollectionID:   100,
	})

	assert.NoError(t, err)
	assert.ErrorIs(t, merr.Error(status), merr.ErrServiceInternal)
	assert.Equal(t, merr.Code(merr.ErrServiceInternal), status.GetCode())
	assert.Contains(t, status.GetReason(), "empty partition name")
	assert.NotEqual(t, "true", status.GetExtraInfo()[merr.InputErrorFlagKey])
}

func TestProxy_CheckHealth(t *testing.T) {
	t.Run("not healthy", func(t *testing.T) {
		node := &Proxy{session: &sessionutil.Session{SessionRaw: sessionutil.SessionRaw{ServerID: 1}}}
		node.simpleLimiter = NewSimpleLimiter(0, 0)
		node.UpdateStateCode(commonpb.StateCode_Abnormal)
		ctx := context.Background()
		resp, err := node.CheckHealth(ctx, &milvuspb.CheckHealthRequest{})
		assert.NoError(t, err)
		assert.Equal(t, false, resp.IsHealthy)
		assert.Equal(t, 1, len(resp.Reasons))
	})

	t.Run("proxy health check is ok", func(t *testing.T) {
		mixc := &mocks.MockMixCoordClient{}
		mixc.EXPECT().CheckHealth(mock.Anything, mock.Anything).Return(&milvuspb.CheckHealthResponse{IsHealthy: true}, nil)
		node := &Proxy{
			mixCoord: mixc,
			session:  &sessionutil.Session{SessionRaw: sessionutil.SessionRaw{ServerID: 1}},
		}
		node.simpleLimiter = NewSimpleLimiter(0, 0)
		node.UpdateStateCode(commonpb.StateCode_Healthy)
		ctx := context.Background()
		resp, err := node.CheckHealth(ctx, &milvuspb.CheckHealthRequest{})
		assert.NoError(t, err)
		assert.Equal(t, true, resp.IsHealthy)
		assert.Empty(t, resp.Reasons)
	})

	t.Run("proxy health check is fail", func(t *testing.T) {
		checkHealthFunc1 := func(ctx context.Context,
			req *milvuspb.CheckHealthRequest,
			opts ...grpc.CallOption,
		) (*milvuspb.CheckHealthResponse, error) {
			return &milvuspb.CheckHealthResponse{
				IsHealthy: false,
				Reasons:   []string{"unHealth"},
			}, nil
		}
		qc := &mocks.MockQueryCoordClient{}
		qc.EXPECT().CheckHealth(mock.Anything, mock.Anything).Return(nil, errors.New("test"))
		node := &Proxy{
			session: &sessionutil.Session{SessionRaw: sessionutil.SessionRaw{ServerID: 1}},
			mixCoord: NewMixCoordMock(func(mock *MixCoordMock) {
				mock.checkHealthFunc = checkHealthFunc1
			}),
		}
		node.simpleLimiter = NewSimpleLimiter(0, 0)
		node.UpdateStateCode(commonpb.StateCode_Healthy)
		ctx := context.Background()
		resp, err := node.CheckHealth(ctx, &milvuspb.CheckHealthRequest{})
		assert.NoError(t, err)
		assert.Equal(t, false, resp.IsHealthy)
		assert.Equal(t, 1, len(resp.Reasons))
	})

	t.Run("check quota state", func(t *testing.T) {
		node := &Proxy{
			mixCoord: NewMixCoordMock(),
		}
		node.simpleLimiter = NewSimpleLimiter(0, 0)
		node.UpdateStateCode(commonpb.StateCode_Healthy)
		resp, err := node.CheckHealth(context.Background(), &milvuspb.CheckHealthRequest{})
		assert.NoError(t, err)
		assert.Equal(t, true, resp.IsHealthy)
		assert.Equal(t, 0, len(resp.GetQuotaStates()))
		assert.Equal(t, 0, len(resp.GetReasons()))

		states := []milvuspb.QuotaState{milvuspb.QuotaState_DenyToWrite, milvuspb.QuotaState_DenyToRead}
		codes := []commonpb.ErrorCode{commonpb.ErrorCode_MemoryQuotaExhausted, commonpb.ErrorCode_ForceDeny}
		err = node.simpleLimiter.SetRates(&proxypb.LimiterNode{
			Limiter: &proxypb.Limiter{},
			// db level
			Children: map[int64]*proxypb.LimiterNode{
				1: {
					Limiter: &proxypb.Limiter{},
					// collection level
					Children: map[int64]*proxypb.LimiterNode{
						100: {
							Limiter: &proxypb.Limiter{
								States: states,
								Codes:  codes,
							},
							Children: make(map[int64]*proxypb.LimiterNode),
						},
					},
				},
			},
		})
		assert.NoError(t, err)

		resp, err = node.CheckHealth(context.Background(), &milvuspb.CheckHealthRequest{})
		assert.NoError(t, err)
		assert.Equal(t, true, resp.IsHealthy)
	})
}

func TestProxyRoleDescriptionValidation(t *testing.T) {
	paramtable.Init()
	node := &Proxy{mixCoord: NewMixCoordMock()}
	node.UpdateStateCode(commonpb.StateCode_Healthy)
	ctx := context.Background()

	paramtable.Get().Save(Params.ProxyCfg.MaxRoleDescriptionLength.Key, "4")
	defer paramtable.Get().Reset(Params.ProxyCfg.MaxRoleDescriptionLength.Key)

	status, err := node.CreateRole(ctx, &milvuspb.CreateRoleRequest{
		Entity: &milvuspb.RoleEntity{
			Name:        "role_desc",
			Description: "12345",
		},
	})
	require.NoError(t, err)
	assert.NotEqual(t, commonpb.ErrorCode_Success, status.GetErrorCode())

	status, err = node.AlterRole(ctx, &milvuspb.AlterRoleRequest{
		RoleName:    "role_desc",
		Description: "12345",
	})
	require.NoError(t, err)
	assert.NotEqual(t, commonpb.ErrorCode_Success, status.GetErrorCode())

	status, err = node.AlterRole(ctx, &milvuspb.AlterRoleRequest{
		RoleName:    util.RoleAdmin,
		Description: "ok",
	})
	require.NoError(t, err)
	assert.NotEqual(t, commonpb.ErrorCode_Success, status.GetErrorCode())

	status, err = node.RestoreRBAC(ctx, &milvuspb.RestoreRBACMetaRequest{
		RBACMeta: &milvuspb.RBACMeta{
			Roles: []*milvuspb.RoleEntity{
				{
					Name:        "role_desc",
					Description: "12345",
				},
			},
		},
	})
	require.NoError(t, err)
	assert.NotEqual(t, commonpb.ErrorCode_Success, status.GetErrorCode())
}

func TestRestoreRBACDoesNotLogPasswordHash(t *testing.T) {
	logs := captureProxyLogs(t)
	node := &Proxy{mixCoord: NewMixCoordMock()}
	node.UpdateStateCode(commonpb.StateCode_Healthy)
	hashSentinel := "$2a$10$RESTORE_RBAC_DIRECT_LOG_SENTINEL"
	req := &milvuspb.RestoreRBACMetaRequest{
		RBACMeta: &milvuspb.RBACMeta{
			Users: []*milvuspb.UserInfo{{
				User:     "restore-user",
				Password: hashSentinel,
			}},
		},
	}

	status, err := node.RestoreRBAC(context.Background(), req)
	require.NoError(t, err)
	assert.Equal(t, commonpb.ErrorCode_Success, status.GetErrorCode())
	assert.Equal(t, hashSentinel, req.GetRBACMeta().GetUsers()[0].GetPassword())
	assert.NotContains(t, logs.String(), hashSentinel)
	assert.Contains(t, logs.String(), "restore-user")
}

func TestProxyRoleDescriptionForwarding(t *testing.T) {
	paramtable.Init()
	mixCoord := mocks.NewMockMixCoordClient(t)
	node := &Proxy{mixCoord: mixCoord}
	node.UpdateStateCode(commonpb.StateCode_Healthy)
	ctx := context.Background()

	mixCoord.EXPECT().CreateRole(mock.Anything, mock.MatchedBy(func(req *milvuspb.CreateRoleRequest) bool {
		return req.GetBase().GetMsgType() == commonpb.MsgType_CreateRole &&
			req.GetEntity().GetName() == "role_desc_forward" &&
			req.GetEntity().GetDescription() == "role description"
	})).Return(merr.Success(), nil).Once()
	status, err := node.CreateRole(ctx, &milvuspb.CreateRoleRequest{
		Entity: &milvuspb.RoleEntity{
			Name:        "role_desc_forward",
			Description: "role description",
		},
	})
	require.NoError(t, err)
	require.True(t, merr.Ok(status))

	mixCoord.EXPECT().AlterRole(mock.Anything, mock.MatchedBy(func(req *milvuspb.AlterRoleRequest) bool {
		return req.GetBase().GetMsgType() == commonpb.MsgType_AlterRole &&
			req.GetRoleName() == "role_desc_forward" &&
			req.GetDescription() == "updated role description"
	})).Return(merr.Success(), nil).Once()
	status, err = node.AlterRole(ctx, &milvuspb.AlterRoleRequest{
		RoleName:    "role_desc_forward",
		Description: "updated role description",
	})
	require.NoError(t, err)
	require.True(t, merr.Ok(status))
}

func TestProxyRenameCollection(t *testing.T) {
	t.Run("not healthy", func(t *testing.T) {
		node := &Proxy{session: &sessionutil.Session{SessionRaw: sessionutil.SessionRaw{ServerID: 1}}}
		node.UpdateStateCode(commonpb.StateCode_Abnormal)
		ctx := context.Background()
		resp, err := node.RenameCollection(ctx, &milvuspb.RenameCollectionRequest{})
		assert.NoError(t, err)
		assert.ErrorIs(t, merr.Error(resp), merr.ErrServiceNotReady)
	})

	t.Run("rename with illegal new collection name", func(t *testing.T) {
		node := &Proxy{session: &sessionutil.Session{SessionRaw: sessionutil.SessionRaw{ServerID: 1}}}
		node.UpdateStateCode(commonpb.StateCode_Healthy)
		ctx := context.Background()
		resp, err := node.RenameCollection(ctx, &milvuspb.RenameCollectionRequest{NewName: "$#^%#&#$*!)#@!"})
		assert.NoError(t, err)
		assert.ErrorIs(t, merr.Error(resp), merr.ErrParameterInvalid)
	})

	t.Run("rename fail", func(t *testing.T) {
		rc := mocks.NewMockMixCoordClient(t)
		rc.On("RenameCollection", mock.Anything, mock.Anything).
			Return(nil, errors.New("fail"))
		node := &Proxy{
			session:  &sessionutil.Session{SessionRaw: sessionutil.SessionRaw{ServerID: 1}},
			mixCoord: rc,
		}
		node.UpdateStateCode(commonpb.StateCode_Healthy)
		ctx := context.Background()

		resp, err := node.RenameCollection(ctx, &milvuspb.RenameCollectionRequest{NewName: "new"})
		assert.Error(t, err)
		assert.Equal(t, commonpb.ErrorCode_UnexpectedError, resp.GetErrorCode())
	})

	t.Run("rename ok", func(t *testing.T) {
		rc := mocks.NewMockMixCoordClient(t)
		rc.On("RenameCollection", mock.Anything, mock.Anything).
			Return(merr.Success(), nil)
		node := &Proxy{
			session:  &sessionutil.Session{SessionRaw: sessionutil.SessionRaw{ServerID: 1}},
			mixCoord: rc,
		}
		node.UpdateStateCode(commonpb.StateCode_Healthy)
		ctx := context.Background()

		resp, err := node.RenameCollection(ctx, &milvuspb.RenameCollectionRequest{NewName: "new"})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetErrorCode())
	})
}

func TestProxyFunctionEdit(t *testing.T) {
	mockey.PatchConvey("TestProxy_AddFunction", t, func() {
		m1 := mockey.Mock((*scheduler.DdTaskQueue).Enqueue).To(func(t taskmodel.Task) error {
			return nil
		}).Build()
		m2 := mockey.Mock((*TaskCondition).WaitToFinish).Return(nil).Build()
		defer m1.UnPatch()
		defer m2.UnPatch()
		node := createTestProxy()
		defer node.sched.Close()

		_, err := node.AddCollectionFunction(context.Background(), &milvuspb.AddCollectionFunctionRequest{
			Base: &commonpb.MsgBase{
				MsgType: commonpb.MsgType_AddCollectionFunction,
			},
			CollectionName: "test_collection",
			CollectionID:   1,
			FunctionSchema: &schemapb.FunctionSchema{
				Name:             "test_function",
				Type:             schemapb.FunctionType_TextEmbedding,
				InputFieldNames:  []string{},
				OutputFieldNames: []string{},
				Params:           []*commonpb.KeyValuePair{},
			},
		})
		assert.NoError(t, err)
	})

	mockey.PatchConvey("TestProxy_DropFunction", t, func() {
		m1 := mockey.Mock((*scheduler.DdTaskQueue).Enqueue).To(func(t taskmodel.Task) error {
			return nil
		}).Build()
		m2 := mockey.Mock((*TaskCondition).WaitToFinish).Return(nil).Build()
		defer m1.UnPatch()
		defer m2.UnPatch()
		node := createTestProxy()
		defer node.sched.Close()

		_, err := node.DropCollectionFunction(context.Background(), &milvuspb.DropCollectionFunctionRequest{
			Base: &commonpb.MsgBase{
				MsgType: commonpb.MsgType_AddCollectionFunction,
			},
			CollectionName: "test_collection",
			CollectionID:   1,
			FunctionName:   "test",
		})
		assert.NoError(t, err)
	})

	mockey.PatchConvey("TestProxy_AlterFunction", t, func() {
		m1 := mockey.Mock((*scheduler.DdTaskQueue).Enqueue).To(func(t taskmodel.Task) error {
			return nil
		}).Build()
		m2 := mockey.Mock((*TaskCondition).WaitToFinish).Return(nil).Build()
		defer m1.UnPatch()
		defer m2.UnPatch()
		node := createTestProxy()
		defer node.sched.Close()

		_, err := node.AlterCollectionFunction(context.Background(), &milvuspb.AlterCollectionFunctionRequest{
			Base: &commonpb.MsgBase{
				MsgType: commonpb.MsgType_AddCollectionFunction,
			},
			CollectionName: "test_collection",
			CollectionID:   1,
			FunctionName:   "test",
			FunctionSchema: &schemapb.FunctionSchema{
				Name:             "test_function",
				Type:             schemapb.FunctionType_TextEmbedding,
				InputFieldNames:  []string{},
				OutputFieldNames: []string{},
				Params:           []*commonpb.KeyValuePair{},
			},
		})
		assert.NoError(t, err)
	})
}

func TestProxy_ResourceGroup(t *testing.T) {
	metacache.MockPublishedSchemaForTest(t)
	factory := dependency.NewDefaultFactory(true)
	ctx := context.Background()

	node, err := NewProxy(ctx, factory)
	assert.NoError(t, err)
	node.simpleLimiter = NewSimpleLimiter(0, 0)
	node.UpdateStateCode(commonpb.StateCode_Healthy)

	qc := mocks.NewMockMixCoordClient(t)
	node.SetMixCoordClient(qc)
	qc.EXPECT().ListPolicy(ctx, mock.Anything).Return(&internalpb.ListPolicyResponse{
		Status: merr.Success(),
	}, nil).Maybe()
	qc.EXPECT().ShowLoadCollections(mock.Anything, mock.Anything).Return(&querypb.ShowCollectionsResponse{}, nil).Maybe()

	tsoAllocatorIns := newMockTsoAllocator()
	node.sched, err = scheduler.NewTaskScheduler(node.ctx, tsoAllocatorIns)
	assert.NoError(t, err)
	node.sched.Start()
	defer node.sched.Close()

	// mgr := newShardClientMgr()
	cache, err := initMetaCache(ctx, qc)
	assert.NoError(t, err)
	node.setMetaCache(cache)

	successStatus := &commonpb.Status{ErrorCode: commonpb.ErrorCode_Success}

	t.Run("create resource group", func(t *testing.T) {
		qc.EXPECT().CreateResourceGroup(mock.Anything, mock.Anything).Return(successStatus, nil)
		resp, err := node.CreateResourceGroup(ctx, &milvuspb.CreateResourceGroupRequest{
			ResourceGroup: "rg",
		})
		assert.NoError(t, err)
		assert.Equal(t, resp.ErrorCode, commonpb.ErrorCode_Success)
	})

	t.Run("drop resource group", func(t *testing.T) {
		qc.EXPECT().DropResourceGroup(mock.Anything, mock.Anything).Return(successStatus, nil)
		resp, err := node.DropResourceGroup(ctx, &milvuspb.DropResourceGroupRequest{
			ResourceGroup: "rg",
		})
		assert.NoError(t, err)
		assert.Equal(t, resp.ErrorCode, commonpb.ErrorCode_Success)
	})

	t.Run("transfer node", func(t *testing.T) {
		qc.EXPECT().TransferNode(mock.Anything, mock.Anything).Return(successStatus, nil)
		resp, err := node.TransferNode(ctx, &milvuspb.TransferNodeRequest{
			SourceResourceGroup: "rg1",
			TargetResourceGroup: "rg2",
			NumNode:             1,
		})
		assert.NoError(t, err)
		assert.Equal(t, resp.ErrorCode, commonpb.ErrorCode_Success)
	})

	t.Run("list resource group", func(t *testing.T) {
		qc.EXPECT().ListResourceGroups(mock.Anything, mock.Anything).Return(&milvuspb.ListResourceGroupsResponse{Status: successStatus}, nil)
		resp, err := node.ListResourceGroups(ctx, &milvuspb.ListResourceGroupsRequest{})
		assert.NoError(t, err)
		assert.True(t, merr.Ok(resp.GetStatus()))
	})

	t.Run("describe resource group", func(t *testing.T) {
		qc.EXPECT().DescribeResourceGroup(mock.Anything, mock.Anything).Return(&querypb.DescribeResourceGroupResponse{
			Status: successStatus,
			ResourceGroup: &querypb.ResourceGroupInfo{
				Name:             "rg",
				Capacity:         1,
				NumAvailableNode: 1,
				NumLoadedReplica: nil,
				NumOutgoingNode:  nil,
				NumIncomingNode:  nil,
			},
		}, nil)
		resp, err := node.DescribeResourceGroup(ctx, &milvuspb.DescribeResourceGroupRequest{
			ResourceGroup: "rg",
		})
		assert.NoError(t, err)
		assert.True(t, merr.Ok(resp.GetStatus()))
	})
}

func TestProxy_InvalidResourceGroupName(t *testing.T) {
	metacache.MockPublishedSchemaForTest(t)
	factory := dependency.NewDefaultFactory(true)
	ctx := context.Background()

	node, err := NewProxy(ctx, factory)
	assert.NoError(t, err)
	node.simpleLimiter = NewSimpleLimiter(0, 0)
	node.UpdateStateCode(commonpb.StateCode_Healthy)

	qc := mocks.NewMockMixCoordClient(t)
	node.SetMixCoordClient(qc)
	qc.EXPECT().DropResourceGroup(mock.Anything, mock.Anything).Return(&commonpb.Status{ErrorCode: commonpb.ErrorCode_Success}, nil)
	qc.EXPECT().ListPolicy(ctx, mock.Anything).Return(&internalpb.ListPolicyResponse{
		Status: merr.Success(),
	}, nil).Maybe()
	tsoAllocatorIns := newMockTsoAllocator()
	node.sched, err = scheduler.NewTaskScheduler(node.ctx, tsoAllocatorIns)
	assert.NoError(t, err)
	node.sched.Start()
	defer node.sched.Close()

	// mgr := newShardClientMgr()
	cache, err := initMetaCache(ctx, qc)
	assert.NoError(t, err)
	node.setMetaCache(cache)

	t.Run("create resource group", func(t *testing.T) {
		resp, err := node.CreateResourceGroup(ctx, &milvuspb.CreateResourceGroupRequest{
			ResourceGroup: "...",
		})
		assert.NoError(t, err)
		assert.ErrorIs(t, merr.Error(resp), merr.ErrParameterInvalid)
	})

	t.Run("drop resource group", func(t *testing.T) {
		resp, err := node.DropResourceGroup(ctx, &milvuspb.DropResourceGroupRequest{
			ResourceGroup: "...",
		})
		assert.NoError(t, err)
		assert.Equal(t, resp.ErrorCode, commonpb.ErrorCode_Success)
	})

	t.Run("transfer node", func(t *testing.T) {
		resp, err := node.TransferNode(ctx, &milvuspb.TransferNodeRequest{
			SourceResourceGroup: "...",
			TargetResourceGroup: "!!!",
			NumNode:             1,
		})
		assert.NoError(t, err)
		assert.ErrorIs(t, merr.Error(resp), merr.ErrParameterInvalid)
	})

	t.Run("transfer replica", func(t *testing.T) {
		resp, err := node.TransferReplica(ctx, &milvuspb.TransferReplicaRequest{
			SourceResourceGroup: "...",
			TargetResourceGroup: "!!!",
			NumReplica:          1,
			CollectionName:      "collection1",
		})
		assert.NoError(t, err)
		assert.ErrorIs(t, merr.Error(resp), merr.ErrParameterInvalid)
	})
}

// createTestProxy creates a test proxy instance with all necessary setup
func createTestProxy() *Proxy {
	factory := dependency.NewDefaultFactory(true)
	ctx := context.Background()

	node, _ := NewProxy(ctx, factory)
	node.UpdateStateCode(commonpb.StateCode_Healthy)
	node.tsoAllocator = &timestampAllocator{
		tso: newMockTimestampAllocatorInterface(),
	}

	node.sched, _ = scheduler.NewTaskScheduler(ctx, node.tsoAllocator)
	node.sched.Start()

	return node
}

func TestSlowQueriesWithSameBeginTs(t *testing.T) {
	node := createTestProxy()
	defer node.resourceManager.Close()
	defer node.sched.Close()
	defer node.cancel()
	old := Params.ProxyCfg.SlowQuerySpanInSeconds.SwapTempValue("0")
	defer Params.ProxyCfg.SlowQuerySpanInSeconds.SwapTempValue(old)

	// Local timestamps have millisecond precision. Complete the tasks at the
	// same timestamp with distinct scheduler IDs.
	ts := tsoutil.ComposeTS(1700000000000, 0)
	var id UniqueID
	enqueue := mockey.Mock((*scheduler.DqTaskQueue).Enqueue).To(func(_ *scheduler.DqTaskQueue, task taskmodel.Task) error {
		require.NoError(t, task.OnEnqueue())
		id++
		task.SetID(id)
		task.SetTs(ts)
		task.Notify(nil)
		return nil
	}).Build()
	defer enqueue.UnPatch()
	defer mockey.Mock((*searchTask).Result).Return(&milvuspb.SearchResults{Status: merr.Success()}).Build().UnPatch()
	defer mockey.Mock((*queryTask).Result).Return(&milvuspb.QueryResults{Status: merr.Success()}).Build().UnPatch()

	ctx := context.Background()
	for _, expr := range []string{"id == 1", "id == 2"} {
		qt := NewQueryTask(ctx, node, &milvuspb.QueryRequest{Expr: expr}, nil, &internalpb.RetrieveRequest{}, nil, false)
		_, _, err := node.query(ctx, qt, trace.SpanFromContext(ctx))
		require.NoError(t, err)
	}
	_, _, _, _, err := node.search(ctx, &milvuspb.SearchRequest{Nq: 1}, node.requestUsage(), false, false, false)
	require.NoError(t, err)
	_, _, _, err = node.hybridSearch(ctx, &milvuspb.HybridSearchRequest{
		Requests: []*milvuspb.SearchRequest{{Nq: 1}},
	}, node.requestUsage(), false, false)
	require.NoError(t, err)

	require.ElementsMatch(t, []UniqueID{1, 2, 3, 4}, node.slowQueries.Keys())
	queries := node.slowQueries.Values()
	require.Len(t, queries, 4)
	require.Equal(t, "id == 1", queries[0].QueryParams.Expr)
	require.Equal(t, "id == 2", queries[1].QueryParams.Expr)
	require.Equal(t, "Search", queries[2].Type)
	require.Equal(t, "HybridSearch", queries[3].Type)
}

func TestProxy_SearchPreservesFunctionFailedStatus(t *testing.T) {
	mockey.PatchConvey("Search preserves function-pipeline errors from task execution", t, func() {
		node := createTestProxy()
		defer node.sched.Close()

		functionErr := merr.WrapErrFunctionFailedMsg("py_udf: injected transform_query failure")
		var enqueueCalls atomic.Int32
		mockey.Mock((*scheduler.DqTaskQueue).Enqueue).To(func(_ *scheduler.DqTaskQueue, queued taskmodel.Task) error {
			enqueueCalls.Add(1)
			require.NoError(t, queued.OnEnqueue())
			queued.Notify(functionErr)
			return nil
		}).Build()

		resp, err := node.Search(context.Background(), &milvuspb.SearchRequest{})
		require.NoError(t, err)
		require.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrFunctionFailed)
		require.Equal(t, merr.Code(merr.ErrFunctionFailed), resp.GetStatus().GetCode())
		require.Contains(t, resp.GetStatus().GetReason(), "py_udf")
		require.Equal(t, int32(1), enqueueCalls.Load())
	})
}

func TestProxy_FlushAll_Success(t *testing.T) {
	mockey.PatchConvey("TestProxy_FlushAll_Success", t, func() {
		metaCache := &MetaCache{}
		mockey.Mock(metaCache.GetCollectionID).To(func(ctx context.Context, dbName, collectionName string) (UniqueID, error) {
			return UniqueID(0), nil
		}).Build()
		mockey.Mock(metaCache.RemoveDatabase).Return().Build()

		// Mock paramtable initialization
		mockey.Mock(paramtable.Init).Return().Build()
		mockey.Mock((*paramtable.ComponentParam).Save).Return().Build()

		successStatus := &commonpb.Status{ErrorCode: commonpb.ErrorCode_Success}
		mockey.Mock((*grpcmixcoordclient.Client).ListDatabases).To(func(ctx context.Context, req *milvuspb.ListDatabasesRequest, opts ...grpc.CallOption) (*milvuspb.ListDatabasesResponse, error) {
			return &milvuspb.ListDatabasesResponse{Status: successStatus, DbNames: []string{"default"}}, nil
		}).Build()
		// Mock grpc mix coord client FlushAll method for default database
		mockey.Mock((*grpcmixcoordclient.Client).ShowCollections).To(func(ctx context.Context, req *milvuspb.ShowCollectionsRequest, opts ...grpc.CallOption) (*milvuspb.ShowCollectionsResponse, error) {
			return &milvuspb.ShowCollectionsResponse{Status: successStatus}, nil
		}).Build()

		// Act: Execute test
		node := createTestProxy()
		node.setMetaCache(metaCache)
		defer node.sched.Close()

		messageID := pulsar2.NewPulsarID(pulsar.EarliestMessageID())
		msg := message.NewFlushAllMessageBuilderV2().
			WithVChannel("test-vchannel").
			WithHeader(&message.FlushAllMessageHeader{}).
			WithBody(&message.FlushAllMessageBody{}).
			MustBuildMutable().WithTimeTick(1000).
			WithLastConfirmed(messageID)
		milvusMsg := message.ImmutableMessageToMilvusMessage(commonpb.WALName_Pulsar.String(), msg.IntoImmutableMessage(messageID))

		mixcoord := &grpcmixcoordclient.Client{}
		node.mixCoord = mixcoord
		mockey.Mock((*grpcmixcoordclient.Client).FlushAll).To(func(ctx context.Context, req *datapb.FlushAllRequest, opts ...grpc.CallOption) (*datapb.FlushAllResponse, error) {
			return &datapb.FlushAllResponse{
				Status: successStatus,
				FlushAllMsgs: map[string]*commonpb.ImmutableMessage{
					"channel1": milvusMsg,
				},
			}, nil
		}).Build()

		resp, err := node.FlushAll(context.Background(), &milvuspb.FlushAllRequest{})

		// Assert: Verify results
		assert.NoError(t, err)
		assert.True(t, merr.Ok(resp.GetStatus()))
	})
}

func TestProxy_FlushAll_ServerAbnormal(t *testing.T) {
	mockey.PatchConvey("TestProxy_FlushAll_ServerAbnormal", t, func() {
		metaCache := &MetaCache{}
		mockey.Mock(metaCache.GetCollectionID).To(func(ctx context.Context, dbName, collectionName string) (UniqueID, error) {
			return UniqueID(0), nil
		}).Build()
		mockey.Mock(metaCache.RemoveDatabase).Return().Build()

		// Mock paramtable initialization
		mockey.Mock(paramtable.Init).Return().Build()
		mockey.Mock((*paramtable.ComponentParam).Save).Return().Build()

		// Act: Execute test
		node := createTestProxy()
		node.setMetaCache(metaCache)
		defer node.sched.Close()

		mixcoord := &grpcmixcoordclient.Client{}
		node.mixCoord = mixcoord

		// Set node state to abnormal
		node.UpdateStateCode(commonpb.StateCode_Abnormal)
		resp, err := node.FlushAll(context.Background(), &milvuspb.FlushAllRequest{})

		// Assert: Verify results
		assert.NoError(t, err)
		assert.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrServiceNotReady)
	})
}

func TestProxy_GetFlushAllState(t *testing.T) {
	factory := dependency.NewDefaultFactory(true)
	ctx := context.Background()

	node, err := NewProxy(ctx, factory)
	assert.NoError(t, err)
	node.UpdateStateCode(commonpb.StateCode_Healthy)
	node.tsoAllocator = &timestampAllocator{
		tso: newMockTimestampAllocatorInterface(),
	}
	node.mixCoord = mocks.NewMockMixCoordClient(t)

	// set expectations
	successStatus := &commonpb.Status{ErrorCode: commonpb.ErrorCode_Success}
	node.mixCoord.(*mocks.MockMixCoordClient).EXPECT().GetFlushAllState(mock.Anything, mock.Anything).
		Return(&milvuspb.GetFlushAllStateResponse{Status: successStatus}, nil).Maybe()

	t.Run("GetFlushAllState success", func(t *testing.T) {
		resp, err := node.GetFlushAllState(ctx, &milvuspb.GetFlushAllStateRequest{})
		assert.NoError(t, err)
		assert.True(t, merr.Ok(resp.GetStatus()))
	})

	t.Run("GetFlushAllState failed, server is abnormal", func(t *testing.T) {
		node.UpdateStateCode(commonpb.StateCode_Abnormal)
		resp, err := node.GetFlushAllState(ctx, &milvuspb.GetFlushAllStateRequest{})
		assert.NoError(t, err)
		assert.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrServiceNotReady)
		node.UpdateStateCode(commonpb.StateCode_Healthy)
	})

	t.Run("DataCoord GetFlushAllState failed", func(t *testing.T) {
		node.mixCoord.(*mocks.MockMixCoordClient).ExpectedCalls = nil
		node.mixCoord.(*mocks.MockMixCoordClient).EXPECT().GetFlushAllState(mock.Anything, mock.Anything).
			Return(&milvuspb.GetFlushAllStateResponse{
				Status: &commonpb.Status{
					ErrorCode: commonpb.ErrorCode_UnexpectedError,
					Reason:    "mock err",
				},
			}, nil)
		resp, err := node.GetFlushAllState(ctx, &milvuspb.GetFlushAllStateRequest{})
		assert.NoError(t, err)
		assert.Equal(t, resp.GetStatus().GetErrorCode(), commonpb.ErrorCode_UnexpectedError)
	})
}

func TestProxy_GetFlushState(t *testing.T) {
	factory := dependency.NewDefaultFactory(true)
	ctx := context.Background()

	node, err := NewProxy(ctx, factory)
	assert.NoError(t, err)
	node.UpdateStateCode(commonpb.StateCode_Healthy)
	node.tsoAllocator = &timestampAllocator{
		tso: newMockTimestampAllocatorInterface(),
	}
	node.mixCoord = mocks.NewMockMixCoordClient(t)

	// set expectations
	successStatus := &commonpb.Status{ErrorCode: commonpb.ErrorCode_Success}
	node.mixCoord.(*mocks.MockMixCoordClient).EXPECT().GetFlushState(mock.Anything, mock.Anything, mock.Anything).
		Return(&milvuspb.GetFlushStateResponse{Status: successStatus}, nil).Maybe()

	t.Run("GetFlushState success", func(t *testing.T) {
		resp, err := node.GetFlushState(ctx, &milvuspb.GetFlushStateRequest{})
		assert.NoError(t, err)
		assert.Equal(t, resp.GetStatus().GetErrorCode(), commonpb.ErrorCode_Success)
	})

	t.Run("GetFlushState failed, server is abnormal", func(t *testing.T) {
		node.UpdateStateCode(commonpb.StateCode_Abnormal)
		resp, err := node.GetFlushState(ctx, &milvuspb.GetFlushStateRequest{})
		assert.NoError(t, err)
		assert.Equal(t, resp.GetStatus().GetErrorCode(), commonpb.ErrorCode_NotReadyServe)
		node.UpdateStateCode(commonpb.StateCode_Healthy)
	})

	t.Run("GetFlushState with collection name", func(t *testing.T) {
		resp, err := node.GetFlushState(ctx, &milvuspb.GetFlushStateRequest{
			CollectionName: "*",
		})
		assert.NoError(t, err)
		assert.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrParameterInvalid)

		cache := NewMockCache(t)
		cache.On("GetCollectionID",
			mock.Anything, // context.Context
			mock.AnythingOfType("string"),
			mock.AnythingOfType("string"),
		).Return(UniqueID(0), nil).Maybe()
		node.setMetaCache(cache)

		resp, err = node.GetFlushState(ctx, &milvuspb.GetFlushStateRequest{
			CollectionName: "collection1",
		})
		assert.NoError(t, err)
		assert.Equal(t, resp.GetStatus().GetErrorCode(), commonpb.ErrorCode_Success)
	})

	t.Run("DataCoord GetFlushState failed", func(t *testing.T) {
		node.mixCoord.(*mocks.MockMixCoordClient).ExpectedCalls = nil
		node.mixCoord.(*mocks.MockMixCoordClient).EXPECT().GetFlushState(mock.Anything, mock.Anything, mock.Anything).
			Return(&milvuspb.GetFlushStateResponse{
				Status: &commonpb.Status{
					ErrorCode: commonpb.ErrorCode_UnexpectedError,
					Reason:    "mock err",
				},
			}, nil)
		resp, err := node.GetFlushState(ctx, &milvuspb.GetFlushStateRequest{})
		assert.NoError(t, err)
		assert.Equal(t, resp.GetStatus().GetErrorCode(), commonpb.ErrorCode_UnexpectedError)
	})

	t.Run("GetFlushState return error", func(t *testing.T) {
		node.mixCoord.(*mocks.MockMixCoordClient).ExpectedCalls = nil
		node.mixCoord.(*mocks.MockMixCoordClient).EXPECT().GetFlushState(mock.Anything, mock.Anything, mock.Anything).
			Return(nil, errors.New("fake error"))
		resp, err := node.GetFlushState(ctx, &milvuspb.GetFlushStateRequest{})
		assert.NoError(t, err)
		assert.Equal(t, resp.GetStatus().GetErrorCode(), commonpb.ErrorCode_UnexpectedError)
	})
}

func TestProxy_GetReplicas(t *testing.T) {
	factory := dependency.NewDefaultFactory(true)
	ctx := context.Background()

	node, err := NewProxy(ctx, factory)
	assert.NoError(t, err)
	node.UpdateStateCode(commonpb.StateCode_Healthy)
	node.tsoAllocator = &timestampAllocator{
		tso: newMockTimestampAllocatorInterface(),
	}
	mockQC := mocks.NewMockMixCoordClient(t)
	node.mixCoord = mockQC

	// set expectations
	successStatus := &commonpb.Status{ErrorCode: commonpb.ErrorCode_Success}
	t.Run("success", func(t *testing.T) {
		mockQC.EXPECT().GetReplicas(mock.Anything, mock.AnythingOfType("*milvuspb.GetReplicasRequest")).Return(&milvuspb.GetReplicasResponse{Status: successStatus}, nil)
		resp, err := node.GetReplicas(ctx, &milvuspb.GetReplicasRequest{
			CollectionID: 1000,
		})
		assert.NoError(t, err)
		assert.True(t, merr.Ok(resp.GetStatus()))
	})

	t.Run("proxy_not_healthy", func(t *testing.T) {
		node.UpdateStateCode(commonpb.StateCode_Abnormal)
		resp, err := node.GetReplicas(ctx, &milvuspb.GetReplicasRequest{
			CollectionID: 1000,
		})
		assert.NoError(t, err)
		assert.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrServiceNotReady)
		node.UpdateStateCode(commonpb.StateCode_Healthy)
	})

	t.Run("QueryCoordClient_returnsError", func(t *testing.T) {
		mockQC.ExpectedCalls = nil
		mockQC.EXPECT().GetReplicas(mock.Anything, mock.AnythingOfType("*milvuspb.GetReplicasRequest")).Return(nil, errors.New("mocked"))

		resp, err := node.GetReplicas(ctx, &milvuspb.GetReplicasRequest{
			CollectionID: 1000,
		})
		assert.NoError(t, err)
		assert.Equal(t, resp.GetStatus().GetErrorCode(), commonpb.ErrorCode_UnexpectedError)
	})
}

func TestProxy_Connect(t *testing.T) {
	t.Run("proxy unhealthy", func(t *testing.T) {
		node := &Proxy{}
		node.UpdateStateCode(commonpb.StateCode_Abnormal)

		resp, err := node.Connect(context.TODO(), nil)
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("failed to list database", func(t *testing.T) {
		r := mocks.NewMockMixCoordClient(t)
		r.On("ListDatabases",
			mock.Anything,
			mock.Anything,
		).Return(nil, errors.New("error mock ListDatabases"))

		node := &Proxy{mixCoord: r}
		node.UpdateStateCode(commonpb.StateCode_Healthy)

		resp, err := node.Connect(context.TODO(), nil)
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("list database error", func(t *testing.T) {
		r := mocks.NewMockMixCoordClient(t)
		r.On("ListDatabases",
			mock.Anything,
			mock.Anything,
		).Return(&milvuspb.ListDatabasesResponse{
			Status: merr.Status(merr.WrapErrServiceNotReady(paramtable.GetRole(), paramtable.GetNodeID(), "initialization")),
		}, nil)

		node := &Proxy{mixCoord: r}
		node.UpdateStateCode(commonpb.StateCode_Healthy)

		resp, err := node.Connect(context.TODO(), nil)
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("database not found", func(t *testing.T) {
		md := metadata.New(map[string]string{
			"dbName": "20230525",
		})
		ctx := metadata.NewIncomingContext(context.TODO(), md)

		r := mocks.NewMockMixCoordClient(t)
		r.On("ListDatabases",
			mock.Anything,
			mock.Anything,
		).Return(&milvuspb.ListDatabasesResponse{
			Status:  merr.Success(),
			DbNames: []string{},
		}, nil)

		node := &Proxy{mixCoord: r}
		node.UpdateStateCode(commonpb.StateCode_Healthy)

		resp, err := node.Connect(ctx, nil)
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("failed to allocate ts", func(t *testing.T) {
		md := metadata.New(map[string]string{
			"dbName": "20230525",
		})
		ctx := metadata.NewIncomingContext(context.TODO(), md)

		r := mocks.NewMockMixCoordClient(t)
		r.On("ListDatabases",
			mock.Anything,
			mock.Anything,
		).Return(&milvuspb.ListDatabasesResponse{
			Status:  merr.Success(),
			DbNames: []string{"20230525"},
		}, nil)

		m := newMockTimestampAllocator(t)
		m.On("AllocTimestamp",
			mock.Anything,
			mock.Anything,
		).Return(nil, errors.New("error mock AllocateTimestamp"))
		alloc, _ := newTimestampAllocator(m, 199)
		node := Proxy{
			tsoAllocator: alloc,
			mixCoord:     r,
		}
		node.UpdateStateCode(commonpb.StateCode_Healthy)
		resp, err := node.Connect(ctx, nil)
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("normal case", func(t *testing.T) {
		md := metadata.New(map[string]string{
			"dbName": "20230525",
		})
		ctx := metadata.NewIncomingContext(context.TODO(), md)

		r := mocks.NewMockMixCoordClient(t)
		r.On("ListDatabases",
			mock.Anything,
			mock.Anything,
		).Return(&milvuspb.ListDatabasesResponse{
			Status:  merr.Success(),
			DbNames: []string{"20230525"},
		}, nil)

		m := newMockTimestampAllocator(t)
		m.On("AllocTimestamp",
			mock.Anything,
			mock.Anything,
		).Return(&rootcoordpb.AllocTimestampResponse{
			Status:    merr.Success(),
			Timestamp: 20230518,
			Count:     1,
		}, nil)
		alloc, _ := newTimestampAllocator(m, 199)
		node := Proxy{
			tsoAllocator: alloc,
			mixCoord:     r,
		}
		node.UpdateStateCode(commonpb.StateCode_Healthy)
		resp, err := node.Connect(ctx, &milvuspb.ConnectRequest{
			ClientInfo: &commonpb.ClientInfo{},
		})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})
}

func TestProxy_ListClientInfos(t *testing.T) {
	t.Run("proxy unhealthy", func(t *testing.T) {
		node := &Proxy{}
		node.UpdateStateCode(commonpb.StateCode_Abnormal)

		resp, err := node.ListClientInfos(context.TODO(), nil)
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("normal case", func(t *testing.T) {
		node := Proxy{}
		node.UpdateStateCode(commonpb.StateCode_Healthy)

		resp, err := node.ListClientInfos(context.TODO(), nil)
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})
}

func TestProxyCreateDatabase(t *testing.T) {
	paramtable.Init()

	t.Run("not healthy", func(t *testing.T) {
		node := &Proxy{session: &sessionutil.Session{SessionRaw: sessionutil.SessionRaw{ServerID: 1}}}
		node.UpdateStateCode(commonpb.StateCode_Abnormal)
		ctx := context.Background()
		resp, err := node.CreateDatabase(ctx, &milvuspb.CreateDatabaseRequest{})
		assert.NoError(t, err)
		assert.ErrorIs(t, merr.Error(resp), merr.ErrServiceNotReady)
	})

	factory := dependency.NewDefaultFactory(true)
	ctx := context.Background()

	node, err := NewProxy(ctx, factory)
	assert.NoError(t, err)
	node.tsoAllocator = &timestampAllocator{
		tso: newMockTimestampAllocatorInterface(),
	}
	node.simpleLimiter = NewSimpleLimiter(0, 0)
	node.UpdateStateCode(commonpb.StateCode_Healthy)
	node.sched, err = scheduler.NewTaskScheduler(ctx, node.tsoAllocator)
	node.sched.DdQueue.SetMaxTaskNum(10)
	assert.NoError(t, err)
	err = node.sched.Start()
	assert.NoError(t, err)
	defer node.sched.Close()

	t.Run("create database fail", func(t *testing.T) {
		mixc := mocks.NewMockMixCoordClient(t)
		mixc.On("CreateDatabase", mock.Anything, mock.Anything).
			Return(nil, errors.New("fail"))
		node.mixCoord = mixc
		ctx := context.Background()
		resp, err := node.CreateDatabase(ctx, &milvuspb.CreateDatabaseRequest{DbName: "db"})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_UnexpectedError, resp.GetErrorCode())
	})

	t.Run("create database ok", func(t *testing.T) {
		mixc := mocks.NewMockMixCoordClient(t)
		mixc.On("CreateDatabase", mock.Anything, mock.Anything).
			Return(merr.Success(), nil)
		node.mixCoord = mixc
		node.UpdateStateCode(commonpb.StateCode_Healthy)
		ctx := context.Background()

		resp, err := node.CreateDatabase(ctx, &milvuspb.CreateDatabaseRequest{DbName: "db"})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetErrorCode())
	})
}

func TestProxyDropDatabase(t *testing.T) {
	paramtable.Init()

	t.Run("not healthy", func(t *testing.T) {
		node := &Proxy{session: &sessionutil.Session{SessionRaw: sessionutil.SessionRaw{ServerID: 1}}}
		node.UpdateStateCode(commonpb.StateCode_Abnormal)
		ctx := context.Background()
		resp, err := node.DropDatabase(ctx, &milvuspb.DropDatabaseRequest{})
		assert.NoError(t, err)
		assert.ErrorIs(t, merr.Error(resp), merr.ErrServiceNotReady)
	})

	factory := dependency.NewDefaultFactory(true)
	ctx := context.Background()

	node, err := NewProxy(ctx, factory)
	node.initRateCollector()
	assert.NoError(t, err)
	node.tsoAllocator = &timestampAllocator{
		tso: newMockTimestampAllocatorInterface(),
	}
	node.simpleLimiter = NewSimpleLimiter(0, 0)
	node.UpdateStateCode(commonpb.StateCode_Healthy)
	node.sched, err = scheduler.NewTaskScheduler(ctx, node.tsoAllocator)
	node.sched.DdQueue.SetMaxTaskNum(10)
	assert.NoError(t, err)
	err = node.sched.Start()
	assert.NoError(t, err)
	defer node.sched.Close()

	t.Run("drop database fail", func(t *testing.T) {
		mixc := mocks.NewMockMixCoordClient(t)
		mixc.On("DropDatabase", mock.Anything, mock.Anything).
			Return(nil, errors.New("fail"))
		node.mixCoord = mixc
		ctx := context.Background()
		resp, err := node.DropDatabase(ctx, &milvuspb.DropDatabaseRequest{DbName: "db"})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_UnexpectedError, resp.GetErrorCode())
	})

	t.Run("drop database ok", func(t *testing.T) {
		mix := mocks.NewMockMixCoordClient(t)
		mix.EXPECT().DropDatabase(mock.Anything, mock.Anything).Return(merr.Success(), nil)
		mix.EXPECT().ListPolicy(mock.Anything, mock.Anything).Return(&internalpb.ListPolicyResponse{
			Status: merr.Success(),
		}, nil).Maybe()
		mix.EXPECT().ShowLoadCollections(mock.Anything, mock.Anything).Return(&querypb.ShowCollectionsResponse{}, nil).Maybe()
		node.mixCoord = mix
		node.UpdateStateCode(commonpb.StateCode_Healthy)

		cache := NewMockCache(t)
		cache.EXPECT().RemoveDatabase(mock.Anything, mock.AnythingOfType("string")).Return()
		node.setMetaCache(cache)

		ctx := context.Background()

		resp, err := node.DropDatabase(ctx, &milvuspb.DropDatabaseRequest{DbName: "db"})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetErrorCode())
	})
}

func TestProxyListDatabase(t *testing.T) {
	paramtable.Init()

	t.Run("not healthy", func(t *testing.T) {
		node := &Proxy{session: &sessionutil.Session{SessionRaw: sessionutil.SessionRaw{ServerID: 1}}}
		node.UpdateStateCode(commonpb.StateCode_Abnormal)
		ctx := context.Background()
		resp, err := node.ListDatabases(ctx, &milvuspb.ListDatabasesRequest{})
		assert.NoError(t, err)
		assert.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrServiceNotReady)
	})

	factory := dependency.NewDefaultFactory(true)
	ctx := context.Background()

	node, err := NewProxy(ctx, factory)
	assert.NoError(t, err)
	node.tsoAllocator = &timestampAllocator{
		tso: newMockTimestampAllocatorInterface(),
	}
	node.simpleLimiter = NewSimpleLimiter(0, 0)
	node.UpdateStateCode(commonpb.StateCode_Healthy)
	node.sched, err = scheduler.NewTaskScheduler(ctx, node.tsoAllocator)
	node.sched.DdQueue.SetMaxTaskNum(10)
	assert.NoError(t, err)
	err = node.sched.Start()
	assert.NoError(t, err)
	defer node.sched.Close()

	t.Run("list database fail", func(t *testing.T) {
		mixc := mocks.NewMockMixCoordClient(t)
		mixc.On("ListDatabases", mock.Anything, mock.Anything).
			Return(nil, errors.New("fail"))
		node.mixCoord = mixc
		ctx := context.Background()
		resp, err := node.ListDatabases(ctx, &milvuspb.ListDatabasesRequest{})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_UnexpectedError, resp.GetStatus().GetErrorCode())
	})

	t.Run("list database ok", func(t *testing.T) {
		mixc := mocks.NewMockMixCoordClient(t)
		mixc.On("ListDatabases", mock.Anything, mock.Anything).
			Return(&milvuspb.ListDatabasesResponse{
				Status: merr.Success(),
			}, nil)
		node.mixCoord = mixc
		node.UpdateStateCode(commonpb.StateCode_Healthy)
		ctx := context.Background()

		resp, err := node.ListDatabases(ctx, &milvuspb.ListDatabasesRequest{})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})
}

func TestProxyAlterDatabase(t *testing.T) {
	paramtable.Init()

	t.Run("not healthy", func(t *testing.T) {
		node := &Proxy{session: &sessionutil.Session{SessionRaw: sessionutil.SessionRaw{ServerID: 1}}}
		node.UpdateStateCode(commonpb.StateCode_Abnormal)
		ctx := context.Background()
		resp, err := node.AlterDatabase(ctx, &milvuspb.AlterDatabaseRequest{})
		assert.NoError(t, err)
		assert.ErrorIs(t, merr.Error(resp), merr.ErrServiceNotReady)
	})

	factory := dependency.NewDefaultFactory(true)
	ctx := context.Background()

	node, err := NewProxy(ctx, factory)
	assert.NoError(t, err)
	node.tsoAllocator = &timestampAllocator{
		tso: newMockTimestampAllocatorInterface(),
	}
	node.simpleLimiter = NewSimpleLimiter(0, 0)
	node.UpdateStateCode(commonpb.StateCode_Healthy)
	node.sched, err = scheduler.NewTaskScheduler(ctx, node.tsoAllocator)
	node.sched.DdQueue.SetMaxTaskNum(10)
	assert.NoError(t, err)
	err = node.sched.Start()
	assert.NoError(t, err)
	defer node.sched.Close()

	t.Run("alter database fail", func(t *testing.T) {
		mixc := mocks.NewMockMixCoordClient(t)
		mixc.On("AlterDatabase", mock.Anything, mock.Anything).Return(nil, errors.New("fail"))
		node.mixCoord = mixc
		ctx := context.Background()
		resp, err := node.AlterDatabase(ctx, &milvuspb.AlterDatabaseRequest{})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_UnexpectedError, resp.GetErrorCode())
	})

	t.Run("alter database ok", func(t *testing.T) {
		mixc := mocks.NewMockMixCoordClient(t)
		mixc.On("AlterDatabase", mock.Anything, mock.Anything).
			Return(merr.Success(), nil)
		node.mixCoord = mixc
		node.UpdateStateCode(commonpb.StateCode_Healthy)
		ctx := context.Background()

		resp, err := node.AlterDatabase(ctx, &milvuspb.AlterDatabaseRequest{})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetErrorCode())
	})
}

func TestProxyDescribeDatabase(t *testing.T) {
	paramtable.Init()

	t.Run("not healthy", func(t *testing.T) {
		node := &Proxy{session: &sessionutil.Session{SessionRaw: sessionutil.SessionRaw{ServerID: 1}}}
		node.UpdateStateCode(commonpb.StateCode_Abnormal)
		ctx := context.Background()
		resp, err := node.DescribeDatabase(ctx, &milvuspb.DescribeDatabaseRequest{})
		assert.NoError(t, err)
		assert.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrServiceNotReady)
	})

	factory := dependency.NewDefaultFactory(true)
	ctx := context.Background()

	node, err := NewProxy(ctx, factory)
	assert.NoError(t, err)
	node.tsoAllocator = &timestampAllocator{
		tso: newMockTimestampAllocatorInterface(),
	}
	node.simpleLimiter = NewSimpleLimiter(0, 0)
	node.UpdateStateCode(commonpb.StateCode_Healthy)
	node.sched, err = scheduler.NewTaskScheduler(ctx, node.tsoAllocator)
	node.sched.DdQueue.SetMaxTaskNum(10)
	assert.NoError(t, err)
	err = node.sched.Start()
	assert.NoError(t, err)
	defer node.sched.Close()

	t.Run("describe database fail", func(t *testing.T) {
		mixc := mocks.NewMockMixCoordClient(t)
		mixc.On("DescribeDatabase", mock.Anything, mock.Anything).Return(nil, errors.New("fail"))
		node.mixCoord = mixc
		ctx := context.Background()
		resp, err := node.DescribeDatabase(ctx, &milvuspb.DescribeDatabaseRequest{})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_UnexpectedError, resp.GetStatus().GetErrorCode())
	})

	t.Run("describe database ok", func(t *testing.T) {
		mixc := mocks.NewMockMixCoordClient(t)
		mixc.On("DescribeDatabase", mock.Anything, mock.Anything).Return(&rootcoordpb.DescribeDatabaseResponse{Status: merr.Success()}, nil)
		node.mixCoord = mixc
		node.UpdateStateCode(commonpb.StateCode_Healthy)
		ctx := context.Background()

		resp, err := node.DescribeDatabase(ctx, &milvuspb.DescribeDatabaseRequest{})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})
}

func TestProxyDescribeCollection(t *testing.T) {
	metacache.MockPublishedSchemaForTest(t)
	paramtable.Init()
	node := &Proxy{session: &sessionutil.Session{SessionRaw: sessionutil.SessionRaw{ServerID: 1}}}
	ctx := context.Background()
	mixCoord := mocks.NewMockMixCoordClient(t)
	mixCoord.On("DescribeCollection", mock.Anything, mock.MatchedBy(func(req *milvuspb.DescribeCollectionRequest) bool {
		return req.DbName == "test_1" && req.CollectionName == "test_collection"
	})).Return(&milvuspb.DescribeCollectionResponse{
		Status:       merr.Success(),
		CollectionID: 1,
		Schema: &schemapb.CollectionSchema{
			Name: "test_collection",
			Fields: []*schemapb.FieldSchema{
				{Name: "pk", DataType: schemapb.DataType_Int64},
			},
		},
	}, nil).Maybe()
	mixCoord.On("DescribeCollection", mock.Anything, mock.MatchedBy(func(req *milvuspb.DescribeCollectionRequest) bool {
		return req.DbName == "db_not_exists"
	})).Return(nil, merr.WrapErrDatabaseNotFound("db_not_exists")).Maybe()
	mixCoord.On("DescribeCollection", mock.Anything, mock.MatchedBy(func(req *milvuspb.DescribeCollectionRequest) bool {
		return req.CollectionName == "" && req.CollectionID == 1
	})).Return(&milvuspb.DescribeCollectionResponse{
		Status:         merr.Success(),
		CollectionID:   1,
		CollectionName: "test_collection",
		DbName:         "test_1",
		Schema: &schemapb.CollectionSchema{
			Name: "test_collection",
			Fields: []*schemapb.FieldSchema{
				{Name: "pk", DataType: schemapb.DataType_Int64},
			},
		},
	}, nil).Maybe()
	mixCoord.On("ShowPartitions", mock.Anything, mock.Anything).Return(&milvuspb.ShowPartitionsResponse{
		Status:               merr.Success(),
		PartitionNames:       []string{"default"},
		CreatedTimestamps:    []uint64{1},
		CreatedUtcTimestamps: []uint64{1},
		PartitionIDs:         []int64{1},
	}, nil).Maybe()
	mixCoord.On("ShowLoadCollections", mock.Anything, mock.Anything).Return(&querypb.ShowCollectionsResponse{
		Status: merr.Success(),
	}, nil).Maybe()
	mixCoord.On("DescribeCollection", mock.Anything, mock.Anything).Return(nil, merr.ErrCollectionNotFound).Maybe()
	var err error
	mc, err := NewMetaCache(mixCoord)
	assert.NoError(t, err)
	node.setMetaCache(mc)

	t.Run("not healthy", func(t *testing.T) {
		node.UpdateStateCode(commonpb.StateCode_Abnormal)
		defer node.UpdateStateCode(commonpb.StateCode_Healthy)
		resp, err := node.DescribeCollection(ctx, &milvuspb.DescribeCollectionRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("collection not exists", func(t *testing.T) {
		resp, err := node.DescribeCollection(ctx, &milvuspb.DescribeCollectionRequest{
			DbName:         "test_1",
			CollectionName: "test_not_exists",
		})
		assert.NoError(t, err)
		assert.Contains(t, resp.GetStatus().GetReason(), "can't find collection[database=test_1][collection=test_not_exists]")
		assert.Equal(t, commonpb.ErrorCode_CollectionNotExists, resp.GetStatus().GetErrorCode())
		assert.Equal(t, merr.Code(merr.ErrCollectionNotFound), resp.GetStatus().GetCode())
		assert.Equal(t, "true", resp.GetStatus().GetExtraInfo()[merr.InputErrorFlagKey])
	})

	t.Run("collection id not exists", func(t *testing.T) {
		resp, err := node.DescribeCollection(ctx, &milvuspb.DescribeCollectionRequest{
			DbName:       "test_1",
			CollectionID: 1000,
		})
		assert.NoError(t, err)
		assert.Contains(t, resp.GetStatus().GetReason(), "can't find collection[database=test_1][collection=]")
		assert.Equal(t, commonpb.ErrorCode_CollectionNotExists, resp.GetStatus().GetErrorCode())
		assert.Equal(t, merr.Code(merr.ErrCollectionNotFound), resp.GetStatus().GetCode())
		assert.Equal(t, "true", resp.GetStatus().GetExtraInfo()[merr.InputErrorFlagKey])
	})

	t.Run("db not exists", func(t *testing.T) {
		resp, err := node.DescribeCollection(ctx, &milvuspb.DescribeCollectionRequest{
			DbName:         "db_not_exists",
			CollectionName: "test_collection",
		})
		assert.NoError(t, err)
		assert.Contains(t, resp.GetStatus().GetReason(), "database not found")
		assert.Equal(t, commonpb.ErrorCode_UnexpectedError, resp.GetStatus().GetErrorCode())
		assert.Equal(t, merr.Code(merr.ErrDatabaseNotFound), resp.GetStatus().GetCode())
		assert.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrDatabaseNotFound)
		assert.Equal(t, "true", resp.GetStatus().GetExtraInfo()[merr.InputErrorFlagKey])
	})

	t.Run("describe collection ok", func(t *testing.T) {
		resp, err := node.DescribeCollection(ctx, &milvuspb.DescribeCollectionRequest{
			DbName:         "test_1",
			CollectionName: "test_collection",
		})
		assert.NoError(t, err)
		assert.Empty(t, resp.GetStatus().GetReason())
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("batch describe collection by ID", func(t *testing.T) {
		resp, err := node.BatchDescribeCollection(ctx, &milvuspb.BatchDescribeCollectionRequest{
			CollectionID: []int64{1, 1000},
		})
		assert.NoError(t, err)
		assert.NoError(t, merr.Error(resp.GetStatus()))
		assert.Equal(t, 2, len(resp.GetResponses()))
		assert.NoError(t, merr.Error(resp.GetResponses()[0].GetStatus()))
		assert.Equal(t, int64(1), resp.GetResponses()[0].GetCollectionID())
		assert.Equal(t, "test_collection", resp.GetResponses()[0].GetCollectionName())
		assert.Equal(t, "test_1", resp.GetResponses()[0].GetDbName())
		// a missing collection comes back as a status, and keeps its ID
		assert.ErrorIs(t, merr.Error(resp.GetResponses()[1].GetStatus()), merr.ErrCollectionNotFound)
		assert.Equal(t, int64(1000), resp.GetResponses()[1].GetCollectionID())
	})

	t.Run("batch describe collection ok", func(t *testing.T) {
		resp, err := node.BatchDescribeCollection(ctx, &milvuspb.BatchDescribeCollectionRequest{
			DbName:         "test_1",
			CollectionName: []string{"test_collection"},
		})
		assert.NoError(t, err)
		assert.Empty(t, resp.GetStatus().GetReason())
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
		assert.Equal(t, 1, len(resp.GetResponses()))
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetResponses()[0].GetStatus().GetErrorCode())
	})
}

func TestProxyBatchDescribeCollection(t *testing.T) {
	ctx := context.Background()
	node := &Proxy{}

	// The per-collection describe answers a known name or ID, and fails
	// everything else the way DescribeCollection reports a missing collection.
	var described []*milvuspb.DescribeCollectionRequest
	mockDescribe := mockey.Mock((*Proxy).DescribeCollection).To(
		func(_ *Proxy, _ context.Context, req *milvuspb.DescribeCollectionRequest) (*milvuspb.DescribeCollectionResponse, error) {
			described = append(described, req)
			switch {
			case req.GetCollectionName() == "docs" || req.GetCollectionID() == 100:
				return &milvuspb.DescribeCollectionResponse{Status: merr.Success(), CollectionName: "docs", CollectionID: 100}, nil
			case req.GetCollectionID() == 999:
				return nil, errors.New("rpc failed")
			case req.GetCollectionName() == "partial":
				// a failed entry that already names a collection keeps it
				return &milvuspb.DescribeCollectionResponse{
					Status:         merr.Status(merr.WrapErrCollectionNotFound("other")),
					CollectionName: "other",
				}, nil
			default:
				return &milvuspb.DescribeCollectionResponse{Status: merr.Status(merr.WrapErrCollectionNotFound(req.GetCollectionID()))}, nil
			}
		}).Build()
	defer mockDescribe.UnPatch()

	t.Run("by ID", func(t *testing.T) {
		described = nil
		resp, err := node.BatchDescribeCollection(ctx, &milvuspb.BatchDescribeCollectionRequest{
			DbName:       "db1",
			CollectionID: []int64{100, 200},
		})
		require.NoError(t, err)
		require.NoError(t, merr.Error(resp.GetStatus()))
		require.Len(t, resp.GetResponses(), 2)
		assert.NoError(t, merr.Error(resp.GetResponses()[0].GetStatus()))
		assert.Equal(t, "docs", resp.GetResponses()[0].GetCollectionName())
		// One missing collection does not fail the others, and is reported
		// under the ID it was requested by.
		assert.ErrorIs(t, merr.Error(resp.GetResponses()[1].GetStatus()), merr.ErrCollectionNotFound)
		assert.Equal(t, int64(200), resp.GetResponses()[1].GetCollectionID())

		require.Len(t, described, 2)
		for i, id := range []int64{100, 200} {
			assert.Equal(t, "db1", described[i].GetDbName())
			assert.Equal(t, id, described[i].GetCollectionID())
			assert.Empty(t, described[i].GetCollectionName())
		}
	})

	t.Run("by name", func(t *testing.T) {
		described = nil
		resp, err := node.BatchDescribeCollection(ctx, &milvuspb.BatchDescribeCollectionRequest{
			DbName:         "db1",
			CollectionName: []string{"docs"},
		})
		require.NoError(t, err)
		require.NoError(t, merr.Error(resp.GetStatus()))
		require.Len(t, resp.GetResponses(), 1)
		assert.Equal(t, int64(100), resp.GetResponses()[0].GetCollectionID())
		require.Len(t, described, 1)
		assert.Equal(t, "docs", described[0].GetCollectionName())
		assert.Zero(t, described[0].GetCollectionID())
	})

	t.Run("a missing name is reported under that name", func(t *testing.T) {
		resp, err := node.BatchDescribeCollection(ctx, &milvuspb.BatchDescribeCollectionRequest{
			CollectionName: []string{"missing", "partial"},
		})
		require.NoError(t, err)
		require.Len(t, resp.GetResponses(), 2)
		assert.ErrorIs(t, merr.Error(resp.GetResponses()[0].GetStatus()), merr.ErrCollectionNotFound)
		assert.Equal(t, "missing", resp.GetResponses()[0].GetCollectionName())
		assert.Equal(t, "other", resp.GetResponses()[1].GetCollectionName())
	})

	t.Run("a failed describe is reported under its ID", func(t *testing.T) {
		resp, err := node.BatchDescribeCollection(ctx, &milvuspb.BatchDescribeCollectionRequest{
			CollectionID: []int64{999},
		})
		require.NoError(t, err)
		require.Len(t, resp.GetResponses(), 1)
		assert.Error(t, merr.Error(resp.GetResponses()[0].GetStatus()))
		assert.Equal(t, int64(999), resp.GetResponses()[0].GetCollectionID())
	})

	t.Run("neither names nor IDs", func(t *testing.T) {
		resp, err := node.BatchDescribeCollection(ctx, &milvuspb.BatchDescribeCollectionRequest{DbName: "db1"})
		require.NoError(t, err)
		assert.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrParameterMissing)
	})

	t.Run("names take precedence over IDs", func(t *testing.T) {
		described = nil
		resp, err := node.BatchDescribeCollection(ctx, &milvuspb.BatchDescribeCollectionRequest{
			CollectionName: []string{"docs"},
			CollectionID:   []int64{200},
		})
		require.NoError(t, err)
		require.NoError(t, merr.Error(resp.GetStatus()))
		require.Len(t, resp.GetResponses(), 1)
		assert.NoError(t, merr.Error(resp.GetResponses()[0].GetStatus()))
		require.Len(t, described, 1)
		assert.Equal(t, "docs", described[0].GetCollectionName())
		assert.Zero(t, described[0].GetCollectionID())
	})
}

func TestProxy_AllocTimestamp(t *testing.T) {
	t.Run("proxy unhealthy", func(t *testing.T) {
		node := &Proxy{}
		node.UpdateStateCode(commonpb.StateCode_Abnormal)

		resp, err := node.AllocTimestamp(context.TODO(), nil)
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("success", func(t *testing.T) {
		node := &Proxy{}
		node.UpdateStateCode(commonpb.StateCode_Healthy)

		node.tsoAllocator = &timestampAllocator{
			tso: newMockTimestampAllocatorInterface(),
		}

		resp, err := node.AllocTimestamp(context.TODO(), nil)
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("failed", func(t *testing.T) {
		m := newMockTimestampAllocator(t)
		m.On("AllocTimestamp",
			mock.Anything,
			mock.Anything,
		).Return(&rootcoordpb.AllocTimestampResponse{
			Status: &commonpb.Status{
				ErrorCode: commonpb.ErrorCode_UnexpectedError,
				Reason:    "failed",
			},
			Timestamp: 20230518,
			Count:     1,
		}, nil)

		alloc, _ := newTimestampAllocator(m, 199)
		node := Proxy{
			tsoAllocator: alloc,
		}
		node.UpdateStateCode(commonpb.StateCode_Healthy)

		resp, err := node.AllocTimestamp(context.TODO(), nil)
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_UnexpectedError, resp.GetStatus().GetErrorCode())
	})
}

func TestProxy_Delete(t *testing.T) {
	metacache.MockWriteSchemaForTest(t)
	collectionName := "test_delete"
	collectionID := int64(111)
	partitionName := "default"
	partitionID := int64(222)
	channels := []string{"test_vchannel"}
	dbName := "test_1"
	collSchema := &schemapb.CollectionSchema{
		Name:        collectionName,
		Description: "",
		AutoID:      false,
		Fields: []*schemapb.FieldSchema{
			{
				FieldID:      common.StartOfUserFieldID,
				Name:         "pk",
				IsPrimaryKey: true,
				DataType:     schemapb.DataType_Int64,
			},
			{
				FieldID:      common.StartOfUserFieldID + 1,
				Name:         "non_pk",
				IsPrimaryKey: false,
				DataType:     schemapb.DataType_Int64,
			},
		},
	}
	schema := mustNewSchemaInfo(collSchema)
	basicInfo := &collectionInfo{
		CollID:    collectionID,
		Schema:    schema,
		VChannels: channels,
	}
	paramtable.Init()

	t.Run("report only successful delete", func(t *testing.T) {
		streaming.SetupNoopWALForTest()
		oldRateCollector := rateCol
		var err error
		rateCol, err = ratelimitutil.NewRateCollector(ratelimitutil.DefaultWindow, ratelimitutil.DefaultGranularity, false)
		require.NoError(t, err)
		t.Cleanup(func() { rateCol = oldRateCollector })
		oldReporter := extension.RequestUsageReporter()
		reporter := &queryUsageReporter{}
		extension.SetRequestUsageReporter(reporter)
		t.Cleanup(func() { extension.SetRequestUsageReporter(oldReporter) })

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		req := &milvuspb.DeleteRequest{
			CollectionName: collectionName,
			DbName:         dbName,
			PartitionName:  partitionName,
			Expr:           "pk in [1, 2, 3]",
		}
		cache := NewMockCache(t)
		cache.EXPECT().GetDatabaseInfo(mock.Anything, mock.Anything).Return(&databaseInfo{DBID: 0}, nil)
		cache.On("GetCollectionID",
			mock.Anything, // context.Context
			mock.AnythingOfType("string"),
			mock.AnythingOfType("string"),
		).Return(collectionID, nil)
		cache.On("GetCollectionSchema",
			mock.Anything, // context.Context
			mock.AnythingOfType("string"),
			mock.AnythingOfType("string"),
		).Return(schema, nil)
		cache.On("GetPartitionID",
			mock.Anything, // context.Context
			mock.AnythingOfType("string"),
			mock.AnythingOfType("string"),
			mock.AnythingOfType("string"),
		).Return(partitionID, nil)
		cache.On("GetCollectionInfo", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(basicInfo, nil)
		streaming.ExpectErrorOnce(errors.New("mock error"))
		rc := mocks.NewMockRootCoordClient(t)
		// The delete reuses the cached channels and reaches message repacking,
		// which allocates message IDs before the WAL append fails.
		rc.EXPECT().AllocID(mock.Anything, mock.Anything).Return(&rootcoordpb.AllocIDResponse{
			Status: merr.Success(),
			ID:     1,
			Count:  1000,
		}, nil).Maybe()
		tsoAllocator := &mockTsoAllocator{}
		idAllocator, err := allocator.NewIDAllocator(ctx, rc, 0)
		assert.NoError(t, err)
		assert.NoError(t, idAllocator.Start())
		defer idAllocator.Close()

		queue, err := scheduler.NewTaskScheduler(ctx, tsoAllocator)
		assert.NoError(t, err)
		queue.Start()
		defer queue.Close()

		node := &Proxy{metaCache: cache, rowIDAllocator: idAllocator, sched: queue}
		node.UpdateStateCode(commonpb.StateCode_Healthy)
		resp, err := node.Delete(ctx, req)
		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
		require.Empty(t, reporter.reports)

		resp, err = node.Delete(ctx, req)
		require.NoError(t, err)
		require.NoError(t, merr.Error(resp.GetStatus()))
		require.Len(t, reporter.reports, 1)
		report := reporter.reports[0].(map[string]any)
		require.Equal(t, hookutil.OpTypeDelete, report[hookutil.OpTypeKey])
		require.EqualValues(t, 24, report[hookutil.WriteBytesKey])
		require.NotContains(t, report, hookutil.BytesKey)
	})
}

func TestProxy_ImportV2(t *testing.T) {
	metacache.MockWriteSchemaForTest(t)
	ctx := context.Background()
	mockErr := errors.New("mock error")

	t.Run("ImportV2", func(t *testing.T) {
		// server is not healthy
		node := &Proxy{}
		node.UpdateStateCode(commonpb.StateCode_Abnormal)
		rsp, err := node.ImportV2(ctx, nil)
		assert.NoError(t, err)
		assert.NotEqual(t, int32(0), rsp.GetStatus().GetCode())
		node.UpdateStateCode(commonpb.StateCode_Healthy)

		factory := dependency.NewDefaultFactory(true)
		node, err = NewProxy(ctx, factory)
		assert.NoError(t, err)
		node.UpdateStateCode(commonpb.StateCode_Healthy)
		node.tsoAllocator = &timestampAllocator{
			tso: newMockTimestampAllocatorInterface(),
		}
		scheduler, err := scheduler.NewTaskScheduler(ctx, node.tsoAllocator)
		assert.NoError(t, err)
		node.sched = scheduler
		err = node.sched.Start()
		assert.NoError(t, err)
		chMgr := channelmgr.NewMockChannelsMgr(t)
		node.chMgr = chMgr

		// no such collection
		// checkExternalCollectionBlockedForWrite skips error when GetCollectionSchema fails,
		// so task will be enqueued and PreExecute will call GetCollectionID which returns error.
		mc := NewMockCache(t)
		mc.EXPECT().GetCollectionSchema(mock.Anything, mock.Anything, mock.Anything).Return(nil, mockErr).Once()
		mc.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(0, mockErr)
		node.setMetaCache(mc)
		rsp, err = node.ImportV2(ctx, &internalpb.ImportRequest{CollectionName: "aaa"})
		assert.NoError(t, err)
		assert.NotEqual(t, int32(0), rsp.GetStatus().GetCode())

		// get collection info failed in PreExecute
		mc = NewMockCache(t)
		// checkExternalCollectionBlockedForWrite skips error, task enqueued.
		// PreExecute calls GetCollectionID (succeeds), then GetCollectionInfo (fails).
		mc.EXPECT().GetCollectionSchema(mock.Anything, mock.Anything, mock.Anything).Return(nil, mockErr).Once()
		mc.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(0, nil)
		mc.EXPECT().GetCollectionInfo(mock.Anything, mock.Anything, mock.Anything, int64(0)).Return(nil, mockErr).Once()
		node.setMetaCache(mc)
		rsp, err = node.ImportV2(ctx, &internalpb.ImportRequest{CollectionName: "aaa"})
		assert.NoError(t, err)
		assert.NotEqual(t, int32(0), rsp.GetStatus().GetCode())

		// schema has no fields
		mc = NewMockCache(t)
		mc.EXPECT().GetCollectionInfo(mock.Anything, mock.Anything, mock.Anything, int64(0)).Return(&collectionInfo{
			Schema: &schemaInfo{CollectionSchema: &schemapb.CollectionSchema{}},
		}, nil).Once()
		mc.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(0, nil)
		mc.EXPECT().GetCollectionSchema(mock.Anything, mock.Anything, mock.Anything).Return(&schemaInfo{
			CollectionSchema: &schemapb.CollectionSchema{},
		}, nil).Once()
		node.setMetaCache(mc)
		rsp, err = node.ImportV2(ctx, &internalpb.ImportRequest{CollectionName: "aaa"})
		assert.NoError(t, err)
		assert.NotEqual(t, int32(0), rsp.GetStatus().GetCode())

		// get channel failed
		mc = NewMockCache(t)
		mc.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(0, nil)
		mc.EXPECT().GetCollectionSchema(mock.Anything, mock.Anything, mock.Anything).Return(&schemaInfo{
			CollectionSchema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
				{IsPartitionKey: true},
			}},
		}, nil)
		mc.EXPECT().GetCollectionInfo(mock.Anything, mock.Anything, mock.Anything, int64(0)).Return(&collectionInfo{
			Schema: &schemaInfo{CollectionSchema: &schemapb.CollectionSchema{
				Name: "aaa", Fields: []*schemapb.FieldSchema{{IsPartitionKey: true}},
			}},
		}, nil)
		node.setMetaCache(mc)
		chMgr.EXPECT().GetVChannels(mock.Anything).Return(nil, mockErr).Once()
		rsp, err = node.ImportV2(ctx, &internalpb.ImportRequest{CollectionName: "aaa"})
		assert.NoError(t, err)
		assert.NotEqual(t, int32(0), rsp.GetStatus().GetCode())

		// set partition name and with partition key
		chMgr = channelmgr.NewMockChannelsMgr(t)
		chMgr.EXPECT().GetVChannels(mock.Anything).Return([]string{"ch0"}, nil)
		node.chMgr = chMgr
		rsp, err = node.ImportV2(ctx, &internalpb.ImportRequest{CollectionName: "aaa", PartitionName: "bbb"})
		assert.NoError(t, err)
		assert.NotEqual(t, int32(0), rsp.GetStatus().GetCode())

		// get partitions failed
		mc = NewMockCache(t)
		mc.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(0, nil)
		mc.EXPECT().GetCollectionSchema(mock.Anything, mock.Anything, mock.Anything).Return(&schemaInfo{
			CollectionSchema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
				{IsPartitionKey: true},
			}},
		}, nil)
		mc.EXPECT().GetCollectionInfo(mock.Anything, mock.Anything, mock.Anything, int64(0)).Return(&collectionInfo{
			Schema: &schemaInfo{CollectionSchema: &schemapb.CollectionSchema{
				Name: "aaa", Fields: []*schemapb.FieldSchema{{IsPartitionKey: true}},
			}},
		}, nil)
		mc.EXPECT().GetPartitions(mock.Anything, mock.Anything, mock.Anything).Return(nil, mockErr)
		node.setMetaCache(mc)
		rsp, err = node.ImportV2(ctx, &internalpb.ImportRequest{CollectionName: "aaa"})
		assert.NoError(t, err)
		assert.NotEqual(t, int32(0), rsp.GetStatus().GetCode())

		// get partitionID failed
		mc = NewMockCache(t)
		mc.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(0, nil)
		mc.EXPECT().GetCollectionSchema(mock.Anything, mock.Anything, mock.Anything).Return(&schemaInfo{
			CollectionSchema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 1}}},
		}, nil)
		mc.EXPECT().GetCollectionInfo(mock.Anything, mock.Anything, mock.Anything, int64(0)).Return(&collectionInfo{
			Schema: &schemaInfo{CollectionSchema: &schemapb.CollectionSchema{
				Name: "aaa", Fields: []*schemapb.FieldSchema{{FieldID: 1}},
			}},
		}, nil)
		mc.EXPECT().GetPartitionID(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(0, mockErr)
		node.setMetaCache(mc)
		rsp, err = node.ImportV2(ctx, &internalpb.ImportRequest{CollectionName: "aaa", PartitionName: "bbb"})
		assert.NoError(t, err)
		assert.NotEqual(t, int32(0), rsp.GetStatus().GetCode())

		// no file
		mc = NewMockCache(t)
		mc.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(0, nil)
		mc.EXPECT().GetCollectionSchema(mock.Anything, mock.Anything, mock.Anything).Return(&schemaInfo{
			CollectionSchema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 1}}},
		}, nil)
		mc.EXPECT().GetCollectionInfo(mock.Anything, mock.Anything, mock.Anything, int64(0)).Return(&collectionInfo{
			Schema: &schemaInfo{CollectionSchema: &schemapb.CollectionSchema{
				Name: "aaa", Fields: []*schemapb.FieldSchema{{FieldID: 1}},
			}},
		}, nil)
		mc.EXPECT().GetPartitionID(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(0, nil)
		node.setMetaCache(mc)
		rsp, err = node.ImportV2(ctx, &internalpb.ImportRequest{CollectionName: "aaa", PartitionName: "bbb"})
		assert.NoError(t, err)
		assert.NotEqual(t, int32(0), rsp.GetStatus().GetCode())

		// illegal file type
		rsp, err = node.ImportV2(ctx, &internalpb.ImportRequest{
			CollectionName: "aaa",
			PartitionName:  "bbb",
			Files: []*internalpb.ImportFile{{
				Id:    1,
				Paths: []string{"a.cpp"},
			}},
		})
		assert.NoError(t, err)
		assert.NotEqual(t, int32(0), rsp.GetStatus().GetCode())

		// normal case
		mc = NewMockCache(t)
		mc.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(0, nil)
		mc.EXPECT().GetCollectionSchema(mock.Anything, mock.Anything, mock.Anything).Return(&schemaInfo{
			CollectionSchema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 1}}},
		}, nil)
		mc.EXPECT().GetCollectionInfo(mock.Anything, mock.Anything, mock.Anything, int64(0)).Return(&collectionInfo{
			Schema: &schemaInfo{CollectionSchema: &schemapb.CollectionSchema{
				Name: "aaa", Fields: []*schemapb.FieldSchema{{FieldID: 1}},
			}},
		}, nil)
		mc.EXPECT().GetPartitionID(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(int64(1), nil)
		mc.EXPECT().GetDatabaseInfo(mock.Anything, mock.Anything).Return(&databaseInfo{
			DBID: 1,
		}, nil)
		node.setMetaCache(mc)

		mixCoord := mocks.NewMockMixCoordClient(t)
		mixCoord.EXPECT().ImportV2(mock.Anything, mock.Anything).Return(&internalpb.ImportResponse{
			Status: &commonpb.Status{ErrorCode: commonpb.ErrorCode_Success},
			JobID:  "123456789",
		}, nil)
		node.mixCoord = mixCoord

		rsp, err = node.ImportV2(ctx, &internalpb.ImportRequest{
			CollectionName: "aaa",
			Files: []*internalpb.ImportFile{{
				Id:    1,
				Paths: []string{"a.json"},
			}},
		})
		assert.NoError(t, err)
		assert.Equal(t, int32(0), rsp.GetStatus().GetCode())
		assert.Equal(t, "123456789", rsp.GetJobID())
	})

	// The key travels to DataCoord in the gRPC metadata, so what the proxy owes the
	// hop is a context that still carries it when the coordinator client is called:
	// that is what the client interceptor copies onto the outgoing call. It survives
	// the scheduler queue, which runs the task on a context derived from this one.
	t.Run("ImportV2 hands datacoord a context still carrying the idempotency key", func(t *testing.T) {
		factory := dependency.NewDefaultFactory(true)
		node, err := NewProxy(ctx, factory)
		assert.NoError(t, err)
		node.UpdateStateCode(commonpb.StateCode_Healthy)
		node.tsoAllocator = &timestampAllocator{
			tso: newMockTimestampAllocatorInterface(),
		}
		sched, err := scheduler.NewTaskScheduler(ctx, node.tsoAllocator)
		assert.NoError(t, err)
		node.sched = sched
		assert.NoError(t, node.sched.Start())
		defer node.sched.Close()
		chMgr := channelmgr.NewMockChannelsMgr(t)
		chMgr.EXPECT().GetVChannels(mock.Anything).Return([]string{"ch0"}, nil)
		node.chMgr = chMgr

		mc := NewMockCache(t)
		mc.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(0, nil)
		mc.EXPECT().GetCollectionSchema(mock.Anything, mock.Anything, mock.Anything).Return(&schemaInfo{
			CollectionSchema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 1}}},
		}, nil)
		mc.EXPECT().GetCollectionInfo(mock.Anything, mock.Anything, mock.Anything, int64(0)).Return(&collectionInfo{
			Schema: &schemaInfo{CollectionSchema: &schemapb.CollectionSchema{
				Name: "aaa", Fields: []*schemapb.FieldSchema{{FieldID: 1}},
			}},
		}, nil)
		mc.EXPECT().GetPartitionID(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(int64(1), nil)
		mc.EXPECT().GetDatabaseInfo(mock.Anything, mock.Anything).Return(&databaseInfo{DBID: 1}, nil)
		node.setMetaCache(mc)

		capturedKey := make(chan string, 1)
		mixCoord := mocks.NewMockMixCoordClient(t)
		mixCoord.EXPECT().ImportV2(mock.Anything, mock.Anything).RunAndReturn(
			func(ctx context.Context, req *internalpb.ImportRequestInternal, opts ...grpc.CallOption) (*internalpb.ImportResponse, error) {
				capturedKey <- interceptor.IdempotencyKeyFromContext(ctx)
				return &internalpb.ImportResponse{
					Status: &commonpb.Status{ErrorCode: commonpb.ErrorCode_Success},
					JobID:  "123456789",
				}, nil
			})
		node.mixCoord = mixCoord

		mdCtx := metadata.NewIncomingContext(ctx, metadata.Pairs(util.HeaderIdempotencyKey, "run-1-batch-1"))
		rsp, err := node.ImportV2(mdCtx, &internalpb.ImportRequest{
			CollectionName: "aaa",
			Files: []*internalpb.ImportFile{{
				Id:    1,
				Paths: []string{"a.json"},
			}},
		})
		assert.NoError(t, err)
		assert.Equal(t, int32(0), rsp.GetStatus().GetCode())
		select {
		case key := <-capturedKey:
			assert.Equal(t, "run-1-batch-1", key)
		default:
			t.Fatal("mixCoord.ImportV2 was never called")
		}
	})

	t.Run("GetImportProgress", func(t *testing.T) {
		// server is not healthy
		node := &Proxy{}
		node.UpdateStateCode(commonpb.StateCode_Abnormal)
		rsp, err := node.GetImportProgress(ctx, nil)
		assert.NoError(t, err)
		assert.NotEqual(t, int32(0), rsp.GetStatus().GetCode())
		node.UpdateStateCode(commonpb.StateCode_Healthy)

		// normal case
		mixCoord := mocks.NewMockMixCoordClient(t)
		mixCoord.EXPECT().GetImportProgress(mock.Anything, mock.Anything).Return(&internalpb.GetImportProgressResponse{
			Status:            merr.Success(),
			State:             internalpb.ImportJobState_Completed,
			Progress:          100,
			LogicalWriteBytes: 4096,
		}, nil)
		node.mixCoord = mixCoord
		rsp, err = node.GetImportProgress(ctx, &internalpb.GetImportProgressRequest{})
		assert.NoError(t, err)
		assert.Equal(t, int32(0), rsp.GetStatus().GetCode())
		assert.Equal(t, int64(4096), rsp.GetLogicalWriteBytes())
	})

	t.Run("ListImports", func(t *testing.T) {
		// server is not healthy
		node := &Proxy{}
		node.UpdateStateCode(commonpb.StateCode_Abnormal)
		rsp, err := node.ListImports(ctx, nil)
		assert.NoError(t, err)
		assert.NotEqual(t, int32(0), rsp.GetStatus().GetCode())
		node.UpdateStateCode(commonpb.StateCode_Healthy)

		// normal case
		mc := NewMockCache(t)
		mc.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(0, nil)
		node.setMetaCache(mc)
		mixCoord := mocks.NewMockMixCoordClient(t)
		mixCoord.EXPECT().ListImports(mock.Anything, mock.Anything).Return(&internalpb.ListImportsResponse{Status: merr.Success()}, nil)
		node.mixCoord = mixCoord
		rsp, err = node.ListImports(ctx, &internalpb.ListImportsRequest{
			CollectionName: "col",
		})
		assert.NoError(t, err)
		assert.Equal(t, int32(0), rsp.GetStatus().GetCode())
	})
}

func TestGetCollectionRateSubLabel(t *testing.T) {
	d := "db1"
	collectionName := "test1"

	t.Run("normal", func(t *testing.T) {
		subLabel := GetCollectionRateSubLabel(&milvuspb.QueryRequest{
			DbName:         d,
			CollectionName: collectionName,
		})
		assert.Equal(t, ratelimitutil.GetCollectionSubLabel(d, collectionName), subLabel)
	})

	t.Run("fail", func(t *testing.T) {
		{
			subLabel := GetCollectionRateSubLabel(&milvuspb.QueryRequest{
				DbName:         "",
				CollectionName: collectionName,
			})
			assert.Equal(t, "", subLabel)
		}
		{
			subLabel := GetCollectionRateSubLabel(&milvuspb.QueryRequest{
				DbName:         d,
				CollectionName: "",
			})
			assert.Equal(t, "", subLabel)
		}
	})
}

func TestProxy_InvalidateShardLeaderCache(t *testing.T) {
	t.Run("proxy unhealthy", func(t *testing.T) {
		node := &Proxy{}
		node.UpdateStateCode(commonpb.StateCode_Abnormal)

		resp, err := node.InvalidateShardLeaderCache(context.TODO(), nil)
		assert.NoError(t, err)
		assert.False(t, merr.Ok(resp))
	})

	t.Run("success", func(t *testing.T) {
		node := &Proxy{}
		node.UpdateStateCode(commonpb.StateCode_Healthy)

		// set expectations

		resp, err := node.InvalidateShardLeaderCache(context.TODO(), &proxypb.InvalidateShardLeaderCacheRequest{})
		assert.NoError(t, err)
		assert.True(t, merr.Ok(resp))
	})
}

func TestRegisterRestRouter(t *testing.T) {
	gin.SetMode(gin.TestMode)
	router := gin.New()

	mixc := mocks.NewMockMixCoordClient(t)
	mixc.EXPECT().GetMetrics(mock.Anything, mock.Anything).Return(nil, errors.New("error"))

	proxy := &Proxy{
		mixCoord: mixc,
	}
	proxy.RegisterRestRouter(router)

	tests := []struct {
		path       string
		statusCode int
	}{
		{path: mhttp.QCTargetPath, statusCode: http.StatusInternalServerError},
		{path: mhttp.QCDistPath, statusCode: http.StatusInternalServerError},
		{path: mhttp.QCAllTasksPath, statusCode: http.StatusInternalServerError},
		{path: mhttp.DNSyncTasksPath, statusCode: http.StatusInternalServerError},
		{path: mhttp.DCCompactionTasksPath, statusCode: http.StatusInternalServerError},
		{path: mhttp.DCImportTasksPath, statusCode: http.StatusInternalServerError},
		{path: mhttp.DCBuildIndexTasksPath, statusCode: http.StatusInternalServerError},
		{path: mhttp.DNSyncTasksPath, statusCode: http.StatusInternalServerError},
	}

	for _, tt := range tests {
		t.Run(tt.path, func(t *testing.T) {
			req, _ := http.NewRequest("GET", tt.path, nil)
			w := httptest.NewRecorder()
			router.ServeHTTP(w, req)
			assert.Equal(t, tt.statusCode, w.Code)
		})
	}
}

func TestRunAnalyzer(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()

	p := &Proxy{}

	t.Run("run analyzer err with node not healthy", func(t *testing.T) {
		p.UpdateStateCode(commonpb.StateCode_Abnormal)
		resp, err := p.RunAnalyzer(context.Background(), &milvuspb.RunAnalyzerRequest{
			Placeholder: [][]byte{[]byte("test doc")},
		})
		require.NoError(t, err)
		require.Error(t, merr.Error(resp.GetStatus()))
	})

	p.UpdateStateCode(commonpb.StateCode_Healthy)
	for _, fail := range []bool{false, true} {
		mockey.PatchConvey(fmt.Sprintf("inline analyzer on SN, fail=%v", fail), t, func() {
			mockStreamingAnalyzerClient()
			var rpcErr error
			if fail {
				rpcErr = merr.ErrServiceUnavailable
			}
			called := mockey.Mock((*analyzerTestClient).RunAnalyzer).To(func(_ *analyzerTestClient, _ context.Context, req *streamingpb.StreamingNodeRunAnalyzerRequest) (*streamingpb.StreamingNodeRunAnalyzerResponse, error) {
				require.NotNil(t, req.GetInlineAnalyzer())
				require.Nil(t, req.GetFieldAnalyzer())
				return &streamingpb.StreamingNodeRunAnalyzerResponse{Status: merr.Success()}, rpcErr
			}).Build()
			resp, err := p.RunAnalyzer(context.Background(), &milvuspb.RunAnalyzerRequest{Placeholder: [][]byte{[]byte("test doc")}})
			require.NoError(t, err)
			if fail {
				require.Error(t, merr.Error(resp.GetStatus()))
			} else {
				require.NoError(t, merr.Error(resp.GetStatus()))
			}
			require.Equal(t, 1, called.Times())
		})
	}

	mockey.PatchConvey("inline analyzer status is forwarded unchanged", t, func() {
		mockStreamingAnalyzerClient()
		status := merr.Status(merr.WrapErrParameterInvalidMsg("unknown tokenizer"))
		status.Detail = "analyzer detail"
		status.ExtraInfo["analyzer"] = "original"
		call := mockey.Mock((*analyzerTestClient).RunAnalyzer).Return(&streamingpb.StreamingNodeRunAnalyzerResponse{Status: status}, nil).Build()
		resp, err := p.RunAnalyzer(ctx, &milvuspb.RunAnalyzerRequest{Placeholder: [][]byte{[]byte("hello")}})
		require.NoError(t, err)
		require.Same(t, status, resp.GetStatus())
		require.Equal(t, 1, call.Times())
	})
}

func Test_GetSegmentsInfo(t *testing.T) {
	t.Run("normal case", func(t *testing.T) {
		mockMixCoord := mocks.NewMockMixCoordClient(t)
		mockMixCoord.EXPECT().GetSegmentInfo(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, request *datapb.GetSegmentInfoRequest, opts ...grpc.CallOption) (*datapb.GetSegmentInfoResponse, error) {
			segmentInfos := make([]*datapb.SegmentInfo, 0)
			for _, segID := range request.SegmentIDs {
				segmentInfos = append(segmentInfos, &datapb.SegmentInfo{
					ID:            segID,
					CollectionID:  1,
					PartitionID:   2,
					InsertChannel: "ch-1",
					NumOfRows:     1024,
					State:         commonpb.SegmentState_Flushed,
					MaxRowNum:     65535,
					Binlogs: []*datapb.FieldBinlog{
						{
							FieldID: 0,
							Binlogs: []*datapb.Binlog{
								{
									LogID: 1,
								},
								{
									LogID: 5,
								},
							},
						},
						{
							FieldID: 1,
							Binlogs: []*datapb.Binlog{
								{
									LogID: 2,
								},
								{
									LogID: 6,
								},
							},
						},
						{
							FieldID: 100,
							Binlogs: []*datapb.Binlog{
								{
									LogID: 3,
								},
								{
									LogID: 7,
								},
							},
						},
						{
							FieldID: 101,
							Binlogs: []*datapb.Binlog{
								{
									LogID: 4,
								},
								{
									LogID: 8,
								},
							},
						},
					},
					Statslogs: nil,
					Deltalogs: nil,
					Level:     datapb.SegmentLevel_L1,
					IsSorted:  true,
				})
			}

			return &datapb.GetSegmentInfoResponse{
				Status: merr.Success(),
				Infos:  segmentInfos,
			}, nil
		})

		ctx := context.Background()
		p := &Proxy{
			ctx:      ctx,
			mixCoord: mockMixCoord,
		}
		p.UpdateStateCode(commonpb.StateCode_Healthy)

		resp, err := p.GetSegmentsInfo(ctx, &internalpb.GetSegmentsInfoRequest{
			CollectionID: 1,
			SegmentIDs:   []int64{4, 5, 6},
		})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.Status.GetErrorCode())
		assert.Equal(t, 3, len(resp.GetSegmentInfos()))
		assert.Equal(t, 4, len(resp.GetSegmentInfos()[0].GetInsertLogs()))
		assert.Equal(t, int64(1), resp.GetSegmentInfos()[0].GetCollectionID())
		assert.Equal(t, int64(2), resp.GetSegmentInfos()[0].GetPartitionID())
		assert.Equal(t, "ch-1", resp.GetSegmentInfos()[0].GetVChannel())
		assert.ElementsMatch(t, []int64{1, 5}, resp.GetSegmentInfos()[0].GetInsertLogs()[0].GetLogIDs())
		assert.ElementsMatch(t, []int64{2, 6}, resp.GetSegmentInfos()[0].GetInsertLogs()[1].GetLogIDs())
		assert.ElementsMatch(t, []int64{3, 7}, resp.GetSegmentInfos()[0].GetInsertLogs()[2].GetLogIDs())
		assert.ElementsMatch(t, []int64{4, 8}, resp.GetSegmentInfos()[0].GetInsertLogs()[3].GetLogIDs())
	})
}

func Test_GetPersistentSegmentInfoWithStates(t *testing.T) {
	mockCache := NewMockCache(t)
	mockCache.EXPECT().GetCollectionID(mock.Anything, "db", "collection").Return(int64(1), nil)
	mockMixCoord := mocks.NewMockMixCoordClient(t)
	mockMixCoord.EXPECT().GetSegmentsByStates(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, request *datapb.GetSegmentsByStatesRequest, opts ...grpc.CallOption) (*datapb.GetSegmentsByStatesResponse, error) {
		require.Equal(t, int64(1), request.GetCollectionID())
		require.Equal(t, int64(-1), request.GetPartitionID())
		require.ElementsMatch(t, []commonpb.SegmentState{commonpb.SegmentState_Growing, commonpb.SegmentState_Dropped}, request.GetStates())
		return &datapb.GetSegmentsByStatesResponse{
			Status:   merr.Success(),
			Segments: []int64{10},
		}, nil
	})
	mockMixCoord.EXPECT().GetSegmentInfo(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, request *datapb.GetSegmentInfoRequest, opts ...grpc.CallOption) (*datapb.GetSegmentInfoResponse, error) {
		require.True(t, request.GetIncludeUnHealthy())
		return &datapb.GetSegmentInfoResponse{
			Status: merr.Success(),
			Infos: []*datapb.SegmentInfo{
				{
					ID:             10,
					CollectionID:   1,
					PartitionID:    2,
					InsertChannel:  "ch-1",
					State:          commonpb.SegmentState_Dropped,
					CompactionFrom: []int64{7, 8},
				},
			},
		}, nil
	})

	proxy := &Proxy{mixCoord: mockMixCoord, metaCache: mockCache}
	proxy.UpdateStateCode(commonpb.StateCode_Healthy)
	resp, err := proxy.GetPersistentSegmentInfo(context.Background(), &milvuspb.GetPersistentSegmentInfoRequest{
		DbName:         "db",
		CollectionName: "collection",
		States:         []commonpb.SegmentState{commonpb.SegmentState_Growing, commonpb.SegmentState_Dropped},
	})
	require.NoError(t, err)
	require.NoError(t, merr.Error(resp.GetStatus()))
	require.Len(t, resp.GetInfos(), 1)
	require.Equal(t, "ch-1", resp.GetInfos()[0].GetInsertChannel())
	require.Equal(t, []int64{7, 8}, resp.GetInfos()[0].GetCompactionFrom())
}

func Test_GetCompactionPlansDatabaseHeaderRouting(t *testing.T) {
	cache := NewMockCache(t)
	// Both databases contain the same collection name, with different IDs.
	cache.EXPECT().GetCollectionID(mock.Anything, "dbA", "collection").Return(int64(101), nil)
	cache.EXPECT().GetCollectionID(mock.Anything, "default", "collection").Return(int64(202), nil)
	coord := mocks.NewMockMixCoordClient(t)
	coord.EXPECT().GetCompactionStateWithPlans(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.GetCompactionPlansRequest, opts ...grpc.CallOption) (*milvuspb.GetCompactionPlansResponse, error) {
		if req.GetDbName() == "dbA" {
			require.Equal(t, int64(101), req.GetCollectionId())
		} else {
			require.Equal(t, "default", req.GetDbName())
			require.Equal(t, int64(202), req.GetCollectionId())
		}
		return &milvuspb.GetCompactionPlansResponse{Status: merr.Success()}, nil
	})
	proxy := &Proxy{mixCoord: coord, metaCache: cache}
	proxy.UpdateStateCode(commonpb.StateCode_Healthy)
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(util.HeaderDBName, "dbA"))
	for _, bodyDB := range []string{"", "default"} {
		resp, err := DatabaseInterceptor()(ctx, &milvuspb.GetCompactionPlansRequest{CollectionName: "collection", DbName: bodyDB}, &grpc.UnaryServerInfo{}, func(ctx context.Context, req interface{}) (interface{}, error) {
			return proxy.GetCompactionStateWithPlans(ctx, req.(*milvuspb.GetCompactionPlansRequest))
		})
		require.NoError(t, err)
		require.NoError(t, merr.Error(resp.(*milvuspb.GetCompactionPlansResponse).GetStatus()))
	}
}

func Test_GetPersistentSegmentInfoFallbackFiltersChangedStates(t *testing.T) {
	for _, tc := range []struct {
		name   string
		states []commonpb.SegmentState
		want   []int64
	}{
		{"flushed", []commonpb.SegmentState{commonpb.SegmentState_Flushed}, []int64{2}},
		{"sealed_all_filtered", []commonpb.SegmentState{commonpb.SegmentState_Sealed}, []int64{}},
		{"dropped_history", []commonpb.SegmentState{commonpb.SegmentState_Dropped}, []int64{1}},
		{"default", nil, []int64{2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cache := NewMockCache(t)
			cache.EXPECT().GetCollectionID(mock.Anything, "db", "collection").Return(int64(1), nil)
			coord := mocks.NewMockMixCoordClient(t)
			coord.EXPECT().GetSegmentsByStates(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *datapb.GetSegmentsByStatesRequest, opts ...grpc.CallOption) (*datapb.GetSegmentsByStatesResponse, error) {
				states := tc.states
				if len(states) == 0 {
					states = []commonpb.SegmentState{commonpb.SegmentState_Flushing, commonpb.SegmentState_Flushed, commonpb.SegmentState_Sealed}
				}
				require.ElementsMatch(t, states, req.GetStates())
				return &datapb.GetSegmentsByStatesResponse{Status: merr.Success(), Segments: []int64{1, 2}}, nil
			})
			coord.EXPECT().GetSegmentInfo(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *datapb.GetSegmentInfoRequest, opts ...grpc.CallOption) (*datapb.GetSegmentInfoResponse, error) {
				includeDropped := tc.name == "dropped_history"
				require.Equal(t, includeDropped, req.GetIncludeUnHealthy())
				firstState := commonpb.SegmentState_Growing
				if includeDropped {
					firstState = commonpb.SegmentState_Dropped
				}
				return &datapb.GetSegmentInfoResponse{Status: merr.Success(), Infos: []*datapb.SegmentInfo{
					{ID: 1, State: firstState},
					{ID: 2, State: commonpb.SegmentState_Flushed},
				}}, nil
			})
			proxy := &Proxy{mixCoord: coord, metaCache: cache}
			proxy.UpdateStateCode(commonpb.StateCode_Healthy)
			resp, err := proxy.GetPersistentSegmentInfo(context.Background(), &milvuspb.GetPersistentSegmentInfoRequest{DbName: "db", CollectionName: "collection", States: tc.states})
			require.NoError(t, merr.CheckRPCCall(resp, err))
			ids := make([]int64, 0, len(resp.GetInfos()))
			for _, info := range resp.GetInfos() {
				require.NotNil(t, info)
				ids = append(ids, info.GetSegmentID())
			}
			require.Equal(t, tc.want, ids)
		})
	}
}

func Test_GetPersistentSegmentInfoCollectionNotFound(t *testing.T) {
	cache := NewMockCache(t)
	cache.EXPECT().GetCollectionID(mock.Anything, "db", "collection").Return(int64(1), nil)
	coord := mocks.NewMockMixCoordClient(t)
	coord.EXPECT().GetSegmentsByStates(mock.Anything, mock.Anything).Return(
		&datapb.GetSegmentsByStatesResponse{Status: merr.Status(merr.WrapErrCollectionNotFound(1))}, nil,
	)
	proxy := &Proxy{mixCoord: coord, metaCache: cache}
	proxy.UpdateStateCode(commonpb.StateCode_Healthy)

	resp, err := proxy.GetPersistentSegmentInfo(context.Background(), &milvuspb.GetPersistentSegmentInfoRequest{
		DbName: "db", CollectionName: "collection",
	})
	require.NoError(t, err)
	require.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrCollectionNotFound)
	require.Empty(t, resp.GetInfos())
}

func Test_GetPersistentSegmentInfoUsesInfosOfSelectedSegments(t *testing.T) {
	for _, tc := range []struct {
		name   string
		states []commonpb.SegmentState
		infos  []*milvuspb.PersistentSegmentInfo
		want   []int64
	}{
		{"default", nil, []*milvuspb.PersistentSegmentInfo{
			{SegmentID: 1, State: commonpb.SegmentState_Flushed, NumRows: 10, CompactionFrom: []int64{7, 8}},
			{SegmentID: 2, State: commonpb.SegmentState_Sealed, NumRows: 20},
		}, []int64{1, 2}},
		{"dropped_history", []commonpb.SegmentState{commonpb.SegmentState_Dropped}, []*milvuspb.PersistentSegmentInfo{
			{SegmentID: 3, State: commonpb.SegmentState_Dropped, NumRows: 30},
		}, []int64{3}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cache := NewMockCache(t)
			cache.EXPECT().GetCollectionID(mock.Anything, "db", "collection").Return(int64(1), nil)
			// No GetSegmentInfo expectation: a lookup by ID after the selection
			// fails the test. That lookup is what a concurrent drop used to break.
			coord := mocks.NewMockMixCoordClient(t)
			coord.EXPECT().GetSegmentsByStates(mock.Anything, mock.Anything).Return(
				&datapb.GetSegmentsByStatesResponse{Status: merr.Success(), Segments: tc.want, Infos: tc.infos}, nil,
			)
			proxy := &Proxy{mixCoord: coord, metaCache: cache}
			proxy.UpdateStateCode(commonpb.StateCode_Healthy)
			resp, err := proxy.GetPersistentSegmentInfo(context.Background(), &milvuspb.GetPersistentSegmentInfoRequest{
				DbName: "db", CollectionName: "collection", States: tc.states,
			})
			require.NoError(t, merr.CheckRPCCall(resp, err))
			require.Equal(t, tc.infos, resp.GetInfos())
		})
	}
}

// An older coordinator returns IDs only, so the proxy looks
// the details up by ID. That lookup keeps its previous contract.
func Test_GetPersistentSegmentInfoFallbackPreservesDroppedRaceError(t *testing.T) {
	for _, tc := range []struct {
		name   string
		states []commonpb.SegmentState
	}{
		{"default", nil},
		{"flushed", []commonpb.SegmentState{commonpb.SegmentState_Flushed}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cache := NewMockCache(t)
			cache.EXPECT().GetCollectionID(mock.Anything, "db", "collection").Return(int64(1), nil)
			coord := mocks.NewMockMixCoordClient(t)
			coord.EXPECT().GetSegmentsByStates(mock.Anything, mock.Anything).Return(
				&datapb.GetSegmentsByStatesResponse{Status: merr.Success(), Segments: []int64{10}}, nil,
			)
			coord.EXPECT().GetSegmentInfo(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *datapb.GetSegmentInfoRequest, opts ...grpc.CallOption) (*datapb.GetSegmentInfoResponse, error) {
				require.Equal(t, []int64{10}, req.GetSegmentIDs())
				require.False(t, req.GetIncludeUnHealthy())
				// The source was dropped after its ID was selected; DataCoord's
				// healthy-only lookup must remain visible as a retriable error.
				return &datapb.GetSegmentInfoResponse{Status: merr.Status(merr.WrapErrSegmentNotFound(10))}, nil
			})
			proxy := &Proxy{mixCoord: coord, metaCache: cache}
			proxy.UpdateStateCode(commonpb.StateCode_Healthy)
			resp, err := proxy.GetPersistentSegmentInfo(context.Background(), &milvuspb.GetPersistentSegmentInfoRequest{
				DbName: "db", CollectionName: "collection", States: tc.states,
			})
			require.NoError(t, err)
			require.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrSegmentNotFound)
			require.Empty(t, resp.GetInfos())
		})
	}
}

func TestProxy_AddFileResource(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		proxy := &Proxy{}
		proxy.UpdateStateCode(commonpb.StateCode_Healthy)
		proxy.mixCoord = NewMixCoordMock()

		req := &milvuspb.AddFileResourceRequest{
			Base: &commonpb.MsgBase{},
			Name: "test_resource",
			Path: "/path/to/resource",
		}

		resp, err := proxy.AddFileResource(context.Background(), req)
		assert.NoError(t, err)
		assert.NoError(t, merr.Error(resp))
	})

	t.Run("proxy not healthy", func(t *testing.T) {
		proxy := &Proxy{}
		proxy.UpdateStateCode(commonpb.StateCode_Abnormal)

		req := &milvuspb.AddFileResourceRequest{
			Name: "test_resource",
			Path: "/path/to/resource",
		}

		resp, err := proxy.AddFileResource(context.Background(), req)
		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp))
	})

	t.Run("mixCoord error", func(t *testing.T) {
		proxy := &Proxy{}
		proxy.UpdateStateCode(commonpb.StateCode_Healthy)

		mockMixCoord := mocks.NewMockMixCoordClient(t)
		mockMixCoord.EXPECT().AddFileResource(mock.Anything, mock.Anything).Return(nil, fmt.Errorf("mock error"))
		proxy.mixCoord = mockMixCoord

		req := &milvuspb.AddFileResourceRequest{
			Name: "test_resource",
			Path: "/path/to/resource",
		}

		resp, err := proxy.AddFileResource(context.Background(), req)
		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp))
	})
}

func TestProxy_RemoveFileResource(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		proxy := &Proxy{}
		proxy.UpdateStateCode(commonpb.StateCode_Healthy)
		proxy.mixCoord = NewMixCoordMock()

		req := &milvuspb.RemoveFileResourceRequest{
			Base: &commonpb.MsgBase{},
			Name: "test_resource",
		}

		resp, err := proxy.RemoveFileResource(context.Background(), req)
		assert.NoError(t, err)
		assert.NoError(t, merr.Error(resp))
	})

	t.Run("proxy not healthy", func(t *testing.T) {
		proxy := &Proxy{}
		proxy.UpdateStateCode(commonpb.StateCode_Abnormal)
		req := &milvuspb.RemoveFileResourceRequest{
			Name: "test_resource",
		}

		resp, err := proxy.RemoveFileResource(context.Background(), req)
		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp))
	})

	t.Run("mixCoord error", func(t *testing.T) {
		proxy := &Proxy{}
		proxy.UpdateStateCode(commonpb.StateCode_Healthy)

		mockMixCoord := mocks.NewMockMixCoordClient(t)
		mockMixCoord.EXPECT().RemoveFileResource(mock.Anything, mock.Anything).Return(nil, fmt.Errorf("mock error"))
		proxy.mixCoord = mockMixCoord

		req := &milvuspb.RemoveFileResourceRequest{
			Name: "test_resource",
		}

		resp, err := proxy.RemoveFileResource(context.Background(), req)
		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp))
	})
}

func TestProxy_ListFileResources(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		proxy := &Proxy{}
		proxy.UpdateStateCode(commonpb.StateCode_Healthy)
		proxy.mixCoord = NewMixCoordMock()

		req := &milvuspb.ListFileResourcesRequest{
			Base: &commonpb.MsgBase{},
		}

		resp, err := proxy.ListFileResources(context.Background(), req)
		assert.NoError(t, err)
		assert.NoError(t, merr.Error(resp.GetStatus()))
	})

	t.Run("proxy not healthy", func(t *testing.T) {
		proxy := &Proxy{}
		proxy.UpdateStateCode(commonpb.StateCode_Abnormal)

		req := &milvuspb.ListFileResourcesRequest{}
		resp, err := proxy.ListFileResources(context.Background(), req)
		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
	})

	t.Run("mixCoord error", func(t *testing.T) {
		proxy := &Proxy{}
		proxy.UpdateStateCode(commonpb.StateCode_Healthy)

		mockMixCoord := mocks.NewMockMixCoordClient(t)
		mockMixCoord.EXPECT().ListFileResources(mock.Anything, mock.Anything).Return(nil, fmt.Errorf("mock error"))
		proxy.mixCoord = mockMixCoord

		req := &milvuspb.ListFileResourcesRequest{}
		resp, err := proxy.ListFileResources(context.Background(), req)
		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
	})
}

func TestProxy_ComputePhraseMatchSlop(t *testing.T) {
	t.Run("proxy not healthy", func(t *testing.T) {
		proxy := &Proxy{}
		proxy.UpdateStateCode(commonpb.StateCode_Abnormal)

		req := &milvuspb.ComputePhraseMatchSlopRequest{
			AnalyzerParams: `{"tokenizer": "standard"}`,
			QueryText:      "hello world",
			DataTexts:      []string{"hello world", "world hello"},
		}

		resp, err := proxy.ComputePhraseMatchSlop(context.Background(), req)
		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
	})
}

func TestHandleIfSearchByPK_BM25Detection(t *testing.T) {
	// Test that getBM25FunctionOfAnnsField correctly identifies BM25 functions
	t.Run("detect BM25 function by output field ID", func(t *testing.T) {
		functions := []*schemapb.FunctionSchema{
			{
				Name:             "bm25_func",
				Type:             schemapb.FunctionType_BM25,
				InputFieldNames:  []string{"text_field"},
				InputFieldIds:    []int64{100},
				OutputFieldNames: []string{"sparse_field"},
				OutputFieldIds:   []int64{101},
			},
		}

		// Should find BM25 function when querying with output field ID
		fn, found := getBM25FunctionOfAnnsField(101, functions)
		assert.True(t, found)
		assert.Equal(t, "bm25_func", fn.Name)
		assert.Equal(t, schemapb.FunctionType_BM25, fn.Type)
		assert.Equal(t, "text_field", fn.InputFieldNames[0])

		// Should not find BM25 function when querying with input field ID
		_, found = getBM25FunctionOfAnnsField(100, functions)
		assert.False(t, found)

		// Should not find BM25 function when querying with non-existent field ID
		_, found = getBM25FunctionOfAnnsField(999, functions)
		assert.False(t, found)
	})

	t.Run("non-BM25 function should not be detected", func(t *testing.T) {
		functions := []*schemapb.FunctionSchema{
			{
				Name:             "embedding_func",
				Type:             schemapb.FunctionType_TextEmbedding,
				InputFieldNames:  []string{"text_field"},
				InputFieldIds:    []int64{100},
				OutputFieldNames: []string{"vector_field"},
				OutputFieldIds:   []int64{101},
			},
		}

		// Should not find BM25 function for non-BM25 function type
		_, found := getBM25FunctionOfAnnsField(101, functions)
		assert.False(t, found)
	})

	t.Run("multiple functions with one BM25", func(t *testing.T) {
		functions := []*schemapb.FunctionSchema{
			{
				Name:             "embedding_func",
				Type:             schemapb.FunctionType_TextEmbedding,
				InputFieldNames:  []string{"text_field"},
				InputFieldIds:    []int64{100},
				OutputFieldNames: []string{"vector_field"},
				OutputFieldIds:   []int64{102},
			},
			{
				Name:             "bm25_func",
				Type:             schemapb.FunctionType_BM25,
				InputFieldNames:  []string{"text_field"},
				InputFieldIds:    []int64{100},
				OutputFieldNames: []string{"sparse_field"},
				OutputFieldIds:   []int64{101},
			},
		}

		// Should find BM25 function
		fn, found := getBM25FunctionOfAnnsField(101, functions)
		assert.True(t, found)
		assert.Equal(t, "bm25_func", fn.Name)

		// Should not find BM25 for embedding function output
		_, found = getBM25FunctionOfAnnsField(102, functions)
		assert.False(t, found)
	})
}

func TestHandleIfSearchByPKRejectsHybridSearch(t *testing.T) {
	req := &milvuspb.SearchRequest{
		SearchInput: &milvuspb.SearchRequest_Ids{Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}},
		}},
		SubReqs: []*milvuspb.SubSearchRequest{{}},
	}

	_, _, err := handleIfSearchByPKForTest(context.Background(), &Proxy{}, req)
	require.ErrorContains(t, err, "search by IDs is not supported for hybrid search")
}

func handleIfSearchByPKForTest(ctx context.Context, node *Proxy, request *milvuspb.SearchRequest) ([]bool, *planpb.Expr, error) {
	preflight, err := node.preflightSearchByPK(ctx, request)
	if err != nil {
		return nil, nil, err
	}
	validData, err := node.transformSearchByPK(ctx, request, preflight)
	return validData, nil, err
}

// searchByPKTestSchema builds a two-field schema: int64 PK "id" and a
// float-vector field "vec" of dim 2, optionally nullable.
func searchByPKTestSchema(nullableVec bool) *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Name: "test_collection",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{
				FieldID:    101,
				Name:       "vec",
				DataType:   schemapb.DataType_FloatVector,
				Nullable:   nullableVec,
				TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "2"}},
			},
		},
	}
}

// searchByPKQueryResult builds a query result laid out in primary key
// ascending order, the way the query pipeline always returns it. vecData is
// the compact float payload (invalid rows contribute no floats).
func searchByPKQueryResult(pks []int64, vecData []float32, validData []bool) *milvuspb.QueryResults {
	return &milvuspb.QueryResults{
		Status: merr.Success(),
		FieldsData: []*schemapb.FieldData{
			{
				FieldName: "id",
				FieldId:   100,
				Type:      schemapb.DataType_Int64,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_LongData{
							LongData: &schemapb.LongArray{Data: pks},
						},
					},
				},
			},
			{
				FieldName: "vec",
				FieldId:   101,
				Type:      schemapb.DataType_FloatVector,
				ValidData: validData,
				Field: &schemapb.FieldData_Vectors{
					Vectors: &schemapb.VectorField{
						Dim: 2,
						Data: &schemapb.VectorField_FloatVector{
							FloatVector: &schemapb.FloatArray{Data: vecData},
						},
					},
				},
			},
		},
	}
}

func searchByPKRequest(ids []int64) *milvuspb.SearchRequest {
	return &milvuspb.SearchRequest{
		DbName:         "default",
		CollectionName: "test_collection",
		SearchInput: &milvuspb.SearchRequest_Ids{
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}},
			},
		},
		SearchParams: []*commonpb.KeyValuePair{{Key: AnnsFieldKey, Value: "vec"}},
	}
}

// A collection without vector fields must be rejected with the collection-level
// error whether or not anns_field is given, not with field-not-found.
func TestHandleIfSearchByPK_RejectsVectorlessCollection(t *testing.T) {
	metacache.MockWriteSchemaForTest(t)
	paramtable.Init()

	schema := &schemapb.CollectionSchema{
		Name: "test_collection",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "score", DataType: schemapb.DataType_Int32},
		},
	}

	for _, annsField := range []string{"emb", ""} {
		t.Run("anns_field="+annsField, func(t *testing.T) {
			cache := NewMockCache(t)
			cache.EXPECT().
				GetCollectionInfo(mock.Anything, "default", "test_collection", int64(0)).
				Return(&collectionInfo{Schema: mustNewSchemaInfo(schema)}, nil)
			node := &Proxy{metaCache: cache}

			req := searchByPKRequest([]int64{7})
			req.SearchParams = []*commonpb.KeyValuePair{{Key: AnnsFieldKey, Value: annsField}}
			_, _, err := handleIfSearchByPKForTest(context.Background(), node, req)
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			assert.ErrorContains(t, err, "collection test_collection has no vector field, search is not supported")
		})
	}
}

func TestHandleIfSearchByPK_InvalidIDLookupCounts(t *testing.T) {
	metacache.MockWriteSchemaForTest(t)
	mockey.PatchConvey("PK preflight versus lookup", t, func() {
		paramtable.Init()
		cache := NewMockCache(t)
		cache.EXPECT().GetCollectionInfo(mock.Anything, "default", "test_collection", int64(0)).
			Return(&collectionInfo{Schema: mustNewSchemaInfo(searchByPKTestSchema(false))}, nil)
		node := &Proxy{metaCache: cache}
		reads := 0
		mockey.Mock((*Proxy).query).To(func(_ *Proxy, _ context.Context, _ *queryTask, _ trace.Span) (*milvuspb.QueryResults, segcore.StorageCost, error) {
			reads++
			return searchByPKQueryResult([]int64{1}, []float32{1, 1}, nil), segcore.StorageCost{}, nil
		}).Build()
		// Duplicate IDs can be rejected before reading the vector column.
		_, _, err := handleIfSearchByPKForTest(t.Context(), node, searchByPKRequest([]int64{1, 1}))
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "duplicate IDs")
		require.Zero(t, reads)

		_, _, err = handleIfSearchByPKForTest(t.Context(), node, searchByPKRequest([]int64{1, 999999}))
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "missing IDs = [999999]")
		require.Equal(t, 1, reads)
	})
}

// The query pipeline returns rows sorted by primary key ascending, but search
// treats the Nq dimension positionally: result block N belongs to ids[N]. The
// rewritten placeholder group must therefore follow the request's ID order.
func TestHandleIfSearchByPK_PreservesInputIDOrder(t *testing.T) {
	metacache.MockWriteSchemaForTest(t)
	mockey.PatchConvey("TestHandleIfSearchByPK_PreservesInputIDOrder", t, func() {
		paramtable.Init()

		cache := NewMockCache(t)
		cache.EXPECT().
			GetCollectionInfo(mock.Anything, "default", "test_collection", int64(0)).
			Return(&collectionInfo{Schema: mustNewSchemaInfo(searchByPKTestSchema(false))}, nil)
		node := &Proxy{metaCache: cache}

		// query returns PK ascending: 1, 2, 3
		mockey.Mock((*Proxy).query).To(func(_ *Proxy, _ context.Context, _ *queryTask, _ trace.Span) (*milvuspb.QueryResults, segcore.StorageCost, error) {
			return searchByPKQueryResult(
				[]int64{1, 2, 3},
				[]float32{1, 1, 2, 2, 3, 3},
				nil,
			), segcore.StorageCost{}, nil
		}).Build()

		// caller asks in a different order
		req := searchByPKRequest([]int64{3, 1, 2})
		_, _, err := handleIfSearchByPKForTest(context.Background(), node, req)
		require.NoError(t, err)

		pb := &commonpb.PlaceholderGroup{}
		require.NoError(t, proto.Unmarshal(req.GetPlaceholderGroup(), pb))
		require.Len(t, pb.GetPlaceholders(), 1)
		require.Len(t, pb.GetPlaceholders()[0].GetValues(), 3)
		assert.Equal(t, int64(3), req.GetNq())

		want := [][]float32{{3, 3}, {1, 1}, {2, 2}}
		for i, w := range want {
			assert.Equal(t, typeutil.Float32ArrayToBytes(w), pb.GetPlaceholders()[0].GetValues()[i],
				"placeholder %d must hold the vector of the %d-th requested ID", i, i)
		}
	})
}

// Same as above with a VARCHAR primary key: the PK-to-offset map is keyed by
// the value the query result's PK column yields, and looked up with the value
// the request's IDs yield; both must be the same Go type for a string key.
func TestHandleIfSearchByPK_PreservesInputIDOrderForVarCharPK(t *testing.T) {
	metacache.MockWriteSchemaForTest(t)
	mockey.PatchConvey("TestHandleIfSearchByPK_PreservesInputIDOrderForVarCharPK", t, func() {
		paramtable.Init()

		schema := searchByPKTestSchema(false)
		schema.Fields[0].DataType = schemapb.DataType_VarChar
		schema.Fields[0].TypeParams = []*commonpb.KeyValuePair{{Key: "max_length", Value: "16"}}

		cache := NewMockCache(t)
		cache.EXPECT().
			GetCollectionInfo(mock.Anything, "default", "test_collection", int64(0)).
			Return(&collectionInfo{Schema: mustNewSchemaInfo(schema)}, nil)
		node := &Proxy{metaCache: cache}

		// query returns PK ascending: "a", "b", "c"
		mockey.Mock((*Proxy).query).To(func(_ *Proxy, _ context.Context, _ *queryTask, _ trace.Span) (*milvuspb.QueryResults, segcore.StorageCost, error) {
			result := searchByPKQueryResult(nil, []float32{1, 1, 2, 2, 3, 3}, nil)
			result.FieldsData[0].Type = schemapb.DataType_VarChar
			result.FieldsData[0].Field = &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_StringData{
						StringData: &schemapb.StringArray{Data: []string{"a", "b", "c"}},
					},
				},
			}
			return result, segcore.StorageCost{}, nil
		}).Build()

		req := searchByPKRequest(nil)
		req.SearchInput = &milvuspb.SearchRequest_Ids{
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{"c", "a", "b"}}},
			},
		}
		_, _, err := handleIfSearchByPKForTest(context.Background(), node, req)
		require.NoError(t, err)

		pb := &commonpb.PlaceholderGroup{}
		require.NoError(t, proto.Unmarshal(req.GetPlaceholderGroup(), pb))
		require.Len(t, pb.GetPlaceholders(), 1)
		require.Len(t, pb.GetPlaceholders()[0].GetValues(), 3)
		assert.Equal(t, int64(3), req.GetNq())

		want := [][]float32{{3, 3}, {1, 1}, {2, 2}}
		for i, w := range want {
			assert.Equal(t, typeutil.Float32ArrayToBytes(w), pb.GetPlaceholders()[0].GetValues()[i],
				"placeholder %d must hold the vector of the %d-th requested ID", i, i)
		}
	})
}

// validData is consumed positionally by adjustSearchResultsForNullVectors, so
// it must follow the request's ID order too, not the query result's PK order.
func TestHandleIfSearchByPK_PreservesInputIDOrderForValidData(t *testing.T) {
	metacache.MockWriteSchemaForTest(t)
	mockey.PatchConvey("TestHandleIfSearchByPK_PreservesInputIDOrderForValidData", t, func() {
		paramtable.Init()

		cache := NewMockCache(t)
		cache.EXPECT().
			GetCollectionInfo(mock.Anything, "default", "test_collection", int64(0)).
			Return(&collectionInfo{Schema: mustNewSchemaInfo(searchByPKTestSchema(true))}, nil)
		node := &Proxy{metaCache: cache}

		// PK ascending 1, 2, 3 where row of PK 1 has a null vector, so the
		// float payload only carries the vectors of PK 2 and PK 3.
		mockey.Mock((*Proxy).query).To(func(_ *Proxy, _ context.Context, _ *queryTask, _ trace.Span) (*milvuspb.QueryResults, segcore.StorageCost, error) {
			return searchByPKQueryResult(
				[]int64{1, 2, 3},
				[]float32{2, 2, 3, 3},
				[]bool{false, true, true},
			), segcore.StorageCost{}, nil
		}).Build()

		req := searchByPKRequest([]int64{3, 1, 2})
		validData, _, err := handleIfSearchByPKForTest(context.Background(), node, req)
		require.NoError(t, err)

		// ids are 3, 1, 2 and only PK 1 is null
		assert.Equal(t, []bool{true, false, true}, validData)

		pb := &commonpb.PlaceholderGroup{}
		require.NoError(t, proto.Unmarshal(req.GetPlaceholderGroup(), pb))
		require.Len(t, pb.GetPlaceholders(), 1)
		want := [][]float32{{3, 3}, {2, 2}}
		require.Len(t, pb.GetPlaceholders()[0].GetValues(), len(want))
		for i, w := range want {
			assert.Equal(t, typeutil.Float32ArrayToBytes(w), pb.GetPlaceholders()[0].GetValues()[i])
		}
	})
}

// A search whose IDs all point at rows with a null vector has no vector to
// search with. Search must still succeed: handleIfSearchByPK reports Nq == 0
// and the per-ID validData, and the caller turns that into an empty result
// block per requested ID. Reordering the fetched rows must not lose the
// typed-but-empty vector payload that carries this case.
func TestHandleIfSearchByPK_AllNullVectorsYieldEmptySearch(t *testing.T) {
	metacache.MockWriteSchemaForTest(t)
	mockey.PatchConvey("TestHandleIfSearchByPK_AllNullVectorsYieldEmptySearch", t, func() {
		paramtable.Init()

		cache := NewMockCache(t)
		cache.EXPECT().
			GetCollectionInfo(mock.Anything, "default", "test_collection", int64(0)).
			Return(&collectionInfo{Schema: mustNewSchemaInfo(searchByPKTestSchema(true))}, nil)
		node := &Proxy{metaCache: cache}

		// Every requested row is null, so the float payload is empty while the
		// oneof itself is still set -- exactly what the query pipeline returns.
		mockey.Mock((*Proxy).query).To(func(_ *Proxy, _ context.Context, _ *queryTask, _ trace.Span) (*milvuspb.QueryResults, segcore.StorageCost, error) {
			return searchByPKQueryResult(
				[]int64{1, 2, 3},
				[]float32{},
				[]bool{false, false, false},
			), segcore.StorageCost{}, nil
		}).Build()

		req := searchByPKRequest([]int64{3, 1, 2})
		validData, _, err := handleIfSearchByPKForTest(context.Background(), node, req)
		require.NoError(t, err)

		assert.Equal(t, []bool{false, false, false}, validData)
		assert.Equal(t, int64(0), req.GetNq())

		pb := &commonpb.PlaceholderGroup{}
		require.NoError(t, proto.Unmarshal(req.GetPlaceholderGroup(), pb))
		require.Len(t, pb.GetPlaceholders(), 1)
		assert.Empty(t, pb.GetPlaceholders()[0].GetValues())
	})
}

// searchByPKBM25Schema builds a BM25 collection: int64 PK "id", a nullable
// VARCHAR "text" feeding a BM25 function, and its sparse output "sparse".
func searchByPKBM25Schema() *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Name: "test_collection",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{
				FieldID:    101,
				Name:       "text",
				DataType:   schemapb.DataType_VarChar,
				Nullable:   true,
				TypeParams: []*commonpb.KeyValuePair{{Key: "max_length", Value: "64"}, {Key: "enable_analyzer", Value: "true"}},
			},
			{FieldID: 102, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector},
		},
		Functions: []*schemapb.FunctionSchema{
			{
				Name:             "bm25",
				Type:             schemapb.FunctionType_BM25,
				InputFieldNames:  []string{"text"},
				InputFieldIds:    []int64{101},
				OutputFieldNames: []string{"sparse"},
				OutputFieldIds:   []int64{102},
			},
		},
	}
}

// searchByPKBM25QueryResult builds a query result in primary key ascending
// order. Unlike a nullable vector column, a nullable scalar column keeps a
// zero-value slot for every null row, so texts has one entry per row.
func searchByPKBM25QueryResult(pks []int64, texts []string, validData []bool) *milvuspb.QueryResults {
	return &milvuspb.QueryResults{
		Status: merr.Success(),
		FieldsData: []*schemapb.FieldData{
			{
				FieldName: "id",
				FieldId:   100,
				Type:      schemapb.DataType_Int64,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_LongData{
							LongData: &schemapb.LongArray{Data: pks},
						},
					},
				},
			},
			{
				FieldName: "text",
				FieldId:   101,
				Type:      schemapb.DataType_VarChar,
				ValidData: validData,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_StringData{
							StringData: &schemapb.StringArray{Data: texts},
						},
					},
				},
			},
		},
	}
}

// A nullable BM25 input column keeps an empty-string slot for a null row. The
// placeholder group must carry only the searchable texts, in request order,
// so that Nq equals the number of true entries in validData -- the contract
// adjustSearchResultsForNullVectors re-expands the result blocks from.
func TestHandleIfSearchByPK_CompactsNullableBM25Text(t *testing.T) {
	metacache.MockWriteSchemaForTest(t)
	mockey.PatchConvey("TestHandleIfSearchByPK_CompactsNullableBM25Text", t, func() {
		paramtable.Init()

		cache := NewMockCache(t)
		cache.EXPECT().
			GetCollectionInfo(mock.Anything, "default", "test_collection", int64(0)).
			Return(&collectionInfo{Schema: mustNewSchemaInfo(searchByPKBM25Schema())}, nil)
		node := &Proxy{metaCache: cache}

		// PK ascending 1, 2, 3 where the row of PK 1 has a null text.
		mockey.Mock((*Proxy).query).To(func(_ *Proxy, _ context.Context, _ *queryTask, _ trace.Span) (*milvuspb.QueryResults, segcore.StorageCost, error) {
			return searchByPKBM25QueryResult(
				[]int64{1, 2, 3},
				[]string{"", "text two", "text three"},
				[]bool{false, true, true},
			), segcore.StorageCost{}, nil
		}).Build()

		req := searchByPKRequest([]int64{3, 1, 2})
		req.SearchParams = []*commonpb.KeyValuePair{{Key: AnnsFieldKey, Value: "sparse"}}
		validData, _, err := handleIfSearchByPKForTest(context.Background(), node, req)
		require.NoError(t, err)

		// ids are 3, 1, 2 and only PK 1 is null
		assert.Equal(t, []bool{true, false, true}, validData)
		assert.Equal(t, int64(2), req.GetNq())

		pb := &commonpb.PlaceholderGroup{}
		require.NoError(t, proto.Unmarshal(req.GetPlaceholderGroup(), pb))
		require.Len(t, pb.GetPlaceholders(), 1)
		assert.Equal(t, commonpb.PlaceholderType_VarChar, pb.GetPlaceholders()[0].GetType())
		assert.Equal(t, []string{"text three", "text two"}, funcutil.GetVarCharFromPlaceholder(pb.GetPlaceholders()[0]))
	})
}

func TestHandleIfSearchByPK_AllNullBM25TextYieldsEmptySearch(t *testing.T) {
	metacache.MockWriteSchemaForTest(t)
	mockey.PatchConvey("TestHandleIfSearchByPK_AllNullBM25TextYieldsEmptySearch", t, func() {
		paramtable.Init()

		cache := NewMockCache(t)
		cache.EXPECT().
			GetCollectionInfo(mock.Anything, "default", "test_collection", int64(0)).
			Return(&collectionInfo{Schema: mustNewSchemaInfo(searchByPKBM25Schema())}, nil)
		node := &Proxy{metaCache: cache}

		mockey.Mock((*Proxy).query).To(func(_ *Proxy, _ context.Context, _ *queryTask, _ trace.Span) (*milvuspb.QueryResults, segcore.StorageCost, error) {
			return searchByPKBM25QueryResult(
				[]int64{1, 2},
				[]string{"", ""},
				[]bool{false, false},
			), segcore.StorageCost{}, nil
		}).Build()

		req := searchByPKRequest([]int64{2, 1})
		req.SearchParams = []*commonpb.KeyValuePair{{Key: AnnsFieldKey, Value: "sparse"}}
		validData, _, err := handleIfSearchByPKForTest(context.Background(), node, req)
		require.NoError(t, err)

		assert.Equal(t, []bool{false, false}, validData)
		assert.Equal(t, int64(0), req.GetNq())

		pb := &commonpb.PlaceholderGroup{}
		require.NoError(t, proto.Unmarshal(req.GetPlaceholderGroup(), pb))
		require.Len(t, pb.GetPlaceholders(), 1)
		assert.Empty(t, pb.GetPlaceholders()[0].GetValues())
	})
}

// Every retry gets an independently mutable Search-by-ID request after the
// non-mutating preflight succeeds.
func TestProxy_Search_SearchByPKCopiesRequestPerAttempt(t *testing.T) {
	mockey.PatchConvey("TestProxy_Search_SearchByPKCopiesRequestPerAttempt", t, func() {
		node := &Proxy{}
		preflight := &searchByPKPreflight{}
		mockey.Mock((*Proxy).preflightSearchByPK).Return(preflight, nil).Build()

		request := searchByPKRequest([]int64{3, 1, 2})
		first, firstPreflight, err := node.prepareSearchByPKAttempt(context.Background(), request)
		require.NoError(t, err)
		second, secondPreflight, err := node.prepareSearchByPKAttempt(context.Background(), request)
		require.NoError(t, err)

		assert.Same(t, preflight, firstPreflight)
		assert.Same(t, preflight, secondPreflight)
		assert.NotSame(t, first, second)
		assert.NotSame(t, request, first)
		assert.NotSame(t, request, second)
		first.GetIds().GetIntId().Data[0] = 99
		first.SearchInput = &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: []byte("rewritten")}
		assert.Equal(t, []int64{3, 1, 2}, request.GetIds().GetIntId().GetData())
		assert.Equal(t, []int64{3, 1, 2}, second.GetIds().GetIntId().GetData())
	})
}

func TestProxy_Search_SearchByPKRejectsBeforeCopy(t *testing.T) {
	mockey.PatchConvey("TestProxy_Search_SearchByPKRejectsBeforeCopy", t, func() {
		node := &Proxy{}
		expected := merr.WrapErrCollectionNotFound("test_collection")
		mockey.Mock((*Proxy).preflightSearchByPK).Return(nil, expected).Build()

		request := searchByPKRequest([]int64{3, 1, 2})
		attempt, preflight, err := node.prepareSearchByPKAttempt(context.Background(), request)
		require.ErrorIs(t, err, expected)
		assert.Same(t, request, attempt)
		assert.Nil(t, preflight)
	})
}

// An ordinary search is not copied: the request goes to every attempt as-is.
func TestProxy_Search_PlainRequestNotCopied(t *testing.T) {
	node := &Proxy{}
	request := &milvuspb.SearchRequest{
		DbName:         "default",
		CollectionName: "test_collection",
		SearchInput:    &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: []byte("vectors")},
	}
	first, firstPreflight, err := node.prepareSearchByPKAttempt(context.Background(), request)
	require.NoError(t, err)
	second, secondPreflight, err := node.prepareSearchByPKAttempt(context.Background(), request)
	require.NoError(t, err)

	assert.Same(t, request, first)
	assert.Same(t, request, second)
	assert.Nil(t, firstPreflight)
	assert.Nil(t, secondPreflight)
}

func TestProxy_ManualCompaction_ExternalCollection(t *testing.T) {
	metacache.MockWriteSchemaForTest(t)
	cache := &MetaCache{}

	// Create external collection schema
	externalSchema := &schemapb.CollectionSchema{
		Name:           "external_col",
		ExternalSource: "s3://bucket/path",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, ExternalField: "ext_id"},
		},
	}

	m1 := mockey.Mock((*MetaCache).GetCollectionID).Return(int64(1), nil).Build()
	m2 := mockey.Mock((*MetaCache).GetCollectionInfo).Return(&collectionInfo{
		Schema: mustNewSchemaInfo(externalSchema),
	}, nil).Build()
	defer m1.UnPatch()
	defer m2.UnPatch()

	proxy := &Proxy{metaCache: cache}
	proxy.UpdateStateCode(commonpb.StateCode_Healthy)

	req := &milvuspb.ManualCompactionRequest{
		DbName:         "default",
		CollectionName: "external_col",
	}

	resp, err := proxy.ManualCompaction(context.Background(), req)
	assert.NoError(t, err)
	assert.Error(t, merr.Error(resp.GetStatus()))
}

func TestProxy_Insert_ExternalCollection(t *testing.T) {
	cache := &MetaCache{}

	externalSchema := &schemapb.CollectionSchema{
		Name: "external_col",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, ExternalField: "ext_id"},
		},
	}

	m1 := mockey.Mock((*MetaCache).GetCollectionSchema).Return(mustNewSchemaInfo(externalSchema), nil).Build()
	defer m1.UnPatch()

	proxy := &Proxy{metaCache: cache}
	proxy.UpdateStateCode(commonpb.StateCode_Healthy)

	req := &milvuspb.InsertRequest{
		DbName:         "default",
		CollectionName: "external_col",
	}

	resp, err := proxy.Insert(context.Background(), req)
	assert.NoError(t, err)
	assert.Error(t, merr.Error(resp.GetStatus()))
	assert.Contains(t, resp.GetStatus().GetReason(), "insert operation is not supported for external collection")
}

func TestProxy_Delete_ExternalCollection(t *testing.T) {
	cache := &MetaCache{}

	externalSchema := &schemapb.CollectionSchema{
		Name: "external_col",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, ExternalField: "ext_id"},
		},
	}

	m1 := mockey.Mock((*MetaCache).GetCollectionSchema).Return(mustNewSchemaInfo(externalSchema), nil).Build()
	defer m1.UnPatch()

	proxy := &Proxy{metaCache: cache}
	proxy.UpdateStateCode(commonpb.StateCode_Healthy)

	req := &milvuspb.DeleteRequest{
		DbName:         "default",
		CollectionName: "external_col",
		Expr:           "id in [1, 2, 3]",
	}

	resp, err := proxy.Delete(context.Background(), req)
	assert.NoError(t, err)
	assert.Error(t, merr.Error(resp.GetStatus()))
	assert.Contains(t, resp.GetStatus().GetReason(), "delete operation is not supported for external collection")
}

func TestProxy_Upsert_ExternalCollection(t *testing.T) {
	cache := &MetaCache{}

	externalSchema := &schemapb.CollectionSchema{
		Name: "external_col",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, ExternalField: "ext_id"},
		},
	}

	m1 := mockey.Mock((*MetaCache).GetCollectionSchema).Return(mustNewSchemaInfo(externalSchema), nil).Build()
	defer m1.UnPatch()

	proxy := &Proxy{metaCache: cache}
	proxy.UpdateStateCode(commonpb.StateCode_Healthy)

	req := &milvuspb.UpsertRequest{
		DbName:         "default",
		CollectionName: "external_col",
	}

	resp, err := proxy.Upsert(context.Background(), req)
	assert.NoError(t, err)
	assert.Error(t, merr.Error(resp.GetStatus()))
	assert.Contains(t, resp.GetStatus().GetReason(), "upsert operation is not supported for external collection")
}

func TestProxy_Flush_ExternalCollection(t *testing.T) {
	cache := &MetaCache{}

	externalSchema := &schemapb.CollectionSchema{
		Name: "external_col",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, ExternalField: "ext_id"},
		},
	}

	m1 := mockey.Mock((*MetaCache).GetCollectionSchema).Return(mustNewSchemaInfo(externalSchema), nil).Build()
	defer m1.UnPatch()

	proxy := &Proxy{metaCache: cache}
	proxy.UpdateStateCode(commonpb.StateCode_Healthy)

	req := &milvuspb.FlushRequest{
		DbName:          "default",
		CollectionNames: []string{"external_col"},
	}

	resp, err := proxy.Flush(context.Background(), req)
	assert.NoError(t, err)
	assert.Error(t, merr.Error(resp.GetStatus()))
	assert.Contains(t, resp.GetStatus().GetReason(), "flush operation is not supported for external collection")
}

func TestProxy_CreatePartition_ExternalCollection(t *testing.T) {
	cache := &MetaCache{}

	externalSchema := &schemapb.CollectionSchema{
		Name: "external_col",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, ExternalField: "ext_id"},
		},
	}

	m1 := mockey.Mock((*MetaCache).GetCollectionSchema).Return(mustNewSchemaInfo(externalSchema), nil).Build()
	defer m1.UnPatch()

	proxy := &Proxy{metaCache: cache}
	proxy.UpdateStateCode(commonpb.StateCode_Healthy)

	req := &milvuspb.CreatePartitionRequest{
		DbName:         "default",
		CollectionName: "external_col",
		PartitionName:  "partition1",
	}

	resp, err := proxy.CreatePartition(context.Background(), req)
	assert.NoError(t, err)
	assert.Error(t, merr.Error(resp))
	assert.Contains(t, resp.GetReason(), "create partition operation is not supported for external collection")
}

func TestProxy_DropPartition_ExternalCollection(t *testing.T) {
	cache := &MetaCache{}

	externalSchema := &schemapb.CollectionSchema{
		Name: "external_col",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, ExternalField: "ext_id"},
		},
	}

	m1 := mockey.Mock((*MetaCache).GetCollectionSchema).Return(mustNewSchemaInfo(externalSchema), nil).Build()
	defer m1.UnPatch()

	proxy := &Proxy{metaCache: cache}
	proxy.UpdateStateCode(commonpb.StateCode_Healthy)

	req := &milvuspb.DropPartitionRequest{
		DbName:         "default",
		CollectionName: "external_col",
		PartitionName:  "partition1",
	}

	resp, err := proxy.DropPartition(context.Background(), req)
	assert.NoError(t, err)
	assert.Error(t, merr.Error(resp))
	assert.Contains(t, resp.GetReason(), "drop partition operation is not supported for external collection")
}

func TestProxy_ImportV2_ExternalCollection(t *testing.T) {
	cache := &MetaCache{}

	externalSchema := &schemapb.CollectionSchema{
		Name: "external_col",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, ExternalField: "ext_id"},
		},
	}

	m1 := mockey.Mock((*MetaCache).GetCollectionSchema).Return(mustNewSchemaInfo(externalSchema), nil).Build()
	defer m1.UnPatch()

	proxy := &Proxy{metaCache: cache}
	proxy.UpdateStateCode(commonpb.StateCode_Healthy)

	req := &internalpb.ImportRequest{
		DbName:         "default",
		CollectionName: "external_col",
	}

	resp, err := proxy.ImportV2(context.Background(), req)
	assert.NoError(t, err)
	assert.Error(t, merr.Error(resp.GetStatus()))
	assert.Contains(t, resp.GetStatus().GetReason(), "import operation is not supported for external collection")
}

func TestProxy_AddCollectionField_ExternalCollection(t *testing.T) {
	node := createTestProxy()
	defer node.sched.Close()

	externalSchema := &schemapb.CollectionSchema{
		Name: "external_col",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, ExternalField: "ext_id"},
		},
	}
	mockDescribe := mockey.Mock((*Proxy).DescribeCollection).Return(&milvuspb.DescribeCollectionResponse{
		Status: merr.Success(),
		Schema: externalSchema,
	}, nil).Build()
	defer mockDescribe.UnPatch()

	mockEnqueue := mockey.Mock((*scheduler.DdTaskQueue).Enqueue).To(func(_ *scheduler.DdTaskQueue, queued taskmodel.Task) error {
		_ = queued.OnEnqueue()
		addTask := queued.(*addCollectionFieldTask)
		assert.Equal(t, externalSchema, addTask.OldSchema())
		addTask.SetResult(merr.Success())
		return nil
	}).Build()
	defer mockEnqueue.UnPatch()

	mockWait := mockey.Mock((*TaskCondition).WaitToFinish).Return(nil).Build()
	defer mockWait.UnPatch()

	resp, err := node.AddCollectionField(context.Background(), &milvuspb.AddCollectionFieldRequest{
		DbName:         "default",
		CollectionName: "external_col",
		Schema:         []byte{1},
	})
	assert.NoError(t, err)
	assert.True(t, merr.Ok(resp))
}

func TestProxy_AddCollectionField_TextValidation(t *testing.T) {
	baseSchema := &schemapb.CollectionSchema{
		Name: "test_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID:    101,
				Name:       "vec",
				DataType:   schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}},
			},
		},
	}

	for _, tc := range []struct {
		name        string
		storageV3   string
		field       *schemapb.FieldSchema
		wantErr     bool
		errContains string
	}{
		{
			name:      "text nullable allowed when storage v3 enabled",
			storageV3: "true",
			field: &schemapb.FieldSchema{
				Name:     "text_field",
				DataType: schemapb.DataType_Text,
				Nullable: true,
			},
		},
		{
			name:      "text requires storage v3",
			storageV3: "false",
			field: &schemapb.FieldSchema{
				Name:     "text_field",
				DataType: schemapb.DataType_Text,
				Nullable: true,
			},
			wantErr:     true,
			errContains: "TEXT field requires StorageV3",
		},
		{
			name:      "text must be nullable",
			storageV3: "true",
			field: &schemapb.FieldSchema{
				Name:     "text_not_nullable",
				DataType: schemapb.DataType_Text,
				Nullable: false,
			},
			wantErr:     true,
			errContains: "added field must be nullable",
		},
		{
			name:      "text default value rejected",
			storageV3: "true",
			field: &schemapb.FieldSchema{
				Name:     "text_default",
				DataType: schemapb.DataType_Text,
				Nullable: true,
				DefaultValue: &schemapb.ValueField{
					Data: &schemapb.ValueField_StringData{StringData: "default text"},
				},
			},
			wantErr:     true,
			errContains: "default value is not supported when adding TEXT field",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			paramtable.Get().Save(paramtable.Get().CommonCfg.UseLoonFFI.Key, tc.storageV3)
			t.Cleanup(func() {
				paramtable.Get().Reset(paramtable.Get().CommonCfg.UseLoonFFI.Key)
			})

			node := createTestProxy()
			defer node.sched.Close()

			mockDescribe := mockey.Mock((*Proxy).DescribeCollection).Return(&milvuspb.DescribeCollectionResponse{
				Status: merr.Success(),
				Schema: proto.Clone(baseSchema).(*schemapb.CollectionSchema),
			}, nil).Build()
			defer mockDescribe.UnPatch()

			mockEnqueue := mockey.Mock((*scheduler.DdTaskQueue).Enqueue).To(func(_ *scheduler.DdTaskQueue, queued taskmodel.Task) error {
				require.NoError(t, queued.OnEnqueue())
				addTask := queued.(*addCollectionFieldTask)
				err := addTask.PreExecute(context.Background())
				if err != nil {
					addTask.SetResult(merr.Status(err))
				} else {
					addTask.SetResult(merr.Success())
				}
				addTask.Notify(err)
				return nil
			}).Build()
			defer mockEnqueue.UnPatch()

			fieldBytes, err := proto.Marshal(tc.field)
			require.NoError(t, err)
			resp, err := node.AddCollectionField(context.Background(), &milvuspb.AddCollectionFieldRequest{
				DbName:         "default",
				CollectionName: "test_coll",
				Schema:         fieldBytes,
			})
			require.NoError(t, err)
			if tc.wantErr {
				require.Error(t, merr.Error(resp))
				require.Contains(t, resp.GetReason(), tc.errContains)
				return
			}
			require.True(t, merr.Ok(resp), resp.GetReason())
		})
	}
}

func TestProxy_AddCollectionField_DoesNotBlockOnSchemaVersion(t *testing.T) {
	t.Run("does not query schema version stats before enqueue", func(t *testing.T) {
		mockey.PatchConvey("AddCollectionField skips schema version stats gate", t, func() {
			node := createTestProxy()
			defer node.sched.Close()

			mockey.Mock((*Proxy).DescribeCollection).Return(&milvuspb.DescribeCollectionResponse{
				Status: merr.Success(),
				Schema: &schemapb.CollectionSchema{Name: "test_coll"},
			}, nil).Build()
			mockey.Mock((*Proxy).GetCollectionStatistics).To(
				func(*Proxy, context.Context, *milvuspb.GetCollectionStatisticsRequest) (*milvuspb.GetCollectionStatisticsResponse, error) {
					require.FailNow(t, "AddCollectionField should not query collection statistics")
					return nil, errors.New("unexpected GetCollectionStatistics call")
				}).Build()
			mockey.Mock((*scheduler.DdTaskQueue).Enqueue).To(func(_ *scheduler.DdTaskQueue, t taskmodel.Task) error {
				_ = t.OnEnqueue()
				addTask := t.(*addCollectionFieldTask)
				addTask.SetResult(merr.Success())
				return nil
			}).Build()
			mockey.Mock((*TaskCondition).WaitToFinish).Return(nil).Build()

			resp, err := node.AddCollectionField(context.Background(), &milvuspb.AddCollectionFieldRequest{
				DbName:         "default",
				CollectionName: "test_coll",
			})
			assert.NoError(t, err)
			assert.True(t, merr.Ok(resp))
		})
	})

	t.Run("allows overlapping requests for same collection", func(t *testing.T) {
		mockey.PatchConvey("AddCollectionField has no proxy-local in-flight gate", t, func() {
			node := createTestProxy()
			defer node.sched.Close()

			mockey.Mock((*Proxy).DescribeCollection).Return(&milvuspb.DescribeCollectionResponse{
				Status: merr.Success(),
				Schema: &schemapb.CollectionSchema{Name: "test_coll"},
			}, nil).Build()
			mockey.Mock((*Proxy).GetCollectionStatistics).Return(&milvuspb.GetCollectionStatisticsResponse{
				Status: merr.Success(),
			}, nil).Build()
			mockey.Mock((*scheduler.DdTaskQueue).Enqueue).To(func(_ *scheduler.DdTaskQueue, t taskmodel.Task) error {
				_ = t.OnEnqueue()
				addTask := t.(*addCollectionFieldTask)
				addTask.SetResult(merr.Success())
				return nil
			}).Build()

			firstWaitStarted := make(chan struct{})
			releaseFirst := make(chan struct{})
			var waitCalls atomic.Int32
			mockey.Mock((*TaskCondition).WaitToFinish).To(func(*TaskCondition) error {
				if waitCalls.Add(1) == 1 {
					close(firstWaitStarted)
					<-releaseFirst
				}
				return nil
			}).Build()

			firstDone := make(chan *commonpb.Status, 1)
			go func() {
				resp, err := node.AddCollectionField(context.Background(), &milvuspb.AddCollectionFieldRequest{
					DbName:         "default",
					CollectionName: "test_coll",
				})
				require.NoError(t, err)
				firstDone <- resp
			}()
			<-firstWaitStarted

			resp, err := node.AddCollectionField(context.Background(), &milvuspb.AddCollectionFieldRequest{
				DbName:         "default",
				CollectionName: "test_coll",
			})
			assert.NoError(t, err)
			assert.True(t, merr.Ok(resp))
			assert.Equal(t, int32(2), waitCalls.Load())

			close(releaseFirst)
			assert.True(t, merr.Ok(<-firstDone))
		})
	})
}

func TestProxy_AlterCollectionField_ExternalCollection(t *testing.T) {
	cache := &MetaCache{}

	externalSchema := &schemapb.CollectionSchema{
		Name: "external_col",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, ExternalField: "ext_id"},
		},
	}

	m1 := mockey.Mock((*MetaCache).GetCollectionSchema).Return(mustNewSchemaInfo(externalSchema), nil).Build()
	defer m1.UnPatch()

	proxy := &Proxy{metaCache: cache}
	proxy.UpdateStateCode(commonpb.StateCode_Healthy)

	req := &milvuspb.AlterCollectionFieldRequest{
		DbName:         "default",
		CollectionName: "external_col",
		FieldName:      "id",
	}

	resp, err := proxy.AlterCollectionField(context.Background(), req)
	assert.NoError(t, err)
	assert.Error(t, merr.Error(resp))
	assert.Contains(t, resp.GetReason(), "alter field operation is not supported for external collection")
}

func TestProxy_GetQuotaMetricsDeadlineExceeded(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 0)
	defer cancel()
	req := &internalpb.GetQuotaMetricsRequest{}
	coord := mocks.NewMockMixCoordClient(t)
	coord.EXPECT().GetQuotaMetrics(mock.Anything, req).RunAndReturn(
		func(ctx context.Context, _ *internalpb.GetQuotaMetricsRequest, _ ...grpc.CallOption) (*internalpb.GetQuotaMetricsResponse, error) {
			return nil, ctx.Err()
		},
	).Once()
	node := &Proxy{mixCoord: coord}
	node.UpdateStateCode(commonpb.StateCode_Healthy)

	resp, err := node.GetQuotaMetrics(ctx, req)
	require.NoError(t, err)
	require.Equal(t, merr.TimeoutCode, resp.GetStatus().GetCode())
}

func TestProxy_GetReplicateConfiguration_Success(t *testing.T) {
	expectedConfig := &commonpb.ReplicateConfiguration{
		Clusters: []*commonpb.MilvusCluster{
			{
				ClusterId: "primary",
				ConnectionParam: &commonpb.ConnectionParam{
					Uri: "http://primary:19530",
				},
				Pchannels: []string{"channel1"},
			},
		},
		CrossClusterTopology: []*commonpb.CrossClusterTopology{
			{SourceClusterId: "primary", TargetClusterId: "secondary"},
		},
	}

	replicateService := mock_streaming.NewMockReplicateService(t)
	replicateService.EXPECT().GetReplicateConfiguration(mock.Anything).Return(expectedConfig, nil)
	mockWAL := mock_streaming.NewMockWALAccesser(t)
	mockWAL.EXPECT().Replicate().Return(replicateService)
	streaming.SetWALForTest(mockWAL)
	defer streaming.SetWALForTest(nil)

	node := &Proxy{}
	node.UpdateStateCode(commonpb.StateCode_Healthy)

	resp, err := node.GetReplicateConfiguration(context.Background(), &milvuspb.GetReplicateConfigurationRequest{})
	assert.NoError(t, err)
	assert.True(t, merr.Ok(resp.GetStatus()))
	assert.NotNil(t, resp.GetConfiguration())
	assert.Equal(t, "primary", resp.GetConfiguration().GetClusters()[0].GetClusterId())
	assert.Len(t, resp.GetConfiguration().GetCrossClusterTopology(), 1)
}

func TestProxy_GetReplicateConfiguration_Unhealthy(t *testing.T) {
	node := &Proxy{}
	node.UpdateStateCode(commonpb.StateCode_Abnormal)

	resp, err := node.GetReplicateConfiguration(context.Background(), &milvuspb.GetReplicateConfigurationRequest{})
	assert.NoError(t, err)
	assert.Error(t, merr.Error(resp.GetStatus()))
}

func TestProxy_GetReplicateConfiguration_Error(t *testing.T) {
	replicateService := mock_streaming.NewMockReplicateService(t)
	replicateService.EXPECT().GetReplicateConfiguration(mock.Anything).Return(nil, errors.New("streaming error"))
	mockWAL := mock_streaming.NewMockWALAccesser(t)
	mockWAL.EXPECT().Replicate().Return(replicateService)
	streaming.SetWALForTest(mockWAL)
	defer streaming.SetWALForTest(nil)

	node := &Proxy{}
	node.UpdateStateCode(commonpb.StateCode_Healthy)

	resp, err := node.GetReplicateConfiguration(context.Background(), &milvuspb.GetReplicateConfigurationRequest{})
	assert.NoError(t, err)
	assert.Error(t, merr.Error(resp.GetStatus()))
	assert.Nil(t, resp.GetConfiguration())
}

func TestHybridSearchRequestExprLogger_String(t *testing.T) {
	t.Run("empty requests", func(t *testing.T) {
		logger := &hybridSearchRequestExprLogger{
			req: &milvuspb.HybridSearchRequest{
				Requests: []*milvuspb.SearchRequest{},
			},
		}
		result := logger.String()
		assert.Equal(t, "", result)
	})

	t.Run("single request", func(t *testing.T) {
		logger := &hybridSearchRequestExprLogger{
			req: &milvuspb.HybridSearchRequest{
				Requests: []*milvuspb.SearchRequest{
					{Dsl: "id > 100"},
				},
			},
		}
		result := logger.String()
		assert.Equal(t, "[No.0 req, expr: id > 100]", result)
	})

	t.Run("multiple requests", func(t *testing.T) {
		logger := &hybridSearchRequestExprLogger{
			req: &milvuspb.HybridSearchRequest{
				Requests: []*milvuspb.SearchRequest{
					{Dsl: "id > 100"},
					{Dsl: "name == 'test'"},
					{Dsl: "age < 30"},
				},
			},
		}
		result := logger.String()
		expected := "[No.0 req, expr: id > 100][No.1 req, expr: name == 'test'][No.2 req, expr: age < 30]"
		assert.Equal(t, expected, result)
	})

	t.Run("request with empty dsl", func(t *testing.T) {
		logger := &hybridSearchRequestExprLogger{
			req: &milvuspb.HybridSearchRequest{
				Requests: []*milvuspb.SearchRequest{
					{Dsl: ""},
				},
			},
		}
		result := logger.String()
		assert.Equal(t, "[No.0 req, expr: ]", result)
	})

	t.Run("nil sub request in slice", func(t *testing.T) {
		logger := &hybridSearchRequestExprLogger{
			req: &milvuspb.HybridSearchRequest{
				Requests: []*milvuspb.SearchRequest{
					nil,
				},
			},
		}
		result := logger.String()
		assert.Equal(t, "[No.0 req, expr: ]", result)
	})
}

func TestProxy_BatchUpdateManifest(t *testing.T) {
	t.Run("unhealthy", func(t *testing.T) {
		metaCache := &MetaCache{}
		mID := mockey.Mock((*MetaCache).GetCollectionID).To(func(m *MetaCache, ctx context.Context, dbName, collectionName string) (UniqueID, error) {
			return UniqueID(0), nil
		}).Build()
		defer mID.UnPatch()
		mRemoveDB := mockey.Mock((*MetaCache).RemoveDatabase).To(func(m *MetaCache, ctx context.Context, dbName string) {}).Build()
		defer mRemoveDB.UnPatch()
		mInit := mockey.Mock(paramtable.Init).Return().Build()
		defer mInit.UnPatch()
		mSave := mockey.Mock((*paramtable.ComponentParam).Save).Return().Build()
		defer mSave.UnPatch()

		node := createTestProxy()
		node.setMetaCache(metaCache)
		defer node.sched.Close()

		node.UpdateStateCode(commonpb.StateCode_Abnormal)
		resp, err := node.BatchUpdateManifest(context.Background(), &milvuspb.BatchUpdateManifestRequest{
			CollectionName: "test_collection",
			Items: []*milvuspb.BatchUpdateManifestItem{
				{SegmentId: 1, ManifestVersion: 10},
			},
		})

		assert.NoError(t, err)
		assert.ErrorIs(t, merr.Error(resp), merr.ErrServiceNotReady)
	})

	t.Run("success", func(t *testing.T) {
		metaCache := &MetaCache{}
		mID := mockey.Mock((*MetaCache).GetCollectionID).To(func(m *MetaCache, ctx context.Context, dbName, collectionName string) (UniqueID, error) {
			return UniqueID(100), nil
		}).Build()
		defer mID.UnPatch()
		mSchema := mockey.Mock((*MetaCache).GetCollectionSchema).To(func(m *MetaCache, ctx context.Context, dbName, collectionName string) (*schemaInfo, error) {
			return &schemaInfo{CollectionSchema: &schemapb.CollectionSchema{Name: collectionName}}, nil
		}).Build()
		defer mSchema.UnPatch()
		mRemoveDB := mockey.Mock((*MetaCache).RemoveDatabase).To(func(m *MetaCache, ctx context.Context, dbName string) {}).Build()
		defer mRemoveDB.UnPatch()
		mInit := mockey.Mock(paramtable.Init).Return().Build()
		defer mInit.UnPatch()
		mSave := mockey.Mock((*paramtable.ComponentParam).Save).Return().Build()
		defer mSave.UnPatch()

		node := createTestProxy()
		node.setMetaCache(metaCache)
		defer node.sched.Close()

		mixcoord := &grpcmixcoordclient.Client{}
		node.mixCoord = mixcoord
		mBatch := mockey.Mock((*grpcmixcoordclient.Client).BatchUpdateManifest).To(func(c *grpcmixcoordclient.Client, ctx context.Context, req *datapb.BatchUpdateManifestRequest, opts ...grpc.CallOption) (*commonpb.Status, error) {
			return merr.Success(), nil
		}).Build()
		defer mBatch.UnPatch()

		resp, err := node.BatchUpdateManifest(context.Background(), &milvuspb.BatchUpdateManifestRequest{
			CollectionName: "test_collection",
			Items: []*milvuspb.BatchUpdateManifestItem{
				{SegmentId: 1, ManifestVersion: 10},
				{SegmentId: 2, ManifestVersion: 20},
			},
		})

		assert.NoError(t, err)
		assert.True(t, merr.Ok(resp))
	})

	t.Run("frozen_no_raw_data_rejected", func(t *testing.T) {
		metaCache := &MetaCache{}
		mID := mockey.Mock((*MetaCache).GetCollectionID).To(func(m *MetaCache, ctx context.Context, dbName, collectionName string) (UniqueID, error) {
			return UniqueID(100), nil
		}).Build()
		defer mID.UnPatch()
		mSchema := mockey.Mock((*MetaCache).GetCollectionSchema).To(func(m *MetaCache, ctx context.Context, dbName, collectionName string) (*schemaInfo, error) {
			return &schemaInfo{CollectionSchema: &schemapb.CollectionSchema{
				Name:           collectionName,
				ExternalSource: "s3://bucket/prefix",
				Properties: []*commonpb.KeyValuePair{
					{Key: common.ExternalCollectionNoRawDataModeKey, Value: "true"},
					{Key: common.ExternalCollectionNoRawDataFrozenKey, Value: "true"},
				},
			}}, nil
		}).Build()
		defer mSchema.UnPatch()
		mRemoveDB := mockey.Mock((*MetaCache).RemoveDatabase).To(func(m *MetaCache, ctx context.Context, dbName string) {}).Build()
		defer mRemoveDB.UnPatch()
		mInit := mockey.Mock(paramtable.Init).Return().Build()
		defer mInit.UnPatch()
		mSave := mockey.Mock((*paramtable.ComponentParam).Save).Return().Build()
		defer mSave.UnPatch()

		node := createTestProxy()
		node.setMetaCache(metaCache)
		defer node.sched.Close()

		resp, err := node.BatchUpdateManifest(context.Background(), &milvuspb.BatchUpdateManifestRequest{
			CollectionName: "frozen_collection",
			Items: []*milvuspb.BatchUpdateManifestItem{
				{SegmentId: 1, ManifestVersion: 10},
			},
		})

		assert.NoError(t, err)
		assert.ErrorIs(t, merr.Error(resp), merr.ErrParameterInvalid)
	})
}

// The privilege check and the collection lookup must use the same database:
// the request's db_name, or the connection's database when db_name is empty.
// The request goes through DatabaseInterceptor and the privilege interceptor
// in production order before it reaches the proxy.
func TestProxy_BatchUpdateManifestDatabase(t *testing.T) {
	paramtable.Init()
	// With alias resolution on, the privilege check resolves the collection
	// name once, in the database it authorizes against.
	for key, value := range map[string]string{
		Params.CommonCfg.AuthorizationEnabled.Key:    "true",
		Params.ProxyCfg.ResolveAliasForPrivilege.Key: "true",
	} {
		previous, err := paramtable.GetBaseTable().Load(key)
		require.NoError(t, err)
		require.NoError(t, Params.Save(key, value))
		t.Cleanup(func() { Params.Save(key, previous) })
	}
	// initMetaCache below installs process-wide roles and policies. Drop them
	// and the cached privilege results when the test ends.
	privilege.CleanPrivilegeCache()
	t.Cleanup(privilege.ResetPrivilegeCacheForTest)
	t.Cleanup(privilege.CleanPrivilegeCache)

	// manifest_alice may insert into db1.col1 only, manifest_bob into default.col1 only.
	client := &MockMixCoordClientInterface{}
	client.listPolicy = func(ctx context.Context, in *internalpb.ListPolicyRequest) (*internalpb.ListPolicyResponse, error) {
		return &internalpb.ListPolicyResponse{
			Status: merr.Success(),
			PolicyInfos: []string{
				funcutil.PolicyForPrivilege("manifest_role_db1", commonpb.ObjectType_Collection.String(), "col1", commonpb.ObjectPrivilege_PrivilegeInsert.String(), "db1"),
				funcutil.PolicyForPrivilege("manifest_role_default", commonpb.ObjectType_Collection.String(), "col1", commonpb.ObjectPrivilege_PrivilegeInsert.String(), util.DefaultDBName),
			},
			UserRoles: []string{
				funcutil.EncodeUserRoleCache("manifest_alice", "manifest_role_db1"),
				funcutil.EncodeUserRoleCache("manifest_bob", "manifest_role_default"),
			},
		}, nil
	}
	_, err := initMetaCache(context.Background(), client)
	require.NoError(t, err)

	type dbCollection struct{ db, name string }
	collectionIDs := map[dbCollection]UniqueID{{util.DefaultDBName, "col1"}: 100, {"db1", "col1"}: 200}
	var aliasDBs, lookupDBs []string
	metaCache := &MetaCache{}
	mResolve := mockey.Mock((*MetaCache).ResolveCollectionAlias).To(func(m *MetaCache, ctx context.Context, dbName, nameOrAlias string) (string, error) {
		aliasDBs = append(aliasDBs, dbName)
		return nameOrAlias, nil
	}).Build()
	defer mResolve.UnPatch()
	mID := mockey.Mock((*MetaCache).GetCollectionID).To(func(m *MetaCache, ctx context.Context, dbName, collectionName string) (UniqueID, error) {
		lookupDBs = append(lookupDBs, dbName)
		if dbName == "" {
			// RootCoord resolves an empty database name to the default database.
			dbName = util.DefaultDBName
		}
		id, ok := collectionIDs[dbCollection{dbName, collectionName}]
		if !ok {
			return 0, merr.WrapErrCollectionNotFound(collectionName)
		}
		return id, nil
	}).Build()
	defer mID.UnPatch()
	mSchema := mockey.Mock((*MetaCache).GetCollectionSchema).To(func(m *MetaCache, ctx context.Context, dbName, collectionName string) (*schemaInfo, error) {
		return &schemaInfo{CollectionSchema: &schemapb.CollectionSchema{Name: collectionName}}, nil
	}).Build()
	defer mSchema.UnPatch()
	mRemoveDB := mockey.Mock((*MetaCache).RemoveDatabase).To(func(m *MetaCache, ctx context.Context, dbName string) {}).Build()
	defer mRemoveDB.UnPatch()

	mInit := mockey.Mock(paramtable.Init).Return().Build()
	defer mInit.UnPatch()
	mSave := mockey.Mock((*paramtable.ComponentParam).Save).Return().Build()
	defer mSave.UnPatch()

	node := createTestProxy()
	node.setMetaCache(metaCache)
	defer node.sched.Close()

	var sentCollectionIDs []int64
	node.mixCoord = &grpcmixcoordclient.Client{}
	mBatch := mockey.Mock((*grpcmixcoordclient.Client).BatchUpdateManifest).To(func(c *grpcmixcoordclient.Client, ctx context.Context, req *datapb.BatchUpdateManifestRequest, opts ...grpc.CallOption) (*commonpb.Status, error) {
		sentCollectionIDs = append(sentCollectionIDs, req.GetCollectionId())
		return merr.Success(), nil
	}).Build()
	defer mBatch.UnPatch()

	databaseInterceptor := DatabaseInterceptor()
	privilegeInterceptor := UnaryServerInterceptor(PrivilegeInterceptorWithMetaCache(func() Cache { return metaCache }))
	info := &grpc.UnaryServerInfo{FullMethod: "/milvus.proto.milvus.MilvusService/BatchUpdateManifest"}
	call := func(ctx context.Context, req *milvuspb.BatchUpdateManifestRequest) (any, error) {
		return databaseInterceptor(ctx, req, info, func(ctx context.Context, req any) (any, error) {
			return privilegeInterceptor(ctx, req, info, func(ctx context.Context, req any) (any, error) {
				return node.BatchUpdateManifest(ctx, req.(*milvuspb.BatchUpdateManifestRequest))
			})
		})
	}

	for _, tc := range []struct {
		name, user, header, body string
		// db is the database the request is authorized against and, when
		// allowed, the database its collection is resolved in.
		db      string
		allowed bool
	}{
		{"db_from_header", "manifest_alice", "db1", "", "db1", true},
		{"db_from_header_denied", "manifest_bob", "db1", "", "db1", false},
		{"body_overrides_header", "manifest_bob", "db1", util.DefaultDBName, util.DefaultDBName, true},
		{"body_overrides_header_denied", "manifest_alice", "db1", util.DefaultDBName, util.DefaultDBName, false},
		{"body_overrides_default_header", "manifest_alice", util.DefaultDBName, "db1", "db1", true},
		{"body_overrides_default_header_denied", "manifest_bob", util.DefaultDBName, "db1", "db1", false},
		{"header_and_body_agree", "manifest_alice", "db1", "db1", "db1", true},
		{"db_from_body", "manifest_alice", "", "db1", "db1", true},
		{"db_from_body_denied", "manifest_bob", "", "db1", "db1", false},
		{"no_database", "manifest_bob", "", "", util.DefaultDBName, true},
		{"no_database_denied", "manifest_alice", "", "", util.DefaultDBName, false},
	} {
		aliasDBs, lookupDBs, sentCollectionIDs = nil, nil, nil
		ctx := GetContext(context.Background(), tc.user+":pwd")
		if tc.header != "" {
			ctx = GetContextWithDB(context.Background(), tc.user+":pwd", tc.header)
		}
		resp, err := call(ctx, &milvuspb.BatchUpdateManifestRequest{
			DbName:         tc.body,
			CollectionName: "col1",
			Items:          []*milvuspb.BatchUpdateManifestItem{{SegmentId: 1, ManifestVersion: 10}},
		})

		assert.Equal(t, []string{tc.db}, aliasDBs, tc.name)
		if !tc.allowed {
			assert.ErrorContains(t, err, fmt.Sprintf("PrivilegeInsert: permission deny to %s in the `%s` database", tc.user, tc.db), tc.name)
			assert.Empty(t, lookupDBs, tc.name)
			assert.Empty(t, sentCollectionIDs, tc.name)
			continue
		}
		if !assert.NoError(t, err, tc.name) {
			continue
		}
		assert.True(t, merr.Ok(resp.(*commonpb.Status)), tc.name)
		assert.Equal(t, []string{tc.db}, lookupDBs, tc.name)
		assert.Equal(t, []int64{collectionIDs[dbCollection{tc.db, "col1"}]}, sentCollectionIDs, tc.name)
	}
}

func TestProxyAdmitsExternalStructSubField(t *testing.T) {
	for _, format := range []string{"milvus-table", "parquet", "lance-table", "vortex", "iceberg-table", "paimon-table", "deltalake-table"} {
		t.Run(format, func(t *testing.T) {
			node := createTestProxy()
			defer node.sched.Close()
			describe := mockey.Mock((*Proxy).DescribeCollection).Return(&milvuspb.DescribeCollectionResponse{
				Status: merr.Success(),
				Schema: &schemapb.CollectionSchema{
					Name: "external", ExternalSource: "s3://bucket/snapshot", ExternalSpec: fmt.Sprintf(`{"format":"%s"}`, format),
					Fields: []*schemapb.FieldSchema{{Name: "id", FieldID: 100, ExternalField: "id", DataType: schemapb.DataType_Int64}},
				},
			}, nil).Build()
			defer describe.UnPatch()
			boundary := merr.WrapErrServiceUnavailableMsg("reached DDL queue")
			enqueueCalls := 0
			enqueue := mockey.Mock((*scheduler.DdTaskQueue).Enqueue).To(func(*scheduler.DdTaskQueue, taskmodel.Task) error {
				enqueueCalls++
				return boundary
			}).Build()
			defer enqueue.UnPatch()
			resp, err := node.AlterCollectionSchema(context.Background(), &milvuspb.AlterCollectionSchemaRequest{
				CollectionName: "external",
				Action: &milvuspb.AlterCollectionSchemaRequest_Action{
					Op: &milvuspb.AlterCollectionSchemaRequest_Action_AddRequest{
						AddRequest: &milvuspb.AlterCollectionSchemaRequest_AddRequest{
							FieldInfos: []*milvuspb.AlterCollectionSchemaRequest_FieldInfo{{
								FieldSchema: &schemapb.FieldSchema{
									Name: "items[added]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, ElementNullable: true,
								},
							}},
						},
					},
				},
			})
			require.NoError(t, err)
			require.ErrorIs(t, merr.Error(resp.GetAlterStatus()), merr.ErrServiceUnavailable)
			require.Equal(t, 1, enqueueCalls)
		})
	}
}

func TestProxy_AlterCollectionSchemaMilvusTableValidation(t *testing.T) {
	node := createTestProxy()
	defer node.sched.Close()
	describe := mockey.Mock((*Proxy).DescribeCollection).Return(&milvuspb.DescribeCollectionResponse{
		Status: merr.Success(),
		Schema: &schemapb.CollectionSchema{
			Name: "external", ExternalSource: "s3://bucket/snapshot", ExternalSpec: `{"format":"milvus-table"}`,
			Fields: []*schemapb.FieldSchema{{Name: "id", FieldID: 100, ExternalField: "id", DataType: schemapb.DataType_Int64}},
		},
	}, nil).Build()
	defer describe.UnPatch()
	enqueue := mockey.Mock((*scheduler.DdTaskQueue).Enqueue).Return(merr.WrapErrServiceUnavailableMsg("reached DDL queue")).Build()
	defer enqueue.UnPatch()

	for _, tc := range []struct {
		name   string
		action *milvuspb.AlterCollectionSchemaRequest_Action
		code   error
		reason string
	}{
		{
			name:   "missing action",
			code:   merr.ErrParameterInvalid,
			reason: "action is nil",
		},
		{
			name:   "missing operation",
			action: &milvuspb.AlterCollectionSchemaRequest_Action{},
			code:   merr.ErrParameterInvalid,
			reason: "unknown action type",
		},
		{
			name: "empty Add request",
			action: &milvuspb.AlterCollectionSchemaRequest_Action{
				Op: &milvuspb.AlterCollectionSchemaRequest_Action_AddRequest{
					AddRequest: &milvuspb.AlterCollectionSchemaRequest_AddRequest{},
				},
			},
			code:   merr.ErrParameterInvalid,
			reason: "fieldInfos and function schema are both empty",
		},
		{
			name: "missing field schema",
			action: &milvuspb.AlterCollectionSchemaRequest_Action{
				Op: &milvuspb.AlterCollectionSchemaRequest_Action_AddRequest{
					AddRequest: &milvuspb.AlterCollectionSchemaRequest_AddRequest{
						FieldInfos: []*milvuspb.AlterCollectionSchemaRequest_FieldInfo{{}},
					},
				},
			},
			code:   merr.ErrParameterInvalid,
			reason: "fieldSchema is nil in fieldInfos",
		},
		{
			name: "Drop request",
			action: &milvuspb.AlterCollectionSchemaRequest_Action{
				Op: &milvuspb.AlterCollectionSchemaRequest_Action_DropRequest{
					DropRequest: &milvuspb.AlterCollectionSchemaRequest_DropRequest{
						Identifier: &milvuspb.AlterCollectionSchemaRequest_DropRequest_FieldName{FieldName: "id"},
					},
				},
			},
			code:   merr.ErrOperationNotSupported,
			reason: "only mapped milvus-table field additions",
		},
		{
			name: "mapped field reaches the DDL queue",
			action: &milvuspb.AlterCollectionSchemaRequest_Action{
				Op: &milvuspb.AlterCollectionSchemaRequest_Action_AddRequest{
					AddRequest: &milvuspb.AlterCollectionSchemaRequest_AddRequest{
						FieldInfos: []*milvuspb.AlterCollectionSchemaRequest_FieldInfo{{
							FieldSchema: &schemapb.FieldSchema{Name: "extra", DataType: schemapb.DataType_Int64, Nullable: true, ExternalField: "extra"},
						}},
					},
				},
			},
			code:   merr.ErrServiceUnavailable,
			reason: "reached DDL queue",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := node.AlterCollectionSchema(context.Background(), &milvuspb.AlterCollectionSchemaRequest{
				CollectionName: "external",
				Action:         tc.action,
			})
			require.NoError(t, err)
			require.ErrorIs(t, merr.Error(resp.GetAlterStatus()), tc.code)
			require.Contains(t, resp.GetAlterStatus().GetReason(), tc.reason)
		})
	}
}

func TestProxy_AlterCollectionSchema(t *testing.T) {
	t.Run("unhealthy node", func(t *testing.T) {
		proxy := &Proxy{}
		proxy.UpdateStateCode(commonpb.StateCode_Abnormal)
		resp, err := proxy.AlterCollectionSchema(context.Background(), &milvuspb.AlterCollectionSchemaRequest{})
		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetAlterStatus()))
	})

	t.Run("DescribeCollection fails", func(t *testing.T) {
		mockey.PatchConvey("DescribeCollection fails", t, func() {
			node := createTestProxy()
			defer node.sched.Close()

			mockey.Mock((*Proxy).DescribeCollection).Return(&milvuspb.DescribeCollectionResponse{
				Status: merr.Status(merr.ErrCollectionNotFound),
			}, nil).Build()

			resp, err := node.AlterCollectionSchema(context.Background(), &milvuspb.AlterCollectionSchemaRequest{
				CollectionName: "test_coll",
			})
			assert.NoError(t, err)
			assert.Error(t, merr.Error(resp.GetAlterStatus()))
		})
	})

	t.Run("parquet add field preserves SDK fallback", func(t *testing.T) {
		node := createTestProxy()
		defer node.sched.Close()

		describe := mockey.Mock((*Proxy).DescribeCollection).Return(&milvuspb.DescribeCollectionResponse{
			Status: merr.Success(),
			Schema: &schemapb.CollectionSchema{
				Name: "ext_col", ExternalSource: "s3://bucket/table", ExternalSpec: `{"format":"parquet"}`,
				Fields: []*schemapb.FieldSchema{
					{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, ExternalField: "ext_id"},
				},
			},
		}, nil).Build()
		defer describe.UnPatch()

		resp, err := node.AlterCollectionSchema(context.Background(), &milvuspb.AlterCollectionSchemaRequest{
			CollectionName: "ext_col",
			Action: &milvuspb.AlterCollectionSchemaRequest_Action{
				Op: &milvuspb.AlterCollectionSchemaRequest_Action_AddRequest{
					AddRequest: &milvuspb.AlterCollectionSchemaRequest_AddRequest{
						FieldInfos: []*milvuspb.AlterCollectionSchemaRequest_FieldInfo{{
							FieldSchema: &schemapb.FieldSchema{
								Name: "score", DataType: schemapb.DataType_Double, Nullable: true, ExternalField: "score",
							},
						}},
					},
				},
			},
		})
		require.NoError(t, err)
		require.EqualValues(t, 1100, resp.GetAlterStatus().GetCode())
		require.Contains(t, resp.GetAlterStatus().GetReason(), "alter collection schema operation is not supported for external collection ext_col")
	})

	t.Run("does not query schema version stats before enqueue", func(t *testing.T) {
		mockey.PatchConvey("AlterCollectionSchema skips schema version stats gate", t, func() {
			node := createTestProxy()
			defer node.sched.Close()

			mockey.Mock((*Proxy).DescribeCollection).Return(&milvuspb.DescribeCollectionResponse{
				Status: merr.Success(),
				Schema: &schemapb.CollectionSchema{Name: "test_coll"},
			}, nil).Build()
			mockey.Mock((*Proxy).GetCollectionStatistics).To(
				func(*Proxy, context.Context, *milvuspb.GetCollectionStatisticsRequest) (*milvuspb.GetCollectionStatisticsResponse, error) {
					require.FailNow(t, "AlterCollectionSchema should not query collection statistics")
					return nil, errors.New("unexpected GetCollectionStatistics call")
				}).Build()
			mockey.Mock((*scheduler.DdTaskQueue).Enqueue).To(func(_ *scheduler.DdTaskQueue, t taskmodel.Task) error {
				_ = t.OnEnqueue()
				alterTask := t.(*alterCollectionSchemaTask)
				alterTask.AlterCollectionSchemaResponse = &milvuspb.AlterCollectionSchemaResponse{AlterStatus: merr.Success()}
				return nil
			}).Build()
			mockey.Mock((*TaskCondition).WaitToFinish).Return(nil).Build()

			resp, err := node.AlterCollectionSchema(context.Background(), &milvuspb.AlterCollectionSchemaRequest{
				DbName:         "default",
				CollectionName: "test_coll",
			})
			assert.NoError(t, err)
			assert.True(t, merr.Ok(resp.GetAlterStatus()))
		})
	})

	t.Run("allows overlapping requests for same collection", func(t *testing.T) {
		mockey.PatchConvey("AlterCollectionSchema has no proxy-local in-flight gate", t, func() {
			node := createTestProxy()
			defer node.sched.Close()

			mockey.Mock((*Proxy).DescribeCollection).Return(&milvuspb.DescribeCollectionResponse{
				Status: merr.Success(),
				Schema: &schemapb.CollectionSchema{Name: "test_coll"},
			}, nil).Build()
			mockey.Mock((*Proxy).GetCollectionStatistics).Return(&milvuspb.GetCollectionStatisticsResponse{
				Status: merr.Success(),
			}, nil).Build()
			mockey.Mock((*scheduler.DdTaskQueue).Enqueue).To(func(_ *scheduler.DdTaskQueue, t taskmodel.Task) error {
				_ = t.OnEnqueue()
				alterTask := t.(*alterCollectionSchemaTask)
				alterTask.AlterCollectionSchemaResponse = &milvuspb.AlterCollectionSchemaResponse{AlterStatus: merr.Success()}
				return nil
			}).Build()

			firstWaitStarted := make(chan struct{})
			releaseFirst := make(chan struct{})
			var waitCalls atomic.Int32
			mockey.Mock((*TaskCondition).WaitToFinish).To(func(*TaskCondition) error {
				if waitCalls.Add(1) == 1 {
					close(firstWaitStarted)
					<-releaseFirst
				}
				return nil
			}).Build()

			firstDone := make(chan *milvuspb.AlterCollectionSchemaResponse, 1)
			go func() {
				resp, err := node.AlterCollectionSchema(context.Background(), &milvuspb.AlterCollectionSchemaRequest{
					DbName:         "default",
					CollectionName: "test_coll",
				})
				require.NoError(t, err)
				firstDone <- resp
			}()
			<-firstWaitStarted

			resp, err := node.AlterCollectionSchema(context.Background(), &milvuspb.AlterCollectionSchemaRequest{
				DbName:         "default",
				CollectionName: "test_coll",
			})
			assert.NoError(t, err)
			assert.True(t, merr.Ok(resp.GetAlterStatus()))
			assert.Equal(t, int32(2), waitCalls.Load())

			close(releaseFirst)
			assert.True(t, merr.Ok((<-firstDone).GetAlterStatus()))
		})
	})

	t.Run("enqueue fails", func(t *testing.T) {
		mockey.PatchConvey("enqueue fails", t, func() {
			node := createTestProxy()
			defer node.sched.Close()

			mockey.Mock((*Proxy).DescribeCollection).Return(&milvuspb.DescribeCollectionResponse{
				Status: merr.Success(),
				Schema: &schemapb.CollectionSchema{Name: "test_coll"},
			}, nil).Build()

			mockey.Mock((*scheduler.DdTaskQueue).Enqueue).To(func(_ *scheduler.DdTaskQueue, _ taskmodel.Task) error {
				return errors.New("queue full")
			}).Build()

			resp, err := node.AlterCollectionSchema(context.Background(), &milvuspb.AlterCollectionSchemaRequest{
				CollectionName: "test_coll",
			})
			assert.NoError(t, err)
			assert.Error(t, merr.Error(resp.GetAlterStatus()))
		})
	})

	t.Run("WaitToFinish fails", func(t *testing.T) {
		mockey.PatchConvey("WaitToFinish fails", t, func() {
			node := createTestProxy()
			defer node.sched.Close()

			mockey.Mock((*Proxy).DescribeCollection).Return(&milvuspb.DescribeCollectionResponse{
				Status: merr.Success(),
				Schema: &schemapb.CollectionSchema{Name: "test_coll"},
			}, nil).Build()

			// Call OnEnqueue so task.Base is initialized (BeginTs/EndTs are logged after Enqueue).
			mockey.Mock((*scheduler.DdTaskQueue).Enqueue).To(func(_ *scheduler.DdTaskQueue, t taskmodel.Task) error {
				_ = t.OnEnqueue()
				return nil
			}).Build()

			mockey.Mock((*TaskCondition).WaitToFinish).Return(errors.New("timeout")).Build()

			resp, err := node.AlterCollectionSchema(context.Background(), &milvuspb.AlterCollectionSchemaRequest{
				CollectionName: "test_coll",
			})
			assert.NoError(t, err)
			assert.Error(t, merr.Error(resp.GetAlterStatus()))
		})
	})

	t.Run("happy path", func(t *testing.T) {
		mockey.PatchConvey("happy path", t, func() {
			node := createTestProxy()
			defer node.sched.Close()

			mockey.Mock((*Proxy).DescribeCollection).Return(&milvuspb.DescribeCollectionResponse{
				Status: merr.Success(),
				Schema: &schemapb.CollectionSchema{Name: "test_coll"},
			}, nil).Build()

			// Call OnEnqueue so task.Base is initialized (BeginTs/EndTs are logged after Enqueue).
			mockey.Mock((*scheduler.DdTaskQueue).Enqueue).To(func(_ *scheduler.DdTaskQueue, t taskmodel.Task) error {
				_ = t.OnEnqueue()
				return nil
			}).Build()

			mockey.Mock((*TaskCondition).WaitToFinish).Return(nil).Build()

			_, err := node.AlterCollectionSchema(context.Background(), &milvuspb.AlterCollectionSchemaRequest{
				CollectionName: "test_coll",
			})
			assert.NoError(t, err)
		})
	})
}

func TestProxy_RefreshExternalCollection_AtomicSourceSpec(t *testing.T) {
	factory := dependency.NewDefaultFactory(true)
	ctx := context.Background()
	node, err := NewProxy(ctx, factory)
	require.NoError(t, err)
	node.UpdateStateCode(commonpb.StateCode_Healthy)

	cases := []struct {
		name          string
		src, spec     string
		wantSubstr    string
		secretSubstrs []string
	}{
		{"source only rejected", "s3://SOURCE_ACCESS_SENTINEL:SOURCE_SECRET_SENTINEL@bucket/p", "", "both provided or both omitted", []string{"SOURCE_ACCESS_SENTINEL", "SOURCE_SECRET_SENTINEL"}},
		{"spec only rejected", "", `{"format":"parquet","extfs":{"access_key_id":"AKIA_ERROR_SENTINEL","access_key_value":"SECRET_ERROR_SENTINEL"}}`, "both provided or both omitted", []string{"AKIA_ERROR_SENTINEL", "SECRET_ERROR_SENTINEL"}},
		{"http scheme rejected", "http://169.254.169.254/metadata", `{"format":"parquet"}`, "external_source is invalid", nil},
		{"file scheme rejected", "file:///etc/passwd", `{"format":"parquet"}`, "external_source is invalid", nil},
		{"ftp scheme rejected", "ftp://internal/data", `{"format":"parquet"}`, "external_source is invalid", nil},
		{"unknown scheme rejected", "xyz://nope/", `{"format":"parquet"}`, "external_source is invalid", nil},
		{"userinfo rejected", "s3://ak:sk@bucket/prefix", `{"format":"parquet"}`, "external_source is invalid", nil},
		{"invalid format includes validation detail", "s3://bucket/prefix", `{"format":"FORMAT_REFRESH_SECRET_SENTINEL"}`, "external_spec is invalid", nil},
		{"invalid extfs includes validation detail", "s3://bucket/prefix", `{"format":"parquet","extfs":{"access_key_id":"AK","access_key_value":"SK","region":"us-east-1","cloud_provider":"cloud_provider_refresh_secret_sentinel"}}`, "external_spec is invalid", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := node.RefreshExternalCollection(ctx, &milvuspb.RefreshExternalCollectionRequest{
				CollectionName: "any_collection",
				ExternalSource: tc.src,
				ExternalSpec:   tc.spec,
			})
			require.NoError(t, err)
			require.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrParameterInvalid)
			if tc.wantSubstr != "" {
				assert.Contains(t, resp.GetStatus().GetReason(), tc.wantSubstr)
			}
			for _, secret := range tc.secretSubstrs {
				assert.NotContains(t, resp.GetStatus().GetReason(), secret)
			}
		})
	}
}

func TestProxy_RefreshExternalCollection_ReusePathRequiresPersistedSourceSpec(t *testing.T) {
	metacache.MockWriteSchemaForTest(t)
	factory := dependency.NewDefaultFactory(true)
	ctx := context.Background()
	node, err := NewProxy(ctx, factory)
	require.NoError(t, err)
	node.UpdateStateCode(commonpb.StateCode_Healthy)

	mkInfo := func(src, spec string) *collectionInfo {
		schema := &schemapb.CollectionSchema{
			Name:           "demo",
			ExternalSource: src,
			ExternalSpec:   spec,
			Fields: []*schemapb.FieldSchema{
				{Name: "id", DataType: schemapb.DataType_Int64, ExternalField: "id"},
			},
		}
		return &collectionInfo{
			CollID: 1,
			Schema: &schemaInfo{CollectionSchema: schema},
		}
	}

	cases := []struct {
		name      string
		persisted *collectionInfo
		wantErr   bool
	}{
		{"persisted both empty rejected", mkInfo("", ""), true},
		{"persisted source empty rejected", mkInfo("", `{"format":"parquet"}`), true},
		{"persisted spec empty rejected", mkInfo("s3://bucket/p", ""), true},
	}
	cache := &MetaCache{}
	node.setMetaCache(cache)

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := mockey.Mock((*MetaCache).GetCollectionInfo).Return(tc.persisted, nil).Build()
			defer m.UnPatch()

			resp, err := node.RefreshExternalCollection(ctx, &milvuspb.RefreshExternalCollectionRequest{
				CollectionName: "demo",
			})
			require.NoError(t, err)
			if tc.wantErr {
				require.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrParameterInvalid)
				assert.Contains(t, resp.GetStatus().GetReason(), "no persisted external_source")
			} else {
				require.NoError(t, merr.Error(resp.GetStatus()))
			}
		})
	}
}

func TestProxy_ListRefreshExternalCollectionJobs_ListAll(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	node := &Proxy{mixCoord: &MixCoordMock{}}
	node.UpdateStateCode(commonpb.StateCode_Healthy)

	cache := &MetaCache{}
	node.setMetaCache(cache)

	cacheCalled := false
	mockGetCollectionInfo := mockey.Mock((*MetaCache).GetCollectionInfo).To(
		func(_ *MetaCache, _ context.Context, _ string, _ string, _ int64) (*collectionInfo, error) {
			cacheCalled = true
			return nil, errors.New("collection cache should not be used for list all")
		}).Build()
	defer mockGetCollectionInfo.UnPatch()

	var capturedCollectionID int64
	mockList := mockey.Mock((*MixCoordMock).ListRefreshExternalCollectionJobs).To(
		func(_ *MixCoordMock, _ context.Context, req *datapb.ListRefreshExternalCollectionJobsRequest, _ ...grpc.CallOption) (*datapb.ListRefreshExternalCollectionJobsResponse, error) {
			capturedCollectionID = req.GetCollectionId()
			return &datapb.ListRefreshExternalCollectionJobsResponse{
				Status: merr.Success(),
				Jobs: []*datapb.ExternalCollectionRefreshJob{
					{
						JobId:          1,
						CollectionName: "allowed",
						State:          indexpb.JobState_JobStateFinished,
						Progress:       100,
					},
					{
						JobId:          2,
						CollectionName: "blocked",
						State:          indexpb.JobState_JobStateFinished,
						Progress:       100,
					},
				},
			}, nil
		}).Build()
	defer mockList.UnPatch()

	resp, err := node.ListRefreshExternalCollectionJobs(ctx, &milvuspb.ListRefreshExternalCollectionJobsRequest{
		DbName: "default",
	})

	require.NoError(t, err)
	require.True(t, merr.Ok(resp.GetStatus()))
	assert.Equal(t, int64(0), capturedCollectionID)
	assert.False(t, cacheCalled)
	require.Len(t, resp.GetJobs(), 2)
	assert.Equal(t, int64(1), resp.GetJobs()[0].GetJobId())
	assert.Equal(t, "allowed", resp.GetJobs()[0].GetCollectionName())
	assert.Equal(t, int64(2), resp.GetJobs()[1].GetJobId())
	assert.Equal(t, "blocked", resp.GetJobs()[1].GetCollectionName())
}

func TestProxy_ListRefreshExternalCollectionJobs_ByCollection(t *testing.T) {
	metacache.MockWriteSchemaForTest(t)
	paramtable.Init()
	ctx := context.Background()
	node := &Proxy{mixCoord: &MixCoordMock{}}
	node.UpdateStateCode(commonpb.StateCode_Healthy)

	cache := &MetaCache{}
	node.setMetaCache(cache)

	schema := &schemapb.CollectionSchema{
		Name: "external_collection",
		Fields: []*schemapb.FieldSchema{
			{Name: "id", DataType: schemapb.DataType_Int64, ExternalField: "id"},
		},
	}
	mockGetCollectionInfo := mockey.Mock((*MetaCache).GetCollectionInfo).Return(&collectionInfo{
		CollID: 101,
		Schema: &schemaInfo{
			CollectionSchema: schema,
		},
	}, nil).Build()
	defer mockGetCollectionInfo.UnPatch()

	var capturedCollectionID int64
	mockList := mockey.Mock((*MixCoordMock).ListRefreshExternalCollectionJobs).To(
		func(_ *MixCoordMock, _ context.Context, req *datapb.ListRefreshExternalCollectionJobsRequest, _ ...grpc.CallOption) (*datapb.ListRefreshExternalCollectionJobsResponse, error) {
			capturedCollectionID = req.GetCollectionId()
			return &datapb.ListRefreshExternalCollectionJobsResponse{
				Status: merr.Success(),
				Jobs: []*datapb.ExternalCollectionRefreshJob{
					{
						JobId:          1,
						CollectionName: "external_collection",
						State:          indexpb.JobState_JobStateFinished,
						Progress:       100,
						ExternalSpec:   `{"format":"parquet","extfs":{"access_key_id":"AKIAEXAMPLE","access_key_value":"SUPERSECRET","region":"us-east-1"}}`,
					},
				},
			}, nil
		}).Build()
	defer mockList.UnPatch()

	resp, err := node.ListRefreshExternalCollectionJobs(ctx, &milvuspb.ListRefreshExternalCollectionJobsRequest{
		DbName:         "default",
		CollectionName: "external_collection",
	})

	require.NoError(t, err)
	require.True(t, merr.Ok(resp.GetStatus()))
	assert.Equal(t, int64(101), capturedCollectionID)
	require.Len(t, resp.GetJobs(), 1)
	redactedSpec := resp.GetJobs()[0].GetExternalSpec()
	assert.Contains(t, redactedSpec, `"access_key_id":"***"`)
	assert.Contains(t, redactedSpec, `"access_key_value":"***"`)
	assert.Contains(t, redactedSpec, `"region":"us-east-1"`)
	assert.NotContains(t, redactedSpec, "AKIAEXAMPLE")
	assert.NotContains(t, redactedSpec, "SUPERSECRET")
}

// Everything RegisterRestRouter publishes lands on the metrics port, where the
// gate classifies operator surface by a leading underscore. A console route
// added without that prefix would be silently sorted into the data plane —
// authenticated, but by the data plane's rule, so any valid user or API key
// could call it. The prefix is the whole classification, so pin it here rather
// than trusting a hand-copied list two packages away.
func TestRegisterRestRouterOnlyPublishesConsolePaths(t *testing.T) {
	gin.SetMode(gin.TestMode)
	engine := gin.New()
	(&Proxy{}).RegisterRestRouter(engine)

	routes := engine.Routes()
	require.NotEmpty(t, routes)
	for _, route := range routes {
		assert.True(t, strings.HasPrefix(route.Path, "/_"),
			"%s %s is registered by RegisterRestRouter but does not carry the /_ prefix "+
				"the metrics-port gate classifies console routes by",
			route.Method, route.Path)
	}
}

func TestNoRawDataSearchByPKProjection(t *testing.T) {
	for _, tc := range []struct {
		name, mode, field string
		reject            bool
	}{
		{name: "reject vector projection before lookup", mode: "true", field: "vec", reject: true},
		{name: "explicit locator", mode: "true", field: common.SourceLocationFieldName},
		{name: "ordinary output with mode false", mode: "false", field: "vec"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			schema := searchByPKTestSchema(false)
			schema.Properties = []*commonpb.KeyValuePair{{Key: common.ExternalCollectionNoRawDataModeKey, Value: tc.mode}}
			schema.Fields = append(schema.Fields, &schemapb.FieldSchema{
				FieldID: 102, Name: common.SourceLocationFieldName, DataType: schemapb.DataType_VarChar,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: fmt.Sprint(common.SourceLocationMaxLength)}},
			})
			collection := &collectionInfo{CollID: 1, Schema: mustNewSchemaInfo(schema)}
			getCollection := mockey.Mock((*MetaCache).GetCollectionInfo).Return(collection, nil).Build()
			defer getCollection.UnPatch()

			node := &Proxy{metaCache: &MetaCache{}}
			request := searchByPKRequest([]int64{1})
			request.OutputFields = []string{tc.field}
			preflight, err := node.preflightSearchByPK(context.Background(), request)
			if tc.reject {
				require.ErrorIs(t, err, merr.ErrParameterInvalid)
				require.ErrorContains(t, err, "no-raw-data mode")
				require.Nil(t, preflight)
				return
			}
			require.NoError(t, err)
			require.Same(t, collection, preflight.collectionInfo)
		})
	}
}

func TestNoRawDataSearchByPKPreflightRejectsDisallowedOptions(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*milvuspb.SearchRequest)
	}{
		{
			name: "aggregation",
			mutate: func(req *milvuspb.SearchRequest) {
				req.SearchAggregation = &commonpb.SearchAggregationSpec{Fields: []string{"id"}, Size: 1}
			},
		},
		{
			name: "highlighter",
			mutate: func(req *milvuspb.SearchRequest) {
				req.Highlighter = &commonpb.Highlighter{Type: commonpb.HighlightType_Semantic}
			},
		},
		{
			name: "group_by_field",
			mutate: func(req *milvuspb.SearchRequest) {
				req.SearchParams = append(req.SearchParams, &commonpb.KeyValuePair{Key: GroupByFieldKey, Value: "id"})
			},
		},
		{
			name: "order_by_source_location",
			mutate: func(req *milvuspb.SearchRequest) {
				req.SearchParams = append(req.SearchParams, &commonpb.KeyValuePair{Key: OrderByFieldsKey, Value: common.SourceLocationFieldName})
			},
		},
		{
			name: "dsl_referencing_source_location",
			mutate: func(req *milvuspb.SearchRequest) {
				req.Dsl = common.SourceLocationFieldName + ` == "s3://bucket/a#row=0"`
				req.DslType = commonpb.DslType_BoolExprV1
			},
		},
		{
			name: "dsl_referencing_source_location_omitted_dsl_type",
			mutate: func(req *milvuspb.SearchRequest) {
				req.Dsl = common.SourceLocationFieldName + ` == "s3://bucket/a#row=0"`
				req.DslType = commonpb.DslType_Dsl
			},
		},
		{
			name: "function_score_referencing_source_location",
			mutate: func(req *milvuspb.SearchRequest) {
				req.FunctionScore = &schemapb.FunctionScore{
					Functions: []*schemapb.FunctionSchema{{
						Name:            "decay_loc",
						Type:            schemapb.FunctionType_Rerank,
						InputFieldNames: []string{common.SourceLocationFieldName},
						Params:          []*commonpb.KeyValuePair{{Key: "reranker", Value: "decay"}},
					}},
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			schema := searchByPKTestSchema(false)
			schema.Properties = []*commonpb.KeyValuePair{{Key: common.ExternalCollectionNoRawDataModeKey, Value: "true"}}
			schema.Fields = append(schema.Fields, &schemapb.FieldSchema{
				FieldID: 102, Name: common.SourceLocationFieldName, DataType: schemapb.DataType_VarChar,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: fmt.Sprint(common.SourceLocationMaxLength)}},
			})
			collection := &collectionInfo{CollID: 1, Schema: mustNewSchemaInfo(schema)}
			getCollection := mockey.Mock((*MetaCache).GetCollectionInfo).Return(collection, nil).Build()
			defer getCollection.UnPatch()

			node := &Proxy{metaCache: &MetaCache{}}
			request := searchByPKRequest([]int64{1})
			request.OutputFields = []string{common.SourceLocationFieldName}
			tc.mutate(request)

			preflight, err := node.preflightSearchByPK(context.Background(), request)
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.Nil(t, preflight)
		})
	}
}

func TestProxyUpdateReplicateConfigurationTranslatesInvalidArgument(t *testing.T) {
	type testReplicateService struct{ streaming.ReplicateService }
	type testWALAccesser struct{ streaming.WALAccesser }

	rep := &testReplicateService{}
	wal := &testWALAccesser{}
	mReplicate := mockey.Mock((*testWALAccesser).Replicate).Return(rep).Build()
	defer mReplicate.UnPatch()
	mUpdate := mockey.Mock((*testReplicateService).UpdateReplicateConfiguration).
		Return(status.NewInvalidArgument("replication topology is not supported with no-raw-data collections")).Build()
	defer mUpdate.UnPatch()
	streaming.SetWALForTest(wal)
	defer streaming.RecoverWALForTest()

	node := &Proxy{}
	node.UpdateStateCode(commonpb.StateCode_Healthy)
	resp, err := node.UpdateReplicateConfiguration(context.Background(), &milvuspb.UpdateReplicateConfigurationRequest{})
	require.NoError(t, err)
	gotErr := merr.Error(resp)
	require.ErrorIs(t, gotErr, merr.ErrParameterInvalid)
	require.Equal(t, merr.InputError, merr.GetErrorType(gotErr))
	require.ErrorContains(t, gotErr, "no-raw-data")
}
