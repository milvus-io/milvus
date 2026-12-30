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

package rootcoord

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/coordinator/snmanager"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	"github.com/milvus-io/milvus/internal/metastore/kv/rootcoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/mocks/distributed/mock_streaming"
	"github.com/milvus-io/milvus/internal/mocks/mock_storage"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/server/mock_balancer"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/server/mock_broadcaster"
	mockrootcoord "github.com/milvus-io/milvus/internal/rootcoord/mocks"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/balance"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/channel"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/registry"
	mocktso "github.com/milvus-io/milvus/internal/tso/mocks"
	"github.com/milvus-io/milvus/internal/util/analyzer"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/internal/util/proxyutil"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/proxypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/rootcoordpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestMain(m *testing.M) {
	paramtable.Init()
	rand.Seed(time.Now().UnixNano())
	code := m.Run()
	os.Exit(code)
}

// testBoundIndexRecorder captures FieldIndexes applied through the fake
// CreateIndexV2 ack callback so DDL tests can assert on bound-index creation.
var testBoundIndexRecorder = struct {
	mu      sync.Mutex
	indexes []*indexpb.FieldIndex
}{}

func resetRecordedBoundIndexes() {
	testBoundIndexRecorder.mu.Lock()
	defer testBoundIndexRecorder.mu.Unlock()
	testBoundIndexRecorder.indexes = nil
}

func recordBoundIndex(fieldIndex *indexpb.FieldIndex) {
	testBoundIndexRecorder.mu.Lock()
	defer testBoundIndexRecorder.mu.Unlock()
	testBoundIndexRecorder.indexes = append(testBoundIndexRecorder.indexes, fieldIndex)
}

func recordedBoundIndexes() []*indexpb.FieldIndex {
	testBoundIndexRecorder.mu.Lock()
	defer testBoundIndexRecorder.mu.Unlock()
	return append([]*indexpb.FieldIndex(nil), testBoundIndexRecorder.indexes...)
}

func initStreamingSystemAndCore(t *testing.T) *Core {
	kv, _ := kvfactory.GetEtcdAndPath()
	path := funcutil.RandomString(10) + "/meta"
	catalogKV := etcdkv.NewEtcdKV(kv, path)

	testDB := newNameDb()
	collID2Meta := make(map[typeutil.UniqueID]*model.Collection)
	tso := mocktso.NewAllocator(t)
	tso.EXPECT().GenerateTSO(mock.Anything).Return(uint64(1), nil).Maybe()
	core := newTestCore(withHealthyCode(),
		withMeta(&MetaTable{
			ctx:              context.Background(),
			catalog:          rootcoord.NewCatalog(catalogKV),
			names:            testDB,
			aliases:          newNameDb(),
			dbName2Meta:      make(map[string]*model.Database),
			collID2Meta:      collID2Meta,
			partitionName2ID: make(map[int64]map[string]int64),
		}),
		withValidMixCoord(),
		withValidProxyManager(),
		withValidIDAllocator(),
		withTsoAllocator(tso),
		withBroker(newValidMockBroker()),
	)
	registry.ResetRegistration()
	RegisterDDLCallbacks(core)
	// TODO: we should merge all coordinator code into one package unit,
	// so these mock code can be replaced with the real code.
	registry.RegisterDropIndexV2AckCallback(func(ctx context.Context, result message.BroadcastResultDropIndexMessageV2) error {
		return nil
	})
	resetRecordedBoundIndexes()
	registry.RegisterCreateIndexV2AckCallback(func(ctx context.Context, result message.BroadcastResultCreateIndexMessageV2) error {
		recordBoundIndex(result.Message.MustBody().GetFieldIndex())
		return nil
	})
	registry.RegisterDropLoadConfigV2AckCallback(func(ctx context.Context, result message.BroadcastResultDropLoadConfigMessageV2) error {
		return nil
	})
	registry.RegisterDropSnapshotsByCollectionV2AckCallback(func(ctx context.Context, result message.BroadcastResultDropSnapshotsByCollectionMessageV2) error {
		return nil
	})

	wal := mock_streaming.NewMockWALAccesser(t)
	wal.EXPECT().ControlChannel().Return(funcutil.GetControlChannel("by-dev-rootcoord-dml_0")).Maybe()
	streaming.SetWALForTest(wal)

	bapi := mock_broadcaster.NewMockBroadcastAPI(t)
	bapi.EXPECT().Broadcast(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, msg message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
		// Stamp the header the way the real broadcaster does, control channel included.
		msg = msg.OverwriteBroadcastHeader(1)
		msg = message.WithBroadcastControlChannel(msg, streaming.WAL().ControlChannel())
		results := make(map[string]*message.AppendResult)
		for _, vchannel := range msg.BroadcastHeader().VChannels {
			results[vchannel] = &message.AppendResult{
				MessageID:              rmq.NewRmqID(1),
				TimeTick:               tsoutil.ComposeTSByTime(time.Now()),
				LastConfirmedMessageID: rmq.NewRmqID(1),
			}
		}
		wg := sync.WaitGroup{}
		for _, mutableMsg := range msg.SplitIntoMutableMessage() {
			result := results[mutableMsg.VChannel()]
			immutableMsg := mutableMsg.WithTimeTick(result.TimeTick).WithLastConfirmed(result.LastConfirmedMessageID).IntoImmutableMessage(result.MessageID)
			wg.Add(1)
			go func() { //nolint:gosec // context.Background is intentional for retries in test
				defer wg.Done()
				retry.Do(context.Background(), func() error {
					return registry.CallMessageAckOnceCallbacks(context.Background(), immutableMsg)
				}, retry.AttemptAlways())
			}()
		}
		wg.Wait()

		retry.Do(context.Background(), func() error {
			mlog.Info(context.TODO(), "broadcast message", mlog.FieldMessage(msg))
			return registry.CallMessageAckCallback(context.Background(), msg, results)
		}, retry.AttemptAlways())
		return &types.BroadcastAppendResult{}, nil
	}).Maybe()
	bapi.EXPECT().Close().Return().Maybe()

	mb := mock_broadcaster.NewMockBroadcaster(t)
	mb.EXPECT().WithResourceKeys(mock.Anything, mock.Anything).Return(bapi, nil).Maybe()
	mb.EXPECT().WithResourceKeys(mock.Anything, mock.Anything, mock.Anything).Return(bapi, nil).Maybe()
	mb.EXPECT().WithResourceKeys(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(bapi, nil).Maybe()
	mb.EXPECT().WithResourceKeys(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(bapi, nil).Maybe()
	mb.EXPECT().Close().Return().Maybe()
	broadcast.ResetBroadcaster()
	broadcast.Register(mb)

	snmanager.ResetStreamingNodeManager()
	b := mock_balancer.NewMockBalancer(t)
	b.EXPECT().AllocVirtualChannels(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, param balancer.AllocVChannelParam) ([]string, error) {
		vchannels := make([]string, 0, param.Num)
		for i := 0; i < param.Num; i++ {
			vchannels = append(vchannels, funcutil.GetVirtualChannel(fmt.Sprintf("%s-rootcoord-dml_%d_100v0", path, i), param.CollectionID, i))
		}
		return vchannels, nil
	}).Maybe()
	b.EXPECT().WaitUntilWALbasedDDLReady(mock.Anything).Return(nil).Maybe()
	b.EXPECT().WaitUntilSchemaDropReady(mock.Anything).Return(nil).Maybe()
	b.EXPECT().WatchChannelAssignments(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, callback balancer.WatchChannelAssignmentsCallback) error {
		<-ctx.Done()
		return ctx.Err()
	}).Maybe()
	b.EXPECT().Close().Return().Maybe()
	balance.ResetBalancer()
	balance.Register(b)
	channel.ResetStaticPChannelStatsManager()
	channel.RecoverPChannelStatsManager([]string{})
	return core
}

func TestRootCoord_CreateDatabase(t *testing.T) {
	t.Run("not healthy", func(t *testing.T) {
		c := newTestCore(withAbnormalCode())
		ctx := context.Background()
		resp, err := c.CreateDatabase(ctx, &milvuspb.CreateDatabaseRequest{})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_NotReadyServe, resp.GetErrorCode())
	})
}

func TestRootCoord_DropDatabase(t *testing.T) {
	t.Run("not healthy", func(t *testing.T) {
		c := newTestCore(withAbnormalCode())
		ctx := context.Background()
		resp, err := c.DropDatabase(ctx, &milvuspb.DropDatabaseRequest{})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_NotReadyServe, resp.GetErrorCode())
	})
}

func TestRootCoord_ListDatabases(t *testing.T) {
	t.Run("not healthy", func(t *testing.T) {
		c := newTestCore(withAbnormalCode())
		ctx := context.Background()
		resp, err := c.ListDatabases(ctx, &milvuspb.ListDatabasesRequest{})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_NotReadyServe, resp.GetStatus().GetErrorCode())
	})

	t.Run("failed to add task", func(t *testing.T) {
		c := newTestCore(withHealthyCode(),
			withInvalidScheduler())

		ctx := context.Background()
		resp, err := c.ListDatabases(ctx, &milvuspb.ListDatabasesRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("failed to execute", func(t *testing.T) {
		c := newTestCore(withHealthyCode(),
			withTaskFailScheduler())

		ctx := context.Background()
		resp, err := c.ListDatabases(ctx, &milvuspb.ListDatabasesRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("ok", func(t *testing.T) {
		c := newTestCore(withHealthyCode(),
			withValidScheduler())
		ctx := context.Background()
		resp, err := c.ListDatabases(ctx, &milvuspb.ListDatabasesRequest{})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})
}

func TestRootCoord_AlterDatabase(t *testing.T) {
	t.Run("not healthy", func(t *testing.T) {
		c := newTestCore(withAbnormalCode())
		ctx := context.Background()
		resp, err := c.AlterDatabase(ctx, &rootcoordpb.AlterDatabaseRequest{})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_NotReadyServe, resp.GetErrorCode())
	})

	t.Run("validate resource group failed", func(t *testing.T) {
		c := newTestCore(withHealthyCode(), withBroker(&mockBroker{
			ShowResourceGroupsFunc: func(ctx context.Context) ([]string, error) {
				return []string{"rg1"}, nil
			},
		}))
		ctx := context.Background()
		resp, err := c.AlterDatabase(ctx, &rootcoordpb.AlterDatabaseRequest{
			DbName: "db",
			Properties: []*commonpb.KeyValuePair{
				{Key: common.DatabaseResourceGroups, Value: "rg2"},
			},
		})
		require.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrResourceGroupNotFound)
	})
}

func TestCore_validateResourceGroups(t *testing.T) {
	t.Run("invalid level", func(t *testing.T) {
		c := newTestCore(withHealthyCode())
		err := c.validateResourceGroups(context.Background(), nil, "invalid")
		require.Error(t, err)
		require.Contains(t, err.Error(), "invalid level")
	})

	t.Run("broker error", func(t *testing.T) {
		c := newTestCore(withHealthyCode(), withBroker(&mockBroker{
			ShowResourceGroupsFunc: func(ctx context.Context) ([]string, error) {
				return nil, errors.New("broker error")
			},
		}))

		err := c.validateResourceGroups(context.Background(), []*commonpb.KeyValuePair{
			{Key: common.CollectionResourceGroups, Value: "rg1"},
		}, "collection")
		require.Error(t, err)
	})
}

func TestRootCoord_CreateCollection(t *testing.T) {
	t.Run("not healthy", func(t *testing.T) {
		c := newTestCore(withAbnormalCode())
		ctx := context.Background()
		resp, err := c.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetErrorCode())
	})
}

func TestRootCoord_DropCollection(t *testing.T) {
	t.Run("not healthy", func(t *testing.T) {
		c := newTestCore(withAbnormalCode())
		ctx := context.Background()
		resp, err := c.DropCollection(ctx, &milvuspb.DropCollectionRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetErrorCode())
	})
}

func TestRootCoord_TruncateCollection(t *testing.T) {
	t.Run("not healthy", func(t *testing.T) {
		c := newTestCore(withAbnormalCode())
		ctx := context.Background()
		resp, err := c.TruncateCollection(ctx, &milvuspb.TruncateCollectionRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})
}

func TestRootCoord_CreatePartition(t *testing.T) {
	t.Run("not healthy", func(t *testing.T) {
		c := newTestCore(withAbnormalCode())
		ctx := context.Background()
		resp, err := c.CreatePartition(ctx, &milvuspb.CreatePartitionRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetErrorCode())
	})
}

func TestRootCoord_DropPartition(t *testing.T) {
	t.Run("not healthy", func(t *testing.T) {
		c := newTestCore(withAbnormalCode())
		ctx := context.Background()
		resp, err := c.DropPartition(ctx, &milvuspb.DropPartitionRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetErrorCode())
	})
}

func TestRootCoord_CreateAlias(t *testing.T) {
	t.Run("not healthy", func(t *testing.T) {
		c := newTestCore(withAbnormalCode())
		ctx := context.Background()
		resp, err := c.CreateAlias(ctx, &milvuspb.CreateAliasRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetErrorCode())
	})
}

func TestRootCoord_DropAlias(t *testing.T) {
	t.Run("not healthy", func(t *testing.T) {
		c := newTestCore(withAbnormalCode())
		ctx := context.Background()
		resp, err := c.DropAlias(ctx, &milvuspb.DropAliasRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetErrorCode())
	})
}

func TestRootCoord_AlterAlias(t *testing.T) {
	t.Run("not healthy", func(t *testing.T) {
		c := newTestCore(withAbnormalCode())
		ctx := context.Background()
		resp, err := c.AlterAlias(ctx, &milvuspb.AlterAliasRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetErrorCode())
	})
}

func TestRootCoord_DescribeAlias(t *testing.T) {
	t.Run("not healthy", func(t *testing.T) {
		c := newTestCore(withAbnormalCode())
		ctx := context.Background()
		resp, err := c.DescribeAlias(ctx, &milvuspb.DescribeAliasRequest{Alias: "test"})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("failed to add task", func(t *testing.T) {
		c := newTestCore(withHealthyCode(),
			withInvalidScheduler(),
			withInvalidMeta())
		ctx := context.Background()
		resp, err := c.DescribeAlias(ctx, &milvuspb.DescribeAliasRequest{Alias: "test"})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("failed to execute", func(t *testing.T) {
		c := newTestCore(withHealthyCode(),
			withTaskFailScheduler(),
			withInvalidMeta())
		ctx := context.Background()
		resp, err := c.DescribeAlias(ctx, &milvuspb.DescribeAliasRequest{Alias: "test"})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("input alias is empty", func(t *testing.T) {
		c := newTestCore(withHealthyCode(),
			withValidScheduler())
		meta := newMockMetaTable()
		meta.DescribeAliasFunc = func(ctx context.Context, dbName, alias string, ts Timestamp) (string, error) {
			return "", nil
		}
		c.meta = meta
		ctx := context.Background()
		resp, err := c.DescribeAlias(ctx, &milvuspb.DescribeAliasRequest{})
		assert.NoError(t, err)
		// ParameterMissing (1101) projects to the legacy IllegalArgument like
		// every parameter-class error, so old SDKs don't see UnexpectedError.
		assert.Equal(t, commonpb.ErrorCode_IllegalArgument, resp.GetStatus().GetErrorCode())
		assert.Equal(t, int32(1101), resp.GetStatus().GetCode())
	})

	t.Run("normal case, everything is ok", func(t *testing.T) {
		c := newTestCore(withHealthyCode(),
			withValidScheduler())
		meta := newMockMetaTable()
		meta.DescribeAliasFunc = func(ctx context.Context, dbName, alias string, ts Timestamp) (string, error) {
			return "", nil
		}
		c.meta = meta
		ctx := context.Background()
		resp, err := c.DescribeAlias(ctx, &milvuspb.DescribeAliasRequest{Alias: "test"})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})
}

func TestRootCoord_ListAliases(t *testing.T) {
	t.Run("not healthy", func(t *testing.T) {
		c := newTestCore(withAbnormalCode())
		ctx := context.Background()
		resp, err := c.ListAliases(ctx, &milvuspb.ListAliasesRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("failed to add task", func(t *testing.T) {
		c := newTestCore(withHealthyCode(),
			withInvalidScheduler(),
			withInvalidMeta())
		ctx := context.Background()
		resp, err := c.ListAliases(ctx, &milvuspb.ListAliasesRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("failed to execute", func(t *testing.T) {
		c := newTestCore(withHealthyCode(),
			withTaskFailScheduler(),
			withInvalidMeta())
		ctx := context.Background()
		resp, err := c.ListAliases(ctx, &milvuspb.ListAliasesRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("normal case, everything is ok", func(t *testing.T) {
		c := newTestCore(withHealthyCode(),
			withValidScheduler())
		meta := newMockMetaTable()
		meta.ListAliasesFunc = func(ctx context.Context, dbName, collectionName string, ts Timestamp) ([]string, error) {
			return nil, nil
		}
		c.meta = meta
		ctx := context.Background()
		resp, err := c.ListAliases(ctx, &milvuspb.ListAliasesRequest{})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})
}

func TestRootCoord_DescribeCollection(t *testing.T) {
	t.Run("not healthy", func(t *testing.T) {
		c := newTestCore(withAbnormalCode())
		ctx := context.Background()
		resp, err := c.DescribeCollection(ctx, &milvuspb.DescribeCollectionRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
		resp, err = c.DescribeCollectionInternal(ctx, &milvuspb.DescribeCollectionRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("failed to add task", func(t *testing.T) {
		c := newTestCore(withHealthyCode(),
			withInvalidScheduler())

		ctx := context.Background()
		resp, err := c.DescribeCollection(ctx, &milvuspb.DescribeCollectionRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
		resp, err = c.DescribeCollectionInternal(ctx, &milvuspb.DescribeCollectionRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("failed to execute", func(t *testing.T) {
		c := newTestCore(withHealthyCode(),
			withTaskFailScheduler())

		ctx := context.Background()
		resp, err := c.DescribeCollection(ctx, &milvuspb.DescribeCollectionRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
		resp, err = c.DescribeCollectionInternal(ctx, &milvuspb.DescribeCollectionRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("normal case, everything is ok", func(t *testing.T) {
		c := newTestCore(withHealthyCode(),
			withValidScheduler())

		ctx := context.Background()
		resp, err := c.DescribeCollection(ctx, &milvuspb.DescribeCollectionRequest{})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
		resp, err = c.DescribeCollectionInternal(ctx, &milvuspb.DescribeCollectionRequest{})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})
}

func TestRootCoord_HasCollection(t *testing.T) {
	t.Run("not healthy", func(t *testing.T) {
		c := newTestCore(withAbnormalCode())
		ctx := context.Background()
		resp, err := c.HasCollection(ctx, &milvuspb.HasCollectionRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("failed to add task", func(t *testing.T) {
		c := newTestCore(withHealthyCode(),
			withInvalidScheduler())

		ctx := context.Background()
		resp, err := c.HasCollection(ctx, &milvuspb.HasCollectionRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("failed to execute", func(t *testing.T) {
		c := newTestCore(withHealthyCode(),
			withTaskFailScheduler())

		ctx := context.Background()
		resp, err := c.HasCollection(ctx, &milvuspb.HasCollectionRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("normal case, everything is ok", func(t *testing.T) {
		c := newTestCore(withHealthyCode(),
			withValidScheduler())

		ctx := context.Background()
		resp, err := c.HasCollection(ctx, &milvuspb.HasCollectionRequest{})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})
}

func TestRootCoord_ShowCollections(t *testing.T) {
	t.Run("not healthy", func(t *testing.T) {
		c := newTestCore(withAbnormalCode())
		ctx := context.Background()
		resp, err := c.ShowCollections(ctx, &milvuspb.ShowCollectionsRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("failed to add task", func(t *testing.T) {
		c := newTestCore(withHealthyCode(),
			withInvalidScheduler())

		ctx := context.Background()
		resp, err := c.ShowCollections(ctx, &milvuspb.ShowCollectionsRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("failed to execute", func(t *testing.T) {
		c := newTestCore(withHealthyCode(),
			withTaskFailScheduler())

		ctx := context.Background()
		resp, err := c.ShowCollections(ctx, &milvuspb.ShowCollectionsRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("normal case, everything is ok", func(t *testing.T) {
		c := newTestCore(withHealthyCode(),
			withValidScheduler())

		ctx := context.Background()
		resp, err := c.ShowCollections(ctx, &milvuspb.ShowCollectionsRequest{})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})
}

func TestRootCoord_ShowCollectionIDs(t *testing.T) {
	t.Run("not healthy", func(t *testing.T) {
		c := newTestCore(withAbnormalCode())
		ctx := context.Background()
		resp, err := c.ShowCollectionIDs(ctx, &rootcoordpb.ShowCollectionIDsRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("test failed", func(t *testing.T) {
		c := newTestCore(withHealthyCode())
		meta := mockrootcoord.NewIMetaTable(t)
		c.meta = meta

		ctx := context.Background()

		// specify db names
		meta.EXPECT().GetDatabaseByName(mock.Anything, mock.Anything, typeutil.MaxTimestamp).Return(nil, errors.New("mock err"))
		resp, err := c.ShowCollectionIDs(ctx, &rootcoordpb.ShowCollectionIDsRequest{
			DbNames:          []string{"db1"},
			AllowUnavailable: true,
		})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())

		// not specify db names
		meta.EXPECT().ListDatabases(mock.Anything, mock.Anything).Return(nil, errors.New("mock err"))
		resp, err = c.ShowCollectionIDs(ctx, &rootcoordpb.ShowCollectionIDsRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())

		// list collections failed
		meta.ExpectedCalls = nil
		meta.EXPECT().ListDatabases(mock.Anything, mock.Anything).Return(
			[]*model.Database{model.NewDatabase(rand.Int63(), "db1", etcdpb.DatabaseState_DatabaseCreated, nil)}, nil)
		meta.EXPECT().ListCollections(mock.Anything, mock.Anything, typeutil.MaxTimestamp, false).Return(nil, errors.New("mock err"))
		resp, err = c.ShowCollectionIDs(ctx, &rootcoordpb.ShowCollectionIDsRequest{
			AllowUnavailable: true,
		})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("normal case, everything is ok", func(t *testing.T) {
		c := newTestCore(withHealthyCode())
		meta := mockrootcoord.NewIMetaTable(t)
		meta.EXPECT().ListCollections(mock.Anything, mock.Anything, typeutil.MaxTimestamp, false).Return([]*model.Collection{}, nil)
		c.meta = meta

		ctx := context.Background()

		// specify db names
		meta.EXPECT().GetDatabaseByName(mock.Anything, mock.Anything, typeutil.MaxTimestamp).Return(
			model.NewDatabase(rand.Int63(), "db1", etcdpb.DatabaseState_DatabaseCreated, nil), nil)
		resp, err := c.ShowCollectionIDs(ctx, &rootcoordpb.ShowCollectionIDsRequest{
			DbNames:          []string{"db1"},
			AllowUnavailable: true,
		})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())

		// not specify db names
		meta.EXPECT().ListDatabases(mock.Anything, mock.Anything).Return(
			[]*model.Database{model.NewDatabase(rand.Int63(), "db1", etcdpb.DatabaseState_DatabaseCreated, nil)}, nil)
		resp, err = c.ShowCollectionIDs(ctx, &rootcoordpb.ShowCollectionIDsRequest{
			AllowUnavailable: true,
		})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})
}

func TestRootCoord_HasPartition(t *testing.T) {
	t.Run("not healthy", func(t *testing.T) {
		c := newTestCore(withAbnormalCode())
		ctx := context.Background()
		resp, err := c.HasPartition(ctx, &milvuspb.HasPartitionRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("failed to add task", func(t *testing.T) {
		c := newTestCore(withHealthyCode(),
			withInvalidScheduler())

		ctx := context.Background()
		resp, err := c.HasPartition(ctx, &milvuspb.HasPartitionRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("failed to execute", func(t *testing.T) {
		c := newTestCore(withHealthyCode(),
			withTaskFailScheduler())

		ctx := context.Background()
		resp, err := c.HasPartition(ctx, &milvuspb.HasPartitionRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("normal case, everything is ok", func(t *testing.T) {
		c := newTestCore(withHealthyCode(),
			withValidScheduler())

		ctx := context.Background()
		resp, err := c.HasPartition(ctx, &milvuspb.HasPartitionRequest{})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})
}

func TestRootCoord_ShowPartitions(t *testing.T) {
	t.Run("not healthy", func(t *testing.T) {
		c := newTestCore(withAbnormalCode())
		ctx := context.Background()
		resp, err := c.ShowPartitions(ctx, &milvuspb.ShowPartitionsRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
		resp, err = c.ShowPartitionsInternal(ctx, &milvuspb.ShowPartitionsRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("failed to add task", func(t *testing.T) {
		c := newTestCore(withHealthyCode(),
			withInvalidScheduler())

		ctx := context.Background()
		resp, err := c.ShowPartitions(ctx, &milvuspb.ShowPartitionsRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
		resp, err = c.ShowPartitionsInternal(ctx, &milvuspb.ShowPartitionsRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("failed to execute", func(t *testing.T) {
		c := newTestCore(withHealthyCode(),
			withTaskFailScheduler())
		ctx := context.Background()
		resp, err := c.ShowPartitions(ctx, &milvuspb.ShowPartitionsRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
		resp, err = c.ShowPartitionsInternal(ctx, &milvuspb.ShowPartitionsRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("normal case, everything is ok", func(t *testing.T) {
		c := newTestCore(withHealthyCode(),
			withValidScheduler())
		ctx := context.Background()
		resp, err := c.ShowPartitions(ctx, &milvuspb.ShowPartitionsRequest{})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
		resp, err = c.ShowPartitionsInternal(ctx, &milvuspb.ShowPartitionsRequest{})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})
}

func TestRootCoord_AllocTimestamp(t *testing.T) {
	t.Run("not healthy", func(t *testing.T) {
		ctx := context.Background()
		c := newTestCore(withAbnormalCode())
		resp, err := c.AllocTimestamp(ctx, &rootcoordpb.AllocTimestampRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("failed to allocate ts", func(t *testing.T) {
		ctx := context.Background()
		c := newTestCore(withHealthyCode(),
			withInvalidTsoAllocator())
		resp, err := c.AllocTimestamp(ctx, &rootcoordpb.AllocTimestampRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("normal case", func(t *testing.T) {
		alloc := newMockTsoAllocator()
		count := uint32(10)
		ts := Timestamp(100)
		alloc.GenerateTSOF = func(count uint32) (uint64, error) {
			// end ts
			return ts, nil
		}
		ctx := context.Background()
		c := newTestCore(withHealthyCode(),
			withTsoAllocator(alloc))
		resp, err := c.AllocTimestamp(ctx, &rootcoordpb.AllocTimestampRequest{Count: count})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
		// begin ts
		assert.Equal(t, ts-uint64(count)+1, resp.GetTimestamp())
		assert.Equal(t, count, resp.GetCount())
	})

	t.Run("block timestamp", func(t *testing.T) {
		alloc := newMockTsoAllocator()
		count := uint32(10)
		current := time.Now()
		ts := tsoutil.ComposeTSByTimeWithLogical(current.Add(time.Second), 1)
		alloc.GenerateTSOF = func(count uint32) (uint64, error) {
			// end ts
			return ts, nil
		}
		alloc.GetLastSavedTimeF = func() time.Time {
			return current
		}
		ctx := context.Background()
		c := newTestCore(withHealthyCode(),
			withTsoAllocator(alloc))
		resp, err := c.AllocTimestamp(ctx, &rootcoordpb.AllocTimestampRequest{
			Count:          count,
			BlockTimestamp: tsoutil.ComposeTSByTime(current.Add(time.Second)),
		})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
		// begin ts
		assert.Equal(t, ts-uint64(count)+1, resp.GetTimestamp())
		assert.Equal(t, count, resp.GetCount())
	})
}

func TestRootCoord_AllocID(t *testing.T) {
	t.Run("not healthy", func(t *testing.T) {
		ctx := context.Background()
		c := newTestCore(withAbnormalCode())
		resp, err := c.AllocID(ctx, &rootcoordpb.AllocIDRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("failed to allocate id", func(t *testing.T) {
		ctx := context.Background()
		c := newTestCore(withHealthyCode(),
			withInvalidIDAllocator())
		resp, err := c.AllocID(ctx, &rootcoordpb.AllocIDRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("normal case", func(t *testing.T) {
		alloc := newMockIDAllocator()
		id := UniqueID(100)
		alloc.AllocF = func(count uint32) (UniqueID, UniqueID, error) {
			return id, id + int64(count), nil
		}
		count := uint32(10)
		ctx := context.Background()
		c := newTestCore(withHealthyCode(),
			withIDAllocator(alloc))
		resp, err := c.AllocID(ctx, &rootcoordpb.AllocIDRequest{Count: count})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
		assert.Equal(t, id, resp.GetID())
		assert.Equal(t, count, resp.GetCount())
	})
}

func TestRootCoord_UpdateChannelTimeTick(t *testing.T) {
	t.Run("not healthy", func(t *testing.T) {
		ctx := context.Background()
		c := newTestCore(withAbnormalCode())
		resp, err := c.UpdateChannelTimeTick(ctx, &internalpb.ChannelTimeTickMsg{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetErrorCode())
	})

	t.Run("invalid msg type", func(t *testing.T) {
		ctx := context.Background()
		c := newTestCore(withHealthyCode())
		resp, err := c.UpdateChannelTimeTick(ctx, &internalpb.ChannelTimeTickMsg{Base: &commonpb.MsgBase{MsgType: commonpb.MsgType_DropCollection}})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetErrorCode())
	})

	t.Run("invalid msg", func(t *testing.T) {
		defer cleanTestEnv()

		ticker := newRocksMqTtSynchronizer()

		ctx := context.Background()
		c := newTestCore(withHealthyCode(),
			withTtSynchronizer(ticker))

		// the length of channel names & timestamps mismatch.
		resp, err := c.UpdateChannelTimeTick(ctx, &internalpb.ChannelTimeTickMsg{
			Base: &commonpb.MsgBase{
				MsgType: commonpb.MsgType_TimeTick,
			},
			ChannelNames: []string{funcutil.GenRandomStr()},
			Timestamps:   []uint64{},
		})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetErrorCode())
	})

	t.Run("normal case", func(t *testing.T) {
		defer cleanTestEnv()

		source := int64(20220824)
		ts := Timestamp(100)
		defaultTs := Timestamp(101)

		ticker := newRocksMqTtSynchronizer()
		ticker.addSession(&sessionutil.Session{SessionRaw: sessionutil.SessionRaw{ServerID: source}})

		ctx := context.Background()
		c := newTestCore(withHealthyCode(),
			withTtSynchronizer(ticker))

		resp, err := c.UpdateChannelTimeTick(ctx, &internalpb.ChannelTimeTickMsg{
			Base: &commonpb.MsgBase{
				SourceID: source,
				MsgType:  commonpb.MsgType_TimeTick,
			},
			ChannelNames:     []string{funcutil.GenRandomStr()},
			Timestamps:       []uint64{ts},
			DefaultTimestamp: defaultTs,
		})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetErrorCode())
	})
}

func TestRootCoord_InvalidateCollectionMetaCache(t *testing.T) {
	t.Run("not healthy", func(t *testing.T) {
		ctx := context.Background()
		c := newTestCore(withAbnormalCode())
		resp, err := c.InvalidateCollectionMetaCache(ctx, &proxypb.InvalidateCollMetaCacheRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetErrorCode())
	})

	t.Run("failed to invalidate cache", func(t *testing.T) {
		ctx := context.Background()
		c := newTestCore(withHealthyCode(),
			withInvalidProxyManager())
		resp, err := c.InvalidateCollectionMetaCache(ctx, &proxypb.InvalidateCollMetaCacheRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetErrorCode())
	})

	t.Run("normal case", func(t *testing.T) {
		ctx := context.Background()
		c := newTestCore(withHealthyCode(),
			withValidProxyManager())
		resp, err := c.InvalidateCollectionMetaCache(ctx, &proxypb.InvalidateCollMetaCacheRequest{})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetErrorCode())
	})
}

func TestRootCoord_RenameCollection(t *testing.T) {
	t.Run("not healthy", func(t *testing.T) {
		ctx := context.Background()
		c := newTestCore(withAbnormalCode())
		resp, err := c.RenameCollection(ctx, &milvuspb.RenameCollectionRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetErrorCode())
	})
}

func TestRootCoord_ListPolicy(t *testing.T) {
	t.Run("expand privilege groups", func(t *testing.T) {
		meta := mockrootcoord.NewIMetaTable(t)
		c := newTestCore(withHealthyCode(), withMeta(meta))
		ctx := context.Background()

		meta.EXPECT().ListPolicy(ctx, util.DefaultTenant).Return([]*milvuspb.GrantEntity{
			{
				ObjectName: "*",
				Object: &milvuspb.ObjectEntity{
					Name: "Global",
				},
				Role:    &milvuspb.RoleEntity{Name: "role"},
				Grantor: &milvuspb.GrantorEntity{Privilege: &milvuspb.PrivilegeEntity{Name: "CollectionAdmin"}},
			},
		}, nil)

		meta.EXPECT().ListPrivilegeGroups(ctx).Return([]*milvuspb.PrivilegeGroupInfo{}, nil)

		meta.EXPECT().ListUserRole(ctx, util.DefaultTenant).Return([]string{}, nil)

		resp, err := c.ListPolicy(ctx, &internalpb.ListPolicyRequest{})
		assert.Equal(t, len(Params.RbacConfig.GetDefaultPrivilegeGroup("CollectionAdmin").Privileges), len(resp.PolicyInfos))
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.Status.ErrorCode)
	})
}

func TestRootCoord_ShowConfigurations(t *testing.T) {
	t.Run("not healthy", func(t *testing.T) {
		ctx := context.Background()
		c := newTestCore(withAbnormalCode())
		resp, err := c.ShowConfigurations(ctx, &internalpb.ShowConfigurationsRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("normal case", func(t *testing.T) {
		paramtable.Init()

		pattern := "rootcoord.Port"
		req := &internalpb.ShowConfigurationsRequest{
			Base: &commonpb.MsgBase{
				MsgID: rand.Int63(),
			},
			Pattern: pattern,
		}

		ctx := context.Background()
		c := newTestCore(withHealthyCode())
		resp, err := c.ShowConfigurations(ctx, req)
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
		assert.Equal(t, 1, len(resp.GetConfiguations()))
		assert.Equal(t, "rootcoord.port", resp.GetConfiguations()[0].Key)
	})
}

func TestRootCoord_GetMetrics(t *testing.T) {
	t.Run("not healthy", func(t *testing.T) {
		ctx := context.Background()
		c := newTestCore(withAbnormalCode())
		resp, err := c.GetMetrics(ctx, &milvuspb.GetMetricsRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("failed to parse metric type", func(t *testing.T) {
		req := &milvuspb.GetMetricsRequest{
			Request: "invalid request",
		}
		ctx := context.Background()
		c := newTestCore(withHealthyCode())
		resp, err := c.GetMetrics(ctx, req)
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("unsupported metric type", func(t *testing.T) {
		// unsupported metric type
		unsupportedMetricType := "unsupported"
		req, err := metricsinfo.ConstructRequestByMetricType(unsupportedMetricType)
		assert.NoError(t, err)
		ctx := context.Background()
		c := newTestCore(withHealthyCode())
		resp, err := c.GetMetrics(ctx, req)
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("normal case", func(t *testing.T) {
		systemInfoMetricType := metricsinfo.SystemInfoMetrics
		req, err := metricsinfo.ConstructRequestByMetricType(systemInfoMetricType)
		assert.NoError(t, err)
		ctx := context.Background()
		c := newTestCore(withHealthyCode(),
			withMetricsCacheManager())
		resp, err := c.GetMetrics(ctx, req)
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("get system info metrics from cache", func(t *testing.T) {
		systemInfoMetricType := metricsinfo.SystemInfoMetrics
		req, err := metricsinfo.ConstructRequestByMetricType(systemInfoMetricType)
		assert.NoError(t, err)
		ctx := context.Background()
		c := newTestCore(withHealthyCode(),
			withMetricsCacheManager())
		c.metricsCacheManager.UpdateSystemInfoMetrics(&milvuspb.GetMetricsResponse{
			Status:        merr.Success(),
			Response:      "cached response",
			ComponentName: "cached component",
		})
		resp, err := c.GetMetrics(ctx, req)
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("get system info metrics, cache miss", func(t *testing.T) {
		systemInfoMetricType := metricsinfo.SystemInfoMetrics
		req, err := metricsinfo.ConstructRequestByMetricType(systemInfoMetricType)
		assert.NoError(t, err)
		ctx := context.Background()
		c := newTestCore(withHealthyCode(),
			withMetricsCacheManager())
		c.metricsCacheManager.InvalidateSystemInfoMetrics()
		resp, err := c.GetMetrics(ctx, req)
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("get system info metrics", func(t *testing.T) {
		systemInfoMetricType := metricsinfo.SystemInfoMetrics
		req, err := metricsinfo.ConstructRequestByMetricType(systemInfoMetricType)
		assert.NoError(t, err)
		ctx := context.Background()
		c := newTestCore(withHealthyCode(),
			withMetricsCacheManager())
		ret, err := c.getSystemInfoMetrics(ctx, req)
		assert.NoError(t, err)
		assert.NotEmpty(t, ret)
	})
}

func TestCore_Rbac(t *testing.T) {
	ctx := context.Background()
	c := &Core{
		ctx: ctx,
	}

	// not healthy.
	c.UpdateStateCode(commonpb.StateCode_Abnormal)

	{
		resp, err := c.CreateCredential(ctx, &internalpb.CredentialInfo{})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_NotReadyServe, resp.ErrorCode)
	}

	{
		resp, err := c.DeleteCredential(ctx, &milvuspb.DeleteCredentialRequest{})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_NotReadyServe, resp.ErrorCode)
	}

	{
		resp, err := c.UpdateCredential(ctx, &internalpb.CredentialInfo{})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_NotReadyServe, resp.ErrorCode)
	}

	{
		resp, err := c.GetCredential(ctx, &rootcoordpb.GetCredentialRequest{})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_NotReadyServe, resp.GetStatus().GetErrorCode())
	}

	{
		resp, err := c.ListCredUsers(ctx, &milvuspb.ListCredUsersRequest{})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_NotReadyServe, resp.GetStatus().GetErrorCode())
	}

	{
		resp, err := c.CreateRole(ctx, &milvuspb.CreateRoleRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.ErrorCode)
	}

	{
		resp, err := c.DropRole(ctx, &milvuspb.DropRoleRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.ErrorCode)
	}

	{
		resp, err := c.OperateUserRole(ctx, &milvuspb.OperateUserRoleRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.ErrorCode)
	}

	{
		resp, err := c.SelectRole(ctx, &milvuspb.SelectRoleRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	}

	{
		resp, err := c.SelectUser(ctx, &milvuspb.SelectUserRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	}

	{
		resp, err := c.OperatePrivilege(ctx, &milvuspb.OperatePrivilegeRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.ErrorCode)
	}

	{
		resp, err := c.SelectGrant(ctx, &milvuspb.SelectGrantRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	}

	{
		resp, err := c.ListPolicy(ctx, &internalpb.ListPolicyRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	}
}

func TestCore_sendMinDdlTsAsTt(t *testing.T) {
	ticker := newRocksMqTtSynchronizer()
	ddlManager := newMockDdlTsLockManager()
	ddlManager.GetMinDdlTsFunc = func() Timestamp {
		return 100
	}
	sched := newMockScheduler()
	sched.GetMinDdlTsFunc = func() Timestamp {
		return 100
	}
	c := newTestCore(
		withTtSynchronizer(ticker),
		withDdlTsLockManager(ddlManager),
		withScheduler(sched))

	c.UpdateStateCode(commonpb.StateCode_Healthy)

	c.sendMinDdlTsAsTt() // no session.
	ticker.addSession(&sessionutil.Session{SessionRaw: sessionutil.SessionRaw{ServerID: TestRootCoordID}})
	c.sendMinDdlTsAsTt()
	sched.GetMinDdlTsFunc = func() Timestamp {
		return typeutil.ZeroTimestamp
	}
	c.sendMinDdlTsAsTt() // zero ts
	sched.GetMinDdlTsFunc = func() Timestamp {
		return typeutil.MaxTimestamp
	}
	ddlManager.GetMinDdlTsFunc = func() Timestamp {
		return typeutil.MaxTimestamp
	}
	c.sendMinDdlTsAsTt()
}

func TestCore_startTimeTickLoop(t *testing.T) {
	ticker := newRocksMqTtSynchronizer()
	ticker.addSession(&sessionutil.Session{SessionRaw: sessionutil.SessionRaw{ServerID: TestRootCoordID}})
	ddlManager := newMockDdlTsLockManager()
	ddlManager.GetMinDdlTsFunc = func() Timestamp {
		return 100
	}
	sched := newMockScheduler()
	sched.GetMinDdlTsFunc = func() Timestamp {
		return 100
	}
	c := newTestCore(
		withTtSynchronizer(ticker),
		withDdlTsLockManager(ddlManager),
		withScheduler(sched))
	ctx, cancel := context.WithCancel(context.Background())
	c.ctx = ctx
	paramtable.Get().Save(Params.ProxyCfg.TimeTickInterval.Key, "1")
	c.wg.Add(1)
	c.UpdateStateCode(commonpb.StateCode_Initializing)
	go c.startTimeTickLoop()

	time.Sleep(time.Millisecond * 4)
	cancel()
	c.wg.Wait()
}

// make sure the main functions work well when EnableActiveStandby=true
// func TestRootcoord_EnableActiveStandby(t *testing.T) {
// 	randVal := rand.Int()
// 	paramtable.Init()
// 	registry.ResetRegistration()
// 	Params.Save("etcd.rootPath", fmt.Sprintf("/%d", randVal))
// 	// Need to reset global etcd to follow new path
// 	kvfactory.CloseEtcdClient()
// 	paramtable.Get().Save(Params.RootCoordCfg.EnableActiveStandby.Key, "true")
// 	defer paramtable.Get().Reset(Params.RootCoordCfg.EnableActiveStandby.Key)
// 	paramtable.Get().Save(Params.CommonCfg.RootCoordTimeTick.Key, fmt.Sprintf("rootcoord-time-tick-%d", randVal))
// 	defer paramtable.Get().Reset(Params.CommonCfg.RootCoordTimeTick.Key)
// 	paramtable.Get().Save(Params.CommonCfg.RootCoordStatistics.Key, fmt.Sprintf("rootcoord-statistics-%d", randVal))
// 	defer paramtable.Get().Reset(Params.CommonCfg.RootCoordStatistics.Key)
// 	paramtable.Get().Save(Params.CommonCfg.RootCoordDml.Key, fmt.Sprintf("rootcoord-dml-test-%d", randVal))
// 	defer paramtable.Get().Reset(Params.CommonCfg.RootCoordDml.Key)

// 	ctx := context.Background()
// 	coreFactory := dependency.NewDefaultFactory(true)
// 	etcdCli, err := etcd.GetEtcdClient(
// 		Params.EtcdCfg.UseEmbedEtcd.GetAsBool(),
// 		Params.EtcdCfg.EtcdUseSSL.GetAsBool(),
// 		Params.EtcdCfg.Endpoints.GetAsStrings(),
// 		Params.EtcdCfg.EtcdTLSCert.GetValue(),
// 		Params.EtcdCfg.EtcdTLSKey.GetValue(),
// 		Params.EtcdCfg.EtcdTLSCACert.GetValue(),
// 		Params.EtcdCfg.EtcdTLSMinVersion.GetValue())
// 	assert.NoError(t, err)
// 	defer etcdCli.Close()
// 	core, err := NewCore(ctx, coreFactory)
// 	core.etcdCli = etcdCli
// 	assert.NoError(t, err)
// 	core.SetTiKVClient(tikv.SetupLocalTxn())

// 	err = core.Init()
// 	assert.NoError(t, err)
// 	assert.Equal(t, commonpb.StateCode_StandBy, core.GetStateCode())
// 	err = core.Register()
// 	assert.NoError(t, err)
// 	err = core.Start()
// 	assert.NoError(t, err)

// 	assert.Eventually(t, func() bool {
// 		return core.GetStateCode() == commonpb.StateCode_Healthy
// 	}, time.Second*5, time.Millisecond*200)
// 	resp, err := core.DescribeCollection(ctx, &milvuspb.DescribeCollectionRequest{
// 		Base: &commonpb.MsgBase{
// 			MsgType:   commonpb.MsgType_DescribeCollection,
// 			MsgID:     0,
// 			Timestamp: 0,
// 			SourceID:  paramtable.GetNodeID(),
// 		},
// 		CollectionName: "unexist",
// 	})
// 	assert.NoError(t, err)
// 	assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
// 	err = core.Stop()
// 	assert.NoError(t, err)
// }

// make sure the main functions work well when EnableActiveStandby=false
func TestRootCoord_AlterCollection(t *testing.T) {
	t.Run("not healthy", func(t *testing.T) {
		ctx := context.Background()
		c := newTestCore(withAbnormalCode())
		resp, err := c.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetErrorCode())
	})

	t.Run("validate resource group failed", func(t *testing.T) {
		ctx := context.Background()
		c := newTestCore(withHealthyCode(), withBroker(&mockBroker{
			ShowResourceGroupsFunc: func(ctx context.Context) ([]string, error) {
				return []string{"rg1"}, nil
			},
		}))
		resp, err := c.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
			DbName:         "db",
			CollectionName: "collection",
			Properties: []*commonpb.KeyValuePair{
				{Key: common.CollectionResourceGroups, Value: "rg2"},
			},
		})
		require.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrResourceGroupNotFound)
	})
}

func TestRootCoord_AddCollectionFunction(t *testing.T) {
	t.Run("not healthy", func(t *testing.T) {
		ctx := context.Background()
		c := newTestCore(withAbnormalCode())
		resp, err := c.AddCollectionFunction(ctx, &milvuspb.AddCollectionFunctionRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetErrorCode())
	})

	// Deprecated legacy RPC: always rejects (add BM25/MinHash via add_function_field,
	// define TextEmbedding at collection creation).
	t.Run("rejected", func(t *testing.T) {
		ctx := context.Background()
		c := newTestCore(withHealthyCode())
		resp, err := c.AddCollectionFunction(ctx, &milvuspb.AddCollectionFunctionRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetErrorCode())
	})
}

func TestRootCoord_DropCollectionFunction(t *testing.T) {
	t.Run("not healthy", func(t *testing.T) {
		ctx := context.Background()
		c := newTestCore(withAbnormalCode())
		resp, err := c.DropCollectionFunction(ctx, &milvuspb.DropCollectionFunctionRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetErrorCode())
	})

	// Deprecated legacy RPC: always rejects (drop routes through drop_function_field).
	t.Run("rejected", func(t *testing.T) {
		ctx := context.Background()
		c := newTestCore(withHealthyCode())
		resp, err := c.DropCollectionFunction(ctx, &milvuspb.DropCollectionFunctionRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetErrorCode())
	})
}

func TestRootCoord_AlterCollectionFunction(t *testing.T) {
	t.Run("not healthy", func(t *testing.T) {
		ctx := context.Background()
		c := newTestCore(withAbnormalCode())
		resp, err := c.AlterCollectionFunction(ctx, &milvuspb.AlterCollectionFunctionRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetErrorCode())
	})

	t.Run("run ok", func(t *testing.T) {
		ctx := context.Background()
		c := initStreamingSystemAndCore(t)
		defer c.Stop()
		mocker := mockey.Mock((*Core).broadcastAlterCollectionForAlterFunction).Return(nil).Build()
		defer mocker.UnPatch()
		resp, err := c.AlterCollectionFunction(ctx, &milvuspb.AlterCollectionFunctionRequest{})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetErrorCode())
	})

	t.Run("run failed", func(t *testing.T) {
		ctx := context.Background()
		c := initStreamingSystemAndCore(t)
		defer c.Stop()
		mocker := mockey.Mock((*Core).broadcastAlterCollectionForAlterFunction).Return(fmt.Errorf("")).Build()
		defer mocker.UnPatch()
		resp, err := c.AlterCollectionFunction(ctx, &milvuspb.AlterCollectionFunctionRequest{})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_UnexpectedError, resp.GetErrorCode())
	})
}

func TestRootCoord_AlterCollectionSchema(t *testing.T) {
	t.Run("not healthy", func(t *testing.T) {
		ctx := context.Background()
		c := newTestCore(withAbnormalCode())
		resp, err := c.AlterCollectionSchema(ctx, &milvuspb.AlterCollectionSchemaRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetAlterStatus().GetErrorCode())
	})

	t.Run("run ok", func(t *testing.T) {
		ctx := context.Background()
		c := initStreamingSystemAndCore(t)
		defer c.Stop()
		mocker := mockey.Mock((*Core).broadcastAlterCollectionSchema).Return(nil).Build()
		defer mocker.UnPatch()
		resp, err := c.AlterCollectionSchema(ctx, &milvuspb.AlterCollectionSchemaRequest{})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetAlterStatus().GetErrorCode())
	})

	t.Run("run failed", func(t *testing.T) {
		ctx := context.Background()
		c := initStreamingSystemAndCore(t)
		defer c.Stop()
		mocker := mockey.Mock((*Core).broadcastAlterCollectionSchema).Return(fmt.Errorf("mock broadcast error")).Build()
		defer mocker.UnPatch()
		resp, err := c.AlterCollectionSchema(ctx, &milvuspb.AlterCollectionSchemaRequest{})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetAlterStatus().GetErrorCode())
	})
}

func TestRootCoord_CheckHealth(t *testing.T) {
	// getQueryCoordMetricsFunc := func(tt typeutil.Timestamp) (*milvuspb.GetMetricsResponse, error) {
	// 	clusterTopology := metricsinfo.QueryClusterTopology{
	// 		ConnectedNodes: []metricsinfo.QueryNodeInfos{
	// 			{
	// 				QuotaMetrics: &metricsinfo.QueryNodeQuotaMetrics{
	// 					Fgm: metricsinfo.FlowGraphMetric{
	// 						MinFlowGraphChannel: "ch1",
	// 						MinFlowGraphTt:      tt,
	// 						NumFlowGraph:        1,
	// 					},
	// 				},
	// 			},
	// 		},
	// 	}

	// 	resp, _ := metricsinfo.MarshalTopology(metricsinfo.QueryCoordTopology{Cluster: clusterTopology})
	// 	return &milvuspb.GetMetricsResponse{
	// 		Status:        merr.Success(),
	// 		Response:      resp,
	// 		ComponentName: metricsinfo.ConstructComponentName(typeutil.QueryCoordRole, 0),
	// 	}, nil
	// }

	// getDataCoordMetricsFunc := func(tt typeutil.Timestamp) (*milvuspb.GetMetricsResponse, error) {
	// 	clusterTopology := metricsinfo.DataClusterTopology{
	// 		ConnectedDataNodes: []metricsinfo.DataNodeInfos{
	// 			{
	// 				QuotaMetrics: &metricsinfo.DataNodeQuotaMetrics{
	// 					Fgm: metricsinfo.FlowGraphMetric{
	// 						MinFlowGraphChannel: "ch1",
	// 						MinFlowGraphTt:      tt,
	// 						NumFlowGraph:        1,
	// 					},
	// 				},
	// 			},
	// 		},
	// 	}

	// 	resp, _ := metricsinfo.MarshalTopology(metricsinfo.DataCoordTopology{Cluster: clusterTopology})
	// 	return &milvuspb.GetMetricsResponse{
	// 		Status:        merr.Success(),
	// 		Response:      resp,
	// 		ComponentName: metricsinfo.ConstructComponentName(typeutil.DataCoordRole, 0),
	// 	}, nil
	// }

	// querynodeTT := tsoutil.ComposeTSByTime(time.Now().Add(-1 * time.Minute))
	// datanodeTT := tsoutil.ComposeTSByTime(time.Now().Add(-2 * time.Minute))

	// dcClient := mocks.NewMixCoord(t)
	// dcClient.EXPECT().GetMetrics(mock.Anything, mock.Anything).Return(getDataCoordMetricsFunc(datanodeTT))
	// dcClient.EXPECT().GetMetrics(mock.Anything, mock.Anything).Return(getQueryCoordMetricsFunc(querynodeTT))

	// errDataCoordClient := mocks.NewMixCoord(t)
	// errDataCoordClient.EXPECT().GetMetrics(mock.Anything, mock.Anything).Return(nil, errors.New("error"))
	// errDataCoordClient.EXPECT().GetMetrics(mock.Anything, mock.Anything).Return(nil, errors.New("error"))

	// t.Run("not healthy", func(t *testing.T) {
	// 	ctx := context.Background()
	// 	c := newTestCore(withAbnormalCode())
	// 	resp, err := c.CheckHealth(ctx, &milvuspb.CheckHealthRequest{})
	// 	assert.NoError(t, err)
	// 	assert.Equal(t, false, resp.IsHealthy)
	// 	assert.NotEmpty(t, resp.Reasons)
	// })

	// t.Run("ok with disabled tt lag configuration", func(t *testing.T) {
	// 	v := Params.QuotaConfig.MaxTimeTickDelay.GetValue()
	// 	Params.Save(Params.QuotaConfig.MaxTimeTickDelay.Key, "-1")
	// 	defer Params.Save(Params.QuotaConfig.MaxTimeTickDelay.Key, v)

	// 	c := newTestCore(withHealthyCode(), withValidProxyManager())
	// 	ctx := context.Background()
	// 	resp, err := c.CheckHealth(ctx, &milvuspb.CheckHealthRequest{})
	// 	assert.NoError(t, err)
	// 	assert.Equal(t, true, resp.IsHealthy)
	// 	assert.Empty(t, resp.Reasons)
	// })

	// t.Run("proxy health check fail with invalid proxy", func(t *testing.T) {
	// 	v := Params.QuotaConfig.MaxTimeTickDelay.GetValue()
	// 	Params.Save(Params.QuotaConfig.MaxTimeTickDelay.Key, "6000")
	// 	defer Params.Save(Params.QuotaConfig.MaxTimeTickDelay.Key, v)

	// 	c := newTestCore(withHealthyCode(), withInvalidProxyManager(), withMixCoord(dcClient))

	// 	ctx := context.Background()
	// 	resp, err := c.CheckHealth(ctx, &milvuspb.CheckHealthRequest{})
	// 	assert.NoError(t, err)
	// 	assert.Equal(t, false, resp.IsHealthy)
	// 	assert.NotEmpty(t, resp.Reasons)
	// })

	// t.Run("proxy health check fail with get metrics error", func(t *testing.T) {
	// 	v := Params.QuotaConfig.MaxTimeTickDelay.GetValue()
	// 	Params.Save(Params.QuotaConfig.MaxTimeTickDelay.Key, "6000")
	// 	defer Params.Save(Params.QuotaConfig.MaxTimeTickDelay.Key, v)

	// 	{
	// 		c := newTestCore(withHealthyCode(),
	// 			withValidProxyManager(), withMixCoord(dcClient))

	// 		ctx := context.Background()
	// 		resp, err := c.CheckHealth(ctx, &milvuspb.CheckHealthRequest{})
	// 		assert.NoError(t, err)
	// 		assert.Equal(t, false, resp.IsHealthy)
	// 		assert.NotEmpty(t, resp.Reasons)
	// 	}

	// 	{
	// 		c := newTestCore(withHealthyCode(),
	// 			withValidProxyManager(), withMixCoord(errDataCoordClient))

	// 		ctx := context.Background()
	// 		resp, err := c.CheckHealth(ctx, &milvuspb.CheckHealthRequest{})
	// 		assert.NoError(t, err)
	// 		assert.Equal(t, false, resp.IsHealthy)
	// 		assert.NotEmpty(t, resp.Reasons)
	// 	}
	// })

	// t.Run("ok with tt lag exceeded", func(t *testing.T) {
	// 	v := Params.QuotaConfig.MaxTimeTickDelay.GetValue()
	// 	Params.Save(Params.QuotaConfig.MaxTimeTickDelay.Key, "90")
	// 	defer Params.Save(Params.QuotaConfig.MaxTimeTickDelay.Key, v)

	// 	c := newTestCore(withHealthyCode(),
	// 		withValidProxyManager(), withMixCoord(dcClient))
	// 	ctx := context.Background()
	// 	resp, err := c.CheckHealth(ctx, &milvuspb.CheckHealthRequest{})
	// 	assert.NoError(t, err)
	// 	assert.Equal(t, false, resp.IsHealthy)
	// 	assert.NotEmpty(t, resp.Reasons)
	// })

	// t.Run("ok with tt lag checking", func(t *testing.T) {
	// 	v := Params.QuotaConfig.MaxTimeTickDelay.GetValue()
	// 	Params.Save(Params.QuotaConfig.MaxTimeTickDelay.Key, "600")
	// 	defer Params.Save(Params.QuotaConfig.MaxTimeTickDelay.Key, v)

	// 	c := newTestCore(withHealthyCode(),
	// 		withValidProxyManager(), withMixCoord(dcClient))
	// 	ctx := context.Background()
	// 	resp, err := c.CheckHealth(ctx, &milvuspb.CheckHealthRequest{})
	// 	assert.NoError(t, err)
	// 	assert.Equal(t, true, resp.IsHealthy)
	// 	assert.Empty(t, resp.Reasons)
	// })
}

func TestRootCoord_DescribeDatabase(t *testing.T) {
	t.Run("not healthy", func(t *testing.T) {
		ctx := context.Background()
		c := newTestCore(withAbnormalCode())
		resp, err := c.DescribeDatabase(ctx, &rootcoordpb.DescribeDatabaseRequest{})
		assert.NoError(t, err)
		assert.Error(t, merr.CheckRPCCall(resp.GetStatus(), nil))
	})

	t.Run("add task failed", func(t *testing.T) {
		ctx := context.Background()
		c := newTestCore(withHealthyCode(),
			withInvalidScheduler())
		resp, err := c.DescribeDatabase(ctx, &rootcoordpb.DescribeDatabaseRequest{})
		assert.NoError(t, err)
		assert.Error(t, merr.CheckRPCCall(resp.GetStatus(), nil))
	})

	t.Run("execute task failed", func(t *testing.T) {
		ctx := context.Background()
		c := newTestCore(withHealthyCode(),
			withTaskFailScheduler())
		resp, err := c.DescribeDatabase(ctx, &rootcoordpb.DescribeDatabaseRequest{})
		assert.NoError(t, err)
		assert.Error(t, merr.CheckRPCCall(resp.GetStatus(), nil))
	})

	t.Run("run ok", func(t *testing.T) {
		ctx := context.Background()
		c := newTestCore(withHealthyCode(),
			withValidScheduler())
		resp, err := c.DescribeDatabase(ctx, &rootcoordpb.DescribeDatabaseRequest{})
		assert.NoError(t, err)
		assert.NoError(t, merr.CheckRPCCall(resp.GetStatus(), nil))
	})
}

func TestCore_Stop(t *testing.T) {
	t.Run("abnormal stop before component is ready", func(t *testing.T) {
		c := &Core{}
		err := c.Stop()
		assert.NoError(t, err)
		code := c.GetStateCode()
		assert.Equal(t, commonpb.StateCode_Abnormal, code)
	})

	t.Run("normal case", func(t *testing.T) {
		c := newTestCore(withHealthyCode(),
			withValidScheduler())
		c.ctx, c.cancel = context.WithCancel(context.Background())
		err := c.Stop()
		assert.NoError(t, err)
		code := c.GetStateCode()
		assert.Equal(t, commonpb.StateCode_Abnormal, code)
	})
}

func TestCore_InitRBAC(t *testing.T) {
	paramtable.Init()
	t.Run("init default role and public role privilege", func(t *testing.T) {
		meta := mockrootcoord.NewIMetaTable(t)
		c := newTestCore(withHealthyCode(), withMeta(meta))
		meta.EXPECT().CreateRole(mock.Anything, mock.Anything, mock.Anything).Return(nil).Twice()
		meta.EXPECT().OperatePrivilege(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil).Times(3)

		Params.Save(Params.RoleCfg.Enabled.Key, "false")
		Params.Save(Params.CommonCfg.EnablePublicPrivilege.Key, "true")

		defer func() {
			Params.Reset(Params.RoleCfg.Enabled.Key)
			Params.Reset(Params.CommonCfg.EnablePublicPrivilege.Key)
		}()

		err := c.initRbac(context.TODO())
		assert.NoError(t, err)
	})

	t.Run("not init public role privilege and init default privilege", func(t *testing.T) {
		builtinRoles := `{"db_admin": {"privileges": [{"object_type": "Global", "object_name": "*", "privilege": "CreateCollection", "db_name": "*"}]}}`
		meta := mockrootcoord.NewIMetaTable(t)
		c := newTestCore(withHealthyCode(), withMeta(meta))
		meta.EXPECT().CreateRole(mock.Anything, mock.Anything, mock.Anything).Return(nil).Times(3)
		meta.EXPECT().OperatePrivilege(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil).Once()

		Params.Save(Params.RoleCfg.Enabled.Key, "true")
		Params.Save(Params.RoleCfg.Roles.Key, builtinRoles)
		Params.Save(Params.CommonCfg.EnablePublicPrivilege.Key, "false")

		defer func() {
			Params.Reset(Params.RoleCfg.Enabled.Key)
			Params.Reset(Params.RoleCfg.Roles.Key)
			Params.Reset(Params.CommonCfg.EnablePublicPrivilege.Key)
		}()

		err := c.initRbac(context.TODO())
		assert.NoError(t, err)
	})

	t.Run("compact proxy setting", func(t *testing.T) {
		builtinRoles := `{"db_admin": {"privileges": [{"object_type": "Global", "object_name": "*", "privilege": "CreateCollection", "db_name": "*"}]}}`
		meta := mockrootcoord.NewIMetaTable(t)
		c := newTestCore(withHealthyCode(), withMeta(meta))
		meta.EXPECT().CreateRole(mock.Anything, mock.Anything, mock.Anything).Return(nil).Times(3)
		meta.EXPECT().OperatePrivilege(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil).Once()

		Params.Save(Params.RoleCfg.Enabled.Key, "true")
		Params.Save(Params.RoleCfg.Roles.Key, builtinRoles)
		Params.Save("proxy.enablePublicPrivilege", "false")

		defer func() {
			Params.Reset(Params.RoleCfg.Enabled.Key)
			Params.Reset(Params.RoleCfg.Roles.Key)
			Params.Reset("proxy.enablePublicPrivilege")
		}()

		err := c.initRbac(context.TODO())
		assert.NoError(t, err)
	})
}

func TestCore_BackupRBAC(t *testing.T) {
	meta := mockrootcoord.NewIMetaTable(t)
	c := newTestCore(withHealthyCode(), withMeta(meta))

	meta.EXPECT().BackupRBAC(mock.Anything, mock.Anything).Return(&milvuspb.RBACMeta{}, nil)
	resp, err := c.BackupRBAC(context.Background(), &milvuspb.BackupRBACMetaRequest{})
	assert.NoError(t, err)
	assert.True(t, merr.Ok(resp.GetStatus()))

	meta.ExpectedCalls = nil
	meta.EXPECT().BackupRBAC(mock.Anything, mock.Anything).Return(nil, errors.New("mock error"))
	resp, err = c.BackupRBAC(context.Background(), &milvuspb.BackupRBACMetaRequest{})
	assert.NoError(t, err)
	assert.False(t, merr.Ok(resp.GetStatus()))
}

func TestCore_getMetastorePrivilegeName(t *testing.T) {
	meta := mockrootcoord.NewIMetaTable(t)
	c := newTestCore(withHealthyCode(), withMeta(meta))

	priv, err := c.getMetastorePrivilegeName(context.Background(), util.AnyWord)
	assert.NoError(t, err)
	assert.Equal(t, priv, util.AnyWord)
}

func TestCore_expandPrivilegeGroup(t *testing.T) {
	meta := mockrootcoord.NewIMetaTable(t)
	c := newTestCore(withHealthyCode(), withMeta(meta))

	grants := []*milvuspb.GrantEntity{
		{
			ObjectName: "*",
			Object: &milvuspb.ObjectEntity{
				Name: "Global",
			},
			Role:    &milvuspb.RoleEntity{Name: "role"},
			Grantor: &milvuspb.GrantorEntity{Privilege: &milvuspb.PrivilegeEntity{Name: "*"}},
		},
	}
	groups := map[string][]*milvuspb.PrivilegeEntity{}
	expandGrants, err := c.expandPrivilegeGroups(context.Background(), grants, groups)
	assert.NoError(t, err)
	assert.Equal(t, len(expandGrants), len(grants))
	assert.Equal(t, expandGrants[0].Grantor.Privilege.Name, grants[0].Grantor.Privilege.Name)
}

type RootCoordSuite struct {
	suite.Suite
}

func (s *RootCoordSuite) TestRestore() {
	meta := mockrootcoord.NewIMetaTable(s.T())

	meta.EXPECT().ListDatabases(mock.Anything, mock.Anything).
		Return([]*model.Database{
			{Name: "available_colls_db"},
			{Name: "not_available_colls_db"},
		}, nil)

	meta.EXPECT().ListCollections(mock.Anything, "available_colls_db", mock.Anything, false).
		Return([]*model.Collection{
			{
				DBID:                 1,
				State:                etcdpb.CollectionState_CollectionCreated, // available collection
				PhysicalChannelNames: []string{"ch1"},
				Partitions: []*model.Partition{
					{State: etcdpb.PartitionState_PartitionDropping},
					{State: etcdpb.PartitionState_PartitionCreating},
					{State: etcdpb.PartitionState_PartitionDropped}, // ignored
				},
			},
		}, nil)
	meta.EXPECT().ListCollections(mock.Anything, "not_available_colls_db", mock.Anything, false).
		Return([]*model.Collection{
			{
				DBID:                 1,
				State:                etcdpb.CollectionState_CollectionDropping, // not available collection
				PhysicalChannelNames: []string{"ch1"},
				Partitions: []*model.Partition{
					{State: etcdpb.PartitionState_PartitionDropping},
					{State: etcdpb.PartitionState_PartitionCreating},
					{State: etcdpb.PartitionState_PartitionDropped},
				},
			},
			{
				DBID:                 1,
				State:                etcdpb.CollectionState_CollectionCreating, // not available collection
				PhysicalChannelNames: []string{"ch1"},
				Partitions: []*model.Partition{
					{State: etcdpb.PartitionState_PartitionDropping},
					{State: etcdpb.PartitionState_PartitionCreating},
					{State: etcdpb.PartitionState_PartitionDropped},
				},
			},
			{
				DBID:                 1,
				State:                etcdpb.CollectionState_CollectionDropped, // ignored
				PhysicalChannelNames: []string{"ch1"},
				Partitions: []*model.Partition{
					{State: etcdpb.PartitionState_PartitionDropping},
					{State: etcdpb.PartitionState_PartitionCreating},
					{State: etcdpb.PartitionState_PartitionDropped},
				},
			},
		}, nil)

	// ticker := newTickerWithMockNormalStream()
	tsoAllocator := newMockTsoAllocator()
	tsoAllocator.GenerateTSOF = func(count uint32) (uint64, error) {
		return 100, nil
	}
	core := newTestCore(
		withTsoAllocator(tsoAllocator),
		withMeta(meta))
	core.restore(context.Background())
}

func TestRootCoord_ServerExist(t *testing.T) {
	const serverID int64 = 1001

	t.Run("found", func(t *testing.T) {
		session := sessionutil.NewMockSession(t)
		session.EXPECT().GetSessions(mock.Anything, typeutil.ProxyRole).Return(map[string]*sessionutil.Session{
			"proxy-1001": {SessionRaw: sessionutil.SessionRaw{ServerID: serverID}},
		}, int64(1), nil)
		core := &Core{ctx: context.Background(), session: session}

		assert.True(t, core.ServerExist(serverID))
	})

	t.Run("not found", func(t *testing.T) {
		session := sessionutil.NewMockSession(t)
		session.EXPECT().GetSessions(mock.Anything, typeutil.ProxyRole).Return(map[string]*sessionutil.Session{
			"proxy-1002": {SessionRaw: sessionutil.SessionRaw{ServerID: 1002}},
		}, int64(1), nil)
		core := &Core{ctx: context.Background(), session: session}

		assert.False(t, core.ServerExist(serverID))
	})

	t.Run("get sessions error", func(t *testing.T) {
		session := sessionutil.NewMockSession(t)
		session.EXPECT().GetSessions(mock.Anything, typeutil.ProxyRole).Return(nil, int64(0), errors.New("mock error"))
		core := &Core{ctx: context.Background(), session: session}

		assert.False(t, core.ServerExist(serverID))
	})
}

func TestRootCoord_AddFileResource(t *testing.T) {
	const defaultMaxFileSize int64 = 256 * 1024 * 1024
	oldRoot := Params.CommonCfg.FileResourceAllowedPath.SwapTempValue("/path")
	t.Cleanup(func() { Params.CommonCfg.FileResourceAllowedPath.SwapTempValue(oldRoot) })
	t.Run("not healthy", func(t *testing.T) {
		c := newTestCore(withAbnormalCode())
		ctx := context.Background()
		mockFileResourceBroadcast(t, c)
		resp, err := c.AddFileResource(ctx, &milvuspb.AddFileResourceRequest{})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_NotReadyServe, resp.GetErrorCode())
	})

	t.Run("empty name", func(t *testing.T) {
		c := newTestCore(withHealthyCode())
		mockFileResourceBroadcast(t, c)
		resp, err := c.AddFileResource(context.Background(), &milvuspb.AddFileResourceRequest{
			Path: "/path/to/file",
		})
		assert.NoError(t, err)
		assert.ErrorIs(t, merr.Error(resp), merr.ErrParameterMissing)
	})

	t.Run("outside allowed directory does not probe storage", func(t *testing.T) {
		storageMock := mock_storage.NewMockChunkManager(t)
		c := newTestCore(withHealthyCode(), withStorage(storageMock))
		mockFileResourceBroadcast(t, c)
		resp, err := c.AddFileResource(context.Background(), &milvuspb.AddFileResourceRequest{
			Name: "test_resource", Path: "/outside/secret",
		})
		require.NoError(t, err)
		require.ErrorContains(t, merr.Error(resp), "outside the configured directory")
	})

	t.Run("storage check error", func(t *testing.T) {
		storageMock := mock_storage.NewMockChunkManager(t)
		storageMock.EXPECT().Size(mock.Anything, mock.Anything).Return(int64(0), errors.New("storage error"))

		c := newTestCore(withHealthyCode(), withStorage(storageMock))
		ctx := context.Background()
		mockFileResourceBroadcast(t, c)
		resp, err := c.AddFileResource(ctx, &milvuspb.AddFileResourceRequest{
			Name: "test_resource",
			Path: "/path/to/file",
		})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetErrorCode())
	})

	t.Run("file not exist", func(t *testing.T) {
		storageMock := mock_storage.NewMockChunkManager(t)
		storageMock.EXPECT().Size(mock.Anything, mock.Anything).Return(int64(0), merr.WrapErrIoKeyNotFound("file resource"))

		c := newTestCore(withHealthyCode(), withStorage(storageMock))
		ctx := context.Background()
		mockFileResourceBroadcast(t, c)
		resp, err := c.AddFileResource(ctx, &milvuspb.AddFileResourceRequest{
			Name: "test_resource",
			Path: "/path/to/file",
		})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetErrorCode())
	})

	t.Run("zero size limit accepts files above the default", func(t *testing.T) {
		Params.Save(Params.CommonCfg.FileResourceMaxFileSize.Key, "0")
		defer Params.Reset(Params.CommonCfg.FileResourceMaxFileSize.Key)

		storageMock := mock_storage.NewMockChunkManager(t)
		storageMock.EXPECT().Size(mock.Anything, "/path/to/file").Return(defaultMaxFileSize+1, nil).Once()

		tsoAllocator := newMockTsoAllocator()
		tsoAllocator.GenerateTSOF = func(count uint32) (uint64, error) {
			return 100, nil
		}

		meta := mockrootcoord.NewIMetaTable(t)
		meta.EXPECT().AddFileResource(mock.Anything, mock.Anything).Return(nil)

		c := newTestCore(withHealthyCode(), withStorage(storageMock), withTsoAllocator(tsoAllocator), withMeta(meta))
		mockFileResourceBroadcast(t, c)
		resp, err := c.AddFileResource(context.Background(), &milvuspb.AddFileResourceRequest{
			Name: "test_resource",
			Path: "/path/to/file",
		})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetErrorCode())
	})

	t.Run("file size at default limit", func(t *testing.T) {
		storageMock := mock_storage.NewMockChunkManager(t)
		storageMock.EXPECT().Size(mock.Anything, mock.Anything).Return(defaultMaxFileSize, nil)

		tsoAllocator := newMockTsoAllocator()
		tsoAllocator.GenerateTSOF = func(count uint32) (uint64, error) {
			return 100, nil
		}

		meta := mockrootcoord.NewIMetaTable(t)
		meta.EXPECT().FindFileResource(mock.Anything, mock.Anything).Return(nil)
		meta.EXPECT().AddFileResource(mock.Anything, mock.Anything).Return(nil)

		c := newTestCore(withHealthyCode(), withStorage(storageMock), withTsoAllocator(tsoAllocator), withMeta(meta))
		mockFileResourceBroadcast(t, c)
		resp, err := c.AddFileResource(context.Background(), &milvuspb.AddFileResourceRequest{
			Name: "test_resource",
			Path: "/path/to/file",
		})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetErrorCode())
	})

	t.Run("file size exceeds default limit", func(t *testing.T) {
		storageMock := mock_storage.NewMockChunkManager(t)
		storageMock.EXPECT().Size(mock.Anything, mock.Anything).Return(defaultMaxFileSize+1, nil)

		meta := mockrootcoord.NewIMetaTable(t)
		meta.EXPECT().FindFileResource(mock.Anything, mock.Anything).Return(nil)

		c := newTestCore(withHealthyCode(), withStorage(storageMock), withMeta(meta))
		mockFileResourceBroadcast(t, c)
		resp, err := c.AddFileResource(context.Background(), &milvuspb.AddFileResourceRequest{
			Name: "test_resource",
			Path: "/path/to/file",
		})
		assert.NoError(t, err)
		assert.ErrorIs(t, merr.Error(resp), merr.ErrParameterTooLarge)
		assert.Equal(t, "true", resp.GetExtraInfo()[merr.InputErrorFlagKey])
		assert.False(t, resp.GetRetriable())
	})

	t.Run("identical add skips storage checks", func(t *testing.T) {
		Params.Save(Params.CommonCfg.FileResourceMaxFileSize.Key, "100")
		defer Params.Reset(Params.CommonCfg.FileResourceMaxFileSize.Key)

		request := &milvuspb.AddFileResourceRequest{
			Name: "test_resource",
			Path: "/path/to/file",
		}
		storageMock := mock_storage.NewMockChunkManager(t)

		meta := mockrootcoord.NewIMetaTable(t)
		meta.EXPECT().FindFileResource(mock.Anything, mock.Anything).Return(&internalpb.FileResourceInfo{
			Id:   99,
			Name: request.GetName(),
			Path: request.GetPath(),
		})

		meta.EXPECT().AddFileResource(mock.Anything, mock.MatchedBy(func(r *internalpb.FileResourceInfo) bool { return r.GetId() == 99 })).Return(nil)

		c := newTestCore(withHealthyCode(), withStorage(storageMock), withMeta(meta))
		mockFileResourceBroadcast(t, c)
		resp, err := c.AddFileResource(context.Background(), request)
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetErrorCode())
	})

	t.Run("same name with different path skips storage checks and fails", func(t *testing.T) {
		Params.Save(Params.CommonCfg.FileResourceMaxFileSize.Key, "100")
		defer Params.Reset(Params.CommonCfg.FileResourceMaxFileSize.Key)

		request := &milvuspb.AddFileResourceRequest{
			Name: "test_resource",
			Path: "/path/to/new-file",
		}
		storageMock := mock_storage.NewMockChunkManager(t)

		meta := mockrootcoord.NewIMetaTable(t)
		meta.EXPECT().FindFileResource(mock.Anything, mock.Anything).Return(&internalpb.FileResourceInfo{
			Id:   99,
			Name: request.GetName(),
			Path: "/path/to/old-file",
		})

		c := newTestCore(withHealthyCode(), withStorage(storageMock), withMeta(meta))
		mockFileResourceBroadcast(t, c)
		resp, err := c.AddFileResource(context.Background(), request)
		assert.NoError(t, err)
		assert.ErrorIs(t, merr.Error(resp), merr.ErrParameterInvalid)
	})

	t.Run("file size check error", func(t *testing.T) {
		Params.Save(Params.CommonCfg.FileResourceMaxFileSize.Key, "100")
		defer Params.Reset(Params.CommonCfg.FileResourceMaxFileSize.Key)

		sizeErr := merr.WrapErrIoFailedReason("size error")
		storageMock := mock_storage.NewMockChunkManager(t)
		storageMock.EXPECT().Size(mock.Anything, mock.Anything).Return(int64(0), sizeErr)

		meta := mockrootcoord.NewIMetaTable(t)
		meta.EXPECT().FindFileResource(mock.Anything, mock.Anything).Return(nil)

		c := newTestCore(withHealthyCode(), withStorage(storageMock), withMeta(meta))
		mockFileResourceBroadcast(t, c)
		resp, err := c.AddFileResource(context.Background(), &milvuspb.AddFileResourceRequest{
			Name: "test_resource",
			Path: "/path/to/file",
		})
		assert.NoError(t, err)
		assert.ErrorIs(t, merr.Error(resp), merr.ErrIoFailed)
	})

	t.Run("negative file size", func(t *testing.T) {
		Params.Save(Params.CommonCfg.FileResourceMaxFileSize.Key, "0")
		defer Params.Reset(Params.CommonCfg.FileResourceMaxFileSize.Key)

		storageMock := mock_storage.NewMockChunkManager(t)
		storageMock.EXPECT().Size(mock.Anything, mock.Anything).Return(int64(-1), nil)

		meta := mockrootcoord.NewIMetaTable(t)
		meta.EXPECT().FindFileResource(mock.Anything, mock.Anything).Return(nil)

		c := newTestCore(withHealthyCode(), withStorage(storageMock), withMeta(meta))
		mockFileResourceBroadcast(t, c)
		resp, err := c.AddFileResource(context.Background(), &milvuspb.AddFileResourceRequest{
			Name: "test_resource",
			Path: "/path/to/file",
		})
		assert.NoError(t, err)
		assert.ErrorIs(t, merr.Error(resp), merr.ErrIoFailed)
	})

	t.Run("tso allocator error", func(t *testing.T) {
		storageMock := mock_storage.NewMockChunkManager(t)

		tsoAllocator := newMockTsoAllocator()
		tsoAllocator.GenerateTSOF = func(count uint32) (uint64, error) {
			return 0, errors.New("tso error")
		}

		c := newTestCore(withHealthyCode(), withStorage(storageMock), withTsoAllocator(tsoAllocator))
		ctx := context.Background()
		mockFileResourceBroadcast(t, c)
		resp, err := c.AddFileResource(ctx, &milvuspb.AddFileResourceRequest{
			Name: "test_resource",
			Path: "/path/to/file",
		})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetErrorCode())
	})

	t.Run("meta add file resource error", func(t *testing.T) {
		storageMock := mock_storage.NewMockChunkManager(t)

		tsoAllocator := newMockTsoAllocator()
		tsoAllocator.GenerateTSOF = func(count uint32) (uint64, error) {
			return 100, nil
		}

		meta := mockrootcoord.NewIMetaTable(t)
		meta.EXPECT().AddFileResource(mock.Anything, mock.Anything).Return(errors.New("meta error"))

		c := newTestCore(withHealthyCode(), withStorage(storageMock), withTsoAllocator(tsoAllocator), withMeta(meta))
		ctx := context.Background()
		mockFileResourceBroadcast(t, c)
		resp, err := c.AddFileResource(ctx, &milvuspb.AddFileResourceRequest{
			Name: "test_resource",
			Path: "/path/to/file",
		})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetErrorCode())
	})

	t.Run("success", func(t *testing.T) {
		storageMock := mock_storage.NewMockChunkManager(t)

		tsoAllocator := newMockTsoAllocator()
		tsoAllocator.GenerateTSOF = func(count uint32) (uint64, error) {
			return 100, nil
		}

		meta := mockrootcoord.NewIMetaTable(t)
		meta.EXPECT().AddFileResource(mock.Anything, mock.Anything).Return(nil)

		observer := NewMockFileResourceObserver(t)
		observer.EXPECT().Sync().Return(nil)
		mixc := &mocks.MixCoord{}

		c := newTestCore(withHealthyCode(), withStorage(storageMock), withTsoAllocator(tsoAllocator), withMeta(meta), withMixCoord(mixc))
		c.SetFileResourceObserver(observer)
		ctx := context.Background()
		mockFileResourceBroadcast(t, c)
		resp, err := c.AddFileResource(ctx, &milvuspb.AddFileResourceRequest{
			Name: "test_resource",
			Path: "/path/to/file",
		})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetErrorCode())
	})
}

func TestRootCoord_RemoveFileResource(t *testing.T) {
	t.Run("not healthy", func(t *testing.T) {
		c := newTestCore(withAbnormalCode())
		ctx := context.Background()
		mockFileResourceBroadcast(t, c)
		resp, err := c.RemoveFileResource(ctx, &milvuspb.RemoveFileResourceRequest{})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_NotReadyServe, resp.GetErrorCode())
	})

	t.Run("remove legacy empty name", func(t *testing.T) {
		meta := mockrootcoord.NewIMetaTable(t)
		meta.EXPECT().RemoveFileResource(mock.Anything, "", int64(100)).Return(nil, true)

		observer := NewMockFileResourceObserver(t)
		observer.EXPECT().Sync().Return(nil)

		c := newTestCore(withHealthyCode(), withMeta(meta))
		c.SetFileResourceObserver(observer)
		mockFileResourceBroadcast(t, c)
		resp, err := c.RemoveFileResource(context.Background(), &milvuspb.RemoveFileResourceRequest{})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetErrorCode())
	})

	t.Run("meta remove file resource error", func(t *testing.T) {
		meta := mockrootcoord.NewIMetaTable(t)
		meta.EXPECT().RemoveFileResource(mock.Anything, mock.Anything, int64(100)).Return(errors.New("meta error"), false)

		c := newTestCore(withHealthyCode(), withMeta(meta))
		ctx := context.Background()
		mockFileResourceBroadcast(t, c)
		resp, err := c.RemoveFileResource(ctx, &milvuspb.RemoveFileResourceRequest{
			Name: "test_resource",
		})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetErrorCode())
	})

	t.Run("success with resource not exist", func(t *testing.T) {
		meta := mockrootcoord.NewIMetaTable(t)
		meta.EXPECT().PrepareRemoveFileResource(mock.Anything, mock.Anything).Return(nil, nil)

		observer := NewMockFileResourceObserver(t)

		c := newTestCore(withHealthyCode(), withMeta(meta))
		c.SetFileResourceObserver(observer)
		ctx := context.Background()
		mockFileResourceBroadcast(t, c)
		resp, err := c.RemoveFileResource(ctx, &milvuspb.RemoveFileResourceRequest{
			Name: "test_resource",
		})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetErrorCode())
	})

	t.Run("success with resource exist", func(t *testing.T) {
		meta := mockrootcoord.NewIMetaTable(t)
		meta.EXPECT().RemoveFileResource(mock.Anything, mock.Anything, int64(100)).Return(nil, true)

		observer := NewMockFileResourceObserver(t)
		observer.EXPECT().Sync().Return(nil)
		mixc := &mocks.MixCoord{}

		c := newTestCore(withHealthyCode(), withMeta(meta), withMixCoord(mixc))
		c.SetFileResourceObserver(observer)
		ctx := context.Background()
		mockFileResourceBroadcast(t, c)
		resp, err := c.RemoveFileResource(ctx, &milvuspb.RemoveFileResourceRequest{
			Name: "test_resource",
		})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetErrorCode())
	})
}

func TestCore_NotifyFileResourceObserverOnProxySession(t *testing.T) {
	t.Run("add proxy", func(t *testing.T) {
		proxyManager := proxyutil.NewMockProxyClientManager(t)
		observer := NewMockFileResourceObserver(t)
		session := &sessionutil.Session{SessionRaw: sessionutil.SessionRaw{ServerID: TestProxyID}}
		clientAdded := false
		proxyManager.EXPECT().AddProxyClient(session).Run(func(*sessionutil.Session) {
			clientAdded = true
		})
		observer.EXPECT().IsEmpty().Return(false)
		observer.EXPECT().Notify().Run(func() {
			assert.True(t, clientAdded)
		})

		c := newTestCore()
		c.proxyClientManager = proxyManager
		c.SetFileResourceObserver(observer)
		c.addProxyClient(session)
	})

	t.Run("set proxies", func(t *testing.T) {
		proxyManager := proxyutil.NewMockProxyClientManager(t)
		observer := NewMockFileResourceObserver(t)
		sessions := []*sessionutil.Session{{SessionRaw: sessionutil.SessionRaw{ServerID: TestProxyID}}}
		clientsSet := false
		proxyManager.EXPECT().SetProxyClients(sessions).Run(func([]*sessionutil.Session) {
			clientsSet = true
		})
		observer.EXPECT().IsEmpty().Return(false)
		observer.EXPECT().Notify().Run(func() {
			assert.True(t, clientsSet)
		})

		c := newTestCore()
		c.proxyClientManager = proxyManager
		c.SetFileResourceObserver(observer)
		c.setProxyClients(sessions)
	})

	t.Run("nil observer", func(t *testing.T) {
		proxyManager := proxyutil.NewMockProxyClientManager(t)
		session := &sessionutil.Session{SessionRaw: sessionutil.SessionRaw{ServerID: TestProxyID}}
		proxyManager.EXPECT().AddProxyClient(session)

		c := newTestCore()
		c.proxyClientManager = proxyManager
		c.addProxyClient(session)
	})

	t.Run("empty resources", func(t *testing.T) {
		proxyManager := proxyutil.NewMockProxyClientManager(t)
		observer := NewMockFileResourceObserver(t)
		session := &sessionutil.Session{SessionRaw: sessionutil.SessionRaw{ServerID: TestProxyID}}
		proxyManager.EXPECT().AddProxyClient(session)
		observer.EXPECT().IsEmpty().Return(true)

		c := newTestCore()
		c.proxyClientManager = proxyManager
		c.SetFileResourceObserver(observer)
		c.addProxyClient(session)
	})
}

func TestRootCoord_ListFileResources(t *testing.T) {
	t.Run("not healthy", func(t *testing.T) {
		c := newTestCore(withAbnormalCode())
		ctx := context.Background()
		resp, err := c.ListFileResources(ctx, &milvuspb.ListFileResourcesRequest{})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_NotReadyServe, resp.GetStatus().GetErrorCode())
	})

	t.Run("success", func(t *testing.T) {
		meta := mockrootcoord.NewIMetaTable(t)
		meta.EXPECT().ListFileResource(mock.Anything).Return([]*internalpb.FileResourceInfo{{
			Id:   0,
			Name: "test",
			Path: "test_path",
		}}, 0)

		c := newTestCore(withHealthyCode(), withMeta(meta))
		ctx := context.Background()
		resp, err := c.ListFileResources(ctx, &milvuspb.ListFileResourcesRequest{})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
		assert.NotNil(t, resp.GetResources())
	})
}

func TestRootCoord_GetFileResources(t *testing.T) {
	t.Run("not healthy", func(t *testing.T) {
		c := newTestCore(withAbnormalCode())
		resources, err := c.GetFileResources(context.Background(), 1)
		assert.Nil(t, resources)
		assert.ErrorIs(t, err, merr.ErrServiceNotReady)
	})

	t.Run("success", func(t *testing.T) {
		expected := []*internalpb.FileResourceInfo{{Id: 1, Name: "test", Path: "test_path"}}
		meta := mockrootcoord.NewIMetaTable(t)
		meta.EXPECT().GetFileResources(mock.Anything, int64(1)).Return(expected, nil)

		c := newTestCore(withHealthyCode(), withMeta(meta))
		resources, err := c.GetFileResources(context.Background(), 1)
		assert.NoError(t, err)
		assert.Equal(t, expected, resources)
	})
}

func TestRootCoordSuite(t *testing.T) {
	suite.Run(t, new(RootCoordSuite))
}

func TestCollectAnalyzerInfosMultiAnalyzerAdmission(t *testing.T) {
	paramtable.Init()
	const valid = `{"by_field":"lang","analyzers":{"default":{"type":"standard"}}}`
	for _, tc := range []struct {
		name     string
		params   string
		dataType schemapb.DataType
		child    bool
		marked   bool
		analyzer bool
		match    bool
		bm25     bool
		scalar   bool
		want     string
	}{
		{name: "struct child valid JSON", params: valid, child: true, analyzer: true, marked: true, want: "top-level"},
		{name: "unmarked struct child malformed JSON", params: "{", child: true, want: "top-level"},
		{name: "struct child empty value", child: true, marked: true, want: "top-level"},
		{name: "struct child shares a name with the BM25 input", params: valid, child: true, marked: true, analyzer: true, bm25: true, want: "top-level"},
		{name: "match without BM25", params: valid, analyzer: true, match: true, want: "only support for bm25"},
		{name: "match without analyzer", match: true, want: "only support for bm25"},
		{name: "BM25 with match", params: valid, analyzer: true, match: true, bm25: true, want: "only support for bm25"},
		{name: "BM25 with match and empty config", analyzer: true, match: true, bm25: true, want: "only support for bm25"},
		{name: "BM25 with match and malformed config", params: "{", analyzer: true, match: true, bm25: true, want: "only support for bm25"},
		{name: "unsupported numeric field", params: valid, dataType: schemapb.DataType_Int64, want: "VARCHAR/TEXT"},
		{name: "unsupported legacy String field", dataType: schemapb.DataType_String, want: "VARCHAR/TEXT"},
		{name: "scalar and named conflict with BM25", params: valid, analyzer: true, bm25: true, scalar: true, want: "analyzer params should be none"},
		{name: "valid BM25", params: valid, analyzer: true, bm25: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dataType := tc.dataType
			if dataType == schemapb.DataType_None {
				dataType = schemapb.DataType_VarChar
			}
			field := &schemapb.FieldSchema{
				Name: "body", DataType: dataType,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.EnableAnalyzerKey, Value: strconv.FormatBool(tc.analyzer)},
					{Key: common.EnableMatchKey, Value: strconv.FormatBool(tc.match)},
					{Key: common.MultiAnalyzerParamKey, Value: tc.params},
				},
			}
			if tc.scalar {
				field.TypeParams = append(field.TypeParams, &commonpb.KeyValuePair{Key: common.AnalyzerParamKey, Value: `{"type":"standard"}`})
			}

			schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{Name: "lang", DataType: schemapb.DataType_VarChar}}}
			if !tc.child || tc.bm25 {
				schema.Fields = append(schema.Fields, proto.Clone(field).(*schemapb.FieldSchema))
			}
			if tc.child {
				field.DataType = schemapb.DataType_Array
				field.ElementType = schemapb.DataType_VarChar
				if tc.marked {
					field.TypeParams = append(field.TypeParams, &commonpb.KeyValuePair{Key: common.ArrayTextMatchKey, Value: "true"})
				}
				schema.StructArrayFields = []*schemapb.StructArrayFieldSchema{{Name: "items", Fields: []*schemapb.FieldSchema{field}}}
			}
			if tc.bm25 {
				schema.Functions = []*schemapb.FunctionSchema{{Type: schemapb.FunctionType_BM25, InputFieldNames: []string{field.GetName()}}}
			}
			infos, err := collectAnalyzerInfos(schema, false)
			if tc.want != "" {
				require.ErrorIs(t, err, merr.ErrParameterInvalid)
				require.ErrorContains(t, err, tc.want)
				require.Nil(t, infos)
				return
			}
			require.NoError(t, err)
			require.Len(t, infos, 1)
			require.Equal(t, field.GetName(), infos[0].GetField())
			require.Equal(t, "default", infos[0].GetName())
		})
	}
}

func TestDormantMultiAnalyzerDefinitions(t *testing.T) {
	paramtable.Init()
	for _, tc := range []struct {
		name   string
		params string
	}{
		{name: "valid", params: ` { "by_field": "lang", "analyzers": { "default": {"type":"standard"} } } `},
		{name: "malformed", params: "{invalid"},
		{name: "empty"},
	} {
		for _, enabled := range []bool{false, true} {
			t.Run(tc.name+"/enabled="+strconv.FormatBool(enabled), func(t *testing.T) {
				for _, dataType := range []schemapb.DataType{schemapb.DataType_VarChar, schemapb.DataType_Text} {
					field := &schemapb.FieldSchema{
						Name: "body", DataType: dataType,
						TypeParams: []*commonpb.KeyValuePair{
							{Key: common.EnableAnalyzerKey, Value: strconv.FormatBool(enabled)},
							{Key: common.MultiAnalyzerParamKey, Value: tc.params},
						},
					}
					schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{field}}
					before := proto.Clone(field)
					core := &Core{}
					task := &createCollectionTask{Core: core}
					// With no streaming or resource client configured, only dormant definitions can pass.
					require.NoError(t, task.admitCollectionAnalyzers(context.Background(), schema))
					require.Empty(t, schema.GetFileResourceIds())
					ids, err := core.rebuildSchemaAnalyzers(context.Background(), &model.Collection{}, schema)
					require.NoError(t, err)
					require.Empty(t, ids)
					require.True(t, proto.Equal(before, field))
				}
			})
		}
	}
}

func TestDormantMultiAnalyzerDuplicateCreateComparison(t *testing.T) {
	paramtable.Init()
	const stored = `{"by_field":"lang","analyzers":{"default":{"type":"standard"}}}`
	const equivalent = ` { "analyzers": { "default":{"type":"standard"} }, "by_field":"lang" } `
	for _, enabled := range []bool{false, true} {
		t.Run("enabled="+strconv.FormatBool(enabled), func(t *testing.T) {
			field := &model.Field{
				Name: "body", DataType: schemapb.DataType_VarChar,
				TypeParams: common.NewKeyValuePairs(map[string]string{
					common.EnableAnalyzerKey: strconv.FormatBool(enabled), common.MultiAnalyzerParamKey: stored,
				}),
			}
			coll := &model.Collection{Fields: []*model.Field{field}}
			schema := coll.Clone().ToCollectionSchemaPB()
			setDefinition := func(schema *schemapb.CollectionSchema, value string) {
				for _, kv := range schema.Fields[0].TypeParams {
					if kv.GetKey() == common.MultiAnalyzerParamKey {
						kv.Value = value
					}
				}
			}
			for _, tc := range []struct{ updated, compared string }{
				{updated: equivalent, compared: stored},
				{updated: `{"by_field":"another"}`, compared: `{"by_field":"another"}`},
				{updated: "{invalid", compared: "{invalid"},
			} {
				setDefinition(schema, tc.updated)
				require.NoError(t, resolveSchemaAnalyzerPaths(schema, coll.ToCollectionSchemaPB()))
				got, present := common.GetStringValue(schema.Fields[0].TypeParams, common.MultiAnalyzerParamKey)
				require.True(t, present)
				require.Equal(t, tc.compared, got)
			}
			setDefinition(schema, equivalent)
			ids, err := (&Core{}).rebuildSchemaAnalyzers(context.Background(), coll, schema)
			require.NoError(t, err)
			require.Empty(t, ids)
			got, present := common.GetStringValue(schema.Fields[0].TypeParams, common.MultiAnalyzerParamKey)
			require.True(t, present)
			require.Equal(t, equivalent, got)
		})
	}
}

func TestRebuildPrefersMultiAnalyzerMatchRejection(t *testing.T) {
	paramtable.Init()
	for _, definition := range []string{"", "{invalid"} {
		field := &model.Field{
			Name: "body", DataType: schemapb.DataType_VarChar,
			TypeParams: common.NewKeyValuePairs(map[string]string{
				common.EnableAnalyzerKey: "true", common.EnableMatchKey: "true", common.MultiAnalyzerParamKey: definition,
			}),
		}
		coll := &model.Collection{Fields: []*model.Field{field}}
		schema := coll.ToCollectionSchemaPB()
		schema.Functions = []*schemapb.FunctionSchema{{Type: schemapb.FunctionType_BM25, InputFieldNames: []string{"body"}}}
		ids, err := (&Core{}).rebuildSchemaAnalyzers(context.Background(), coll, schema)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "only support for bm25")
		require.Empty(t, ids)
	}
}

func TestAdmitCollectionAnalyzersSnapshotMultiAnalyzerAdmission(t *testing.T) {
	for _, tc := range []struct {
		name            string
		fromSnapshot    bool
		preserveFieldID bool
		marked          bool
		want            string
	}{
		{name: "external snapshot keeps unmarked child inactive", fromSnapshot: true, preserveFieldID: true},
		{name: "public create rejects the same child", want: "top-level"},
		{name: "public create with preserved IDs rejects the same child", preserveFieldID: true, want: "top-level"},
		{name: "external snapshot rejects active child", fromSnapshot: true, preserveFieldID: true, marked: true, want: "top-level"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			child := &schemapb.FieldSchema{
				Name: "items[body]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.EnableAnalyzerKey, Value: "true"},
					{Key: common.MultiAnalyzerParamKey, Value: "{invalid"},
				},
			}
			if tc.marked {
				child.TypeParams = append(child.TypeParams, &commonpb.KeyValuePair{Key: common.ArrayTextMatchKey, Value: "true"})
			}
			schema := &schemapb.CollectionSchema{
				StructArrayFields: []*schemapb.StructArrayFieldSchema{{Name: "items", Fields: []*schemapb.FieldSchema{child}}},
			}
			task := &createCollectionTask{Core: &Core{}, preserveFieldID: tc.preserveFieldID}
			if tc.fromSnapshot {
				task.Req = &milvuspb.CreateCollectionRequest{Base: &commonpb.MsgBase{MsgType: commonpb.MsgType_RestoreSnapshot}}
			}
			before := proto.Clone(child)
			err := task.admitCollectionAnalyzers(context.Background(), schema)
			if tc.want != "" {
				require.ErrorIs(t, err, merr.ErrParameterInvalid)
				require.ErrorContains(t, err, tc.want)
			} else {
				require.NoError(t, err)
			}
			require.True(t, proto.Equal(before, child))
		})
	}
}

func TestRebuildSchemaAnalyzersMultiAnalyzerAdmissionForNewStructChild(t *testing.T) {
	paramtable.Init()
	sibling := &schemapb.FieldSchema{FieldID: 101, Name: "items[id]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64}
	child := &schemapb.FieldSchema{
		FieldID:     102,
		Name:        "items[body]",
		DataType:    schemapb.DataType_Array,
		ElementType: schemapb.DataType_VarChar,
		TypeParams: []*commonpb.KeyValuePair{
			{Key: common.EnableAnalyzerKey, Value: "true"},
			{Key: common.ArrayTextMatchKey, Value: "true"},
			{Key: common.MultiAnalyzerParamKey, Value: "{invalid"},
		},
	}
	structSchema := &schemapb.StructArrayFieldSchema{FieldID: 100, Name: "items", Fields: []*schemapb.FieldSchema{sibling}}
	coll := &model.Collection{
		Fields:            []*model.Field{{FieldID: 104, Name: child.GetName(), DataType: schemapb.DataType_VarChar}},
		StructArrayFields: model.UnmarshalStructArrayFieldModels([]*schemapb.StructArrayFieldSchema{structSchema}),
	}
	core := &Core{}
	target := coll.ToCollectionSchemaPB()
	target.StructArrayFields[0].Fields = append(target.StructArrayFields[0].Fields, child)
	_, err := core.rebuildSchemaAnalyzers(context.Background(), coll, target)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "top-level")

	coll.StructArrayFields = model.UnmarshalStructArrayFieldModels(target.GetStructArrayFields())
	target = coll.ToCollectionSchemaPB()
	target.Fields = append(target.Fields, &schemapb.FieldSchema{FieldID: 103, Name: "unrelated", DataType: schemapb.DataType_Int64})
	_, err = core.rebuildSchemaAnalyzers(context.Background(), coll, target)
	require.NoError(t, err)
	require.True(t, proto.Equal(child, target.StructArrayFields[0].Fields[1]))
}

func TestAnalyzerAdmissionOnlyExemptsStoredSnapshots(t *testing.T) {
	paramtable.Init()
	const params = `{"tokenizer":"standard","filter":[{"type":"stop","stop_words_file":{"type":"local","path":"legacy.txt"}}]}`
	schema := &schemapb.CollectionSchema{Name: "restored", Fields: []*schemapb.FieldSchema{{
		FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar,
		TypeParams: []*commonpb.KeyValuePair{{Key: "max_length", Value: "100"}, {Key: "enable_analyzer", Value: "true"}, {Key: "analyzer_params", Value: params}},
	}}}
	patch := mockey.Mock((*Core).validateAnalyzerInfos).To(func(_ *Core, _ context.Context, changed, retained []*querypb.AnalyzerInfo, _ []*internalpb.FileResourceInfo) ([]int64, error) {
		if len(changed) != 0 {
			require.Len(t, changed, 1)
			require.Empty(t, retained)
			return nil, merr.ErrParameterInvalid
		}
		require.Len(t, retained, 1)
		require.Equal(t, params, retained[0].Params)
		return nil, nil
	}).Build()
	t.Cleanup(func() { patch.UnPatch() })
	task := &createCollectionTask{Core: &Core{}, Req: &milvuspb.CreateCollectionRequest{CollectionName: "restored"}, preserveFieldID: true, restoreAnalyzerDefinitions: true}
	restored := proto.Clone(schema).(*schemapb.CollectionSchema)
	require.NoError(t, task.admitCollectionAnalyzers(context.Background(), restored))
	require.Equal(t, params, restored.Fields[0].TypeParams[2].Value)
	require.Equal(t, 1, patch.Times())
	// A client-provided preserve_field_ids request is still new admission.
	task.restoreAnalyzerDefinitions = false
	require.ErrorIs(t, task.admitCollectionAnalyzers(context.Background(), proto.Clone(schema).(*schemapb.CollectionSchema)), merr.ErrParameterInvalid)
	require.Equal(t, 2, patch.Times())
}

func TestResolveLocalPaths(t *testing.T) {
	params := `{"tokenizer":{"type":"language_identifier","analyzers":{"default":{"tokenizer":{"type":"grpc","endpoint":"https://host","tls":{"ca_cert":"ca.pem","client_cert":"/old/client.pem","client_key":"key.pem"}}}}},"filter":[{"type":"stop","stop_words_file":{"type":"local","path":"nested/stop.txt"}}],"large_integer":9007199254740993}`
	resolved, err := analyzer.ResolveLocalPaths(params, "/dictionary", "/credentials")
	require.NoError(t, err)
	require.Contains(t, resolved, `"path":"/dictionary/nested/stop.txt"`)
	require.Contains(t, resolved, `"ca_cert":"/credentials/ca.pem"`)
	require.Contains(t, resolved, `"client_cert":"/old/client.pem"`)
	require.Contains(t, resolved, `"client_key":"/credentials/key.pem"`)
	require.Contains(t, resolved, `9007199254740993`)
	again, err := analyzer.ResolveLocalPaths(resolved, "/new-dictionary", "/new-credentials")
	require.NoError(t, err)
	require.JSONEq(t, resolved, again)
	_, err = analyzer.ResolveLocalPaths(`{"filter":[{"stop_words_file":{"type":"local","path":"../secret"}}]}`, "/dictionary", "/credentials")
	require.Error(t, err)
}

func TestResolveLocalPathsPreservesNestedUnchangedInput(t *testing.T) {
	params := strings.Repeat(`{"unused":`, 512) + `"` + strings.Repeat("x", 1<<20) + `"` + strings.Repeat("}", 512)
	resolved, err := analyzer.ResolveLocalPaths(params, "/dictionary", "/credentials")
	require.NoError(t, err)
	require.Equal(t, params, resolved)
}

func mockAnalyzerValidation(t *testing.T) func(func(context.Context, []*querypb.AnalyzerInfo) ([]int64, error)) {
	var validate func(context.Context, []*querypb.AnalyzerInfo) ([]int64, error)
	patch := mockey.Mock((*Core).validateAnalyzerInfos).To(func(_ *Core, ctx context.Context, changed, retained []*querypb.AnalyzerInfo, _ []*internalpb.FileResourceInfo) ([]int64, error) {
		infos := append(changed, retained...)
		if len(infos) == 0 {
			return nil, nil
		}
		return validate(ctx, infos)
	}).Build()
	t.Cleanup(func() { patch.UnPatch() })
	return func(f func(context.Context, []*querypb.AnalyzerInfo) ([]int64, error)) { validate = f }
}

func TestAnalyzerAdmissionOnlyChecksChangedDefinitions(t *testing.T) {
	paramtable.Init()
	previous := `{"tokenizer":"standard","filter":[{"type":"stop","stop_words_file":{"type":"local","path":"/legacy/stop.txt"}}]}`
	field := &schemapb.FieldSchema{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{
		{Key: "enable_analyzer", Value: "true"}, {Key: "analyzer_params", Value: previous},
	}}
	coll := &model.Collection{Fields: model.UnmarshalFieldModels([]*schemapb.FieldSchema{field})}
	core := &Core{}
	checked, rebuilt := 0, 0
	patch := mockey.Mock((*Core).validateAnalyzerInfos).To(func(_ *Core, _ context.Context, changed, retained []*querypb.AnalyzerInfo, _ []*internalpb.FileResourceInfo) ([]int64, error) {
		rebuilt += len(retained)
		if len(changed) == 0 {
			require.Len(t, retained, 1)
			require.Equal(t, previous, retained[0].Params)
			return nil, nil
		}
		checked += len(changed)
		if changed[0].Field == "dormant" {
			require.Equal(t, "default", changed[0].Name)
		} else {
			require.Equal(t, "text", changed[0].Field)
		}
		return nil, merr.WrapErrParameterInvalidMsg("outside current policy")
	}).Build()
	t.Cleanup(func() { patch.UnPatch() })
	// A dormant invalid field must not block dropping another one.
	coll.Fields = append(coll.Fields, &model.Field{Name: "dormant", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{
		{Key: "enable_analyzer", Value: "true"}, {Key: "multi_analyzer_params", Value: `{}`},
	}})
	schema := proto.Clone(coll.ToCollectionSchemaPB()).(*schemapb.CollectionSchema)
	obsolete := coll.Fields[1].Clone()
	obsolete.Name = "obsolete"
	coll.Fields = append(coll.Fields, obsolete)
	_, err := core.rebuildSchemaAnalyzers(context.Background(), coll, schema)
	require.NoError(t, err)
	require.Equal(t, 1, rebuilt)
	require.Zero(t, checked)
	require.Equal(t, previous, schema.Fields[0].TypeParams[1].Value)
	schema.Fields[1].TypeParams[1].Value = `{"by_field":"text","analyzers":{"default":{"tokenizer":"unknown"}}}`
	_, err = core.rebuildSchemaAnalyzers(context.Background(), coll, schema)
	require.NoError(t, err)
	require.Zero(t, checked)
	coll.Fields[1].TypeParams[1].Value = schema.Fields[1].TypeParams[1].Value
	schema.Functions = []*schemapb.FunctionSchema{{Name: "bm25", Type: schemapb.FunctionType_BM25, InputFieldNames: []string{"dormant"}}}
	_, err = core.rebuildSchemaAnalyzers(context.Background(), coll, schema)
	require.Error(t, err)
	require.Equal(t, 1, checked)
	schema.Functions = nil
	schema.Fields[0].TypeParams[1].Value = `{"tokenizer":"standard","filter":[{"type":"stop","stop_words_file":{"type":"local","path":"/different/stop.txt"}}]}`
	_, err = core.rebuildSchemaAnalyzers(context.Background(), coll, schema)
	require.Error(t, err)
	require.Equal(t, 2, checked)
}

func TestResolveMultiAnalyzerPreservesUnchangedLegacyRelativePath(t *testing.T) {
	paramtable.Init()
	field := func(value string) *schemapb.FieldSchema {
		return &schemapb.FieldSchema{Name: "text", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{
			{Key: "enable_analyzer", Value: "true"}, {Key: "multi_analyzer_params", Value: value},
		}}
	}
	old := `{"analyzers":{"default":{"tokenizer":"standard","filter":[{"type":"stop","stop_words_file":{"type":"local","path":"legacy.txt"}}]}}}`
	changed := `{"analyzers":{"default":{"tokenizer":"standard","filter":[{"type":"stop","stop_words_file":{"type":"local","path":"legacy.txt"}}]},"new":{"tokenizer":"standard","filter":[{"type":"stop","stop_words_file":{"type":"local","path":"new.txt"}}]}}}`
	previous := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{field(old)}}
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{field(changed)}}
	require.NoError(t, resolveSchemaAnalyzerPaths(schema, previous))
	require.Equal(t, changed, schema.Fields[0].TypeParams[1].Value)
	bm25 := []*schemapb.FunctionSchema{{Type: schemapb.FunctionType_BM25, InputFieldNames: []string{"text"}}}
	schema.Functions = bm25
	require.NoError(t, resolveSchemaAnalyzerPaths(schema, previous))
	require.Contains(t, schema.Fields[0].TypeParams[1].Value, "/legacy.txt")
	previous.Functions = bm25
	schema.Fields[0] = field(changed)
	require.NoError(t, resolveSchemaAnalyzerPaths(schema, previous))
	result := schema.Fields[0].TypeParams[1].Value
	require.Contains(t, result, `"path":"legacy.txt"`)
	require.NotContains(t, result, `"path":"new.txt"`)
	require.Contains(t, result, "/new.txt")
	require.False(t, sameAnalyzerParams(`{"tokenizer":"standard"} trailing`, `{"tokenizer":"standard"}`))
}

func TestMinHashAnalyzerAdmissionWithoutEnableAnalyzer(t *testing.T) {
	paramtable.Init()
	field := &schemapb.FieldSchema{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{
		{Key: "analyzer_params", Value: `{"tokenizer":"standard","filter":[{"type":"stop","stop_words_file":{"type":"local","path":"dict.txt"}}]}`},
	}}
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{field}, Functions: []*schemapb.FunctionSchema{
		{Name: "minhash", Type: schemapb.FunctionType_MinHash, InputFieldNames: []string{"text"}, InputFieldIds: []int64{999}},
	}}
	calls := 0
	mockAnalyzerValidation(t)(func(_ context.Context, infos []*querypb.AnalyzerInfo) ([]int64, error) {
		calls++
		require.Len(t, infos, 1)
		require.Contains(t, infos[0].Params, "/dict.txt")
		return nil, merr.WrapErrParameterInvalidMsg("rejected by admission")
	})
	core := &Core{}
	_, err := core.validateSchemaAnalyzerFileResources(context.Background(), schema, false)
	require.NoError(t, err)
	require.Zero(t, calls)
	require.NoError(t, (&createCollectionTask{}).assignFieldAndFunctionID(schema))
	_, err = core.validateSchemaAnalyzerFileResources(context.Background(), schema, false)
	require.Error(t, err)
	require.Equal(t, 1, calls)
	// Adding a MinHash function makes a previously unused definition subject to admission.
	old := &model.Collection{Fields: model.UnmarshalFieldModels([]*schemapb.FieldSchema{field})}
	_, err = core.rebuildSchemaAnalyzers(context.Background(), old, schema)
	require.Error(t, err)
	require.Equal(t, 2, calls)
}

func TestAnalyzerRetentionIgnoresUnconsumedResourceCandidates(t *testing.T) {
	paramtable.Init()
	field := &schemapb.FieldSchema{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{
		{Key: "enable_analyzer", Value: "true"},
		{Key: "analyzer_params", Value: `{"tokenizer":"standard","filter":[{"type":"stop","stop_words_file":{"type":"remote","resource_name":"dictionary","file_name":"stop.txt"}}],"unused":{"type":"remote","resource_name":"unused"}}`},
		{Key: "multi_analyzer_params", Value: `{}`},
	}}
	coll := &model.Collection{Fields: model.UnmarshalFieldModels([]*schemapb.FieldSchema{field})}
	meta := mockrootcoord.NewIMetaTable(t)
	dictionary := &internalpb.FileResourceInfo{Id: 7, Name: "dictionary"}
	unused := &internalpb.FileResourceInfo{Id: 8, Name: "unused"}
	meta.EXPECT().FindFileResource(mock.Anything, "unused").Return(unused)
	meta.EXPECT().FindFileResource(mock.Anything, "dictionary").Return(dictionary)
	core := &Core{meta: meta}
	wantBindings := []*internalpb.FileResourceInfo{dictionary, unused}
	patch := mockey.Mock((*Core).validateAnalyzerInfos).To(func(_ *Core, _ context.Context, changed, retained []*querypb.AnalyzerInfo, bindings []*internalpb.FileResourceInfo) ([]int64, error) {
		require.Empty(t, changed)
		require.Len(t, retained, 1)
		require.Equal(t, field.TypeParams[1].Value, retained[0].Params)
		require.ElementsMatch(t, wantBindings, bindings)
		return []int64{7}, nil
	}).Build()
	t.Cleanup(func() { patch.UnPatch() })
	target := coll.ToCollectionSchemaPB()
	// Removing the last consumer of "unused" releases it even though another definition mentions it.
	coll.Fields = append(coll.Fields, &model.Field{Name: "removed", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{
		{Key: "enable_analyzer", Value: "true"},
		{Key: "analyzer_params", Value: `{"tokenizer":"standard","filter":[{"type":"stop","stop_words_file":{"type":"remote","resource_name":"unused","file_name":"words.txt"}}]}`},
	}})
	check := func(recorded ...int64) {
		t.Helper()
		coll.FileResourceIds = recorded
		ids, err := core.rebuildSchemaAnalyzers(context.Background(), coll, target)
		require.NoError(t, err)
		require.Equal(t, []int64{7}, ids)
	}
	check()
	check(7, 8)
	// A pre-upgrade collection can have recorded only the removed field's ID.
	meta.EXPECT().GetFileResources(mock.Anything, int64(8)).Return([]*internalpb.FileResourceInfo{unused}, nil).Once()
	check(8)
	// A dangling old ID does not block dropping it or bind a replacement by name.
	wantBindings = []*internalpb.FileResourceInfo{dictionary}
	meta.EXPECT().GetFileResources(mock.Anything, int64(7), int64(99)).Return(nil, merr.ErrServiceInternal).Once()
	check(7, 99)
}
