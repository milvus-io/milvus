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
package observers

import (
	"context"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/rgpb"
	etcdKV "github.com/milvus-io/milvus/internal/kv/etcd"
	"github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/querycoordv2/meta"
	. "github.com/milvus-io/milvus/internal/querycoordv2/params"
	"github.com/milvus-io/milvus/internal/querycoordv2/session"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/etcd"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type ResourceObserverSuite struct {
	suite.Suite

	kv kv.MetaKv
	// dependency
	store    *mocks.QueryCoordCatalog
	meta     *meta.ResourceManager
	observer *ResourceObserver
	nodeMgr  *session.NodeManager

	collectionID int64
	partitionID  int64

	ctx context.Context
}

func (suite *ResourceObserverSuite) SetupSuite() {
	paramtable.Init()
	paramtable.Get().Save(Params.QueryCoordCfg.CheckResourceGroupInterval.Key, "3")
}

func (suite *ResourceObserverSuite) SetupTest() {
	var err error
	config := GenerateEtcdConfig()
	cli, err := etcd.GetEtcdClient(
		config.UseEmbedEtcd.GetAsBool(),
		config.EtcdUseSSL.GetAsBool(),
		config.Endpoints.GetAsStrings(),
		config.EtcdTLSCert.GetValue(),
		config.EtcdTLSKey.GetValue(),
		config.EtcdTLSCACert.GetValue(),
		config.EtcdTLSMinVersion.GetValue())
	suite.Require().NoError(err)
	suite.kv = etcdKV.NewEtcdKV(cli, config.MetaRootPath.GetValue())
	suite.ctx = context.Background()

	// meta
	suite.store = mocks.NewQueryCoordCatalog(suite.T())

	suite.nodeMgr = session.NewNodeManager()
	suite.meta = meta.NewResourceManager(suite.store, suite.nodeMgr)

	suite.observer = NewResourceObserver(suite.meta)

	suite.store.EXPECT().SaveResourceGroup(mock.Anything, mock.Anything).Return(nil)
	suite.store.EXPECT().SaveResourceGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil)
	for i := 0; i < 10; i++ {
		suite.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
			NodeID:   int64(i),
			Address:  "localhost",
			Hostname: "localhost",
		}))
	}
	suite.Require().NoError(suite.meta.ReconcileNodes(suite.ctx))
}

func (suite *ResourceObserverSuite) TearDownTest() {
	suite.store.ExpectedCalls = nil
}

func (suite *ResourceObserverSuite) TestObserverRecoverOperation() {
	ctx := suite.ctx
	suite.meta.AddResourceGroup(ctx, "rg", &rgpb.ResourceGroupConfig{
		Requests: &rgpb.ResourceGroupLimit{NodeNum: 4},
		Limits:   &rgpb.ResourceGroupLimit{NodeNum: 6},
	})
	suite.Error(suite.meta.MeetRequirement(ctx, "rg"))
	// There's 10 exists node in cluster, new incoming resource group should get 4 nodes after recover.
	suite.observer.checkAndRecoverResourceGroup(ctx)
	suite.NoError(suite.meta.MeetRequirement(ctx, "rg"))

	suite.meta.AddResourceGroup(ctx, "rg2", &rgpb.ResourceGroupConfig{
		Requests: &rgpb.ResourceGroupLimit{NodeNum: 6},
		Limits:   &rgpb.ResourceGroupLimit{NodeNum: 10},
	})
	suite.Error(suite.meta.MeetRequirement(ctx, "rg2"))
	// There's 10 exists node in cluster, new incoming resource group should get 6 nodes after recover.
	suite.observer.checkAndRecoverResourceGroup(ctx)
	suite.NoError(suite.meta.MeetRequirement(ctx, "rg1"))
	suite.NoError(suite.meta.MeetRequirement(ctx, "rg2"))

	suite.meta.AddResourceGroup(ctx, "rg3", &rgpb.ResourceGroupConfig{
		Requests: &rgpb.ResourceGroupLimit{NodeNum: 1},
		Limits:   &rgpb.ResourceGroupLimit{NodeNum: 1},
	})
	suite.Error(suite.meta.MeetRequirement(ctx, "rg3"))
	// There's 10 exists node in cluster, but has been occupied by rg1 and rg2, new incoming resource group cannot get any node.
	suite.observer.checkAndRecoverResourceGroup(ctx)
	suite.NoError(suite.meta.MeetRequirement(ctx, "rg1"))
	suite.NoError(suite.meta.MeetRequirement(ctx, "rg2"))
	suite.Error(suite.meta.MeetRequirement(ctx, "rg3"))
	// New node up, rg3 should get the node.
	suite.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID: 10,
	}))
	suite.observer.checkAndRecoverResourceGroup(ctx)
	suite.NoError(suite.meta.MeetRequirement(ctx, "rg1"))
	suite.NoError(suite.meta.MeetRequirement(ctx, "rg2"))
	suite.NoError(suite.meta.MeetRequirement(ctx, "rg3"))
	// new node is down, rg3 cannot use that node anymore.
	suite.nodeMgr.Remove(10)
	suite.meta.NotifyNodeChange()
	suite.observer.checkAndRecoverResourceGroup(ctx)
	suite.NoError(suite.meta.MeetRequirement(ctx, "rg1"))
	suite.NoError(suite.meta.MeetRequirement(ctx, "rg2"))
	suite.Error(suite.meta.MeetRequirement(ctx, "rg3"))

	// create a new incoming node failure.
	suite.store.EXPECT().SaveResourceGroup(mock.Anything, mock.Anything).Unset()
	suite.store.EXPECT().SaveResourceGroup(mock.Anything, mock.Anything).Return(errors.New("failure"))
	suite.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID: 11,
	}))
	// should be failure, so new node cannot be used by rg3.
	suite.observer.checkAndRecoverResourceGroup(ctx)
	suite.NoError(suite.meta.MeetRequirement(ctx, "rg1"))
	suite.NoError(suite.meta.MeetRequirement(ctx, "rg2"))
	suite.Error(suite.meta.MeetRequirement(ctx, "rg3"))
	suite.store.EXPECT().SaveResourceGroup(mock.Anything, mock.Anything).Unset()
	suite.store.EXPECT().SaveResourceGroup(mock.Anything, mock.Anything).Return(nil)
	// storage recovered, so next recover will be success.
	suite.observer.checkAndRecoverResourceGroup(ctx)
	suite.NoError(suite.meta.MeetRequirement(ctx, "rg1"))
	suite.NoError(suite.meta.MeetRequirement(ctx, "rg2"))
	suite.NoError(suite.meta.MeetRequirement(ctx, "rg3"))
}

func (suite *ResourceObserverSuite) TestRetryFailedNodeRemovals() {
	ctx := suite.ctx
	manager := suite.meta
	suite.store.EXPECT().SaveResourceGroup(mock.Anything, mock.Anything).Unset()
	failed := suite.store.EXPECT().SaveResourceGroup(mock.Anything, mock.Anything).Return(context.DeadlineExceeded)
	suite.nodeMgr.Remove(1)
	manager.NotifyNodeChange()
	suite.nodeMgr.Stopping(2)
	manager.NotifyNodeChange()
	suite.observer.checkAndRecoverResourceGroup(ctx)
	suite.Equal(meta.DefaultResourceGroupName, manager.GetResourceGroupByNodeID(1))
	suite.Equal(meta.DefaultResourceGroupName, manager.GetResourceGroupByNodeID(2))

	failed.Unset()
	suite.store.EXPECT().SaveResourceGroup(mock.Anything, mock.Anything).Return(nil).Once()
	suite.observer.checkAndRecoverResourceGroup(ctx)
	suite.Empty(manager.GetResourceGroupByNodeID(1))
	suite.Empty(manager.GetResourceGroupByNodeID(2))
	suite.Equal(meta.DefaultResourceGroupName, manager.GetResourceGroupByNodeID(3))
	// A clean pass must not issue another catalog write.
	suite.observer.checkAndRecoverResourceGroup(ctx)
}

func (suite *ResourceObserverSuite) TestSchedule() {
	suite.observer.Start()
	defer suite.observer.Stop()
	ctx := suite.ctx

	check := func() {
		suite.Eventually(func() bool {
			rgs := suite.meta.ListResourceGroups(ctx)
			for _, rg := range rgs {
				if err := suite.meta.GetResourceGroup(ctx, rg).MeetRequirement(); err != nil {
					return false
				}
			}
			return true
		}, 5*time.Second, 1*time.Second)
	}

	for i := 1; i <= 4; i++ {
		suite.meta.AddResourceGroup(ctx, fmt.Sprintf("rg%d", i), &rgpb.ResourceGroupConfig{
			Requests: &rgpb.ResourceGroupLimit{NodeNum: int32(i)},
			Limits:   &rgpb.ResourceGroupLimit{NodeNum: int32(i)},
		})
	}
	check()

	for i := 1; i <= 4; i++ {
		suite.meta.AddResourceGroup(ctx, fmt.Sprintf("rg%d", i), &rgpb.ResourceGroupConfig{
			Requests: &rgpb.ResourceGroupLimit{NodeNum: 0},
			Limits:   &rgpb.ResourceGroupLimit{NodeNum: 0},
		})
	}
	check()
}

func (suite *ResourceObserverSuite) TearDownSuite() {
	suite.kv.Close()
}

func TestSingleNotificationTriggersOneReconciliation(t *testing.T) {
	paramtable.Init()
	synctest.Test(t, func(t *testing.T) {
		nodes := session.NewNodeManager()
		catalog := mocks.NewQueryCoordCatalog(t)
		manager := meta.NewResourceManager(catalog, nodes)
		observer := NewResourceObserver(manager)
		observer.Start()
		defer observer.Stop()
		synctest.Wait() // The initial pass has finished and WaitChan is blocked.

		// A failed write makes every extra reconciliation visible at the catalog.
		catalog.EXPECT().SaveResourceGroup(mock.Anything, mock.Anything).Return(context.DeadlineExceeded)
		nodes.Add(session.NewNodeInfo(session.ImmutableNodeInfo{NodeID: 10}))
		manager.NotifyNodeChange()
		synctest.Wait()
		catalog.AssertNumberOfCalls(t, "SaveResourceGroup", 1)
	})
}

func TestResourceObserver(t *testing.T) {
	suite.Run(t, new(ResourceObserverSuite))
}

// A caller can stop waiting after admission. The observer still owns the write,
// while the watch can record another departure without waiting for the catalog.
func TestMembershipRequestDuringSessionChange(t *testing.T) {
	paramtable.Init()
	ctx, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()
	store := mocks.NewQueryCoordCatalog(t)
	nodes := session.NewNodeManager()
	manager := meta.NewResourceManager(store, nodes)
	seed := store.EXPECT().SaveResourceGroup(mock.Anything, mock.Anything).Return(nil)
	for _, id := range []int64{1, 2} {
		nodes.Add(session.NewNodeInfo(session.ImmutableNodeInfo{NodeID: id}))
	}
	require.NoError(t, manager.ReconcileNodes(ctx))
	seed.Unset()

	writing := make(chan struct{})
	release := make(chan struct{})
	store.EXPECT().SaveResourceGroup(mock.Anything, mock.Anything).RunAndReturn(func(worker context.Context, groups ...*querypb.ResourceGroup) error {
		close(writing)
		select {
		case <-release:
			return nil
		case <-worker.Done():
			return worker.Err()
		case <-ctx.Done():
			return ctx.Err()
		}
	}).Once()
	store.EXPECT().SaveResourceGroup(mock.Anything, mock.Anything).Return(nil).Maybe()
	observer := NewResourceObserver(manager)
	observer.Start()
	defer observer.Stop()
	client, cancel := context.WithCancel(ctx)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- observer.SetNodeSuspended(client, 1, true) }()
	select {
	case <-writing:
	case <-ctx.Done():
		t.Fatal("suspend request did not reach the catalog")
	}
	nodes.Remove(2)
	manager.NotifyNodeChange()
	cancel()
	require.ErrorIs(t, <-result, context.Canceled)
	close(release)
	require.Eventually(t, func() bool {
		return manager.IsNodeSuspended(1) && manager.GetResourceGroupByNodeID(2) == ""
	}, 5*time.Second, 10*time.Millisecond)

	require.NoError(t, observer.SetNodeSuspended(ctx, 1, false))
	require.Equal(t, meta.DefaultResourceGroupName, manager.GetResourceGroupByNodeID(1))
	observer.Stop()
	require.Error(t, observer.SetNodeSuspended(ctx, 1, true))
}
