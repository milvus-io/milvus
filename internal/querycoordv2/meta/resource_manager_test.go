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
package meta

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/rgpb"
	"github.com/milvus-io/milvus/internal/json"
	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	"github.com/milvus-io/milvus/internal/kv/mocks"
	"github.com/milvus-io/milvus/internal/metastore/kv/querycoord"
	metastoremocks "github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/querycoordv2/params"
	"github.com/milvus-io/milvus/internal/querycoordv2/session"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/etcd"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type ResourceManagerSuite struct {
	suite.Suite

	kv      kv.MetaKv
	manager *ResourceManager
	ctx     context.Context
}

func (suite *ResourceManagerSuite) SetupSuite() {
	paramtable.Init()
}

func (suite *ResourceManagerSuite) SetupTest() {
	config := params.GenerateEtcdConfig()
	cli, err := etcd.GetEtcdClient(
		config.UseEmbedEtcd.GetAsBool(),
		config.EtcdUseSSL.GetAsBool(),
		config.Endpoints.GetAsStrings(),
		config.EtcdTLSCert.GetValue(),
		config.EtcdTLSKey.GetValue(),
		config.EtcdTLSCACert.GetValue(),
		config.EtcdTLSMinVersion.GetValue())
	suite.Require().NoError(err)
	suite.kv = etcdkv.NewEtcdKV(cli, config.MetaRootPath.GetValue())

	store := querycoord.NewCatalog(suite.kv)
	suite.manager = NewResourceManager(store, session.NewNodeManager())
	suite.ctx = context.Background()
}

func (suite *ResourceManagerSuite) TearDownSuite() {
	suite.kv.Close()
}

func TestResourceManager(t *testing.T) {
	suite.Run(t, new(ResourceManagerSuite))
}

func TestLoadDemandMetricsFollowResourceGroupLifecycle(t *testing.T) {
	const rgName = "load-demand-metrics-lifecycle"
	metrics.DeleteQueryCoordLoadDemand(rgName)
	t.Cleanup(func() { metrics.DeleteQueryCoordLoadDemand(rgName) })

	catalog := metastoremocks.NewQueryCoordCatalog(t)
	catalog.EXPECT().RemoveResourceGroup(mock.Anything, rgName).Return(nil).Once()
	nodeMgr := session.NewNodeManager()
	manager := NewResourceManager(catalog, nodeMgr)
	manager.setupInMemResourceGroup(NewResourceGroup(rgName, newResourceGroupConfig(0, 0), nodeMgr))

	for _, source := range []string{metrics.LoadDemandSourceLoad, metrics.LoadDemandSourceImport} {
		require.True(t, metrics.QueryCoordLoadDemandMemoryBytes.DeleteLabelValues(rgName, source))
		require.True(t, metrics.QueryCoordLoadDemandDiskBytes.DeleteLabelValues(rgName, source))
	}

	metrics.InitQueryCoordLoadDemand(rgName)
	record := manager.ImportDemandRecorder(rgName)
	require.NotNil(t, record)
	require.NoError(t, manager.DropResourceGroup(context.Background(), rgName))
	require.Nil(t, manager.ImportDemandRecorder(rgName))
	record(100, 200)
	for _, source := range []string{metrics.LoadDemandSourceLoad, metrics.LoadDemandSourceImport} {
		require.False(t, metrics.QueryCoordLoadDemandMemoryBytes.DeleteLabelValues(rgName, source))
		require.False(t, metrics.QueryCoordLoadDemandDiskBytes.DeleteLabelValues(rgName, source))
	}
}

func (suite *ResourceManagerSuite) TestValidateConfiguration() {
	ctx := suite.ctx
	err := suite.manager.validateResourceGroupConfig("rg1", newResourceGroupConfig(0, 0))
	suite.NoError(err)

	err = suite.manager.validateResourceGroupConfig("rg1", &rgpb.ResourceGroupConfig{})
	suite.ErrorIs(err, merr.ErrResourceGroupIllegalConfig)

	err = suite.manager.validateResourceGroupConfig("rg1", newResourceGroupConfig(-1, 2))
	suite.ErrorIs(err, merr.ErrResourceGroupIllegalConfig)

	err = suite.manager.validateResourceGroupConfig("rg1", newResourceGroupConfig(2, -1))
	suite.ErrorIs(err, merr.ErrResourceGroupIllegalConfig)

	err = suite.manager.validateResourceGroupConfig("rg1", newResourceGroupConfig(3, 2))
	suite.ErrorIs(err, merr.ErrResourceGroupIllegalConfig)

	cfg := newResourceGroupConfig(0, 0)
	cfg.TransferFrom = []*rgpb.ResourceGroupTransfer{{ResourceGroup: "rg1"}}
	err = suite.manager.validateResourceGroupConfig("rg1", cfg)
	suite.ErrorIs(err, merr.ErrResourceGroupIllegalConfig)

	cfg = newResourceGroupConfig(0, 0)
	cfg.TransferFrom = []*rgpb.ResourceGroupTransfer{{ResourceGroup: "rg2"}}
	err = suite.manager.validateResourceGroupConfig("rg1", cfg)
	suite.ErrorIs(err, merr.ErrResourceGroupIllegalConfig)

	cfg = newResourceGroupConfig(0, 0)
	cfg.TransferTo = []*rgpb.ResourceGroupTransfer{{ResourceGroup: "rg1"}}
	err = suite.manager.validateResourceGroupConfig("rg1", cfg)
	suite.ErrorIs(err, merr.ErrResourceGroupIllegalConfig)

	cfg = newResourceGroupConfig(0, 0)
	cfg.TransferTo = []*rgpb.ResourceGroupTransfer{{ResourceGroup: "rg2"}}
	err = suite.manager.validateResourceGroupConfig("rg1", cfg)
	suite.ErrorIs(err, merr.ErrResourceGroupIllegalConfig)

	_, err = suite.manager.AddResourceGroup(ctx, "rg2", newResourceGroupConfig(0, 0))
	suite.NoError(err)

	err = suite.manager.RemoveResourceGroup(ctx, "rg2")
	suite.NoError(err)
}

func (suite *ResourceManagerSuite) TestValidateDelete() {
	ctx := suite.ctx
	// Non empty resource group can not be removed.
	_, err := suite.manager.AddResourceGroup(ctx, "rg1", newResourceGroupConfig(1, 1))
	suite.NoError(err)

	err = suite.manager.validateResourceGroupIsDeletable(DefaultResourceGroupName)
	suite.ErrorIs(err, merr.ErrParameterInvalid)

	err = suite.manager.validateResourceGroupIsDeletable("rg1")
	suite.ErrorIs(err, merr.ErrParameterInvalid)

	cfg := newResourceGroupConfig(0, 0)
	cfg.TransferFrom = []*rgpb.ResourceGroupTransfer{{ResourceGroup: "rg1"}}
	suite.manager.AddResourceGroup(ctx, "rg2", cfg)
	suite.manager.AlterResourceGroups(ctx, map[string]*rgpb.ResourceGroupConfig{
		"rg1": newResourceGroupConfig(0, 0),
	})
	err = suite.manager.validateResourceGroupIsDeletable("rg1")
	suite.ErrorIs(err, merr.ErrParameterInvalid)

	cfg = newResourceGroupConfig(0, 0)
	cfg.TransferTo = []*rgpb.ResourceGroupTransfer{{ResourceGroup: "rg1"}}
	suite.manager.AlterResourceGroups(ctx, map[string]*rgpb.ResourceGroupConfig{
		"rg2": cfg,
	})
	err = suite.manager.validateResourceGroupIsDeletable("rg1")
	suite.ErrorIs(err, merr.ErrParameterInvalid)

	suite.manager.AlterResourceGroups(ctx, map[string]*rgpb.ResourceGroupConfig{
		"rg2": newResourceGroupConfig(0, 0),
	})
	err = suite.manager.validateResourceGroupIsDeletable("rg1")
	suite.NoError(err)

	err = suite.manager.RemoveResourceGroup(ctx, "rg1")
	suite.NoError(err)
	err = suite.manager.RemoveResourceGroup(ctx, "rg2")
	suite.NoError(err)
}

func (suite *ResourceManagerSuite) TestManipulateResourceGroup() {
	ctx := suite.ctx
	// test add rg
	_, err := suite.manager.AddResourceGroup(ctx, "rg1", newResourceGroupConfig(0, 0))
	suite.NoError(err)
	suite.True(suite.manager.ContainResourceGroup(ctx, "rg1"))
	suite.Len(suite.manager.ListResourceGroups(ctx), 2)

	// test add duplicate rg but same configuration is ok (signaled via ignored=true)
	ignored, err := suite.manager.AddResourceGroup(ctx, "rg1", newResourceGroupConfig(0, 0))
	suite.NoError(err)
	suite.True(ignored)

	_, err = suite.manager.AddResourceGroup(ctx, "rg1", newResourceGroupConfig(1, 1))
	suite.Error(err)

	// test delete rg
	err = suite.manager.RemoveResourceGroup(ctx, "rg1")
	suite.NoError(err)

	// test delete rg which doesn't exist — RemoveResourceGroup swallows ignored, returns nil
	err = suite.manager.RemoveResourceGroup(ctx, "rg1")
	suite.NoError(err)
	// test delete default rg
	err = suite.manager.RemoveResourceGroup(ctx, DefaultResourceGroupName)
	suite.ErrorIs(err, merr.ErrParameterInvalid)

	// test delete a rg not empty.
	_, err = suite.manager.AddResourceGroup(ctx, "rg2", newResourceGroupConfig(1, 1))
	suite.NoError(err)
	err = suite.manager.RemoveResourceGroup(ctx, "rg2")
	suite.ErrorIs(err, merr.ErrParameterInvalid)

	// test delete a rg after update
	suite.manager.AlterResourceGroups(ctx, map[string]*rgpb.ResourceGroupConfig{
		"rg2": newResourceGroupConfig(0, 0),
	})
	err = suite.manager.RemoveResourceGroup(ctx, "rg2")
	suite.NoError(err)

	// assign a node to rg.
	_, err = suite.manager.AddResourceGroup(ctx, "rg2", newResourceGroupConfig(1, 1))
	suite.NoError(err)
	suite.manager.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   1,
		Address:  "localhost",
		Hostname: "localhost",
	}))
	defer suite.manager.nodeMgr.Remove(1)
	suite.Require().NoError(suite.manager.SetNodeSuspended(ctx, 1, false))
	err = suite.manager.RemoveResourceGroup(ctx, "rg2")
	suite.ErrorIs(err, merr.ErrParameterInvalid)
	suite.manager.AlterResourceGroups(ctx, map[string]*rgpb.ResourceGroupConfig{
		"rg2": newResourceGroupConfig(0, 0),
	})
	mlog.Info(suite.ctx, "xxxxx")
	// RemoveResourceGroup will remove all nodes from the resource group.
	err = suite.manager.RemoveResourceGroup(ctx, "rg2")
	suite.NoError(err)

	suite.manager.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   10,
		Address:  "localhost",
		Hostname: "localhost",
		Labels: map[string]string{
			sessionutil.LabelStreamingNodeEmbeddedQueryNode: "1",
		},
	}))
	suite.Require().NoError(suite.manager.ReconcileNodes(ctx))

	suite.manager.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   11,
		Address:  "localhost",
		Hostname: "localhost",
		Labels: map[string]string{
			sessionutil.LabelResourceGroup: "rg11",
		},
	}))
	suite.Require().NoError(suite.manager.SetNodeSuspended(ctx, 11, false))
	suite.Equal(1, suite.manager.GetResourceGroup(ctx, "rg11").NodeNum())
}

func (suite *ResourceManagerSuite) TestNodeUpAndDown() {
	ctx := suite.ctx
	suite.manager.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   1,
		Address:  "localhost",
		Hostname: "localhost",
	}))
	_, err := suite.manager.AddResourceGroup(ctx, "rg1", newResourceGroupConfig(1, 1))
	suite.NoError(err)
	// test add node to rg
	suite.Require().NoError(suite.manager.SetNodeSuspended(ctx, 1, false))
	suite.Equal(1, suite.manager.GetResourceGroup(ctx, "rg1").NodeNum())

	// test add non-exist node to rg
	err = suite.manager.AlterResourceGroups(ctx, map[string]*rgpb.ResourceGroupConfig{
		"rg1": newResourceGroupConfig(2, 3),
	})
	suite.NoError(err)
	suite.ErrorIs(suite.manager.SetNodeSuspended(ctx, 2, false), merr.ErrNodeNotFound)
	suite.Equal(1, suite.manager.GetResourceGroup(ctx, "rg1").NodeNum())
	suite.Zero(suite.manager.GetResourceGroup(ctx, DefaultResourceGroupName).NodeNum())

	// teardown a non-exist node from rg.
	suite.ErrorIs(suite.manager.SetNodeSuspended(ctx, 2, true), merr.ErrNodeNotFound)
	suite.Equal(1, suite.manager.GetResourceGroup(ctx, "rg1").NodeNum())
	suite.Zero(suite.manager.GetResourceGroup(ctx, DefaultResourceGroupName).NodeNum())

	// test add exist node to rg
	suite.Require().NoError(suite.manager.SetNodeSuspended(ctx, 1, false))
	suite.Equal(1, suite.manager.GetResourceGroup(ctx, "rg1").NodeNum())
	suite.Zero(suite.manager.GetResourceGroup(ctx, DefaultResourceGroupName).NodeNum())

	// teardown a exist node from rg.
	suite.Require().NoError(suite.manager.SetNodeSuspended(ctx, 1, true))
	suite.Zero(suite.manager.GetResourceGroup(ctx, "rg1").NodeNum())
	suite.Zero(suite.manager.GetResourceGroup(ctx, DefaultResourceGroupName).NodeNum())

	// teardown a exist node from rg.
	suite.Require().NoError(suite.manager.SetNodeSuspended(ctx, 1, true))
	suite.Zero(suite.manager.GetResourceGroup(ctx, "rg1").NodeNum())
	suite.Zero(suite.manager.GetResourceGroup(ctx, DefaultResourceGroupName).NodeNum())

	suite.Require().NoError(suite.manager.SetNodeSuspended(ctx, 1, false))
	suite.Equal(1, suite.manager.GetResourceGroup(ctx, "rg1").NodeNum())
	suite.Zero(suite.manager.GetResourceGroup(ctx, DefaultResourceGroupName).NodeNum())

	err = suite.manager.AlterResourceGroups(ctx, map[string]*rgpb.ResourceGroupConfig{
		"rg1": newResourceGroupConfig(4, 4),
	})
	suite.NoError(err)
	suite.manager.AddResourceGroup(ctx, "rg2", newResourceGroupConfig(1, 1))
	suite.NoError(err)

	suite.manager.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   11,
		Address:  "localhost",
		Hostname: "localhost",
	}))
	suite.manager.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   12,
		Address:  "localhost",
		Hostname: "localhost",
	}))
	suite.manager.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   13,
		Address:  "localhost",
		Hostname: "localhost",
	}))
	suite.manager.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   14,
		Address:  "localhost",
		Hostname: "localhost",
	}))
	suite.Require().NoError(suite.manager.SetNodeSuspended(ctx, 11, false))
	suite.Require().NoError(suite.manager.SetNodeSuspended(ctx, 12, false))
	suite.Require().NoError(suite.manager.SetNodeSuspended(ctx, 13, false))
	suite.Require().NoError(suite.manager.SetNodeSuspended(ctx, 14, false))

	suite.Equal(4, suite.manager.GetResourceGroup(ctx, "rg1").NodeNum())
	suite.Equal(1, suite.manager.GetResourceGroup(ctx, "rg2").NodeNum())
	suite.Zero(suite.manager.GetResourceGroup(ctx, DefaultResourceGroupName).NodeNum())

	suite.Require().NoError(suite.manager.SetNodeSuspended(ctx, 11, true))
	suite.Require().NoError(suite.manager.SetNodeSuspended(ctx, 12, true))
	suite.Require().NoError(suite.manager.SetNodeSuspended(ctx, 13, true))
	suite.Require().NoError(suite.manager.SetNodeSuspended(ctx, 14, true))
	suite.Equal(1, suite.manager.GetResourceGroup(ctx, "rg1").NodeNum())
	suite.Zero(suite.manager.GetResourceGroup(ctx, "rg2").NodeNum())
	suite.Zero(suite.manager.GetResourceGroup(ctx, DefaultResourceGroupName).NodeNum())

	suite.Require().NoError(suite.manager.SetNodeSuspended(ctx, 1, true))
	suite.Zero(suite.manager.GetResourceGroup(ctx, "rg1").NodeNum())
	suite.Zero(suite.manager.GetResourceGroup(ctx, "rg2").NodeNum())
	suite.Zero(suite.manager.GetResourceGroup(ctx, DefaultResourceGroupName).NodeNum())

	suite.manager.AlterResourceGroups(ctx, map[string]*rgpb.ResourceGroupConfig{
		"rg1": newResourceGroupConfig(20, 30),
		"rg2": newResourceGroupConfig(30, 40),
	})
	for i := 1; i <= 100; i++ {
		suite.manager.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
			NodeID:   int64(i),
			Address:  "localhost",
			Hostname: "localhost",
		}))
		suite.Require().NoError(suite.manager.SetNodeSuspended(ctx, int64(i), false))
	}

	suite.Equal(20, suite.manager.GetResourceGroup(ctx, "rg1").NodeNum())
	suite.Equal(30, suite.manager.GetResourceGroup(ctx, "rg2").NodeNum())
	suite.Equal(50, suite.manager.GetResourceGroup(ctx, DefaultResourceGroupName).NodeNum())

	// down all nodes
	for i := 1; i <= 100; i++ {
		suite.Require().NoError(suite.manager.SetNodeSuspended(ctx, int64(i), true))
		suite.Equal(100-i, suite.manager.GetResourceGroup(ctx, "rg1").NodeNum()+
			suite.manager.GetResourceGroup(ctx, "rg2").NodeNum()+
			suite.manager.GetResourceGroup(ctx, DefaultResourceGroupName).NodeNum())
	}

	// if there are all rgs reach limit, should be fall back to default rg.
	suite.manager.AlterResourceGroups(ctx, map[string]*rgpb.ResourceGroupConfig{
		"rg1":                    newResourceGroupConfig(0, 0),
		"rg2":                    newResourceGroupConfig(0, 0),
		DefaultResourceGroupName: newResourceGroupConfig(0, 0),
	})

	for i := 1; i <= 100; i++ {
		suite.Require().NoError(suite.manager.SetNodeSuspended(ctx, int64(i), false))
		suite.Equal(i, suite.manager.GetResourceGroup(ctx, DefaultResourceGroupName).NodeNum())
		suite.Equal(0, suite.manager.GetResourceGroup(ctx, "rg1").NodeNum())
		suite.Equal(0, suite.manager.GetResourceGroup(ctx, "rg2").NodeNum())
	}
}

func (suite *ResourceManagerSuite) TestAutoRecover() {
	ctx := suite.ctx
	for i := 1; i <= 100; i++ {
		suite.manager.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
			NodeID:   int64(i),
			Address:  "localhost",
			Hostname: "localhost",
		}))
		suite.Require().NoError(suite.manager.SetNodeSuspended(ctx, int64(i), false))
	}
	suite.Equal(100, suite.manager.GetResourceGroup(ctx, DefaultResourceGroupName).NodeNum())

	// Recover 10 nodes from default resource group
	suite.manager.AddResourceGroup(ctx, "rg1", newResourceGroupConfig(10, 30))
	suite.Zero(suite.manager.GetResourceGroup(ctx, "rg1").NodeNum())
	suite.Equal(10, suite.manager.GetResourceGroup(ctx, "rg1").MissingNumOfNodes())
	suite.Equal(100, suite.manager.GetResourceGroup(ctx, DefaultResourceGroupName).NodeNum())
	suite.manager.AutoRecoverResourceGroup(ctx, "rg1")
	suite.Equal(10, suite.manager.GetResourceGroup(ctx, "rg1").NodeNum())
	suite.Equal(0, suite.manager.GetResourceGroup(ctx, "rg1").MissingNumOfNodes())
	suite.Equal(90, suite.manager.GetResourceGroup(ctx, DefaultResourceGroupName).NodeNum())

	// Recover 20 nodes from default resource group
	suite.manager.AddResourceGroup(ctx, "rg2", newResourceGroupConfig(20, 30))
	suite.Zero(suite.manager.GetResourceGroup(ctx, "rg2").NodeNum())
	suite.Equal(20, suite.manager.GetResourceGroup(ctx, "rg2").MissingNumOfNodes())
	suite.Equal(10, suite.manager.GetResourceGroup(ctx, "rg1").NodeNum())
	suite.Equal(90, suite.manager.GetResourceGroup(ctx, DefaultResourceGroupName).NodeNum())
	suite.manager.AutoRecoverResourceGroup(ctx, "rg2")
	suite.Equal(20, suite.manager.GetResourceGroup(ctx, "rg2").NodeNum())
	suite.Equal(10, suite.manager.GetResourceGroup(ctx, "rg1").NodeNum())
	suite.Equal(70, suite.manager.GetResourceGroup(ctx, DefaultResourceGroupName).NodeNum())

	// Recover 5 redundant nodes from resource group
	suite.manager.AlterResourceGroups(ctx, map[string]*rgpb.ResourceGroupConfig{
		"rg1": newResourceGroupConfig(5, 5),
	})
	suite.manager.AutoRecoverResourceGroup(ctx, "rg1")
	suite.Equal(20, suite.manager.GetResourceGroup(ctx, "rg2").NodeNum())
	suite.Equal(5, suite.manager.GetResourceGroup(ctx, "rg1").NodeNum())
	suite.Equal(75, suite.manager.GetResourceGroup(ctx, DefaultResourceGroupName).NodeNum())

	// Recover 10 redundant nodes from resource group 2 to resource group 1 and default resource group.
	suite.manager.AlterResourceGroups(ctx, map[string]*rgpb.ResourceGroupConfig{
		"rg1": newResourceGroupConfig(10, 20),
		"rg2": newResourceGroupConfig(5, 10),
	})

	suite.manager.AutoRecoverResourceGroup(ctx, "rg2")
	suite.Equal(10, suite.manager.GetResourceGroup(ctx, "rg1").NodeNum())
	suite.Equal(10, suite.manager.GetResourceGroup(ctx, "rg2").NodeNum())
	suite.Equal(80, suite.manager.GetResourceGroup(ctx, DefaultResourceGroupName).NodeNum())

	// recover redundant nodes from default resource group
	suite.manager.AlterResourceGroups(ctx, map[string]*rgpb.ResourceGroupConfig{
		"rg1":                    newResourceGroupConfig(10, 20),
		"rg2":                    newResourceGroupConfig(20, 30),
		DefaultResourceGroupName: newResourceGroupConfig(10, 20),
	})
	suite.manager.AutoRecoverResourceGroup(ctx, "rg1")
	suite.manager.AutoRecoverResourceGroup(ctx, "rg2")
	suite.manager.AutoRecoverResourceGroup(ctx, DefaultResourceGroupName)

	// Even though the default resource group has 20 nodes limits,
	// all redundant nodes will be assign to default resource group.
	suite.Equal(20, suite.manager.GetResourceGroup(ctx, "rg1").NodeNum())
	suite.Equal(30, suite.manager.GetResourceGroup(ctx, "rg2").NodeNum())
	suite.Equal(50, suite.manager.GetResourceGroup(ctx, DefaultResourceGroupName).NodeNum())

	// Test recover missing from high priority resource group by set `from`.
	suite.manager.AddResourceGroup(ctx, "rg3", &rgpb.ResourceGroupConfig{
		Requests: &rgpb.ResourceGroupLimit{
			NodeNum: 15,
		},
		Limits: &rgpb.ResourceGroupLimit{
			NodeNum: 15,
		},
		TransferFrom: []*rgpb.ResourceGroupTransfer{{
			ResourceGroup: "rg1",
		}},
	})
	suite.manager.AlterResourceGroups(ctx, map[string]*rgpb.ResourceGroupConfig{
		DefaultResourceGroupName: newResourceGroupConfig(30, 40),
	})

	suite.manager.AutoRecoverResourceGroup(ctx, "rg1")
	suite.manager.AutoRecoverResourceGroup(ctx, "rg2")
	suite.manager.AutoRecoverResourceGroup(ctx, DefaultResourceGroupName)
	suite.manager.AutoRecoverResourceGroup(ctx, "rg3")

	// Get 10 from default group for redundant nodes, get 5 from rg1 for rg3 at high priority.
	suite.Equal(15, suite.manager.GetResourceGroup(ctx, "rg1").NodeNum())
	suite.Equal(30, suite.manager.GetResourceGroup(ctx, "rg2").NodeNum())
	suite.Equal(15, suite.manager.GetResourceGroup(ctx, "rg3").NodeNum())
	suite.Equal(40, suite.manager.GetResourceGroup(ctx, DefaultResourceGroupName).NodeNum())

	// Test recover redundant to high priority resource group by set `to`.
	suite.manager.AlterResourceGroups(ctx, map[string]*rgpb.ResourceGroupConfig{
		"rg3": {
			Requests: &rgpb.ResourceGroupLimit{
				NodeNum: 0,
			},
			Limits: &rgpb.ResourceGroupLimit{
				NodeNum: 0,
			},
			TransferTo: []*rgpb.ResourceGroupTransfer{{
				ResourceGroup: "rg2",
			}},
		},
		"rg1": newResourceGroupConfig(15, 100),
		"rg2": newResourceGroupConfig(15, 40),
	})

	suite.manager.AutoRecoverResourceGroup(ctx, "rg1")
	suite.manager.AutoRecoverResourceGroup(ctx, "rg2")
	suite.manager.AutoRecoverResourceGroup(ctx, DefaultResourceGroupName)
	suite.manager.AutoRecoverResourceGroup(ctx, "rg3")

	// Recover rg3 by transfer 10 nodes to rg2 with high priority, 5 to rg1.
	suite.Equal(20, suite.manager.GetResourceGroup(ctx, "rg1").NodeNum())
	suite.Equal(40, suite.manager.GetResourceGroup(ctx, "rg2").NodeNum())
	suite.Equal(0, suite.manager.GetResourceGroup(ctx, "rg3").NodeNum())
	suite.Equal(40, suite.manager.GetResourceGroup(ctx, DefaultResourceGroupName).NodeNum())

	suite.testTransferNode()

	// Test redundant nodes recover to default resource group.
	suite.manager.AlterResourceGroups(ctx, map[string]*rgpb.ResourceGroupConfig{
		DefaultResourceGroupName: newResourceGroupConfig(1, 1),
		"rg3":                    newResourceGroupConfig(0, 0),
		"rg2":                    newResourceGroupConfig(0, 0),
		"rg1":                    newResourceGroupConfig(0, 0),
	})
	// Even default resource group has 1 node limit,
	// all redundant nodes will be assign to default resource group if there's no resource group can hold.
	suite.manager.AutoRecoverResourceGroup(ctx, DefaultResourceGroupName)
	suite.manager.AutoRecoverResourceGroup(ctx, "rg1")
	suite.manager.AutoRecoverResourceGroup(ctx, "rg2")
	suite.manager.AutoRecoverResourceGroup(ctx, "rg3")
	suite.Equal(0, suite.manager.GetResourceGroup(ctx, "rg1").NodeNum())
	suite.Equal(0, suite.manager.GetResourceGroup(ctx, "rg2").NodeNum())
	suite.Equal(0, suite.manager.GetResourceGroup(ctx, "rg3").NodeNum())
	suite.Equal(100, suite.manager.GetResourceGroup(ctx, DefaultResourceGroupName).NodeNum())

	// Test redundant recover to missing nodes and missing nodes from redundant nodes.
	// Initialize
	suite.manager.AlterResourceGroups(ctx, map[string]*rgpb.ResourceGroupConfig{
		DefaultResourceGroupName: newResourceGroupConfig(0, 0),
		"rg3":                    newResourceGroupConfig(10, 10),
		"rg2":                    newResourceGroupConfig(80, 80),
		"rg1":                    newResourceGroupConfig(10, 10),
	})
	suite.manager.AutoRecoverResourceGroup(ctx, DefaultResourceGroupName)
	suite.manager.AutoRecoverResourceGroup(ctx, "rg1")
	suite.manager.AutoRecoverResourceGroup(ctx, "rg2")
	suite.manager.AutoRecoverResourceGroup(ctx, "rg3")
	suite.Equal(10, suite.manager.GetResourceGroup(ctx, "rg1").NodeNum())
	suite.Equal(80, suite.manager.GetResourceGroup(ctx, "rg2").NodeNum())
	suite.Equal(10, suite.manager.GetResourceGroup(ctx, "rg3").NodeNum())
	suite.Equal(0, suite.manager.GetResourceGroup(ctx, DefaultResourceGroupName).NodeNum())

	suite.manager.AlterResourceGroups(ctx, map[string]*rgpb.ResourceGroupConfig{
		DefaultResourceGroupName: newResourceGroupConfig(0, 5),
		"rg3":                    newResourceGroupConfig(5, 5),
		"rg2":                    newResourceGroupConfig(80, 80),
		"rg1":                    newResourceGroupConfig(20, 30),
	})
	suite.manager.AutoRecoverResourceGroup(ctx, "rg3") // recover redundant to missing rg.
	suite.Equal(15, suite.manager.GetResourceGroup(ctx, "rg1").NodeNum())
	suite.Equal(80, suite.manager.GetResourceGroup(ctx, "rg2").NodeNum())
	suite.Equal(5, suite.manager.GetResourceGroup(ctx, "rg3").NodeNum())
	suite.Equal(0, suite.manager.GetResourceGroup(ctx, DefaultResourceGroupName).NodeNum())
	suite.manager.AlterResourceGroups(ctx, map[string]*rgpb.ResourceGroupConfig{
		DefaultResourceGroupName: newResourceGroupConfig(5, 5),
		"rg3":                    newResourceGroupConfig(5, 10),
		"rg2":                    newResourceGroupConfig(80, 80),
		"rg1":                    newResourceGroupConfig(10, 10),
	})
	suite.manager.AutoRecoverResourceGroup(ctx, DefaultResourceGroupName) // recover missing from redundant rg.
	suite.Equal(10, suite.manager.GetResourceGroup(ctx, "rg1").NodeNum())
	suite.Equal(80, suite.manager.GetResourceGroup(ctx, "rg2").NodeNum())
	suite.Equal(5, suite.manager.GetResourceGroup(ctx, "rg3").NodeNum())
	suite.Equal(5, suite.manager.GetResourceGroup(ctx, DefaultResourceGroupName).NodeNum())
}

func (suite *ResourceManagerSuite) testTransferNode() {
	ctx := suite.ctx
	// Test redundant nodes recover to default resource group.
	suite.manager.AlterResourceGroups(ctx, map[string]*rgpb.ResourceGroupConfig{
		DefaultResourceGroupName: newResourceGroupConfig(40, 40),
		"rg3":                    newResourceGroupConfig(0, 0),
		"rg2":                    newResourceGroupConfig(40, 40),
		"rg1":                    newResourceGroupConfig(20, 20),
	})
	suite.manager.AutoRecoverResourceGroup(ctx, "rg1")
	suite.manager.AutoRecoverResourceGroup(ctx, "rg2")
	suite.manager.AutoRecoverResourceGroup(ctx, DefaultResourceGroupName)
	suite.manager.AutoRecoverResourceGroup(ctx, "rg3")

	suite.Equal(20, suite.manager.GetResourceGroup(ctx, "rg1").NodeNum())
	suite.Equal(40, suite.manager.GetResourceGroup(ctx, "rg2").NodeNum())
	suite.Equal(0, suite.manager.GetResourceGroup(ctx, "rg3").NodeNum())
	suite.Equal(40, suite.manager.GetResourceGroup(ctx, DefaultResourceGroupName).NodeNum())

	// Test TransferNode.
	// param error.
	err := suite.manager.TransferNode(ctx, "rg1", "rg1", 1)
	suite.Error(err)

	err = suite.manager.TransferNode(ctx, "rg1", "rg2", 0)
	suite.Error(err)

	err = suite.manager.TransferNode(ctx, "rg3", "rg2", 1)
	suite.Error(err)

	err = suite.manager.TransferNode(ctx, "rg1", "rg10086", 1)
	suite.Error(err)

	err = suite.manager.TransferNode(ctx, "rg10086", "rg2", 1)
	suite.Error(err)

	// success
	err = suite.manager.TransferNode(ctx, "rg1", "rg3", 5)
	suite.NoError(err)

	suite.manager.AutoRecoverResourceGroup(ctx, "rg1")
	suite.manager.AutoRecoverResourceGroup(ctx, "rg2")
	suite.manager.AutoRecoverResourceGroup(ctx, DefaultResourceGroupName)
	suite.manager.AutoRecoverResourceGroup(ctx, "rg3")

	suite.Equal(15, suite.manager.GetResourceGroup(ctx, "rg1").NodeNum())
	suite.Equal(40, suite.manager.GetResourceGroup(ctx, "rg2").NodeNum())
	suite.Equal(5, suite.manager.GetResourceGroup(ctx, "rg3").NodeNum())
	suite.Equal(40, suite.manager.GetResourceGroup(ctx, DefaultResourceGroupName).NodeNum())
}

func (suite *ResourceManagerSuite) TestIncomingNode() {
	ctx := suite.ctx
	suite.manager.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   1,
		Address:  "localhost",
		Hostname: "localhost",
	}))
	suite.NoError(suite.manager.ReconcileNodes(ctx))
	nodes, err := suite.manager.GetNodes(ctx, DefaultResourceGroupName)
	suite.NoError(err)
	suite.Len(nodes, 1)
}

func (suite *ResourceManagerSuite) TestUnassignFail() {
	ctx := suite.ctx
	// suite.man
	mockKV := mocks.NewMetaKv(suite.T())
	mockKV.EXPECT().MultiSave(mock.Anything, mock.Anything).Return(nil)

	store := querycoord.NewCatalog(mockKV)
	suite.manager = NewResourceManager(store, session.NewNodeManager())

	suite.manager.AlterResourceGroups(ctx, map[string]*rgpb.ResourceGroupConfig{
		"rg1": newResourceGroupConfig(20, 30),
	})

	suite.manager.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   1,
		Address:  "localhost",
		Hostname: "localhost",
	}))
	suite.Require().NoError(suite.manager.SetNodeSuspended(ctx, 1, false))

	mockKV.EXPECT().MultiSave(mock.Anything, mock.Anything).Unset()
	mockKV.EXPECT().MultiSave(mock.Anything, mock.Anything).Return(merr.WrapErrServiceInternal("mocked")).Once()

	suite.ErrorIs(suite.manager.SetNodeSuspended(ctx, 1, true), merr.ErrServiceInternal)
	suite.Equal("rg1", suite.manager.GetResourceGroupByNodeID(1))
}

func (suite *ResourceManagerSuite) TestUnassignRetriesTransientEtcdError() {
	ctx := suite.ctx
	mockKV := mocks.NewMetaKv(suite.T())
	mockKV.EXPECT().MultiSave(mock.Anything, mock.Anything).Return(nil)

	store := querycoord.NewCatalog(mockKV)
	suite.manager = NewResourceManager(store, session.NewNodeManager())

	suite.manager.AlterResourceGroups(ctx, map[string]*rgpb.ResourceGroupConfig{
		"rg1": newResourceGroupConfig(20, 30),
	})

	suite.manager.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   1,
		Address:  "localhost",
		Hostname: "localhost",
	}))
	suite.Require().NoError(suite.manager.SetNodeSuspended(ctx, 1, false))
	suite.Equal("rg1", suite.manager.GetResourceGroupByNodeID(1))

	// An etcd restart makes the first save fail with leader changed.
	mockKV.EXPECT().MultiSave(mock.Anything, mock.Anything).Unset()
	mockKV.EXPECT().MultiSave(mock.Anything, mock.Anything).Return(rpctypes.ErrLeaderChanged).Once()
	mockKV.EXPECT().MultiSave(mock.Anything, mock.Anything).Return(nil).Once()

	suite.NotPanics(func() {
		suite.Require().NoError(suite.manager.SetNodeSuspended(ctx, 1, true))
	})
	suite.Empty(suite.manager.GetResourceGroupByNodeID(1))
}

func TestGetResourceGroupsJSON(t *testing.T) {
	ctx := context.Background()
	nodeManager := session.NewNodeManager()
	manager := &ResourceManager{groups: make(map[string]*ResourceGroup)}
	rg1 := NewResourceGroup("rg1", newResourceGroupConfig(0, 10), nodeManager)
	rg1.nodes = typeutil.NewUniqueSet(1, 2)
	rg2 := NewResourceGroup("rg2", newResourceGroupConfig(0, 20), nodeManager)
	rg2.nodes = typeutil.NewUniqueSet(3, 4)
	manager.groups["rg1"] = rg1
	manager.groups["rg2"] = rg2

	jsonOutput := manager.GetResourceGroupsJSON(ctx)
	var resourceGroups []*metricsinfo.ResourceGroup
	err := json.Unmarshal([]byte(jsonOutput), &resourceGroups)
	assert.NoError(t, err)
	assert.Len(t, resourceGroups, 2)

	checkResult := func(rg *metricsinfo.ResourceGroup) {
		switch rg.Name {
		case "rg1":
			assert.ElementsMatch(t, []int64{1, 2}, rg.Nodes)
		case "rg2":
			assert.ElementsMatch(t, []int64{3, 4}, rg.Nodes)
		default:
			assert.Failf(t, "unexpected resource group name", "unexpected resource group name %s", rg.Name)
		}
	}

	for _, rg := range resourceGroups {
		checkResult(rg)
	}
}

func (suite *ResourceManagerSuite) TestNodeLabels_NodeAssign() {
	ctx := suite.ctx
	suite.manager.AddResourceGroup(ctx, "rg1", &rgpb.ResourceGroupConfig{
		Requests: &rgpb.ResourceGroupLimit{
			NodeNum: 10,
		},
		Limits: &rgpb.ResourceGroupLimit{
			NodeNum: 10,
		},
		NodeFilter: &rgpb.ResourceGroupNodeFilter{
			NodeLabels: []*commonpb.KeyValuePair{
				{
					Key:   "dc_name",
					Value: "label1",
				},
			},
		},
	})

	suite.manager.AddResourceGroup(ctx, "rg2", &rgpb.ResourceGroupConfig{
		Requests: &rgpb.ResourceGroupLimit{
			NodeNum: 10,
		},
		Limits: &rgpb.ResourceGroupLimit{
			NodeNum: 10,
		},
		NodeFilter: &rgpb.ResourceGroupNodeFilter{
			NodeLabels: []*commonpb.KeyValuePair{
				{
					Key:   "dc_name",
					Value: "label2",
				},
			},
		},
	})

	suite.manager.AddResourceGroup(ctx, "rg3", &rgpb.ResourceGroupConfig{
		Requests: &rgpb.ResourceGroupLimit{
			NodeNum: 10,
		},
		Limits: &rgpb.ResourceGroupLimit{
			NodeNum: 10,
		},
		NodeFilter: &rgpb.ResourceGroupNodeFilter{
			NodeLabels: []*commonpb.KeyValuePair{
				{
					Key:   "dc_name",
					Value: "label3",
				},
			},
		},
	})

	// test that all query nodes has been marked label1
	for i := 1; i <= 30; i++ {
		suite.manager.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
			NodeID:   int64(i),
			Address:  "localhost",
			Hostname: "localhost",
			Labels: map[string]string{
				"dc_name": "label1",
			},
		}))
		suite.Require().NoError(suite.manager.SetNodeSuspended(ctx, int64(i), false))
	}
	suite.Equal(10, suite.manager.GetResourceGroup(ctx, "rg1").NodeNum())
	suite.Equal(0, suite.manager.GetResourceGroup(ctx, "rg2").NodeNum())
	suite.Equal(0, suite.manager.GetResourceGroup(ctx, "rg3").NodeNum())
	suite.Equal(20, suite.manager.GetResourceGroup(ctx, DefaultResourceGroupName).NodeNum())

	// test new querynode with label2
	for i := 31; i <= 40; i++ {
		suite.manager.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
			NodeID:   int64(i),
			Address:  "localhost",
			Hostname: "localhost",
			Labels: map[string]string{
				"dc_name": "label2",
			},
		}))
		suite.Require().NoError(suite.manager.SetNodeSuspended(ctx, int64(i), false))
	}
	suite.Equal(10, suite.manager.GetResourceGroup(ctx, "rg1").NodeNum())
	suite.Equal(10, suite.manager.GetResourceGroup(ctx, "rg2").NodeNum())
	suite.Equal(0, suite.manager.GetResourceGroup(ctx, "rg3").NodeNum())
	suite.Equal(20, suite.manager.GetResourceGroup(ctx, DefaultResourceGroupName).NodeNum())
	nodesInRG, _ := suite.manager.GetNodes(ctx, "rg2")
	for _, node := range nodesInRG {
		suite.Equal("label2", suite.manager.nodeMgr.Get(node).Labels()["dc_name"])
	}

	// test new querynode with label3
	for i := 41; i <= 50; i++ {
		suite.manager.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
			NodeID:   int64(i),
			Address:  "localhost",
			Hostname: "localhost",
			Labels: map[string]string{
				"dc_name": "label3",
			},
		}))
		suite.Require().NoError(suite.manager.SetNodeSuspended(ctx, int64(i), false))
	}
	suite.Equal(10, suite.manager.GetResourceGroup(ctx, "rg1").NodeNum())
	suite.Equal(10, suite.manager.GetResourceGroup(ctx, "rg2").NodeNum())
	suite.Equal(10, suite.manager.GetResourceGroup(ctx, "rg3").NodeNum())
	suite.Equal(20, suite.manager.GetResourceGroup(ctx, DefaultResourceGroupName).NodeNum())
	nodesInRG, _ = suite.manager.GetNodes(ctx, "rg3")
	for _, node := range nodesInRG {
		suite.Equal("label3", suite.manager.nodeMgr.Get(node).Labels()["dc_name"])
	}

	// test swap rg's label
	suite.manager.AlterResourceGroups(ctx, map[string]*rgpb.ResourceGroupConfig{
		"rg1": {
			Requests: &rgpb.ResourceGroupLimit{
				NodeNum: 10,
			},
			Limits: &rgpb.ResourceGroupLimit{
				NodeNum: 10,
			},
			NodeFilter: &rgpb.ResourceGroupNodeFilter{
				NodeLabels: []*commonpb.KeyValuePair{
					{
						Key:   "dc_name",
						Value: "label2",
					},
				},
			},
		},
		"rg2": {
			Requests: &rgpb.ResourceGroupLimit{
				NodeNum: 10,
			},
			Limits: &rgpb.ResourceGroupLimit{
				NodeNum: 10,
			},
			NodeFilter: &rgpb.ResourceGroupNodeFilter{
				NodeLabels: []*commonpb.KeyValuePair{
					{
						Key:   "dc_name",
						Value: "label3",
					},
				},
			},
		},
		"rg3": {
			Requests: &rgpb.ResourceGroupLimit{
				NodeNum: 10,
			},
			Limits: &rgpb.ResourceGroupLimit{
				NodeNum: 10,
			},
			NodeFilter: &rgpb.ResourceGroupNodeFilter{
				NodeLabels: []*commonpb.KeyValuePair{
					{
						Key:   "dc_name",
						Value: "label1",
					},
				},
			},
		},
	})

	mlog.Info(suite.ctx, "test swap rg's label")
	for i := 0; i < 4; i++ {
		suite.manager.AutoRecoverResourceGroup(ctx, "rg1")
		suite.manager.AutoRecoverResourceGroup(ctx, "rg2")
		suite.manager.AutoRecoverResourceGroup(ctx, "rg3")
		suite.manager.AutoRecoverResourceGroup(ctx, DefaultResourceGroupName)
	}
	suite.Equal(10, suite.manager.GetResourceGroup(ctx, "rg1").NodeNum())
	suite.Equal(10, suite.manager.GetResourceGroup(ctx, "rg2").NodeNum())
	suite.Equal(10, suite.manager.GetResourceGroup(ctx, "rg3").NodeNum())
	suite.Equal(20, suite.manager.GetResourceGroup(ctx, DefaultResourceGroupName).NodeNum())
	nodesInRG, _ = suite.manager.GetNodes(ctx, "rg1")
	for _, node := range nodesInRG {
		suite.Equal("label2", suite.manager.nodeMgr.Get(node).Labels()["dc_name"])
	}

	nodesInRG, _ = suite.manager.GetNodes(ctx, "rg2")
	for _, node := range nodesInRG {
		suite.Equal("label3", suite.manager.nodeMgr.Get(node).Labels()["dc_name"])
	}

	nodesInRG, _ = suite.manager.GetNodes(ctx, "rg3")
	for _, node := range nodesInRG {
		suite.Equal("label1", suite.manager.nodeMgr.Get(node).Labels()["dc_name"])
	}
}

func (suite *ResourceManagerSuite) TestNodeLabels_NodeDown() {
	ctx := suite.ctx
	suite.manager.AddResourceGroup(ctx, "rg1", &rgpb.ResourceGroupConfig{
		Requests: &rgpb.ResourceGroupLimit{
			NodeNum: 10,
		},
		Limits: &rgpb.ResourceGroupLimit{
			NodeNum: 10,
		},
		NodeFilter: &rgpb.ResourceGroupNodeFilter{
			NodeLabels: []*commonpb.KeyValuePair{
				{
					Key:   "dc_name",
					Value: "label1",
				},
			},
		},
	})

	suite.manager.AddResourceGroup(ctx, "rg2", &rgpb.ResourceGroupConfig{
		Requests: &rgpb.ResourceGroupLimit{
			NodeNum: 10,
		},
		Limits: &rgpb.ResourceGroupLimit{
			NodeNum: 10,
		},
		NodeFilter: &rgpb.ResourceGroupNodeFilter{
			NodeLabels: []*commonpb.KeyValuePair{
				{
					Key:   "dc_name",
					Value: "label2",
				},
			},
		},
	})

	suite.manager.AddResourceGroup(ctx, "rg3", &rgpb.ResourceGroupConfig{
		Requests: &rgpb.ResourceGroupLimit{
			NodeNum: 10,
		},
		Limits: &rgpb.ResourceGroupLimit{
			NodeNum: 10,
		},
		NodeFilter: &rgpb.ResourceGroupNodeFilter{
			NodeLabels: []*commonpb.KeyValuePair{
				{
					Key:   "dc_name",
					Value: "label3",
				},
			},
		},
	})

	// test that all query nodes has been marked label1
	for i := 1; i <= 10; i++ {
		suite.manager.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
			NodeID:   int64(i),
			Address:  "localhost",
			Hostname: "localhost",
			Labels: map[string]string{
				"dc_name": "label1",
			},
		}))
		suite.Require().NoError(suite.manager.SetNodeSuspended(ctx, int64(i), false))
	}

	// test new querynode with label2
	for i := 31; i <= 40; i++ {
		suite.manager.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
			NodeID:   int64(i),
			Address:  "localhost",
			Hostname: "localhost",
			Labels: map[string]string{
				"dc_name": "label2",
			},
		}))
		suite.Require().NoError(suite.manager.SetNodeSuspended(ctx, int64(i), false))
	}
	// test new querynode with label3
	for i := 41; i <= 50; i++ {
		suite.manager.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
			NodeID:   int64(i),
			Address:  "localhost",
			Hostname: "localhost",
			Labels: map[string]string{
				"dc_name": "label3",
			},
		}))
		suite.Require().NoError(suite.manager.SetNodeSuspended(ctx, int64(i), false))
	}
	suite.Equal(10, suite.manager.GetResourceGroup(ctx, "rg1").NodeNum())
	suite.Equal(10, suite.manager.GetResourceGroup(ctx, "rg2").NodeNum())
	suite.Equal(10, suite.manager.GetResourceGroup(ctx, "rg3").NodeNum())

	// test node down with label1
	suite.Require().NoError(suite.manager.SetNodeSuspended(ctx, int64(1), true))
	suite.manager.nodeMgr.Remove(int64(1))
	suite.Equal(9, suite.manager.GetResourceGroup(ctx, "rg1").NodeNum())
	suite.Equal(10, suite.manager.GetResourceGroup(ctx, "rg2").NodeNum())
	suite.Equal(10, suite.manager.GetResourceGroup(ctx, "rg3").NodeNum())

	// test node up with label2
	suite.manager.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   int64(101),
		Address:  "localhost",
		Hostname: "localhost",
		Labels: map[string]string{
			"dc_name": "label2",
		},
	}))
	suite.Require().NoError(suite.manager.SetNodeSuspended(ctx, int64(101), false))
	suite.Equal(9, suite.manager.GetResourceGroup(ctx, "rg1").NodeNum())
	suite.Equal(10, suite.manager.GetResourceGroup(ctx, "rg2").NodeNum())
	suite.Equal(10, suite.manager.GetResourceGroup(ctx, "rg3").NodeNum())
	suite.Equal(1, suite.manager.GetResourceGroup(ctx, DefaultResourceGroupName).NodeNum())

	// test node up with label1
	suite.manager.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   int64(102),
		Address:  "localhost",
		Hostname: "localhost",
		Labels: map[string]string{
			"dc_name": "label1",
		},
	}))
	suite.Require().NoError(suite.manager.SetNodeSuspended(ctx, int64(102), false))
	suite.Equal(10, suite.manager.GetResourceGroup(ctx, "rg1").NodeNum())
	suite.Equal(10, suite.manager.GetResourceGroup(ctx, "rg2").NodeNum())
	suite.Equal(10, suite.manager.GetResourceGroup(ctx, "rg3").NodeNum())
	suite.Equal(1, suite.manager.GetResourceGroup(ctx, DefaultResourceGroupName).NodeNum())
	nodesInRG, _ := suite.manager.GetNodes(ctx, "rg1")
	for _, node := range nodesInRG {
		suite.Equal("label1", suite.manager.nodeMgr.Get(node).Labels()["dc_name"])
	}

	suite.manager.AutoRecoverResourceGroup(ctx, "rg1")
	suite.manager.AutoRecoverResourceGroup(ctx, "rg2")
	suite.manager.AutoRecoverResourceGroup(ctx, "rg3")
	suite.manager.AutoRecoverResourceGroup(ctx, DefaultResourceGroupName)
	nodesInRG, _ = suite.manager.GetNodes(ctx, DefaultResourceGroupName)
	for _, node := range nodesInRG {
		suite.Equal("label2", suite.manager.nodeMgr.Get(node).Labels()["dc_name"])
	}
}

// createTestResourceManager creates a ResourceManager for testing
func createTestResourceManager(t *testing.T) *ResourceManager {
	// Create a mock catalog
	mockCatalog := &mocks.MetaKv{}
	mockCatalog.On("MultiSave", mock.Anything, mock.Anything).Return(nil)

	// Create a mock node manager
	nodeMgr := session.NewNodeManager()

	// Create resource manager
	store := querycoord.NewCatalog(mockCatalog)
	manager := NewResourceManager(store, nodeMgr)

	return manager
}

// TestResourceManagerAssignsLiveNode checks assignment from the session snapshot
func TestResourceManagerAssignsLiveNode(t *testing.T) {
	// Arrange
	manager := createTestResourceManager(t)
	ctx := context.Background()
	nodeID := int64(1001)

	// Add node to node manager
	nodeInfo := session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   nodeID,
		Address:  "localhost",
		Hostname: "localhost",
	})
	manager.nodeMgr.Add(nodeInfo)

	// Act
	require.NoError(t, manager.ReconcileNodes(ctx))

	// Verify node was assigned to default resource group
	nodes, err := manager.GetNodes(ctx, DefaultResourceGroupName)
	assert.NoError(t, err)
	assert.Contains(t, nodes, nodeID)
}

// TestResourceManager_GetResourceGroupByNodeID tests that the accessor resolves membership from the
// authoritative nodeIDMap, independent of the (frequently empty) session label.
func TestResourceManager_GetResourceGroupByNodeID(t *testing.T) {
	manager := createTestResourceManager(t)
	ctx := context.Background()
	nodeID := int64(1003)

	// Node joins WITHOUT a RESOURCE_GROUP label (default helm/operator deployment): NewNodeInfo has
	// no labels, so ResourceGroupName() would be "". Membership is decided by handleNodeUp.
	nodeInfo := session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   nodeID,
		Address:  "localhost",
		Hostname: "localhost",
	})
	assert.Equal(t, "", nodeInfo.ResourceGroupName())
	manager.nodeMgr.Add(nodeInfo)

	// Not in any resource group yet.
	assert.Equal(t, "", manager.GetResourceGroupByNodeID(nodeID))

	// After assignment, membership is visible even though the label is still empty.
	require.NoError(t, manager.ReconcileNodes(ctx))
	assert.Equal(t, DefaultResourceGroupName, manager.GetResourceGroupByNodeID(nodeID))
}

// TestResourceManagerRemovesDepartedNode checks a session deletion
func TestResourceManagerRemovesDepartedNode(t *testing.T) {
	// Arrange
	manager := createTestResourceManager(t)
	ctx := context.Background()
	nodeID := int64(1002)

	// Add node to node manager
	nodeInfo := session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   nodeID,
		Address:  "localhost",
		Hostname: "localhost",
	})
	manager.nodeMgr.Add(nodeInfo)

	// Assign the live node to a resource group first
	require.NoError(t, manager.ReconcileNodes(ctx))
	nodes, err := manager.GetNodes(ctx, DefaultResourceGroupName)
	assert.NoError(t, err)
	assert.Contains(t, nodes, nodeID)

	// Act
	manager.nodeMgr.Remove(nodeID)
	require.NoError(t, manager.ReconcileNodes(ctx))

	// Verify node was removed from resource group
	nodes, err = manager.GetNodes(ctx, DefaultResourceGroupName)
	assert.NoError(t, err)
	assert.NotContains(t, nodes, nodeID)

	// Verify node is no longer in nodeIDMap
	_, exists := manager.nodeIDMap[nodeID]
	assert.False(t, exists)
}

// TestResourceManagerRemovesStoppingNode checks a stopping session
func TestResourceManagerRemovesStoppingNode(t *testing.T) {
	// Arrange
	manager := createTestResourceManager(t)
	ctx := context.Background()
	nodeID := int64(1003)

	// Add node to node manager
	nodeInfo := session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   nodeID,
		Address:  "localhost",
		Hostname: "localhost",
	})
	manager.nodeMgr.Add(nodeInfo)

	// Assign the live node to a resource group first
	require.NoError(t, manager.ReconcileNodes(ctx))
	nodes, err := manager.GetNodes(ctx, DefaultResourceGroupName)
	assert.NoError(t, err)
	assert.Contains(t, nodes, nodeID)

	// Act
	manager.nodeMgr.Stopping(nodeID)
	require.NoError(t, manager.ReconcileNodes(ctx))

	// Verify node was removed from resource group
	nodes, err = manager.GetNodes(ctx, DefaultResourceGroupName)
	assert.NoError(t, err)
	assert.NotContains(t, nodes, nodeID)

	// Verify node is no longer in nodeIDMap
	_, exists := manager.nodeIDMap[nodeID]
	assert.False(t, exists)
}

// TestResourceManagerReconcileNodes checks the current session snapshot
func TestResourceManagerReconcileNodes(t *testing.T) {
	// Arrange
	manager := createTestResourceManager(t)

	// Add some nodes to node manager
	nodeInfo1 := session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   1001,
		Address:  "localhost:1001",
		Hostname: "localhost",
	})
	nodeInfo2 := session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   1002,
		Address:  "localhost:1002",
		Hostname: "localhost",
	})
	nodeInfo3 := session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   1003,
		Address:  "localhost:1003",
		Hostname: "localhost",
	})
	manager.nodeMgr.Add(nodeInfo1)
	manager.nodeMgr.Add(nodeInfo2)
	manager.nodeMgr.Add(nodeInfo3)

	// Set node 1002 as stopping
	nodeInfo2.SetState(session.NodeStateStopping)

	// Add nodes to default resource group
	ctx := context.Background()
	// Reconciliation uses the session list, including the stopping node.

	// Act
	require.NoError(t, manager.ReconcileNodes(ctx))

	// Verify final state: offline node (1004) should be removed
	finalNodes, err := manager.GetNodes(context.Background(), DefaultResourceGroupName)
	assert.NoError(t, err)
	assert.NotContains(t, finalNodes, int64(1004), "Offline node should be removed")

	// Verify stopping node (1002) should be removed
	assert.NotContains(t, finalNodes, int64(1002), "Stopping node should be removed")

	// Verify healthy node (1001) should remain
	assert.Contains(t, finalNodes, int64(1001), "Healthy node should remain")

	// Verify new node (1003) should be added
	assert.Contains(t, finalNodes, int64(1003), "New node should be added")
}

func TestReconcileNodesCleansFilteredOfflineMember(t *testing.T) {
	ctx := t.Context()
	manager := createTestResourceManager(t)
	cfg := newResourceGroupConfig(1, 1)
	cfg.NodeFilter = &rgpb.ResourceGroupNodeFilter{NodeLabels: []*commonpb.KeyValuePair{{Key: "zone", Value: "a"}}}
	// Recreate the persisted membership before discovering any live sessions.
	rg := NewResourceGroup("filtered", cfg, manager.nodeMgr).CopyForWrite()
	rg.AssignNode(42)
	manager.setupInMemResourceGroup(rg.ToResourceGroup())
	require.Empty(t, manager.groups["filtered"].GetNodes())
	require.Equal(t, "filtered", manager.GetResourceGroupByNodeID(42))

	require.NoError(t, manager.ReconcileNodes(ctx))
	require.Empty(t, manager.groups["filtered"].GetAllNodes())
	require.Empty(t, manager.GetResourceGroupByNodeID(42))
}

// TestResourceManagerReconcileNodes_AllNodesHealthy tests CheckNodesInResourceGroup with all healthy nodes
func TestResourceManagerReconcileNodes_AllNodesHealthy(t *testing.T) {
	// Arrange
	manager := createTestResourceManager(t)

	// Add some healthy nodes to node manager
	nodeInfo1 := session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   1001,
		Address:  "localhost:1001",
		Hostname: "localhost",
	})
	nodeInfo2 := session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   1002,
		Address:  "localhost:1002",
		Hostname: "localhost",
	})
	manager.nodeMgr.Add(nodeInfo1)
	manager.nodeMgr.Add(nodeInfo2)

	// Add nodes to default resource group
	ctx := context.Background()
	require.NoError(t, manager.SetNodeSuspended(ctx, 1001, false))
	require.NoError(t, manager.SetNodeSuspended(ctx, 1002, false))

	// Act
	require.NoError(t, manager.ReconcileNodes(ctx))

	// Verify that healthy nodes remain unchanged
	finalNodes, err := manager.GetNodes(ctx, DefaultResourceGroupName)
	assert.NoError(t, err)
	assert.Contains(t, finalNodes, int64(1001), "Healthy node should remain")
	assert.Contains(t, finalNodes, int64(1002), "Healthy node should remain")
	assert.Equal(t, 2, len(finalNodes), "Should have exactly 2 nodes")
}

func TestResourceManager_ReconcileNodes_WithNodeFilter(t *testing.T) {
	ctx := context.Background()
	manager := createTestResourceManager(t)

	_, err := manager.AddResourceGroup(ctx, "rg_filtered", &rgpb.ResourceGroupConfig{
		Requests: &rgpb.ResourceGroupLimit{NodeNum: 1},
		Limits:   &rgpb.ResourceGroupLimit{NodeNum: 1},
		NodeFilter: &rgpb.ResourceGroupNodeFilter{
			NodeLabels: []*commonpb.KeyValuePair{
				{Key: "role", Value: "search"},
			},
		},
	})
	assert.NoError(t, err)

	// Add node 1001 with matching label into rg_filtered, then simulate it going offline (removed from nodeMgr).
	manager.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   1001,
		Address:  "10.0.0.1:21123",
		Hostname: "pod-0",
		Labels:   map[string]string{"role": "search"},
	}))
	require.NoError(t, manager.ReconcileNodes(ctx))
	assert.Equal(t, "rg_filtered", manager.GetResourceGroupByNodeID(1001))

	manager.nodeMgr.Remove(1001)

	// Add replacement node 1002 with matching label.
	manager.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   1002,
		Address:  "10.0.0.1:21123",
		Hostname: "pod-0",
		Labels:   map[string]string{"role": "search"},
	}))

	require.NoError(t, manager.ReconcileNodes(ctx))

	rg := manager.GetResourceGroup(ctx, "rg_filtered")
	assert.NotContains(t, rg.GetAllNodes(), int64(1001), "Offline node must be unassigned even when RG uses NodeFilter")
	assert.Empty(t, manager.GetResourceGroupByNodeID(1001))
	assert.ElementsMatch(t, []int64{1002}, rg.GetAllNodes())
	assert.Equal(t, "rg_filtered", manager.GetResourceGroupByNodeID(1002))
}

func (suite *ResourceManagerSuite) TestTransferNodesOnRGSwap_ScaleUp() {
	ctx := suite.ctx
	// Setup: default(3,3) with 3 nodes.
	suite.manager.AlterResourceGroups(ctx, map[string]*rgpb.ResourceGroupConfig{
		DefaultResourceGroupName: newResourceGroupConfig(3, 3),
	})
	suite.manager.AddResourceGroup(ctx, "rg1", newResourceGroupConfig(0, 0))
	for i := int64(1); i <= 3; i++ {
		suite.manager.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
			NodeID:   i,
			Address:  "localhost",
			Hostname: "localhost",
		}))
		suite.Require().NoError(suite.manager.SetNodeSuspended(ctx, i, false))
	}
	suite.Equal(3, suite.manager.GetResourceGroup(ctx, DefaultResourceGroupName).NodeNum())
	originalNodes := suite.manager.GetResourceGroup(ctx, DefaultResourceGroupName).GetNodes()

	// Scale-up: default(3,3) -> (0,0), rg1(0,0) -> (3,3) in one batch.
	// transferNodesOnRGSwap should move default's nodes directly to rg1.
	suite.manager.AlterResourceGroups(ctx, map[string]*rgpb.ResourceGroupConfig{
		DefaultResourceGroupName: newResourceGroupConfig(0, 0),
		"rg1":                    newResourceGroupConfig(3, 3),
	})

	suite.Equal(0, suite.manager.GetResourceGroup(ctx, DefaultResourceGroupName).NodeNum())
	suite.Equal(3, suite.manager.GetResourceGroup(ctx, "rg1").NodeNum())
	// Verify the exact same nodes were transferred.
	rg1Nodes := suite.manager.GetResourceGroup(ctx, "rg1").GetNodes()
	suite.ElementsMatch(originalNodes, rg1Nodes, "rg1 should have the exact same nodes as original default")
}

func (suite *ResourceManagerSuite) TestTransferNodesOnRGSwap_ScaleDown() {
	ctx := suite.ctx
	// Setup: rg1(3,3) with 3 nodes, default(0,0).
	suite.manager.AddResourceGroup(ctx, "rg1", newResourceGroupConfig(3, 3))
	for i := int64(1); i <= 3; i++ {
		suite.manager.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
			NodeID:   i,
			Address:  "localhost",
			Hostname: "localhost",
		}))
		suite.Require().NoError(suite.manager.SetNodeSuspended(ctx, i, false))
	}
	suite.manager.AutoRecoverResourceGroup(ctx, "rg1")
	suite.Equal(3, suite.manager.GetResourceGroup(ctx, "rg1").NodeNum())
	originalNodes := suite.manager.GetResourceGroup(ctx, "rg1").GetNodes()

	// Scale-down: rg1(3,3) -> (0,0), default(0,0) -> (3,3).
	suite.manager.AlterResourceGroups(ctx, map[string]*rgpb.ResourceGroupConfig{
		"rg1":                    newResourceGroupConfig(0, 0),
		DefaultResourceGroupName: newResourceGroupConfig(3, 3),
	})

	suite.Equal(3, suite.manager.GetResourceGroup(ctx, DefaultResourceGroupName).NodeNum())
	suite.Equal(0, suite.manager.GetResourceGroup(ctx, "rg1").NodeNum())
	defaultNodes := suite.manager.GetResourceGroup(ctx, DefaultResourceGroupName).GetNodes()
	suite.ElementsMatch(originalNodes, defaultNodes, "default should have the exact same nodes as original rg1")
}

func (suite *ResourceManagerSuite) TestTransferNodesOnRGSwap_NoMatchWhenConfigDiffers() {
	ctx := suite.ctx
	// Setup: default(3,3) with 3 nodes.
	suite.manager.AlterResourceGroups(ctx, map[string]*rgpb.ResourceGroupConfig{
		DefaultResourceGroupName: newResourceGroupConfig(3, 3),
	})
	for i := int64(1); i <= 3; i++ {
		suite.manager.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
			NodeID:   i,
			Address:  "localhost",
			Hostname: "localhost",
		}))
		suite.Require().NoError(suite.manager.SetNodeSuspended(ctx, i, false))
	}
	suite.manager.AddResourceGroup(ctx, "rg1", newResourceGroupConfig(0, 0))

	// No match: default(3,3) -> (0,0), but rg1 -> (5,5) != (3,3).
	suite.manager.AlterResourceGroups(ctx, map[string]*rgpb.ResourceGroupConfig{
		DefaultResourceGroupName: newResourceGroupConfig(0, 0),
		"rg1":                    newResourceGroupConfig(5, 5),
	})

	// No swap should happen; nodes remain in default (now redundant, but not moved).
	suite.Equal(3, suite.manager.GetResourceGroup(ctx, DefaultResourceGroupName).NodeNum())
	suite.Equal(0, suite.manager.GetResourceGroup(ctx, "rg1").NodeNum())
}

func (suite *ResourceManagerSuite) TestTransferNodesOnRGSwap_LexOrder() {
	ctx := suite.ctx
	// Setup: default(3,3) with 3 nodes, rg1 and rg2 both want (3,3).
	suite.manager.AlterResourceGroups(ctx, map[string]*rgpb.ResourceGroupConfig{
		DefaultResourceGroupName: newResourceGroupConfig(3, 3),
	})
	suite.manager.AddResourceGroup(ctx, "rg1", newResourceGroupConfig(0, 0))
	suite.manager.AddResourceGroup(ctx, "rg2", newResourceGroupConfig(0, 0))
	for i := int64(1); i <= 3; i++ {
		suite.manager.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
			NodeID:   i,
			Address:  "localhost",
			Hostname: "localhost",
		}))
		suite.Require().NoError(suite.manager.SetNodeSuspended(ctx, i, false))
	}
	originalNodes := suite.manager.GetResourceGroup(ctx, DefaultResourceGroupName).GetNodes()

	// Both rg1 and rg2 match default's old config. Lex-smallest (rg1) should win.
	suite.manager.AlterResourceGroups(ctx, map[string]*rgpb.ResourceGroupConfig{
		DefaultResourceGroupName: newResourceGroupConfig(0, 0),
		"rg1":                    newResourceGroupConfig(3, 3),
		"rg2":                    newResourceGroupConfig(3, 3),
	})

	suite.Equal(0, suite.manager.GetResourceGroup(ctx, DefaultResourceGroupName).NodeNum())
	suite.Equal(3, suite.manager.GetResourceGroup(ctx, "rg1").NodeNum())
	suite.Equal(0, suite.manager.GetResourceGroup(ctx, "rg2").NodeNum())
	rg1Nodes := suite.manager.GetResourceGroup(ctx, "rg1").GetNodes()
	suite.ElementsMatch(originalNodes, rg1Nodes, "lex-smallest rg1 should get the nodes")
}

func (suite *ResourceManagerSuite) TestTransferNodesOnRGSwap_MultipleDonors() {
	ctx := suite.ctx
	// Setup: rg1(2,2) with 2 nodes, rg2(3,3) with 3 nodes.
	suite.manager.AddResourceGroup(ctx, "rg1", newResourceGroupConfig(2, 2))
	suite.manager.AddResourceGroup(ctx, "rg2", newResourceGroupConfig(3, 3))
	for i := int64(1); i <= 5; i++ {
		suite.manager.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
			NodeID:   i,
			Address:  "localhost",
			Hostname: "localhost",
		}))
		suite.Require().NoError(suite.manager.SetNodeSuspended(ctx, i, false))
	}
	suite.manager.AutoRecoverResourceGroup(ctx, "rg1")
	suite.manager.AutoRecoverResourceGroup(ctx, "rg2")
	rg1Nodes := suite.manager.GetResourceGroup(ctx, "rg1").GetNodes()
	rg2Nodes := suite.manager.GetResourceGroup(ctx, "rg2").GetNodes()

	// Both donors zeroed, both recipients match respective configs.
	suite.manager.AddResourceGroup(ctx, "rg3", newResourceGroupConfig(0, 0))
	suite.manager.AddResourceGroup(ctx, "rg4", newResourceGroupConfig(0, 0))
	suite.manager.AlterResourceGroups(ctx, map[string]*rgpb.ResourceGroupConfig{
		"rg1": newResourceGroupConfig(0, 0),
		"rg2": newResourceGroupConfig(0, 0),
		"rg3": newResourceGroupConfig(2, 2),
		"rg4": newResourceGroupConfig(3, 3),
	})

	suite.Equal(0, suite.manager.GetResourceGroup(ctx, "rg1").NodeNum())
	suite.Equal(0, suite.manager.GetResourceGroup(ctx, "rg2").NodeNum())
	suite.Equal(2, suite.manager.GetResourceGroup(ctx, "rg3").NodeNum())
	suite.Equal(3, suite.manager.GetResourceGroup(ctx, "rg4").NodeNum())
	suite.ElementsMatch(rg1Nodes, suite.manager.GetResourceGroup(ctx, "rg3").GetNodes())
	suite.ElementsMatch(rg2Nodes, suite.manager.GetResourceGroup(ctx, "rg4").GetNodes())
}

func (suite *ResourceManagerSuite) TestTransferNodesOnRGSwap_RecipientAlreadyHasNodes() {
	ctx := suite.ctx
	// Setup: default(2,2) with 2 nodes, rg1(1,3) with 1 node.
	suite.manager.AlterResourceGroups(ctx, map[string]*rgpb.ResourceGroupConfig{
		DefaultResourceGroupName: newResourceGroupConfig(2, 2),
	})
	suite.manager.AddResourceGroup(ctx, "rg1", newResourceGroupConfig(1, 3))
	for i := int64(1); i <= 3; i++ {
		suite.manager.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
			NodeID:   i,
			Address:  "localhost",
			Hostname: "localhost",
		}))
		suite.Require().NoError(suite.manager.SetNodeSuspended(ctx, i, false))
	}
	suite.manager.AutoRecoverResourceGroup(ctx, "rg1")
	suite.Positive(suite.manager.GetResourceGroup(ctx, "rg1").NodeNum())

	// default(2,2) -> (0,0), rg1 -> (2,2). But rg1 already has nodes, so no swap.
	suite.manager.AlterResourceGroups(ctx, map[string]*rgpb.ResourceGroupConfig{
		DefaultResourceGroupName: newResourceGroupConfig(0, 0),
		"rg1":                    newResourceGroupConfig(2, 2),
	})

	// Nodes should NOT be transferred since recipient already has nodes.
	suite.Equal(2, suite.manager.GetResourceGroup(ctx, DefaultResourceGroupName).NodeNum())
	suite.Positive(suite.manager.GetResourceGroup(ctx, "rg1").NodeNum())
}

func (suite *ResourceManagerSuite) TestTransferNodesOnRGSwap_NodeIDMapConsistency() {
	ctx := suite.ctx
	// Setup: default(3,3) with nodes 1,2,3.
	suite.manager.AlterResourceGroups(ctx, map[string]*rgpb.ResourceGroupConfig{
		DefaultResourceGroupName: newResourceGroupConfig(3, 3),
	})
	suite.manager.AddResourceGroup(ctx, "rg1", newResourceGroupConfig(0, 0))
	for i := int64(1); i <= 3; i++ {
		suite.manager.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
			NodeID:   i,
			Address:  "localhost",
			Hostname: "localhost",
		}))
		suite.Require().NoError(suite.manager.SetNodeSuspended(ctx, i, false))
	}

	// Verify nodeIDMap before swap.
	for i := int64(1); i <= 3; i++ {
		suite.Equal(DefaultResourceGroupName, suite.manager.nodeIDMap[i])
	}

	// Swap: default(3,3) -> (0,0), rg1(0,0) -> (3,3).
	suite.manager.AlterResourceGroups(ctx, map[string]*rgpb.ResourceGroupConfig{
		DefaultResourceGroupName: newResourceGroupConfig(0, 0),
		"rg1":                    newResourceGroupConfig(3, 3),
	})

	// Verify nodeIDMap is updated correctly after swap.
	for i := int64(1); i <= 3; i++ {
		suite.Equal("rg1", suite.manager.nodeIDMap[i],
			"nodeIDMap[%d] should point to rg1 after swap", i)
	}
	// Donor should have no entries left.
	for _, node := range suite.manager.GetResourceGroup(ctx, DefaultResourceGroupName).GetNodes() {
		suite.Fail("default RG should have no nodes, but found node %d", node)
	}
}

func (suite *ResourceManagerSuite) TestGetResourceGroups() {
	ctx := suite.ctx
	suite.manager.AddResourceGroup(ctx, "rg1", newResourceGroupConfig(2, 2))
	suite.manager.AddResourceGroup(ctx, "rg2", newResourceGroupConfig(3, 3))
	for i := int64(1); i <= 5; i++ {
		suite.manager.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
			NodeID:   i,
			Address:  "localhost",
			Hostname: "localhost",
		}))
		suite.Require().NoError(suite.manager.SetNodeSuspended(ctx, i, false))
	}

	// Get multiple RGs.
	rgs, err := suite.manager.GetResourceGroups(ctx, []string{"rg1", "rg2"})
	suite.NoError(err)
	suite.Len(rgs, 2)
	suite.NotNil(rgs["rg1"])
	suite.NotNil(rgs["rg2"])
	suite.Equal(int32(2), rgs["rg1"].GetConfig().GetRequests().GetNodeNum())
	suite.Equal(int32(3), rgs["rg2"].GetConfig().GetRequests().GetNodeNum())

	// Snapshots should have correct nodes.
	suite.Equal(2, rgs["rg1"].NodeNum())
	suite.Equal(3, rgs["rg2"].NodeNum())

	// Non-existent RG should return error.
	_, err = suite.manager.GetResourceGroups(ctx, []string{"rg1", "nonexistent"})
	suite.Error(err)
}

func (suite *ResourceManagerSuite) TestSetupInMemResourceGroup_NodeIDMapCleanup() {
	ctx := suite.ctx
	// Setup: rg1(2,2) with nodes 1,2.
	suite.manager.AddResourceGroup(ctx, "rg1", newResourceGroupConfig(2, 2))
	for i := int64(1); i <= 2; i++ {
		suite.manager.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
			NodeID:   i,
			Address:  "localhost",
			Hostname: "localhost",
		}))
		suite.Require().NoError(suite.manager.SetNodeSuspended(ctx, i, false))
	}
	suite.Equal("rg1", suite.manager.nodeIDMap[1])
	suite.Equal("rg1", suite.manager.nodeIDMap[2])

	// Simulate rg1 losing node 2 via setupInMemResourceGroup with new RG snapshot.
	rg := suite.manager.GetResourceGroup(ctx, "rg1")
	mutable := rg.CopyForWrite()
	mutable.UnassignNode(2)
	suite.manager.setupInMemResourceGroup(mutable.ToResourceGroup())

	// node 1 should still map to rg1, node 2 should be cleaned up.
	suite.Equal("rg1", suite.manager.nodeIDMap[1])
	_, exists := suite.manager.nodeIDMap[2]
	suite.False(exists, "nodeIDMap should not contain node 2 after it was removed from rg1")
}

func TestDropPrecheckWithOnlyOfflineNodes(t *testing.T) {
	paramtable.Init()
	ctx := t.Context()
	catalog := metastoremocks.NewQueryCoordCatalog(t)
	manager := NewResourceManager(catalog, session.NewNodeManager())
	group := &querypb.ResourceGroup{Name: "draining", Config: newResourceGroupConfig(0, 0), Nodes: []int64{10}}
	catalog.EXPECT().GetResourceGroups(ctx).Return([]*querypb.ResourceGroup{group}, nil).Once()
	require.NoError(t, manager.Recover(ctx))

	catalog.EXPECT().SaveResourceGroup(ctx, mock.Anything).Return(context.DeadlineExceeded).Once()
	require.ErrorIs(t, manager.ReconcileNodes(ctx), context.DeadlineExceeded)
	ignored, err := manager.CheckIfResourceGroupDropable(ctx, group.Name)
	require.NoError(t, err)
	require.False(t, ignored)
	require.Equal(t, group.Name, manager.GetResourceGroupByNodeID(10))

	catalog.EXPECT().RemoveResourceGroup(ctx, group.Name).Return(nil).Once()
	require.NoError(t, manager.DropResourceGroup(ctx, group.Name))
	require.Empty(t, manager.GetResourceGroupByNodeID(10))
}

func TestResumeAfterTwoUnconfirmedWrites(t *testing.T) {
	paramtable.Init()
	ctx := t.Context()
	nodes := session.NewNodeManager()
	catalog := metastoremocks.NewQueryCoordCatalog(t)
	manager := NewResourceManager(catalog, nodes)
	persisted := make(map[string]*querypb.ResourceGroup)
	save := func(_ context.Context, groups ...*querypb.ResourceGroup) {
		for _, group := range groups {
			persisted[group.Name] = group
		}
	}
	// The suspended node first resumes into rg1. Only the reply is lost.
	catalog.EXPECT().SaveResourceGroup(ctx, mock.Anything).Run(save).Return(nil).Once()
	_, err := manager.AddResourceGroup(ctx, "rg1", newResourceGroupConfig(1, 1))
	require.NoError(t, err)
	nodes.Add(session.NewNodeInfo(session.ImmutableNodeInfo{NodeID: 10}))
	require.NoError(t, manager.SetNodeSuspended(ctx, 10, true))
	catalog.EXPECT().SaveResourceGroup(ctx, mock.Anything).Run(save).Return(context.DeadlineExceeded).Once()
	require.ErrorIs(t, manager.SetNodeSuspended(ctx, 10, false), context.DeadlineExceeded)
	require.True(t, manager.IsNodeSuspended(10))
	require.Equal(t, []int64{10}, persisted["rg1"].Nodes)

	// The repair write never commits. A new group now has a larger deficit.
	catalog.EXPECT().SaveResourceGroup(ctx, mock.Anything).Return(context.DeadlineExceeded).Once()
	require.ErrorIs(t, manager.ReconcileNodes(ctx), context.DeadlineExceeded)
	catalog.EXPECT().SaveResourceGroup(ctx, mock.Anything).Run(save).Return(nil).Twice()
	_, err = manager.AddResourceGroup(ctx, "rg2", newResourceGroupConfig(2, 2))
	require.NoError(t, err)
	require.NoError(t, manager.SetNodeSuspended(ctx, 10, false))

	require.Empty(t, persisted["rg2"].Nodes)
	catalog.EXPECT().GetResourceGroups(ctx).Return([]*querypb.ResourceGroup{persisted["rg1"], persisted["rg2"]}, nil).Once()
	restarted := NewResourceManager(catalog, nodes)
	require.NoError(t, restarted.Recover(ctx))
	require.Equal(t, "rg1", restarted.GetResourceGroupByNodeID(10))
}

func TestDropPrecheckSerializesWithNodeReconciliation(t *testing.T) {
	paramtable.Init()
	ctx := t.Context()
	const (
		source         = "draining"
		departed int64 = 10
		live     int64 = 11
	)
	nodes := session.NewNodeManager()
	nodes.Add(session.NewNodeInfo(session.ImmutableNodeInfo{NodeID: live}))
	catalog := metastoremocks.NewQueryCoordCatalog(t)
	manager := NewResourceManager(catalog, nodes)
	group := &querypb.ResourceGroup{Name: source, Config: newResourceGroupConfig(0, 0), Nodes: []int64{departed, live}}
	catalog.EXPECT().GetResourceGroups(ctx).Return([]*querypb.ResourceGroup{group}, nil).Once()
	require.NoError(t, manager.Recover(ctx))

	catalog.EXPECT().SaveResourceGroup(ctx, mock.Anything).Return(context.DeadlineExceeded).Once()
	require.ErrorIs(t, manager.ReconcileNodes(ctx), context.DeadlineExceeded)
	require.Equal(t, source, manager.GetResourceGroupByNodeID(departed))

	persisted := map[string][]int64{source: group.GetNodes()}
	save := func(_ context.Context, groups ...*querypb.ResourceGroup) {
		for _, rg := range groups {
			persisted[rg.GetName()] = rg.GetNodes()
		}
	}
	var reconciled chan error
	catalog.EXPECT().SaveResourceGroup(ctx, mock.Anything).Run(save).Return(nil).Maybe()
	catalog.EXPECT().SaveResourceGroup(ctx, mock.Anything, mock.Anything).Run(func(ctx context.Context, groups ...*querypb.ResourceGroup) {
		// Hold the transfer at the catalog boundary while the observer tries
		// to reconcile the same group.
		started := make(chan struct{})
		reconciled = make(chan error, 1)
		go func() {
			close(started)
			reconciled <- manager.ReconcileNodes(ctx)
		}()
		<-started
		select {
		case err := <-reconciled:
			t.Fatalf("node reconciliation returned %v before the drop precheck committed its transfer", err)
		case <-time.After(100 * time.Millisecond):
		}
		save(ctx, groups...)
	}).Return(nil).Once()

	ignored, err := manager.CheckIfResourceGroupDropable(ctx, source)
	require.NoError(t, err)
	require.False(t, ignored)
	require.NotNil(t, reconciled, "the precheck must transfer the live node")
	require.NoError(t, <-reconciled)
	require.Empty(t, persisted[source])
	require.Equal(t, []int64{live}, persisted[DefaultResourceGroupName])
	require.Empty(t, manager.GetResourceGroupByNodeID(departed))
	require.Equal(t, DefaultResourceGroupName, manager.GetResourceGroupByNodeID(live))

	catalog.EXPECT().RemoveResourceGroup(ctx, source).Return(nil).Once()
	require.NoError(t, manager.DropResourceGroup(ctx, source))
	require.False(t, manager.ContainResourceGroup(ctx, source))
}

func TestReconcileNodeRemovalAfterResourceGroupSwap(t *testing.T) {
	paramtable.Init()
	ctx := t.Context()
	const (
		source         = "source"
		target         = "destination" // Published before source when swap groups are sorted by name.
		departed int64 = 10
		spare    int64 = 11
	)
	nodes := session.NewNodeManager()
	catalog := metastoremocks.NewQueryCoordCatalog(t)
	persisted := make(map[string][]int64)
	var saveErr error
	save := func(_ context.Context, groups ...*querypb.ResourceGroup) error {
		if saveErr == nil {
			for _, group := range groups {
				persisted[group.GetName()] = group.GetNodes()
			}
		}
		return saveErr
	}
	catalog.EXPECT().SaveResourceGroup(mock.Anything, mock.Anything).RunAndReturn(save)
	catalog.EXPECT().SaveResourceGroup(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(save)
	catalog.EXPECT().RemoveResourceGroup(mock.Anything, source).Return(nil).Once()
	manager := NewResourceManager(catalog, nodes)
	require.NoError(t, manager.AlterResourceGroups(ctx, map[string]*rgpb.ResourceGroupConfig{
		source: newResourceGroupConfig(1, 1),
		target: newResourceGroupConfig(0, 0),
	}))
	for _, id := range []int64{departed, spare} {
		nodes.Add(session.NewNodeInfo(session.ImmutableNodeInfo{NodeID: id}))
		require.NoError(t, manager.SetNodeSuspended(ctx, id, false))
	}
	require.Equal(t, source, manager.GetResourceGroupByNodeID(departed))
	require.Equal(t, DefaultResourceGroupName, manager.GetResourceGroupByNodeID(spare))

	nodes.Remove(departed)
	saveErr = merr.WrapErrServiceUnavailableMsg("catalog unavailable")
	require.Error(t, manager.ReconcileNodes(ctx))
	swap := map[string]*rgpb.ResourceGroupConfig{
		source: newResourceGroupConfig(0, 0),
		target: newResourceGroupConfig(1, 1),
	}
	require.Error(t, manager.AlterResourceGroups(ctx, swap))
	require.Equal(t, source, manager.GetResourceGroupByNodeID(departed))

	saveErr = nil
	require.NoError(t, manager.AlterResourceGroups(ctx, swap))
	require.Empty(t, persisted[target], "a swap must not write the departed node into its new group")
	require.Empty(t, manager.GetResourceGroupByNodeID(departed))
	require.NoError(t, manager.RemoveResourceGroup(ctx, source))
	require.NoError(t, manager.AutoRecoverResourceGroup(ctx, target))
	require.NoError(t, manager.MeetRequirement(ctx, target))
	require.Equal(t, []int64{spare}, persisted[target])
	require.Equal(t, []int64{spare}, manager.GetResourceGroup(ctx, target).GetAllNodes())
}
