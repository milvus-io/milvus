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

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/metastore/kv/querycoord"
	"github.com/milvus-io/milvus/internal/querycoordv2/session"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// Each call commits the group before optionally losing its reply.
type lostMembershipReplyCatalog struct {
	querycoord.Catalog
	persisted []int64
	writes    int
	loseReply bool
}

func (c *lostMembershipReplyCatalog) SaveResourceGroup(_ context.Context, groups ...*querypb.ResourceGroup) error {
	c.writes++
	c.persisted = groups[0].GetNodes()
	if c.loseReply {
		return merr.WrapErrIoFailedErr(context.DeadlineExceeded, "save resource group")
	}
	return nil
}

func TestReconcileNodeRemovalAfterLostReply(t *testing.T) {
	paramtable.Init()
	nodes := session.NewNodeManager()
	catalog := &lostMembershipReplyCatalog{}
	manager := NewResourceManager(catalog, nodes)

	ctx := t.Context()
	node := session.NewNodeInfo(session.ImmutableNodeInfo{NodeID: 10})
	nodes.Add(node)
	require.NoError(t, manager.ReconcileNodes(ctx))
	require.Equal(t, []int64{10}, catalog.persisted)

	nodes.Remove(10)
	catalog.loseReply = true
	require.ErrorIs(t, manager.ReconcileNodes(ctx), context.DeadlineExceeded)
	require.Empty(t, catalog.persisted, "the removal committed before its response was lost")
	require.Equal(t, DefaultResourceGroupName, manager.GetResourceGroupByNodeID(10))

	nodes.Add(node)
	require.ErrorIs(t, manager.ReconcileNodes(ctx), context.DeadlineExceeded)
	catalog.loseReply = false
	require.NoError(t, manager.ReconcileNodes(ctx))
	require.Equal(t, []int64{10}, catalog.persisted)
	require.Equal(t, DefaultResourceGroupName, manager.GetResourceGroupByNodeID(10))
}

func TestSecondDepartureDoesNotRestoreFirstAfterLostReply(t *testing.T) {
	paramtable.Init()
	ctx := t.Context()
	nodes := session.NewNodeManager()
	catalog := &lostMembershipReplyCatalog{}
	manager := NewResourceManager(catalog, nodes)
	for _, id := range []int64{10, 11} {
		nodes.Add(session.NewNodeInfo(session.ImmutableNodeInfo{NodeID: id}))
		require.NoError(t, manager.ReconcileNodes(ctx))
	}
	nodes.Remove(10)
	catalog.loseReply = true
	require.ErrorIs(t, manager.ReconcileNodes(ctx), context.DeadlineExceeded)
	require.Equal(t, []int64{11}, catalog.persisted)
	nodes.Remove(11)
	nodes.Add(session.NewNodeInfo(session.ImmutableNodeInfo{NodeID: 12}))
	catalog.loseReply = false
	before := catalog.writes
	require.NoError(t, manager.ReconcileNodes(ctx))
	require.Equal(t, before+1, catalog.writes, "both departures and the arrival share one group write")
	require.Equal(t, []int64{12}, catalog.persisted, "the first successful snapshot must exclude both departed nodes")
}

func TestFailedResumeDoesNotLeaveUnconfirmedAssignment(t *testing.T) {
	paramtable.Init()
	ctx := t.Context()
	nodes := session.NewNodeManager()
	catalog := &lostMembershipReplyCatalog{}
	manager := NewResourceManager(catalog, nodes)
	nodes.Add(session.NewNodeInfo(session.ImmutableNodeInfo{NodeID: 10}))
	require.NoError(t, manager.ReconcileNodes(ctx))
	require.NoError(t, manager.SetNodeSuspended(ctx, 10, true))
	require.Empty(t, catalog.persisted)
	catalog.loseReply = true
	require.ErrorIs(t, manager.SetNodeSuspended(ctx, 10, false), context.DeadlineExceeded)
	require.Equal(t, []int64{10}, catalog.persisted, "etcd committed the resume before the reply was lost")
	require.True(t, manager.IsNodeSuspended(10))
	catalog.loseReply = false
	require.NoError(t, manager.ReconcileNodes(ctx))
	require.Empty(t, catalog.persisted, "the failed resume must preserve the last confirmed suspension")
	nodes.Remove(10)
	nodes.Add(session.NewNodeInfo(session.ImmutableNodeInfo{NodeID: 10}))
	require.NoError(t, manager.ReconcileNodes(ctx))
	require.Equal(t, []int64{10}, catalog.persisted, "the new session must not inherit the previous suspension")
}
