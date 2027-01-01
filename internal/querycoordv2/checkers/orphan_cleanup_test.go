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

package checkers

import (
	"context"
	"sync"
	"time"

	"github.com/stretchr/testify/mock"

	"github.com/milvus-io/milvus-proto/go-api/v2/commonpb"
	"github.com/milvus-io/milvus/internal/querycoordv2/meta"
	"github.com/milvus-io/milvus/internal/querycoordv2/session"
	"github.com/milvus-io/milvus/internal/querycoordv2/task"
	"github.com/milvus-io/milvus/internal/querycoordv2/utils"
	"github.com/milvus-io/milvus/pkg/v2/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v2/util/merr"
)

// orphanCleanupEnv drives the real segment checker against the real scheduler.
type orphanCleanupEnv struct {
	suite     *SegmentCheckerTestSuite
	checker   *SegmentChecker
	scheduler task.Scheduler
	nodes     []int64

	mu       sync.Mutex
	released map[int64]int           // node -> release RPCs received
	blocked  map[int64]chan struct{} // node -> release RPCs do not return before the channel is closed

	created map[int64]int       // node -> cleanup tasks admitted by the scheduler
	last    map[int64]task.Task // node -> last admitted cleanup task
}

const (
	orphanCollection = int64(1)
	orphanSegment    = int64(10)
	orphanChannel    = "test-insert-channel"
)

func (suite *SegmentCheckerTestSuite) newOrphanCleanupEnv(nodes ...int64) *orphanCleanupEnv {
	ctx := context.Background()
	env := &orphanCleanupEnv{
		suite:    suite,
		nodes:    nodes,
		released: make(map[int64]int),
		blocked:  make(map[int64]chan struct{}),
		created:  make(map[int64]int),
		last:     make(map[int64]task.Task),
	}
	cluster := session.NewMockCluster(suite.T())
	cluster.EXPECT().ReleaseSegments(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, node int64, _ *querypb.ReleaseSegmentsRequest) (*commonpb.Status, error) {
			env.mu.Lock()
			env.released[node]++
			blocked := env.blocked[node]
			env.mu.Unlock()
			if blocked != nil {
				<-blocked
			}
			return merr.Success(), nil
		}).Maybe()
	scheduler := task.NewScheduler(ctx, suite.meta, suite.checker.dist, suite.checker.targetMgr, suite.broker, cluster, suite.nodeMgr)
	suite.T().Cleanup(scheduler.Stop)
	for _, node := range nodes {
		suite.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{NodeID: node, Address: "localhost", Hostname: "localhost"}))
		scheduler.AddExecutor(node)
	}
	env.scheduler = scheduler
	env.checker = NewSegmentChecker(suite.meta, suite.checker.dist, suite.checker.targetMgr, suite.nodeMgr, scheduler)
	suite.Require().NoError(suite.meta.PutCollection(ctx, utils.CreateTestCollection(orphanCollection, 1)))
	return env
}

func (env *orphanCleanupEnv) report(node int64, loaded bool) {
	segments := make([]*meta.Segment, 0, 1)
	if loaded {
		segments = append(segments, utils.CreateTestSegment(orphanCollection, 1, orphanSegment, node, 1, orphanChannel))
	}
	env.checker.dist.SegmentDistManager.Update(node, segments...)
}

// round runs one segment check followed by one dispatch of every node.
func (env *orphanCleanupEnv) round() {
	for _, t := range env.checker.Check(context.Background()) {
		env.suite.EqualValues(meta.NilReplica.GetID(), t.ReplicaID())
		if err := env.scheduler.Add(t); err != nil {
			t.Cancel(err)
			continue
		}
		node := t.Actions()[0].Node()
		env.created[node]++
		env.last[node] = t
	}
	for _, node := range env.nodes {
		env.scheduler.Dispatch(node)
	}
}

func (env *orphanCleanupEnv) releases(node int64) int {
	env.mu.Lock()
	defer env.mu.Unlock()
	return env.released[node]
}

// returned tells whether the executor has recorded the end of the release RPC of the last cleanup on the node.
// With an empty distribution that is all a release action still waits for.
func (env *orphanCleanupEnv) returned(node int64) bool {
	t, ok := env.last[node]
	return ok && t.Actions()[0].IsFinished(meta.NewDistributionManager(env.suite.nodeMgr))
}

func (env *orphanCleanupEnv) waitReleased(node int64) {
	env.suite.Require().Eventually(func() bool {
		env.round()
		return env.releases(node) > 0 && env.returned(node)
	}, 5*time.Second, 10*time.Millisecond, "orphan copy on node %d is never released", node)
}

// A node gets its segment back right after the cleanup released it, so no report ever shows the segment gone.
// The old cleanup must end, and must not hold back the cleanup of the same segment on another node.
func (suite *SegmentCheckerTestSuite) TestOrphanCleanupEndsAfterNodeReassigned() {
	ctx := context.Background()
	env := suite.newOrphanCleanupEnv(1, 2, 3)
	suite.Require().NoError(suite.meta.Put(ctx, utils.CreateTestReplica(1, orphanCollection, []int64{1, 3})))
	env.report(2, true)
	env.waitReleased(2)

	// Node 2 joins a replica and reloads the segment; node 3 leaves the collection.
	suite.Require().NoError(suite.meta.Put(ctx, utils.CreateTestReplica(1, orphanCollection, []int64{1, 2})))
	env.report(3, true)
	env.waitReleased(3)
	env.report(3, false)

	for i := 0; i < 10; i++ {
		env.round()
	}
	suite.Equal(0, env.scheduler.GetSegmentTaskNum())
	suite.Equal(map[int64]int{2: 1, 3: 1}, env.created, "no cleanup is created again for a node owned by a replica")
}

// The node joins a replica while the release RPC is still in flight. The cleanup ends at once, and the late response
// changes neither its result nor the cleanup of the same segment on another node.
func (suite *SegmentCheckerTestSuite) TestOrphanCleanupEndsWithReleaseInFlight() {
	ctx := context.Background()
	env := suite.newOrphanCleanupEnv(1, 2, 3)
	response := make(chan struct{})
	respond := sync.OnceFunc(func() { close(response) })
	defer respond()
	env.blocked[2] = response
	suite.Require().NoError(suite.meta.Put(ctx, utils.CreateTestReplica(1, orphanCollection, []int64{1, 3})))
	env.report(2, true)
	suite.Require().Eventually(func() bool {
		env.round()
		return env.releases(2) == 1
	}, 5*time.Second, 10*time.Millisecond)
	cleanup := env.last[2]

	suite.Require().NoError(suite.meta.Put(ctx, utils.CreateTestReplica(1, orphanCollection, []int64{1, 2})))
	env.report(3, true)
	env.waitReleased(3)
	suite.False(env.returned(2), "the response of node 2 is still pending")
	suite.Equal(task.TaskStatusCanceled, cleanup.Status())
	reason := cleanup.Err()
	suite.Error(reason)

	respond()
	suite.Require().Eventually(func() bool { return env.returned(2) }, 5*time.Second, 10*time.Millisecond)
	env.report(3, false)
	for i := 0; i < 10; i++ {
		env.round()
	}
	suite.Equal(task.TaskStatusCanceled, cleanup.Status())
	suite.Equal(reason, cleanup.Err())
	suite.Equal(0, env.scheduler.GetSegmentTaskNum())
	suite.Equal(map[int64]int{2: 1, 3: 1}, env.created)
}

// A copy on a node that stays out of every replica is released, and its cleanup waits for the report that confirms it.
func (suite *SegmentCheckerTestSuite) TestOrphanCleanupWaitsForDistribution() {
	ctx := context.Background()
	env := suite.newOrphanCleanupEnv(1, 2)
	suite.Require().NoError(suite.meta.Put(ctx, utils.CreateTestReplica(1, orphanCollection, []int64{1})))
	env.checkWaitsForDistribution(2)
}

// ReleaseCollection removes the load metadata first and the replicas last, so a node still belongs to a replica
// while its copies are cleaned up.
func (suite *SegmentCheckerTestSuite) TestReleasedCollectionCleanupIgnoresReplica() {
	ctx := context.Background()
	env := suite.newOrphanCleanupEnv(1, 2)
	suite.Require().NoError(suite.meta.Put(ctx, utils.CreateTestReplica(1, orphanCollection, []int64{1, 2})))
	suite.Require().NoError(suite.meta.CollectionManager.RemoveCollection(ctx, orphanCollection))
	suite.Require().NotNil(suite.meta.GetByCollectionAndNode(ctx, orphanCollection, 2))
	env.checkWaitsForDistribution(2)
}

func (env *orphanCleanupEnv) checkWaitsForDistribution(node int64) {
	env.report(node, true)
	env.waitReleased(node)
	for i := 0; i < 10; i++ {
		env.round()
	}
	env.suite.Equal(1, env.scheduler.GetSegmentTaskNum(), "the cleanup stays until the distribution confirms the release")
	env.suite.Equal(map[int64]int{node: 1}, env.created)

	env.report(node, false)
	env.round()
	env.suite.Equal(0, env.scheduler.GetSegmentTaskNum())
	env.suite.Equal(map[int64]int{node: 1}, env.created)
}
