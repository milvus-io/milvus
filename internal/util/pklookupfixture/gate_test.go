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

package pklookupfixture

import (
	"os"
	"path/filepath"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
)

func setup(t *testing.T) (Target, string, *workerpb.CreateJobRequest) {
	t.Helper()
	target := Target{Dir: t.TempDir(), CollectionID: 1, FieldID: 100, SegmentID: 5, IndexID: -100, WorkerID: 8, PID: os.Getpid(), BindDeadline: time.Now().Add(time.Minute), HoldFor: time.Minute}
	req := &workerpb.CreateJobRequest{ClusterID: "test", CollectionID: 1, FieldID: 100, SegmentID: 5, BuildID: 42, IndexVersion: 3}
	path := filepath.Join(target.Dir, "active.json")
	require.NoError(t, target.Arm(path))
	return target, path, req
}

func TestTargetIsolation(t *testing.T) {
	target, path, req := setup(t)
	var g Gate
	// Same field, different physical indexes. A user dispatch must not consume
	// the system claim even though both request IndexID fields are unset.
	user := proto.Clone(req).(*workerpb.CreateJobRequest)
	user.BuildID++
	Bind(path, user, 77, target.WorkerID, nil)
	Bind(path, req, target.IndexID, target.WorkerID+1, nil)
	for _, modify := range []func(*workerpb.CreateJobRequest){
		func(r *workerpb.CreateJobRequest) { r.CollectionID++ },
		func(r *workerpb.CreateJobRequest) { r.SegmentID++ },
		func(r *workerpb.CreateJobRequest) { r.FieldID++ },
	} {
		wrong := proto.Clone(req).(*workerpb.CreateJobRequest)
		modify(wrong)
		Bind(path, wrong, target.IndexID, target.WorkerID, nil)
	}
	cfg := map[string]string{"dataCoord.segmentPKReadyPolicy": "auto"}
	Bind(path, req, target.IndexID, target.WorkerID, cfg)
	require.Equal(t, cfg, target.Config())
	g.Accept(path, user, target.WorkerID)
	require.False(t, g.Hold(req.ClusterID, user.BuildID))
	require.False(t, g.Hold(req.ClusterID, req.BuildID))
	g.Accept(path, req, target.WorkerID)
	require.False(t, g.Hold("other", req.BuildID))
	require.False(t, g.Hold(req.ClusterID, user.BuildID))
	require.True(t, g.Hold(req.ClusterID, req.BuildID))
	_, ok := target.Held()
	require.False(t, ok)
	g.Accept(path, user, target.WorkerID)
	require.True(t, g.Hold(req.ClusterID, req.BuildID))
	receipt, ok := target.Held()
	require.True(t, ok)
	require.Equal(t, dispatch(req, target.WorkerID), receipt.Dispatch)
	require.Equal(t, target.PID, receipt.PID)
	require.Equal(t, target.IndexID, receipt.IndexID)
	require.True(t, g.Hold(req.ClusterID, req.BuildID))
	require.NoError(t, target.Release())
	require.False(t, g.Hold(req.ClusterID, req.BuildID))
}

func TestAttemptNotRearmed(t *testing.T) {
	target, path, req := setup(t)
	Bind(path, req, target.IndexID, target.WorkerID, nil)
	var g, replacement Gate
	g.Accept(path, req, target.WorkerID)
	require.True(t, g.Hold(req.ClusterID, req.BuildID))
	replacement.Accept(path, req, target.WorkerID)
	require.False(t, replacement.Hold(req.ClusterID, req.BuildID))
	req.IndexVersion++
	Bind(path, req, target.IndexID, target.WorkerID, nil)
	g.Accept(path, req, target.WorkerID)
	require.False(t, g.Hold(req.ClusterID, req.BuildID))
}

func TestNormalRedispatchAfterRelease(t *testing.T) {
	target, path, req := setup(t)
	target.SegmentID = 0 // Arm before the first flush, as in the integration suite.
	require.NoError(t, target.Arm(path))
	Bind(path, req, target.IndexID, target.WorkerID, nil)
	require.NoError(t, target.Release())

	// A duplicate observation, peer index or another segment is not a retry.
	Bind(path, req, target.IndexID, target.WorkerID, nil)
	req.IndexVersion++
	Bind(path, req, -target.IndexID, target.WorkerID, nil)
	peer := proto.Clone(req).(*workerpb.CreateJobRequest)
	peer.SegmentID++
	Bind(path, peer, target.IndexID, target.WorkerID, nil)
	_, ok := target.Redispatch()
	require.False(t, ok)

	Bind(path, req, target.IndexID, target.WorkerID, nil)
	retry, ok := target.Redispatch()
	require.True(t, ok)
	require.Equal(t, dispatch(req, target.WorkerID), retry)
}

func TestWorkerAndVersionMustMatch(t *testing.T) {
	target, path, req := setup(t)
	Bind(path, req, target.IndexID, target.WorkerID, nil)
	var g Gate
	req.IndexVersion++
	g.Accept(path, req, target.WorkerID)
	require.False(t, g.Hold(req.ClusterID, req.BuildID))
	req.IndexVersion--
	g.Accept(path, req, target.WorkerID+1)
	require.False(t, g.Hold(req.ClusterID, req.BuildID))
	target.PID++
	require.NoError(t, target.Arm(path))
	g.Accept(path, req, target.WorkerID)
	require.False(t, g.Hold(req.ClusterID, req.BuildID))
}

func TestDeadlineReleasesWithoutController(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		target, path, req := setup(t)
		var g Gate
		Bind(path, req, target.IndexID, target.WorkerID, nil)
		g.Accept(path, req, target.WorkerID)
		require.True(t, g.Hold(req.ClusterID, req.BuildID))
		time.Sleep(2 * time.Minute)
		require.False(t, g.Hold(req.ClusterID, req.BuildID))
	})
}

func TestConcurrentDispatchAndPoll(t *testing.T) {
	target, path, req := setup(t)
	target.SegmentID = 0 // pre-arm before flush
	target.IndexID = 77
	require.NoError(t, target.Arm(path))
	var g Gate
	var wg sync.WaitGroup
	var attempts []*workerpb.CreateJobRequest
	for i := range 8 {
		r := proto.Clone(req).(*workerpb.CreateJobRequest)
		r.BuildID += int64(i)
		r.SegmentID += int64(i)
		attempts = append(attempts, r)
		wg.Go(func() { Bind(path, r, target.IndexID, target.WorkerID, nil) })
	}
	wg.Wait()
	for _, r := range attempts {
		g.Accept(path, r, target.WorkerID)
	}
	var winners []int64
	for _, r := range attempts {
		if g.Hold(r.ClusterID, r.BuildID) {
			winners = append(winners, r.BuildID)
		}
	}
	require.Len(t, winners, 1)
	for range 16 {
		wg.Go(func() {
			if !g.Hold(req.ClusterID, winners[0]) {
				t.Error("lost pause during concurrent polls")
			}
		})
	}
	wg.Wait()
	receipt, ok := target.Held()
	require.True(t, ok)
	require.Equal(t, winners[0], receipt.BuildID)
	require.Equal(t, target.IndexID, receipt.IndexID)
}

func TestReleaseBeforeAcceptance(t *testing.T) {
	target, path, req := setup(t)
	Bind(path, req, target.IndexID, target.WorkerID, nil)
	require.NoError(t, target.Release())
	var g Gate
	g.Accept(path, req, target.WorkerID)
	require.False(t, g.Hold(req.ClusterID, req.BuildID))
	_, ok := target.Held()
	require.False(t, ok)
}

func TestUnconfirmedDispatchDoesNotFollowRetry(t *testing.T) {
	target, path, req := setup(t)
	Bind(path, req, target.IndexID, target.WorkerID, nil)
	// The original RPC never reached the DataNode. Even without a prior
	// acceptance, the next dispatch must not be claimed by the old target.
	req.IndexVersion++
	Bind(path, req, target.IndexID, target.WorkerID, nil)
	var g Gate
	g.Accept(path, req, target.WorkerID)
	require.False(t, g.Hold(req.ClusterID, req.BuildID))
	_, ok := target.Held()
	require.False(t, ok)
}

func TestHoldBudgetStartsOnceAtFirstPoll(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		target, path, req := setup(t)
		var g Gate
		Bind(path, req, target.IndexID, target.WorkerID, nil)
		g.Accept(path, req, target.WorkerID)
		time.Sleep(55 * time.Second)
		start := time.Now()
		require.True(t, g.Hold(req.ClusterID, req.BuildID))
		time.Sleep(50 * time.Second)
		require.True(t, g.Hold(req.ClusterID, req.BuildID))
		receipt, ok := target.Held()
		require.True(t, ok)
		require.True(t, start.Add(target.HoldFor).Equal(receipt.HoldDeadline))
		time.Sleep(10 * time.Second)
		require.False(t, g.Hold(req.ClusterID, req.BuildID))
	})
}

func TestExpiredBindingCannotStartHold(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		target, path, req := setup(t)
		var g Gate
		Bind(path, req, target.IndexID, target.WorkerID, nil)
		g.Accept(path, req, target.WorkerID)
		time.Sleep(time.Minute)
		require.False(t, g.Hold(req.ClusterID, req.BuildID))
	})
}

func TestRejectLoad(t *testing.T) {
	id := LoadIdentity{Collection: 2, Segment: 3, Index: -100, Build: 4, Version: 1}
	g := LoadGate{Dir: t.TempDir(), LoadIdentity: id, Deadline: time.Now().Add(time.Minute)}
	path := filepath.Join(g.Dir, "load.json")
	require.NoError(t, g.Arm(path))
	for _, other := range []LoadIdentity{{1, 3, -100, 4, 1}, {2, 4, -100, 4, 1}, {2, 3, 100, 4, 1}, {2, 3, -100, 5, 1}, {2, 3, -100, 4, 2}} {
		require.False(t, RejectLoad(path, other, "other"))
	}
	_, ok := g.Captured()
	require.False(t, ok)
	require.True(t, RejectLoad(path, id, "first"))
	require.True(t, RejectLoad(path, id, "second"))
	got, ok := g.Captured()
	require.True(t, ok)
	require.Equal(t, RejectedLoad{id, "first", os.Getpid()}, got)
	g.Deadline = time.Now().Add(-time.Second)
	require.NoError(t, g.Arm(path))
	require.False(t, RejectLoad(path, id, "expired"))
	g.Deadline = time.Now().Add(time.Minute)
	require.NoError(t, g.Arm(path))
	require.NoError(t, g.Release())
	require.False(t, RejectLoad(path, id, "released"))
}
