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
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
)

func TestFaultRequiresTheClaimedResult(t *testing.T) {
	for _, fault := range []string{Retry, Empty, Failed, RejectCommit, Retrieved} {
		t.Run(fault, func(t *testing.T) {
			target, path, req := setup(t)
			target.Fault = fault
			target.Workers = map[int64]int{7: os.Getpid() + 1, 8: os.Getpid()}
			require.NoError(t, target.Arm(path))
			var g Gate
			Bind(path, req, target.IndexID, 9, nil)
			Bind(path, req, target.IndexID, 8, nil)
			g.Accept(path, req, 7)
			require.False(t, g.Hold(req.ClusterID, req.BuildID))
			g.Accept(path, req, 8)
			for range 2 {
				require.True(t, g.Hold(req.ClusterID, req.BuildID))
			}
			info := &workerpb.IndexTaskInfo{BuildID: req.BuildID, State: commonpb.IndexState_Finished, IndexFileKeys: []string{"file"}}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			inspect := func(version, node, seg, id int64) *workerpb.IndexTaskInfo {
				return InspectResult(ctx, path, info, version, node, seg, id)
			}
			require.Same(t, info, inspect(3, 8, 5, -100))
			require.NoError(t, target.Unmask())
			require.False(t, g.Hold(req.ClusterID, req.BuildID))
			require.Same(t, info, inspect(4, 8, 5, -100))
			require.Same(t, info, inspect(3, 7, 5, -100))
			require.Same(t, info, inspect(3, 8, 6, -100))
			require.Same(t, info, inspect(3, 8, 5, 100))
			require.False(t, RejectPublication(path, 6, 42, 3))
			require.False(t, RejectPublication(path, 5, 43, 3))
			require.False(t, RejectPublication(path, 5, 42, 4))
			require.False(t, target.Injected())
			switch fault {
			case RejectCommit:
				for range 2 {
					require.True(t, RejectPublication(path, 5, 42, 3))
				}
			case Retrieved:
				result := make(chan *workerpb.IndexTaskInfo, 1)
				go func() { result <- inspect(3, 8, 5, -100) }()
				require.Eventually(t, target.Injected, time.Second, time.Millisecond)
				require.Empty(t, result)
				cancel()
				select {
				case got := <-result:
					require.Same(t, info, got)
				case <-time.After(time.Second):
					t.Fatal("cancellation did not release the retrieved result")
				}
			default:
				result := inspect(3, 8, 5, -100)
				states := map[string]commonpb.IndexState{Retry: commonpb.IndexState_Retry, Empty: commonpb.IndexState_Finished, Failed: commonpb.IndexState_Failed}
				require.Equal(t, states[fault], result.State)
				require.Empty(t, result.IndexFileKeys)
				require.Same(t, info, inspect(3, 8, 5, -100))
			}
			require.True(t, target.Injected())
			require.NoError(t, target.Release())
			require.False(t, RejectPublication(path, 5, 42, 3))
			require.Same(t, info, inspect(3, 8, 5, -100))
			require.Equal(t, []string{"file"}, info.IndexFileKeys)
		})
	}
}

func TestUploadGateCancelsWithoutHoldingWorkerLock(t *testing.T) {
	target, path, req := setup(t)
	target.Fault = BeforeUpload
	require.NoError(t, target.Arm(path))
	var g Gate
	Bind(path, req, target.IndexID, 8, nil)
	g.Accept(path, req, 8)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan struct{})
	go func() { g.BeforeUpload(ctx, req); close(done) }()
	require.Eventually(t, func() bool { _, ok := target.Hit(); return ok }, time.Second, time.Millisecond)
	require.False(t, g.Hold("other", 42))
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("cancellation did not release upload")
	}
}

func TestStatsIsolation(t *testing.T) {
	target, path, _ := setup(t)
	target.Fault = indexpb.StatsSubJob_TextIndexJob.String()
	require.NoError(t, target.Arm(path))
	require.True(t, DeferText(path, target.CollectionID))
	require.False(t, DeferText(path, target.CollectionID+1))
	task := &indexpb.StatsTask{CollectionID: target.CollectionID, SegmentID: target.SegmentID, TaskID: 77, Version: 1, NodeID: 8, SubJobType: indexpb.StatsSubJob_JsonKeyIndexJob}
	result := &workerpb.StatsResult{
		TaskID: 77, State: indexpb.JobState_JobStateFinished,
		TextStatsLogs:    map[int64]*datapb.TextIndexStats{100: {FieldID: 100, BuildID: 77, Version: 1}},
		JsonKeyStatsLogs: map[int64]*datapb.JsonKeyStats{100: {FieldID: 100, BuildID: 77, Version: 1}},
	}
	require.False(t, HoldStats(path, task, result))
	task.SubJobType = indexpb.StatsSubJob_TextIndexJob
	task.SegmentID++
	require.False(t, HoldStats(path, task, result))
	task.SegmentID--
	require.True(t, HoldStats(path, task, result))
	require.True(t, HoldStats(path, task, result))
	got, ok := target.StatsHit()
	require.True(t, ok)
	require.EqualValues(t, task.GetTaskID(), got.Build)
	task.Version++
	require.False(t, HoldStats(path, task, result))
	task.Version--
	require.NoError(t, target.Release())
	require.False(t, DeferText(path, target.CollectionID))
	require.False(t, HoldStats(path, task, result))
}

func TestStatsAttempt(t *testing.T) {
	for _, kind := range []indexpb.StatsSubJob{indexpb.StatsSubJob_TextIndexJob, indexpb.StatsSubJob_JsonKeyIndexJob} {
		t.Run(kind.String(), func(t *testing.T) {
			target, path, _ := setup(t)
			target.Fault = kind.String()
			require.NoError(t, target.Arm(path))
			task := &indexpb.StatsTask{CollectionID: target.CollectionID, SegmentID: target.SegmentID, TaskID: 77, Version: 2, NodeID: 8, SubJobType: kind}
			result := &workerpb.StatsResult{TaskID: 77, State: indexpb.JobState_JobStateFinished}
			seg := &datapb.SegmentInfo{CollectionID: target.CollectionID, ID: target.SegmentID}
			field := target.FieldID
			set := func(build, version int64) {
				if kind == indexpb.StatsSubJob_TextIndexJob {
					seg.TextStatsLogs = map[int64]*datapb.TextIndexStats{field: {FieldID: field, BuildID: build, Version: version}}
					result.TextStatsLogs = seg.TextStatsLogs
				} else {
					seg.JsonKeyStats = map[int64]*datapb.JsonKeyStats{field: {FieldID: field, BuildID: build, Version: version}}
					result.JsonKeyStatsLogs = seg.JsonKeyStats
				}
			}
			set(77, 1)
			require.False(t, HoldStats(path, task, result))
			set(88, 2)
			require.False(t, HoldStats(path, task, result))
			set(77, 2)
			require.True(t, HoldStats(path, task, result))
			hit, ok := target.StatsHit()
			require.True(t, ok)
			require.NoError(t, hit.CheckCatalog(seg, true))
			set(77, 1)
			require.Error(t, hit.CheckCatalog(seg, true))
			set(88, 2)
			require.Error(t, hit.CheckCatalog(seg, true))
			set(0, 0)
			require.Error(t, hit.CheckCatalog(seg, false))
			seg.TextStatsLogs, seg.JsonKeyStats = nil, nil
			require.NoError(t, hit.CheckCatalog(seg, false))
			require.Error(t, hit.CheckCatalog(seg, true))
		})
	}
}

func TestPinRequiresExactRead(t *testing.T) {
	target, path, _ := setup(t)
	pin := Pin{Dir: target.Dir, Trace: "old", Segment: 5, Manifest: 7, Deadline: time.Now().Add(time.Minute)}
	require.NoError(t, pin.Arm(path))
	h := Handle{Trace: "new", Segment: 5, Manifest: 7, View: "old-view", Timestamp: 300}
	PinRead(t.Context(), path, h)
	h.Trace = "old"
	h.Manifest++
	PinRead(t.Context(), path, h)
	_, ok := pin.Captured()
	require.False(t, ok)
	h.Manifest--
	done := make(chan struct{})
	go func() { PinRead(t.Context(), path, h); close(done) }()
	require.Eventually(t, func() bool { _, ok := pin.Captured(); return ok }, time.Second, time.Millisecond)
	PinRead(t.Context(), path, h)
	require.Empty(t, done)
	require.NoError(t, pin.Release())
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("old read did not finish")
	}
}

func TestRecordRedispatchAfterRelease(t *testing.T) {
	target, path, req := setup(t)
	target.Fault = Uploaded
	target.Workers = map[int64]int{8: os.Getpid(), 9: os.Getpid() + 1}
	require.NoError(t, target.Arm(path))
	Bind(path, req, -100, 8, nil)
	require.NoError(t, target.Release())
	req.IndexVersion++
	Bind(path, req, 100, 9, nil)
	_, ok := target.Redispatch()
	require.False(t, ok)
	Bind(path, req, -100, 9, nil)
	d, ok := target.Redispatch()
	require.True(t, ok)
	require.Equal(t, dispatch(req, 9), d)
}

func armNotification(t *testing.T) (Target, string, *workerpb.CreateJobRequest) {
	t.Helper()
	target, path, req := setup(t)
	target.Fault = Committed
	require.NoError(t, target.Arm(path))
	var g Gate
	Bind(path, req, target.IndexID, 8, nil)
	g.Accept(path, req, 8)
	for range 2 {
		require.True(t, g.Hold(req.ClusterID, req.BuildID))
	}
	require.NoError(t, target.Unmask())
	return target, path, req
}

func TestNotifyReceiptFailure(t *testing.T) {
	target, path, _ := armNotification(t)
	// A directory at the temporary file path forces a write error even as root.
	require.NoError(t, os.Mkdir(filepath.Join(target.Dir, "committed.json.tmp"), 0o700))
	require.Error(t, BeforeNotify(t.Context(), path, 5, -100, 42, 3, "published"))
	_, ok := target.CommittedHit()
	require.False(t, ok)
}

func TestBeforeNotify(t *testing.T) {
	for _, stop := range []string{"release", "cancel"} {
		t.Run(stop, func(t *testing.T) { checkBeforeNotify(t, stop) })
	}
}

func checkBeforeNotify(t *testing.T, stop string) {
	t.Helper()
	target, path, req := armNotification(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	require.NoError(t, BeforeNotify(ctx, path, 5, 100, 42, 3, "user"))
	require.NoError(t, BeforeNotify(ctx, path, 5, -100, 42, 4, "retry"))
	_, ok := target.CommittedHit()
	require.False(t, ok)
	done := make(chan error, 1)
	go func() {
		done <- BeforeNotify(ctx, path, 5, -100, 42, 3, "published")
	}()
	require.Eventually(t, func() bool {
		hit, ok := target.CommittedHit()
		return ok && hit == (CommitReceipt{5, "published", os.Getpid()})
	}, time.Second, time.Millisecond)
	select {
	case <-done:
		t.Fatal("gate released early")
	default:
	}
	if stop == "cancel" {
		cancel()
	} else {
		require.NoError(t, target.Release())
	}
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatalf("%s did not unblock notification", stop)
	}
	require.NoError(t, target.Release())
	req.BuildID++
	Bind(path, req, target.IndexID, 8, nil)
	retry, ok := target.Redispatch()
	require.True(t, ok)
	require.Equal(t, req.BuildID, retry.BuildID)
}
