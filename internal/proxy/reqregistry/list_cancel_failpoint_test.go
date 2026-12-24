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

package reqregistry

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/stretchr/testify/require"
)

func rrGate(t *testing.T, prefix string) (string, string) {
	t.Helper()
	name := fmt.Sprintf("running_requests_l1_%032x", time.Now().UnixNano())
	base := "/tmp/milvus-rr-" + prefix + "-" + name
	file, err := os.OpenFile(base+".armed", os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	require.NoError(t, err)
	require.NoError(t, file.Close())
	t.Cleanup(func() {
		for _, ext := range []string{".armed", ".reached", ".retry", ".advance", ".before", ".during", ".exit", ".unexpected"} {
			if err := os.Remove(base + ext); err != nil && !os.IsNotExist(err) {
				t.Errorf("cleanup: %v", err)
			}
		}
	})
	return name, base
}

func TestRRQueuedQuery(t *testing.T) {
	t.Setenv("RR_CHECKPOINTS", "1")
	const key = "github.com/milvus-io/milvus/internal/proxy/reqregistry/rrQueuedQuery"
	// The test image may enable this hook at process startup via GO_FAILPOINTS.
	// Start from a real off state and restore the original setting after all cases.
	if original, err := failpoint.Status(key); err == nil {
		require.NoError(t, failpoint.Disable(key))
		t.Cleanup(func() { require.NoError(t, failpoint.Enable(key, original)) })
	}
	for _, tc := range []struct{ name, mode, kind string }{
		{"off", "", TypeQuery},
		{"false", "return(false)", TypeQuery},
		{"other", "return(true)", TypeSearch},
		{"target", "return(true)", TypeQuery},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.mode != "" {
				require.NoError(t, failpoint.Enable(key, tc.mode))
				defer failpoint.Disable(key)
			}
			r := New()
			r.SetIdentity(7, time.Now())
			name, base := rrGate(t, "t04-queued")
			ctx, stop := context.WithCancel(context.Background())
			defer stop()
			done := make(chan context.Context, 1)
			go func() {
				child, e := r.Register(ctx, Info{Type: tc.kind, CollectionName: name})
				defer r.Unregister(e)
				done <- child
			}()
			active := false
			failpoint.Inject("rrQueuedQuery", func(enabled failpoint.Value) {
				active = enabled == true
			})
			if tc.name == "target" && os.Getenv("RR_EXPECT_INSTRUMENTED") == "1" {
				require.True(t, active, "expected rewritten queued query failpoint")
			}
			want := tc.name == "target" && active
			if want {
				require.Eventually(t, func() bool { _, err := os.Stat(base + ".reached"); return err == nil }, 3*time.Second, 5*time.Millisecond)
				data, err := os.ReadFile(base + ".reached")
				require.NoError(t, err)
				entries := r.List(Filter{}, time.Now())
				require.Len(t, entries, 1)
				require.Equal(t, StateQueued, entries[0].State)
				require.Equal(t, string(data), entries[0].RequestID)
				canceled, repeated, unknown := r.Cancel([]string{string(data)}, "", "tester", "rr test", time.Now())
				require.Len(t, canceled, 1)
				require.Empty(t, repeated)
				require.Empty(t, unknown)
				canceled, repeated, unknown = r.Cancel([]string{string(data)}, "", "tester", "repeat", time.Now())
				require.Empty(t, canceled)
				require.Empty(t, unknown)
				require.Len(t, repeated, 1)
				require.Equal(t, StateCanceling, repeated[0].State)
				require.Equal(t, string(data), repeated[0].RequestID)
				select {
				case <-done:
					t.Fatal("left before gate release")
				case <-time.After(60 * time.Millisecond):
				}
				require.NoError(t, os.Remove(base+".armed"))
			}
			select {
			case child := <-done:
				require.Equal(t, want, CancelCause(child) != nil)
			case <-time.After(3 * time.Second):
				t.Fatal("registration did not return")
			}
			require.Eventually(t, func() bool { return r.Len() == 0 }, time.Second, time.Millisecond)
			require.NoFileExists(t, base+".reached")
		})
	}
}

func TestRRRetryIdentity(t *testing.T) {
	r := New()
	r.SetIdentity(8, time.Now())
	name, gate := rrGate(t, "t12-retry")
	info := Info{Type: TypeSearch, CollectionName: name, NQ: 2}
	ctx, e := r.Register(context.Background(), info)
	defer r.Unregister(e)
	e.AddTask(101)
	require.ErrorIs(t, T12TestStage(ctx, "retry", 101), ErrT12Retry)
	other, unrelated := r.Register(context.Background(), info)
	defer r.Unregister(unrelated)
	require.NoError(t, T12TestStage(other, "retry", 201))
	require.NoFileExists(t, gate+".before")
	e.AddTask(102)
	done := make(chan error, 1)
	go func() { done <- T12TestStage(ctx, "retry", 102) }()
	read := func(ext string) t12Event {
		var ev t12Event
		require.Eventually(t, func() bool { _, err := os.Stat(gate + ext); return err == nil }, 3*time.Second, 5*time.Millisecond)
		data, err := os.ReadFile(gate + ext)
		require.NoError(t, err)
		require.NoError(t, json.Unmarshal(data, &ev))
		require.Equal(t, e.RequestID(), ev.RequestID)
		require.Equal(t, int64(102), ev.TaskID)
		require.Equal(t, []int64{101, 102}, ev.TaskIDs)
		return ev
	}
	read(".before")
	require.NoError(t, publishCheckpointFile(gate+".advance", nil))
	read(".during")
	e.Cancel("tester", "test", time.Now())
	select {
	case err := <-done:
		require.Error(t, err)
		require.ErrorIs(t, err, context.Cause(ctx))
	case <-time.After(3 * time.Second):
		t.Fatal("retry did not exit")
	}
	require.True(t, read(".exit").Canceled)
}

func TestRRRunningRelease(t *testing.T) {
	t.Setenv("RR_CHECKPOINTS", "1")
	name, gate := rrGate(t, "t04")
	r := New()
	r.SetIdentity(9, time.Now())
	ctx, e := r.Register(t.Context(), Info{Type: TypeSearch, CollectionName: name})
	defer r.Unregister(e)
	e.HoldRunningForTest(ctx)
	require.NoFileExists(t, gate+".reached")
	e.MarkRunning(time.Millisecond)
	done := make(chan struct{})
	go func() { defer close(done); e.HoldRunningForTest(ctx) }()
	require.Eventually(t, func() bool {
		data, err := os.ReadFile(gate + ".reached")
		return err == nil && string(data) == e.RequestID()
	}, time.Second, 5*time.Millisecond)
	e.Cancel("tester", "cancel", time.Now())
	_, again, unknown := r.Cancel([]string{e.RequestID()}, "", "tester", "repeat", time.Now())
	require.Empty(t, unknown)
	require.Len(t, again, 1)
	require.Equal(t, StateCanceling, again[0].State)
	select {
	case <-done:
		t.Fatal("Search returned before release")
	case <-time.After(60 * time.Millisecond):
	}
	require.NoError(t, os.Remove(gate+".armed"))
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("release did not unblock Search")
	}
	require.NoFileExists(t, gate+".reached")
	require.Error(t, CancelCause(ctx))
}

func TestRRCheckpointCollision(t *testing.T) {
	path := t.TempDir() + "/receipt"
	require.NoError(t, os.Mkdir(path, 0o700))
	event := t12Event{RequestID: "1-ab-1", TaskID: 1}
	published, err := writeT12Event(path, event)
	require.Error(t, err)
	require.False(t, published)
	require.NoError(t, os.Remove(path))
	published, err = writeT12Event(path, event)
	require.NoError(t, err)
	require.True(t, published)
	published, err = writeT12Event(path, t12Event{RequestID: "1-ab-2", TaskID: 2})
	require.NoError(t, err)
	require.False(t, published)
	first, err := readT12Event(path)
	require.NoError(t, err)
	require.Equal(t, event, first)
	for _, data := range []string{
		`{"request_id":"1-ab-1"}`,
		`{"request_id":"1-ab-1","task_id":null,"task_ids":null,"canceled":false}`,
		`{"request_id":"?","task_id":1,"task_ids":[1],"canceled":false}`,
	} {
		require.NoError(t, os.WriteFile(path, []byte(data), 0o600))
		published, err = writeT12Event(path, event)
		require.Error(t, err)
		require.False(t, published)
	}
}
