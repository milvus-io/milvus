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

// Package pklookupfixture coordinates a single selected index dispatch between
// MiniCluster subprocesses. Only rewritten PingCAP markers call the server hooks.
package pklookupfixture

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
)

const (
	BindPoint   = "github.com/milvus-io/milvus/internal/datacoord/index/bindPKLookupDispatch"
	AcceptPoint = "github.com/milvus-io/milvus/internal/datanode/acceptPKLookupDispatch"
	HoldPoint   = "github.com/milvus-io/milvus/internal/datanode/holdPKLookupResult"
)

// Target selects an exact index, including its sign. SegmentID may be zero
// when the first flush has not assigned a segment yet. Each run has a new Dir.
type Target struct {
	Fault                                     string
	Workers                                   map[int64]int
	Dir                                       string
	CollectionID, FieldID, IndexID, SegmentID int64
	WorkerID                                  int64
	PID                                       int
	BindDeadline                              time.Time
	HoldFor                                   time.Duration
}

type Dispatch struct {
	ClusterID                                                         string
	CollectionID, FieldID, SegmentID, WorkerID, BuildID, IndexVersion int64
}

type Receipt struct {
	Dispatch
	IndexID      int64
	PID          int
	At           time.Time
	HoldDeadline time.Time
}

func dispatch(req *workerpb.CreateJobRequest, workerID int64) Dispatch {
	return Dispatch{
		ClusterID: req.GetClusterID(), CollectionID: req.GetCollectionID(), FieldID: req.GetFieldID(),
		SegmentID: req.GetSegmentID(), WorkerID: workerID, BuildID: req.GetBuildID(), IndexVersion: req.GetIndexVersion(),
	}
}

func write(path string, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	if err = os.WriteFile(path+".tmp", data, 0o600); err != nil {
		return err
	}
	return os.Rename(path+".tmp", path)
}

func read(path string, v any) bool {
	data, err := os.ReadFile(path)
	return err == nil && json.Unmarshal(data, v) == nil
}

func (t Target) Arm(path string) error { return write(path, t) }
func (t Target) Release() error        { return os.WriteFile(filepath.Join(t.Dir, "release"), nil, 0o600) }
func (t Target) activeUntil(deadline time.Time) bool {
	if t.Dir == "" || !time.Now().Before(deadline) {
		return false
	}
	_, err := os.Stat(filepath.Join(t.Dir, "release"))
	return os.IsNotExist(err)
}

// Bind runs after DC records the attempt and before the RPC. IndexID is
// authoritative here; the worker's CreateJobRequest does not populate it.
func Bind(value any, req *workerpb.CreateJobRequest, indexID, workerID int64, config map[string]string) {
	path, ok := value.(string)
	var t Target
	if !ok || !read(path, &t) || t.IndexID != indexID || indexID == 0 ||
		t.CollectionID != req.GetCollectionID() || t.FieldID != req.GetFieldID() ||
		(t.SegmentID != 0 && t.SegmentID != req.GetSegmentID()) || t.pid(workerID) <= 0 {
		return
	}
	// A committed build must not be dispatched again, even with a new BuildID.
	if t.Fault == Committed {
		if hit, ok := t.CommittedHit(); ok && hit.SegmentID == req.GetSegmentID() {
			if err := write(filepath.Join(t.Dir, "redispatch.json"), dispatch(req, workerID)); err != nil {
				panic(err)
			}
			return
		}
	}
	// Observe a new attempt even in ordinary cases that forbid redispatch.
	// Release stops masking the result, but leaves the original claim intact.
	var first Dispatch
	if read(filepath.Join(t.Dir, "claim", "dispatch.json"), &first) && first.ClusterID == req.GetClusterID() &&
		first.BuildID == req.GetBuildID() && first.SegmentID == req.GetSegmentID() && first.IndexVersion < req.GetIndexVersion() {
		if err := write(filepath.Join(t.Dir, "redispatch.json"), dispatch(req, workerID)); err != nil {
			panic(err)
		}
		return
	}
	if !t.activeUntil(t.BindDeadline) {
		return
	}
	// The claim outlives both processes. A retry must not inherit a pause.
	if os.Mkdir(filepath.Join(t.Dir, "claim"), 0o700) != nil {
		return
	}
	if err := write(filepath.Join(t.Dir, "claim", "config.json"), config); err != nil {
		panic(err)
	}
	if err := write(filepath.Join(t.Dir, "claim", "dispatch.json"), dispatch(req, workerID)); err != nil {
		panic(err)
	}
}

// Config returns only the DataCoord settings captured at dispatch.
func (t Target) Config() map[string]string {
	var config map[string]string
	read(filepath.Join(t.Dir, "claim", "config.json"), &config)
	return config
}

// One gate per worker process. A replacement process starts unarmed.
type Gate struct {
	mu       sync.Mutex
	target   Target
	attempt  Dispatch
	polls    int
	deadline time.Time
}

var Worker Gate

// Accept runs only after registering a new task. A new version of the same
// BuildID invalidates the old registration even on the very same DataNode.
func (g *Gate) Accept(value any, req *workerpb.CreateJobRequest, workerID int64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.attempt.BuildID == req.GetBuildID() && g.attempt.ClusterID == req.GetClusterID() {
		g.target = Target{}
	}
	path, ok := value.(string)
	var t Target
	var d Dispatch
	if !ok || !read(path, &t) || t.pid(workerID) != os.Getpid() || !t.activeUntil(t.BindDeadline) ||
		!read(filepath.Join(t.Dir, "claim", "dispatch.json"), &d) || d != dispatch(req, workerID) {
		return
	}
	if os.Mkdir(filepath.Join(t.Dir, "accepted"), 0o700) != nil {
		return
	}
	g.target, g.attempt, g.polls = t, d, 0
	g.deadline = t.BindDeadline
}

// Hold is checked on each successful result poll. Never block an RPC or
// mutate a task: only the caller's temporary response is masked.
func (g *Gate) Hold(cluster string, buildID int64) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.attempt.BuildID != buildID || g.attempt.ClusterID != cluster || !g.target.activeUntil(g.deadline) || g.target.unmasked() {
		return false
	}
	// The hold budget starts at the first completed result, never on a retry.
	if g.polls == 0 {
		if g.target.HoldFor <= 0 {
			return false
		}
		g.deadline = time.Now().Add(g.target.HoldFor)
	}
	g.polls++
	// Require a second poll to distinguish a sustained pause from a one-shot delay.
	if g.polls <= 2 {
		name := "hit.json"
		if g.polls == 2 {
			name = "held.json"
		}
		receipt := Receipt{Dispatch: g.attempt, IndexID: g.target.IndexID, PID: os.Getpid(), At: time.Now(), HoldDeadline: g.deadline}
		if err := write(filepath.Join(g.target.Dir, name), receipt); err != nil {
			panic(err)
		}
	}
	return true
}

// Hit exposes the worker's hold deadline once the first finished poll is masked.
func (t Target) Hit() (Receipt, bool) {
	var r Receipt
	ok := read(filepath.Join(t.Dir, "hit.json"), &r)
	return r, ok
}

func (t Target) Held() (Receipt, bool) {
	var r Receipt
	ok := read(filepath.Join(t.Dir, "held.json"), &r)
	return r, ok
}

func (t Target) Redispatch() (Dispatch, bool) {
	var d Dispatch
	ok := read(filepath.Join(t.Dir, "redispatch.json"), &d)
	return d, ok
}
