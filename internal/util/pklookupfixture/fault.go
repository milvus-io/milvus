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
	"context"
	"os"
	"path/filepath"
	"time"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
)

const (
	BeforeNotifyPoint = "github.com/milvus-io/milvus/internal/datacoord/meta/beforePKLookupNotify"
	Committed         = "committed_before_notify"
	BeforeUploadPoint = "github.com/milvus-io/milvus/internal/datanode/index/beforePKLookupUpload"
	ResultPoint       = "github.com/milvus-io/milvus/internal/datacoord/index/inspectPKLookupResult"
	CommitPoint       = "github.com/milvus-io/milvus/internal/datacoord/meta/rejectPKLookupCommit"

	BeforeUpload = "before_upload"
	Uploaded     = "uploaded"
	Retrieved    = "retrieved"
	Retry        = "retry"
	Empty        = "empty"
	Failed       = "failed"
	RejectCommit = "reject_commit"
)

func (t Target) pid(worker int64) int {
	if t.Workers != nil {
		return t.Workers[worker]
	}
	if t.WorkerID == worker {
		return t.PID
	}
	return 0
}

// Unmask permits the original result to reach DC, keeping the DC fault armed.
// Release disarms every stage, including cleanup after an assertion failure.
func (t Target) Unmask() error { return os.WriteFile(filepath.Join(t.Dir, "unmask"), nil, 0o600) }

func (t Target) unmasked() bool {
	_, err := os.Stat(filepath.Join(t.Dir, "unmask"))
	return err == nil
}

func (t Target) wait(ctx context.Context, deadline time.Time) {
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for t.activeUntil(deadline) {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// BeforeUpload runs in the job itself, never on the registration RPC.
func (g *Gate) BeforeUpload(ctx context.Context, req *workerpb.CreateJobRequest) {
	g.mu.Lock()
	t, d := g.target, g.attempt
	g.mu.Unlock()
	if t.Fault != BeforeUpload || d != dispatch(req, d.WorkerID) || !t.activeUntil(t.BindDeadline) {
		return
	}
	now := time.Now()
	r := Receipt{Dispatch: d, IndexID: t.IndexID, PID: os.Getpid(), At: now, HoldDeadline: now.Add(t.HoldFor)}
	if err := write(filepath.Join(t.Dir, "hit.json"), r); err != nil {
		panic(err)
	}
	t.wait(ctx, r.HoldDeadline)
}

func match(value any, build, version int64) (Target, Receipt, bool) {
	path, ok := value.(string)
	var t Target
	if !ok || !read(path, &t) || t.Fault == "" || !t.unmasked() {
		return t, Receipt{}, false
	}
	r, ok := t.Held()
	return t, r, ok && r.BuildID == build && r.IndexVersion == version && r.IndexID == t.IndexID &&
		r.CollectionID == t.CollectionID && r.FieldID == t.FieldID && r.PID == t.pid(r.WorkerID) && t.activeUntil(r.HoldDeadline)
}

// InspectResult changes only DC's copy of an actual successful response.
// A redispatch of the same build with a new version cannot consume the fault.
func InspectResult(ctx context.Context, value any, info *workerpb.IndexTaskInfo, version, node, segment, index int64) *workerpb.IndexTaskInfo {
	if info.GetState() != commonpb.IndexState_Finished || len(info.GetIndexFileKeys()) == 0 {
		return info
	}
	t, r, ok := match(value, info.GetBuildID(), version)
	if !ok || r.WorkerID != node || r.SegmentID != segment || r.IndexID != index {
		return info
	}
	result := &workerpb.IndexTaskInfo{BuildID: r.BuildID, FailReason: "injected PK lookup result"}
	switch t.Fault {
	case Retrieved:
		result = info
	case Retry:
		result.State = commonpb.IndexState_Retry
	case Empty:
		result.State = commonpb.IndexState_Finished
		result.FailReason = ""
	case Failed:
		result.State = commonpb.IndexState_Failed
	default:
		return info
	}
	if os.Mkdir(filepath.Join(t.Dir, "injected"), 0o700) != nil {
		return info
	}
	if t.Fault == Retrieved {
		t.wait(ctx, r.HoldDeadline)
	}
	return result
}

// RejectPublication never waits under the catalog writer lock.
func RejectPublication(value any, segment, build, version int64) bool {
	t, r, ok := match(value, build, version)
	if !ok || t.Fault != RejectCommit || r.SegmentID != segment {
		return false
	}
	err := os.Mkdir(filepath.Join(t.Dir, "injected"), 0o700)
	return err == nil || os.IsExist(err)
}

func (t Target) Injected() bool {
	_, err := os.Stat(filepath.Join(t.Dir, "injected"))
	return err == nil
}

// CommitReceipt identifies the coordinator that published the immutable revision.
type CommitReceipt struct {
	SegmentID int64
	Manifest  string
	PID       int
}

func (t Target) CommittedHit() (CommitReceipt, bool) {
	var hit CommitReceipt
	ok := read(filepath.Join(t.Dir, "committed.json"), &hit)
	return hit, ok
}

// BeforeNotify runs after publication. A receipt failure must not prevent notification.
func BeforeNotify(ctx context.Context, value any, segment, index, build, version int64, manifest string) error {
	t, r, ok := match(value, build, version)
	if !ok || t.Fault != Committed || segment != r.SegmentID || index != r.IndexID || manifest == "" {
		return nil
	}
	// A replacement process cannot inherit this pause.
	if err := os.Mkdir(filepath.Join(t.Dir, "notifying"), 0o700); err != nil {
		if os.IsExist(err) {
			return nil
		}
		return err
	}
	if err := write(filepath.Join(t.Dir, "committed.json"), CommitReceipt{segment, manifest, os.Getpid()}); err != nil {
		return err
	}
	t.wait(ctx, r.HoldDeadline)
	return nil
}
