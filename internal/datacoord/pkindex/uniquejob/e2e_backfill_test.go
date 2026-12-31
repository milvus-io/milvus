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

package uniquejob_test

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/pkindex/manifest"
	"github.com/milvus-io/milvus/internal/datacoord/pkindex/uniquejob"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/datacoord/task"
	pkunique "github.com/milvus-io/milvus/internal/datanode/pkindex/unique"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/dedup"
	"github.com/milvus-io/milvus/internal/pkindex/engine"
	"github.com/milvus-io/milvus/internal/pkindex/objstore"
	"github.com/milvus-io/milvus/internal/pkindex/sst"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	snpkindex "github.com/milvus-io/milvus/internal/streamingnode/server/pkindex"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

func init() {
	paramtable.Init()
}

// --- Shared Cross-Component E2E Harness ---
//
// Wires together the REAL PR 1 + PR 2 components in-process with zero Docker
// dependencies:
//   - Real StorageV3 Loon manifests (storage.NewBinlogRecordWriter + packed.CommitManifestUpdates)
//   - Real DataCoord uniquejob.Controller + uniquejob.Meta
//   - Real DataNode pkunique.Executor (PKScanSort, PKPlanSplit, PKRangeMerge)
//   - Real manifest.Manager (InstallBase + LoadPointers + manifest body storage)
//   - Real StreamingNode snpkindex.Manager + snpkindex.Recovery (BackfillPrewarm + ActivatePKIndex + live Decider)
//   - Hummer wire/fault-injection adapter wrapping session.Cluster <-> pkunique.Executor

const (
	e2eClusterID = "e2e-backfill-cluster"
	e2ePChannel  = "e2e-dml_0"
	e2eVChannel  = "e2e-dml_0_100v0"
	e2eCollID    = int64(100)
	e2eIndexID   = int64(200)
	e2eFieldID   = int64(100)
	e2ePart1     = int64(10)
	e2ePart2     = int64(20)
	e2eNodeID    = int64(7)
)

type e2eMemKV struct {
	kv.MetaKv
	mu   sync.Mutex
	data map[string]string
}

func newE2EMemKV() *e2eMemKV {
	return &e2eMemKV{data: make(map[string]string)}
}

func (m *e2eMemKV) MaxTxnOps() int { return 64 }

func (m *e2eMemKV) GetPath(key string) string { return key }

func (m *e2eMemKV) Load(_ context.Context, key string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.data[key]
	if !ok {
		return "", merr.WrapErrIoKeyNotFound(key)
	}
	return v, nil
}

func (m *e2eMemKV) LoadWithPrefix(_ context.Context, prefix string) ([]string, []string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var ks []string
	for k := range m.data {
		if strings.HasPrefix(k, prefix) {
			ks = append(ks, k)
		}
	}
	slices.Sort(ks)
	vs := make([]string, len(ks))
	for i, k := range ks {
		vs[i] = m.data[k]
	}
	return ks, vs, nil
}

func (m *e2eMemKV) Save(_ context.Context, key, value string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.data[key] = value
	return nil
}

func (m *e2eMemKV) MultiSave(_ context.Context, kvs map[string]string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for k, v := range kvs {
		m.data[k] = v
	}
	return nil
}

func (m *e2eMemKV) MultiRemove(_ context.Context, keys []string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, k := range keys {
		delete(m.data, k)
	}
	return nil
}

func (m *e2eMemKV) MultiSaveAndRemove(_ context.Context, saves map[string]string, removals []string, preds ...predicates.Predicate) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, p := range preds {
		if p == nil {
			continue
		}
		val, exists := m.data[p.Key()]
		switch p.Target() {
		case predicates.PredTargetKeyNotExist:
			if exists {
				return errors.Mark(errors.Newf("predicate key exists: %s", p.Key()), predicates.ErrNotMet)
			}
		case predicates.PredTargetKeyExist:
			if !exists {
				return errors.Mark(errors.Newf("predicate key missing: %s", p.Key()), predicates.ErrNotMet)
			}
		case predicates.PredTargetValueEqual:
			if !exists || !p.IsTrue(val) {
				return errors.Mark(errors.Newf("predicate value mismatch: %s", p.Key()), predicates.ErrNotMet)
			}
		}
	}
	for _, k := range removals {
		delete(m.data, k)
	}
	for k, v := range saves {
		m.data[k] = v
	}
	return nil
}

type e2eManifestMetaStore struct {
	kv *e2eMemKV
}

var _ manifest.MetaStore = e2eManifestMetaStore{}

func (s e2eManifestMetaStore) Load(ctx context.Context, key string) (string, bool, error) {
	v, err := s.kv.Load(ctx, key)
	if errors.Is(err, merr.ErrIoKeyNotFound) {
		return "", false, nil
	}
	return v, err == nil, err
}

func (s e2eManifestMetaStore) MultiLoad(ctx context.Context, keys []string) ([]string, []bool, error) {
	vs := make([]string, len(keys))
	found := make([]bool, len(keys))
	for i, k := range keys {
		v, ok, err := s.Load(ctx, k)
		if err != nil {
			return nil, nil, err
		}
		vs[i], found[i] = v, ok
	}
	return vs, found, nil
}

func (s e2eManifestMetaStore) Save(ctx context.Context, saves map[string]string, preds ...predicates.Predicate) error {
	return s.kv.MultiSaveAndRemove(ctx, saves, nil, preds...)
}

func (s e2eManifestMetaStore) List(ctx context.Context, prefix string) ([]string, []string, error) {
	return s.kv.LoadWithPrefix(ctx, prefix)
}

func (s e2eManifestMetaStore) Remove(ctx context.Context, keys []string) error {
	return s.kv.MultiRemove(ctx, keys)
}

type e2eManifestObjStore struct {
	cm storage.ChunkManager
}

var _ manifest.ObjectStore = e2eManifestObjStore{}

func (s e2eManifestObjStore) Write(ctx context.Context, key string, data []byte) error {
	return s.cm.Write(ctx, key, data)
}

func (s e2eManifestObjStore) Read(ctx context.Context, key string) ([]byte, error) {
	b, err := s.cm.Read(ctx, key)
	if errors.Is(err, merr.ErrIoKeyNotFound) {
		return nil, errors.Mark(err, pkindex.ErrCorrupted)
	}
	return b, err
}

func (s e2eManifestObjStore) Walk(ctx context.Context, prefix string, fn func(string, time.Time) bool) error {
	return s.cm.WalkWithPrefix(ctx, prefix, true, func(info *storage.ChunkObjectInfo) bool {
		return fn(info.FilePath, info.ModifyTime)
	})
}

func (s e2eManifestObjStore) MultiRemove(ctx context.Context, keys []string) error {
	return s.cm.MultiRemove(ctx, keys)
}

// e2eManifestCommitter bridges StreamingNode snpkindex.Committer directly to
// the real DataCoord manifest.Manager and shared ChunkManager.
type e2eManifestCommitter struct {
	mgr *manifest.Manager
	cm  storage.ChunkManager
}

var _ snpkindex.Committer = (*e2eManifestCommitter)(nil)

func (c *e2eManifestCommitter) lookup(ctx context.Context, refs []snpkindex.VChannelRef, cached bool) ([]snpkindex.RecoveryManifest, error) {
	targets := make([]manifest.Target, len(refs))
	for i, r := range refs {
		targets[i] = manifest.Target{CollectionID: r.CollectionID, IndexID: r.IndexID, VChannel: r.VChannel}
	}
	var res []manifest.PointerResult
	if cached {
		res = c.mgr.LoadPointersCached(ctx, targets)
	} else {
		res = c.mgr.LoadPointers(ctx, targets)
	}
	out := make([]snpkindex.RecoveryManifest, len(res))
	for i, r := range res {
		if r.Err != nil {
			out[i].Err = r.Err
			continue
		}
		if r.Pointer != nil {
			out[i] = snpkindex.RecoveryManifest{
				Found:   true,
				Version: r.Pointer.GetVersion(),
				BodyKey: r.Pointer.GetBodyKey(),
			}
		}
	}
	return out, nil
}

func (c *e2eManifestCommitter) GetRecoveryManifests(ctx context.Context, refs []snpkindex.VChannelRef) ([]snpkindex.RecoveryManifest, error) {
	return c.lookup(ctx, refs, false)
}

func (c *e2eManifestCommitter) GetCachedManifests(ctx context.Context, refs []snpkindex.VChannelRef) ([]snpkindex.RecoveryManifest, error) {
	return c.lookup(ctx, refs, true)
}

func (c *e2eManifestCommitter) ReadManifest(ctx context.Context, bodyKey string) (snpkindex.ManifestView, error) {
	raw, err := c.cm.Read(ctx, bodyKey)
	if err != nil {
		return snpkindex.ManifestView{}, errors.Mark(err, pkindex.ErrCorrupted)
	}
	var m pkindexpb.Manifest
	if err := proto.Unmarshal(raw, &m); err != nil {
		return snpkindex.ManifestView{}, errors.Mark(err, pkindex.ErrCorrupted)
	}
	ssts := make([]sst.Info, len(m.GetSsts()))
	for i, ref := range m.GetSsts() {
		ssts[i] = sst.Info{
			ID:         sst.ID(ref.GetId()),
			Size:       ref.GetSize(),
			NumEntries: ref.GetNumEntries(),
			MinKey:     slices.Clone(ref.GetMinKey()),
			MaxKey:     slices.Clone(ref.GetMaxKey()),
		}
	}
	return snpkindex.ManifestView{
		Version:            m.GetVersion(),
		SSTBasePath:        m.GetSstBasePath(),
		CheckpointTimeTick: m.GetCheckpointTimeTick(),
		SSTs:               ssts,
	}, nil
}

func (c *e2eManifestCommitter) CommitFlush(_ context.Context, _ snpkindex.FlushArgs) (snpkindex.ManifestView, error) {
	return snpkindex.ManifestView{}, merr.Wrapf(merr.ErrServiceUnimplemented, "CommitFlush unused in backfill test")
}

// e2eSyncNodeScheduler executes nodescheduler tasks synchronously for deterministic
// StreamingNode recovery tests.
type e2eSyncNodeScheduler struct{}

func (e2eSyncNodeScheduler) Submit(t nodescheduler.Task, _ ...nodescheduler.Option) nodescheduler.TaskHandle {
	err := t.Execute(context.Background())
	return e2eDoneHandle{err: err}
}

type e2eDoneHandle struct{ err error }

func (e2eDoneHandle) Cancel()                      {}
func (h e2eDoneHandle) Wait(context.Context) error { return h.err }

type e2eAlloc struct {
	next atomic.Int64
}

func (a *e2eAlloc) AllocID(_ context.Context) (int64, error) {
	return a.next.Add(1), nil
}

func (a *e2eAlloc) AllocN(_ context.Context, n int64) (int64, int64, error) {
	end := a.next.Add(n)
	return end - n + 1, end + 1, nil
}

type e2eDVRef struct {
	dv       *viewpb.DataViewOfCollection
	active   *atomic.Int64
	derefCnt *atomic.Int64
	once     sync.Once
}

func (r *e2eDVRef) DataView() *viewpb.DataViewOfCollection { return r.dv }
func (r *e2eDVRef) Version() *viewpb.DataVersion           { return r.dv.GetDataVersion() }
func (r *e2eDVRef) Stats(int64) (qviews.SegmentStats, bool) {
	return qviews.SegmentStats{}, false
}

func (r *e2eDVRef) Deref() {
	r.once.Do(func() {
		r.active.Add(-1)
		r.derefCnt.Add(1)
	})
}

type e2eDVMgr struct {
	dataview.Manager
	mu         sync.Mutex
	views      map[string]*viewpb.DataViewOfCollection
	activeRefs atomic.Int64
	derefCnt   atomic.Int64
}

func newE2EDVMgr() *e2eDVMgr {
	return &e2eDVMgr{views: make(map[string]*viewpb.DataViewOfCollection)}
}

func e2eDVKey(collID int64, ver *viewpb.DataVersion) string {
	return fmt.Sprintf("%d:%d:%d", collID, ver.GetStreamingVersion(), ver.GetCompactVersion())
}

func (m *e2eDVMgr) Put(collID int64, dv *viewpb.DataViewOfCollection) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.views[e2eDVKey(collID, dv.GetDataVersion())] = dv
}

func (m *e2eDVMgr) Get(_ context.Context, collID int64, ver *viewpb.DataVersion) (dataview.DataViewRef, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	dv := m.views[e2eDVKey(collID, ver)]
	if dv == nil {
		return nil, merr.WrapErrCollectionNotFound(collID)
	}
	m.activeRefs.Add(1)
	return &e2eDVRef{dv: dv, active: &m.activeRefs, derefCnt: &m.derefCnt}, nil
}

// e2eGlobalScheduler mirrors DataCoord's GlobalScheduler for deterministic
// stepping of attemptRunner tasks without background timer flakes.
type e2eGlobalScheduler struct {
	mu          sync.Mutex
	tasks       map[int64]task.Task
	removedIDs  []int64
	abortedIDs  []int64
	dispatched  map[taskcommon.Type][]int64
	pauseKind   taskcommon.Type
	pauseAfterN int
	finishedCnt map[taskcommon.Type]int
}

func newE2EGlobalScheduler() *e2eGlobalScheduler {
	return &e2eGlobalScheduler{
		tasks:       make(map[int64]task.Task),
		dispatched:  make(map[taskcommon.Type][]int64),
		finishedCnt: make(map[taskcommon.Type]int),
	}
}

func (s *e2eGlobalScheduler) Enqueue(t task.Task) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.tasks[t.GetTaskID()]; !ok {
		s.tasks[t.GetTaskID()] = t
	}
}

func (s *e2eGlobalScheduler) RemoveTask(id int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.tasks, id)
	s.removedIDs = append(s.removedIDs, id)
}

func (s *e2eGlobalScheduler) AbortAndRemoveTask(id int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.tasks, id)
	s.abortedIDs = append(s.abortedIDs, id)
}

func (s *e2eGlobalScheduler) Finalize(id int64, cleanup func()) {
	s.RemoveTask(id)
	cleanup()
}

func (s *e2eGlobalScheduler) GetPendingTaskCount(taskcommon.Type) int { return 0 }
func (s *e2eGlobalScheduler) Start()                                  {}
func (s *e2eGlobalScheduler) Stop()                                   {}

func (s *e2eGlobalScheduler) snapshot() []task.Task {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]task.Task, 0, len(s.tasks))
	for _, t := range s.tasks {
		out = append(out, t)
	}
	slices.SortFunc(out, func(a, b task.Task) int {
		if a.GetTaskID() < b.GetTaskID() {
			return -1
		}
		if a.GetTaskID() > b.GetTaskID() {
			return 1
		}
		return 0
	})
	return out
}

// stepAll runs one scheduling/polling pass over all tasks in the scheduler.
// Returns true if any task is paused at pauseAfterN.
func (s *e2eGlobalScheduler) stepAll(cluster session.Cluster) bool {
	for _, t := range s.snapshot() {
		kind := t.GetTaskType()
		s.mu.Lock()
		paused := s.pauseKind == kind && s.pauseAfterN > 0 && s.finishedCnt[kind] >= s.pauseAfterN
		s.mu.Unlock()
		if paused {
			return true
		}

		switch t.GetTaskState() {
		case taskcommon.Init:
			t.CreateTaskOnWorker(e2eNodeID, cluster, t.GetTaskResource())
			s.mu.Lock()
			s.dispatched[kind] = append(s.dispatched[kind], t.GetTaskID())
			s.mu.Unlock()
			switch t.GetTaskState() {
			case taskcommon.None, taskcommon.Finished, taskcommon.Failed:
				s.RemoveTask(t.GetTaskID())
			}
		case taskcommon.InProgress:
			if pub, ok := t.(task.PublishingTask); ok {
				if fn := pub.QueryTaskForPublication(cluster); fn != nil {
					fn()
				}
			} else {
				t.QueryTaskOnWorker(cluster)
			}
			switch t.GetTaskState() {
			case taskcommon.None:
				s.RemoveTask(t.GetTaskID())
			case taskcommon.Finished:
				t.DropTaskOnWorker(cluster)
				s.RemoveTask(t.GetTaskID())
				s.mu.Lock()
				s.finishedCnt[kind]++
				s.mu.Unlock()
			case taskcommon.Failed:
				t.DropTaskOnWorker(cluster)
				s.RemoveTask(t.GetTaskID())
			}
		}
	}
	return false
}

// e2eDataNodeCluster wires session.Cluster directly to a REAL DataNode
// pkunique.Executor while verifying Hummer wire invariants (positive slot,
// outer QueryTaskResponse.Status == Success, immediate local scratch deletion)
// and supporting deterministic Hummer fault injection.
type e2eDataNodeCluster struct {
	session.Cluster
	t        *testing.T
	exec     *pkunique.Executor
	localDir string

	mu                      sync.Mutex
	injectRetryOnce         map[taskcommon.Type]bool
	injectEmptyFailedOnce   map[taskcommon.Type]bool
	retryInjectedCount      int
	emptyFailedInjectCount  int
	observedOuterOKOnFailed bool
	observedScratchDeleted  bool
}

func (c *e2eDataNodeCluster) checkScratchDeleted(taskID, runID int64) {
	dir := filepath.Join(c.localDir, fmt.Sprintf("%s-%d-%d", hex.EncodeToString([]byte(e2eClusterID)), taskID, runID))
	_, err := os.Stat(dir)
	require.True(c.t, os.IsNotExist(err), "local scratch %s must be deleted immediately on terminal state before DropTask", dir)
	c.mu.Lock()
	c.observedScratchDeleted = true
	c.mu.Unlock()
}

func (c *e2eDataNodeCluster) wrapAndCheckOuterStatus(res proto.Message, state taskcommon.State, reason string) *workerpb.QueryTaskResponse {
	payload, err := proto.Marshal(res)
	require.NoError(c.t, err)
	props := taskcommon.NewProperties(nil)
	props.AppendTaskState(state)
	props.AppendReason(reason)
	// Mirrors DataNode wrapPKUniqueQueryResult: outer Status is ALWAYS Success.
	resp := &workerpb.QueryTaskResponse{
		Status:     merr.Success(),
		Payload:    payload,
		Properties: props,
	}
	require.True(c.t, merr.Ok(resp.GetStatus()), "Hummer invariant violated: outer QueryTaskResponse.Status must be Success")
	if state == taskcommon.Failed {
		c.mu.Lock()
		c.observedOuterOKOnFailed = true
		c.mu.Unlock()
	}
	return resp
}

func (c *e2eDataNodeCluster) CreatePKScanSort(_ int64, in *pkindexpb.PKScanSortRequest, slot int64, resource taskcommon.Resource) error {
	require.Positive(c.t, slot, "Hummer invariant: PKScanSort task_slot must be > 0")
	// Round-trip proto bytes exactly as wire transport does.
	raw, err := proto.Marshal(in)
	require.NoError(c.t, err)
	var decoded pkindexpb.PKScanSortRequest
	require.NoError(c.t, proto.Unmarshal(raw, &decoded))
	return c.exec.CreateScanSort(context.Background(), e2eClusterID, &decoded, slot, resource)
}

func (c *e2eDataNodeCluster) QueryPKScanSort(_ int64, taskID int64) (*pkindexpb.PKScanSortResult, taskcommon.State, string, error) {
	state, reason, res, ok := c.exec.QueryScanSort(e2eClusterID, taskID)
	if !ok {
		return nil, taskcommon.None, "", nil
	}
	if state == taskcommon.Finished || state == taskcommon.Failed {
		// Verify immediate scratch deletion BEFORE DropTask is ever called.
		c.checkScratchDeleted(taskID, 1)
		c.mu.Lock()
		if c.injectRetryOnce[taskcommon.PKScanSort] {
			c.injectRetryOnce[taskcommon.PKScanSort] = false
			c.retryInjectedCount++
			c.mu.Unlock()
			return nil, taskcommon.Retry, "simulated Hummer worker eviction", nil
		}
		if state == taskcommon.Failed && c.injectEmptyFailedOnce[taskcommon.PKScanSort] {
			c.injectEmptyFailedOnce[taskcommon.PKScanSort] = false
			c.emptyFailedInjectCount++
			c.mu.Unlock()
			// Simulate Hummer restart after TaskStateFailed where
			// shouldRestoreTaskResult stripped Payload.
			return nil, taskcommon.Failed, reason, nil
		}
		c.mu.Unlock()
	}
	if res == nil {
		res = &pkindexpb.PKScanSortResult{Status: merr.Success()}
	}
	wire := c.wrapAndCheckOuterStatus(res, state, reason)
	var out pkindexpb.PKScanSortResult
	require.NoError(c.t, proto.Unmarshal(wire.GetPayload(), &out))
	return &out, state, reason, nil
}

func (c *e2eDataNodeCluster) DropPKScanSort(_ int64, taskID int64) error {
	c.exec.Drop(e2eClusterID, taskID, taskcommon.PKScanSort)
	return nil
}

func (c *e2eDataNodeCluster) CreatePKPlanSplit(_ int64, in *pkindexpb.PKPlanSplitRequest, runID, slot int64, resource taskcommon.Resource) error {
	require.Positive(c.t, slot, "Hummer invariant: PKPlanSplit task_slot must be > 0")
	raw, err := proto.Marshal(in)
	require.NoError(c.t, err)
	var decoded pkindexpb.PKPlanSplitRequest
	require.NoError(c.t, proto.Unmarshal(raw, &decoded))
	return c.exec.CreatePlanSplit(context.Background(), e2eClusterID, &decoded, runID, slot, resource)
}

func (c *e2eDataNodeCluster) QueryPKPlanSplit(_ int64, taskID int64) (*pkindexpb.PKPlanSplitResult, taskcommon.State, string, error) {
	state, reason, res, ok := c.exec.QueryPlanSplit(e2eClusterID, taskID)
	if !ok {
		return nil, taskcommon.None, "", nil
	}
	if res == nil {
		res = &pkindexpb.PKPlanSplitResult{Status: merr.Success()}
	}
	wire := c.wrapAndCheckOuterStatus(res, state, reason)
	var out pkindexpb.PKPlanSplitResult
	require.NoError(c.t, proto.Unmarshal(wire.GetPayload(), &out))
	return &out, state, reason, nil
}

func (c *e2eDataNodeCluster) DropPKPlanSplit(_ int64, taskID int64) error {
	c.exec.Drop(e2eClusterID, taskID, taskcommon.PKPlanSplit)
	return nil
}

func (c *e2eDataNodeCluster) CreatePKRangeMerge(_ int64, in *pkindexpb.PKRangeMergeRequest, slot int64, resource taskcommon.Resource) error {
	require.Positive(c.t, slot, "Hummer invariant: PKRangeMerge task_slot must be > 0")
	raw, err := proto.Marshal(in)
	require.NoError(c.t, err)
	var decoded pkindexpb.PKRangeMergeRequest
	require.NoError(c.t, proto.Unmarshal(raw, &decoded))
	return c.exec.CreateRangeMerge(context.Background(), e2eClusterID, &decoded, slot, resource)
}

func (c *e2eDataNodeCluster) QueryPKRangeMerge(_ int64, taskID int64) (*pkindexpb.PKRangeMergeResult, taskcommon.State, string, error) {
	state, reason, res, ok := c.exec.QueryRangeMerge(e2eClusterID, taskID)
	if !ok {
		return nil, taskcommon.None, "", nil
	}
	if state == taskcommon.Finished || state == taskcommon.Failed {
		c.mu.Lock()
		if state == taskcommon.Failed && c.injectEmptyFailedOnce[taskcommon.PKRangeMerge] {
			c.injectEmptyFailedOnce[taskcommon.PKRangeMerge] = false
			c.emptyFailedInjectCount++
			c.mu.Unlock()
			return nil, taskcommon.Failed, reason, nil
		}
		c.mu.Unlock()
	}
	if res == nil {
		res = &pkindexpb.PKRangeMergeResult{Status: merr.Success()}
	}
	wire := c.wrapAndCheckOuterStatus(res, state, reason)
	var out pkindexpb.PKRangeMergeResult
	require.NoError(c.t, proto.Unmarshal(wire.GetPayload(), &out))
	return &out, state, reason, nil
}

func (c *e2eDataNodeCluster) DropPKRangeMerge(_ int64, taskID int64) error {
	c.exec.Drop(e2eClusterID, taskID, taskcommon.PKRangeMerge)
	return nil
}

// e2eWAL simulates an ordered WAL log supporting both live ObserveMessage
// delivery to StreamingNode Recovery and independent read-only BackfillScanner
// replay from cutMsgID.
type e2eWAL struct {
	mu       sync.Mutex
	msgs     []message.ImmutableMessage
	scanners []*e2eScanner
}

type e2eScanner struct {
	mu     sync.Mutex
	closed bool
	ch     chan message.ImmutableMessage
}

func (s *e2eScanner) Chan() <-chan message.ImmutableMessage { return s.ch }
func (s *e2eScanner) Error() error                          { return nil }
func (s *e2eScanner) Close() error {
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		close(s.ch)
	}
	s.mu.Unlock()
	return nil
}

func (s *e2eScanner) deliver(msg message.ImmutableMessage) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	select {
	case s.ch <- msg:
	default:
	}
}

func (w *e2eWAL) append(rec *snpkindex.Recovery, msg message.ImmutableMessage) {
	w.mu.Lock()
	w.msgs = append(w.msgs, msg)
	scanners := slices.Clone(w.scanners)
	w.mu.Unlock()

	if after := rec.ObserveMessage(context.Background(), msg); after != nil {
		after(context.Background())
	}
	for _, sc := range scanners {
		sc.deliver(msg)
	}
}

func (w *e2eWAL) openScanner(_ context.Context, _ string, startFrom message.MessageID) (snpkindex.BackfillScanner, error) {
	w.mu.Lock()
	var backlog []message.ImmutableMessage
	for _, msg := range w.msgs {
		if startFrom == nil || !msg.MessageID().LT(startFrom) {
			backlog = append(backlog, msg)
		}
	}
	sc := &e2eScanner{ch: make(chan message.ImmutableMessage, len(backlog)+256)}
	for _, msg := range backlog {
		sc.ch <- msg
	}
	w.scanners = append(w.scanners, sc)
	w.mu.Unlock()
	return sc, nil
}

type e2eVChannelStateStore struct {
	mu     sync.Mutex
	states map[string]snpkindex.VChannelState
}

func (s *e2eVChannelStateStore) get(vc string) (snpkindex.VChannelState, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st, ok := s.states[vc]
	if !ok {
		return snpkindex.VChannelState{}, false
	}
	if st.PKIndex != nil {
		st.PKIndex = proto.CloneOf(st.PKIndex)
	}
	return st, true
}

func (s *e2eVChannelStateStore) setPrepared(vc string, indexID int64, cutTT uint64, cutMsgID message.MessageID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.states[vc]
	st.PKIndex = &streamingpb.PKIndexOfVChannel{
		IndexId:            indexID,
		FieldId:            e2eFieldID,
		CheckpointTimeTick: cutTT,
		State:              streamingpb.PKIndexVChannelState_PK_INDEX_VCHANNEL_STATE_BACKFILLING,
		CutMessageId:       message.MustMarshalMessageID(cutMsgID),
	}
	st.VChannelCheckpointTimeTick = cutTT
	s.states[vc] = st
}

func (s *e2eVChannelStateStore) applyActivate(vc string, indexID int64, activateTT uint64, activateNow, deferredSecondary bool, _ string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.states[vc]
	switch {
	case activateNow:
		if st.PKIndex != nil && st.PKIndex.GetIndexId() == indexID {
			st.PKIndex.State = streamingpb.PKIndexVChannelState_PK_INDEX_VCHANNEL_STATE_ACTIVE
			st.PKIndex.ActivateTimeTick = activateTT
			st.PKIndex.CutMessageId = nil
		}
	case deferredSecondary:
		if st.PKIndex != nil && st.PKIndex.GetIndexId() == indexID {
			st.PKIndex.ActivateTimeTick = activateTT
		}
	default:
		if st.PKIndex != nil && st.PKIndex.GetIndexId() == indexID {
			st.PKIndex = nil
		}
	}
	st.VChannelCheckpointTimeTick = activateTT
	s.states[vc] = st
}

type e2eBackfillHarness struct {
	t           *testing.T
	dataRoot    string
	storageCfg  *indexpb.StorageConfig
	cm          storage.ChunkManager
	store       *objstore.Store
	metaKV      *e2eMemKV
	manifestMgr *manifest.Manager
	alloc       *e2eAlloc
	dvMgr       *e2eDVMgr
	sched       *e2eGlobalScheduler
	dnExec      *pkunique.Executor
	dnCluster   *e2eDataNodeCluster
	snMgr       *snpkindex.Manager
	snRec       *snpkindex.Recovery
	wal         *e2eWAL
	vchStates   *e2eVChannelStateStore
	schema      *schemapb.CollectionSchema
	collInfo    *meta.CollectionInfo
	segments    map[int64]*meta.SegmentInfo
	indexLive   atomic.Bool
	indexState  atomic.Int32
	droppedIdx  atomic.Bool

	cutTT       uint64
	nextMsgSeq  atomic.Int64
	nextTT      atomic.Uint64
	jobMeta     uniquejob.Meta
	ctrl        *uniquejob.Controller
	onPrepared  func(h *e2eBackfillHarness) // optional hook to inject (T_cut, T_activate] WAL writes
	injectedPre bool
}

func makeE2ESchema() *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Name: "e2e_backfill_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: common.RowIDField, Name: common.RowIDFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: common.TimeStampField, Name: common.TimeStampFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: e2eFieldID, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}},
			},
		},
	}
}

func newE2EBackfillHarness(t *testing.T, batchSegments int, reducers int32) *e2eBackfillHarness {
	t.Helper()
	dataRoot := t.TempDir()
	workerLocal := filepath.Join(t.TempDir(), "dn_local")
	snLocal := filepath.Join(t.TempDir(), "sn_local")

	// Point compaction.CreateStorageConfig() to local storage rooted at dataRoot.
	origType := paramtable.Get().CommonCfg.StorageType.GetValue()
	origPath := paramtable.Get().LocalStorageCfg.Path.GetValue()
	paramtable.Get().Save(paramtable.Get().CommonCfg.StorageType.Key, "local")
	paramtable.Get().Save(paramtable.Get().LocalStorageCfg.Path.Key, dataRoot)
	t.Cleanup(func() {
		paramtable.Get().Save(paramtable.Get().CommonCfg.StorageType.Key, origType)
		paramtable.Get().Save(paramtable.Get().LocalStorageCfg.Path.Key, origPath)
	})

	cm := storage.NewLocalChunkManager(objectstorage.RootPath(dataRoot))
	store := objstore.New(cm)
	metaKV := newE2EMemKV()
	manifestMgr := manifest.New(e2eManifestMetaStore{kv: metaKV}, e2eManifestObjStore{cm: cm}, dataRoot)

	dnCfg := pkunique.Config{
		LocalRoot:             filepath.Join(workerLocal, common.PKIndexPath, "_unique"),
		ScanSortParallelism:   2,
		PlanSplitParallelism:  2,
		RangeMergeParallelism: 2,
		ScanSortMemoryBudget:  64 << 20,
		TerminalTaskTTL:       time.Minute,
	}
	dnExec, err := pkunique.New(context.Background(), dnCfg, func(_ context.Context, _ *indexpb.StorageConfig) (pkunique.Store, storage.ChunkManager, error) {
		return store, cm, nil
	})
	require.NoError(t, err)
	dnExec.SetNodeID(e2eNodeID)
	dnExec.Start()
	t.Cleanup(func() { dnExec.Close() })

	dnCluster := &e2eDataNodeCluster{
		t:                     t,
		exec:                  dnExec,
		localDir:              dnCfg.LocalRoot,
		injectRetryOnce:       make(map[taskcommon.Type]bool),
		injectEmptyFailedOnce: make(map[taskcommon.Type]bool),
	}

	schema := makeE2ESchema()
	vchStates := &e2eVChannelStateStore{
		states: map[string]snpkindex.VChannelState{
			e2eVChannel: {
				EverWritten:                streamingpb.VChannelWriteHistory_VCHANNEL_WRITE_HISTORY_WRITTEN,
				Schema:                     schema,
				VChannelCheckpointTimeTick: 1,
			},
		},
	}
	wal := &e2eWAL{}

	sharedRes := engine.NewSharedResources(engine.SharedConfig{CacheBytes: 16 << 20})
	t.Cleanup(func() { sharedRes.Release() })

	snAlloc := &e2eAlloc{}
	snAlloc.next.Store(900000)
	snMgr := snpkindex.NewManager(snpkindex.ManagerConfig{
		Root:            snLocal,
		Shared:          sharedRes,
		AllocID:         snAlloc.AllocID,
		Store:           store,
		StorageRootPath: dataRoot,
		Committer:       &e2eManifestCommitter{mgr: manifestMgr, cm: cm},
		Sched:           e2eSyncNodeScheduler{},
		Params: func() snpkindex.Params {
			return snpkindex.Params{
				MemTableSize:  1 << 20,
				ReuploadAfter: time.Minute,
				BackoffBase:   10 * time.Millisecond,
				MaxBackoff:    100 * time.Millisecond,
			}
		},
	})
	t.Cleanup(func() { snMgr.Close() })

	snRec, err := snpkindex.Recover(context.Background(), snMgr, snpkindex.RecoveryParam{
		PChannelConfig: snpkindex.PChannelConfig{
			PChannel:      types.PChannelInfo{Name: e2ePChannel, Term: 1},
			Seed:          1,
			OnFatal:       func(err error) { t.Errorf("unexpected sn pkindex fatal: %v", err) },
			VChannelState: vchStates.get,
		},
		Sched:                e2eSyncNodeScheduler{},
		OpenBackfillScanner:  wal.openScanner,
		ApplyActivateOutcome: vchStates.applyActivate,
	})
	require.NoError(t, err)
	require.NoError(t, snRec.Run(context.Background()))
	t.Cleanup(func() { snRec.Close(context.Background()) })

	h := &e2eBackfillHarness{
		t:           t,
		dataRoot:    dataRoot,
		storageCfg:  &indexpb.StorageConfig{StorageType: "local", RootPath: dataRoot},
		cm:          cm,
		store:       store,
		metaKV:      metaKV,
		manifestMgr: manifestMgr,
		alloc:       &e2eAlloc{},
		dvMgr:       newE2EDVMgr(),
		sched:       newE2EGlobalScheduler(),
		dnExec:      dnExec,
		dnCluster:   dnCluster,
		snMgr:       snMgr,
		snRec:       snRec,
		wal:         wal,
		vchStates:   vchStates,
		schema:      schema,
		segments:    make(map[int64]*meta.SegmentInfo),
		collInfo: &meta.CollectionInfo{
			ID:            e2eCollID,
			Schema:        schema,
			Partitions:    []int64{e2ePart1, e2ePart2},
			VChannelNames: []string{e2eVChannel},
		},
	}
	h.alloc.next.Store(10000)
	h.indexLive.Store(true)
	h.indexState.Store(int32(commonpb.IndexState_InProgress))
	// Use realistic tsoutil timestamps (physical time in ms) so
	// backfillHandoffWindow (100ms physical proximity) behaves like production.
	baseTT := tsoutil.ComposeTSByTime(time.Now().Add(-5 * time.Second))
	h.nextTT.Store(baseTT)

	h.buildController(batchSegments, reducers)
	return h
}

func (h *e2eBackfillHarness) nextTS() uint64 {
	return tsoutil.ComposeTS(time.Now().UnixMilli(), h.nextMsgSeq.Add(1))
}

func (h *e2eBackfillHarness) buildController(batchSegments int, reducers int32) {
	if h.ctrl != nil {
		h.ctrl.Close()
	}
	h.jobMeta = uniquejob.NewMeta(h.metaKV, func() time.Duration { return time.Hour })
	h.ctrl = uniquejob.NewController(context.Background(), h.jobMeta, h.sched, uniquejob.Deps{
		RootPath: h.dataRoot,
		Config: func() uniquejob.Config {
			return uniquejob.Config{
				ScanBatchSegments:   batchSegments,
				MaxScanBatches:      32,
				BackfillReducers:    reducers,
				ScanSortSlotUsage:   8,
				PlanSplitSlotUsage:  1,
				RangeMergeSlotUsage: 8,
				TargetFileSize:      32 << 20,
				AnchorSampleBytes:   64, // small sample stride so small test datasets emit rich anchors for multi-reducer split
				AnchorMaxBytes:      64 << 10,
				JobTimeout:          time.Hour,
				ReconcileInterval:   50 * time.Millisecond,
			}
		},
		DataViewManager: h.dvMgr,
		Allocator:       h.alloc,
		GetCollection: func(id int64) *meta.CollectionInfo {
			if id == e2eCollID {
				return h.collInfo
			}
			return nil
		},
		IsCollectionCreated: func(id int64) bool { return id == e2eCollID },
		GetSegment: func(_ context.Context, segID int64) *meta.SegmentInfo {
			return h.segments[segID]
		},
		SelectSegments: func(_ context.Context, _ int64, _ string) []*meta.SegmentInfo {
			out := make([]*meta.SegmentInfo, 0, len(h.segments))
			for _, s := range h.segments {
				out = append(out, s)
			}
			return out
		},
		StagingCleaner:    h.cm,
		ManifestInstaller: h.manifestMgr,
		PrewarmClient: func() uniquejob.BackfillPrewarmClient {
			return &e2ePrewarmBridge{h: h}
		},
		Broadcaster: &e2eBroadcastBridge{h: h},
		IsIndexLive: func(_, _ int64) bool { return h.indexLive.Load() },
		MarkIndexFailed: func(_ context.Context, _, _ int64, _ string) error {
			h.indexState.Store(int32(commonpb.IndexState_Failed))
			return nil
		},
		NotifyPKIndexFail: func(ctx context.Context, collID, indexID int64) {
			h.droppedIdx.Store(true)
			h.indexLive.Store(false)
			// Simulate IndexInspector's dropFailedPKIndex broadcasting DropIndex
			// so StreamingNode releases its backfillPin immediately.
			dropTT := h.nextTS()
			dropMsg := e2eDropIndexMsg(e2eVChannel, collID, dropTT, h.nextMsgSeq.Add(1), indexID)
			h.wal.append(h.snRec, dropMsg)
		},
	})
	h.t.Cleanup(func() { h.ctrl.Close() })
}

func (h *e2eBackfillHarness) addV3Segment(segID, partID int64, pks []int64, l1Deletes []int64) *meta.SegmentInfo {
	h.t.Helper()
	ctx := context.Background()
	w, err := storage.NewBinlogRecordWriter(
		ctx, e2eCollID, partID, segID, h.schema,
		allocator.NewLocalAllocator(1000+segID*100, 1<<20),
		1<<20, int64(len(pks)),
		storage.WithVersion(storage.StorageV3),
		storage.WithStorageConfig(h.storageCfg),
	)
	require.NoError(h.t, err)

	arrowSchema, err := storage.ConvertToArrowSchema(h.schema, true)
	require.NoError(h.t, err)
	rb := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
	defer rb.Release()

	baseRowTS := int64(h.nextTT.Add(10))
	field2Col := make(map[storage.FieldID]int, len(h.schema.GetFields()))
	for idx, f := range h.schema.GetFields() {
		field2Col[f.GetFieldID()] = idx
		switch f.GetFieldID() {
		case common.RowIDField:
			b := rb.Field(idx).(*array.Int64Builder)
			for i := range pks {
				b.Append(segID*10000 + int64(i))
			}
		case common.TimeStampField:
			b := rb.Field(idx).(*array.Int64Builder)
			for i := range pks {
				b.Append(baseRowTS + int64(i))
			}
		case e2eFieldID:
			b := rb.Field(idx).(*array.Int64Builder)
			for _, pk := range pks {
				b.Append(pk)
			}
		case 101:
			b := rb.Field(idx).(*array.FixedSizeBinaryBuilder)
			vec := make([]byte, 4*4)
			for range pks {
				b.Append(vec)
			}
		}
	}
	rec := storage.NewSimpleArrowRecord(rb.NewRecord(), field2Col)
	defer rec.Release()
	require.NoError(h.t, w.Write(rec))
	require.NoError(h.t, w.Close())
	_, _, _, manifestPath, _ := w.GetLogs()
	require.NotEmpty(h.t, manifestPath)

	if len(l1Deletes) > 0 {
		basePath, _, err := packed.UnmarshalManifestPath(manifestPath)
		require.NoError(h.t, err)
		delPKs := make([]storage.PrimaryKey, len(l1Deletes))
		delTss := make([]uint64, len(l1Deletes))
		delTS := uint64(baseRowTS + int64(len(pks)) + 100)
		for i, pk := range l1Deletes {
			delPKs[i] = storage.NewInt64PrimaryKey(pk)
			delTss[i] = delTS
		}
		deltaPath := metautil.BuildDeltaLogPathV3(basePath, 9000+segID)
		dw, err := storage.NewDeltalogWriter(
			ctx, e2eCollID, partID, segID, 9000+segID, schemapb.DataType_Int64, deltaPath,
			storage.WithVersion(storage.StorageV2),
			storage.WithStorageConfig(h.storageCfg),
		)
		require.NoError(h.t, err)
		dRec, _, _, err := storage.BuildDeleteRecord(delPKs, delTss)
		require.NoError(h.t, err)
		require.NoError(h.t, dw.Write(dRec))
		dRec.Release()
		require.NoError(h.t, dw.Close())
		manifestPath, err = packed.CommitManifestUpdates(manifestPath, h.storageCfg, &packed.ManifestUpdates{
			DeltaLogs: []packed.DeltaLogEntry{{Path: deltaPath, NumEntries: int64(len(l1Deletes))}},
		})
		require.NoError(h.t, err)
	}

	seg := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             segID,
			CollectionID:   e2eCollID,
			PartitionID:    partID,
			InsertChannel:  e2eVChannel,
			NumOfRows:      int64(len(pks)),
			State:          commonpb.SegmentState_Flushed,
			Level:          datapb.SegmentLevel_L1,
			StorageVersion: storage.StorageV3,
			ManifestPath:   manifestPath,
		},
	}
	h.segments[segID] = seg
	return seg
}

func (h *e2eBackfillHarness) addV3L0Segment(segID, partID int64, delPKs []int64, delTS uint64) *meta.SegmentInfo {
	h.t.Helper()
	ctx := context.Background()
	l0Base := path.Join(h.dataRoot, "insert_log", strconv.FormatInt(e2eCollID, 10), strconv.FormatInt(partID, 10), strconv.FormatInt(segID, 10))
	deltaPath := metautil.BuildDeltaLogPathV3(l0Base, 8000+segID)
	pks := make([]storage.PrimaryKey, len(delPKs))
	tss := make([]uint64, len(delPKs))
	for i, pk := range delPKs {
		pks[i] = storage.NewInt64PrimaryKey(pk)
		tss[i] = delTS
	}
	dw, err := storage.NewDeltalogWriter(
		ctx, e2eCollID, partID, segID, 8000+segID, schemapb.DataType_Int64, deltaPath,
		storage.WithVersion(storage.StorageV2),
		storage.WithStorageConfig(h.storageCfg),
	)
	require.NoError(h.t, err)
	dRec, _, _, err := storage.BuildDeleteRecord(pks, tss)
	require.NoError(h.t, err)
	require.NoError(h.t, dw.Write(dRec))
	dRec.Release()
	require.NoError(h.t, dw.Close())

	manifestPath, err := packed.CommitManifestUpdates(
		packed.MarshalManifestPath(l0Base, packed.ManifestEarliest),
		h.storageCfg,
		&packed.ManifestUpdates{
			DeltaLogs: []packed.DeltaLogEntry{{Path: deltaPath, NumEntries: int64(len(delPKs))}},
		},
	)
	require.NoError(h.t, err)

	seg := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             segID,
			CollectionID:   e2eCollID,
			PartitionID:    partID,
			InsertChannel:  e2eVChannel,
			NumOfRows:      int64(len(delPKs)),
			State:          commonpb.SegmentState_Flushed,
			Level:          datapb.SegmentLevel_L0,
			StorageVersion: storage.StorageV3,
			ManifestPath:   manifestPath,
			DmlPosition:    &msgpb.MsgPosition{Timestamp: delTS},
		},
	}
	h.segments[segID] = seg
	return seg
}

func (h *e2eBackfillHarness) registerPinnedDataView(ver *viewpb.DataVersion) {
	byPart := make(map[int64][]int64)
	for _, seg := range h.segments {
		if seg.GetLevel() == datapb.SegmentLevel_L0 {
			continue
		}
		byPart[seg.GetPartitionID()] = append(byPart[seg.GetPartitionID()], seg.GetID())
	}
	var parts []*viewpb.DataViewOfPartition
	for _, pid := range []int64{e2ePart1, e2ePart2} {
		ids := byPart[pid]
		if len(ids) == 0 {
			continue
		}
		slices.Sort(ids)
		parts = append(parts, &viewpb.DataViewOfPartition{
			PartitionId: pid,
			SegmentIds:  ids,
		})
	}
	h.dvMgr.Put(e2eCollID, &viewpb.DataViewOfCollection{
		DataVersion: ver,
		Shards: []*viewpb.DataViewOfShard{
			{
				Vchannel:   e2eVChannel,
				Partitions: parts,
			},
		},
	})
}

type e2eBroadcastBridge struct {
	h *e2eBackfillHarness
}

func (b *e2eBroadcastBridge) BroadcastPreparePKIndexBackfill(ctx context.Context, collID, fieldID, indexID, jobID int64) error {
	h := b.h
	cutTT := h.nextTS()
	h.cutTT = cutTT
	cutSeq := h.nextMsgSeq.Add(1)
	cutMsgID := walimplstest.NewTestMessageID(cutSeq)
	prepMsg := e2ePrepareMsg(e2eVChannel, collID, fieldID, indexID, jobID, cutTT, cutSeq)

	// Observe PreparePKIndexBackfill on real StreamingNode Recovery, installing
	// BackfillPin and recording vchannel state.
	h.vchStates.setPrepared(e2eVChannel, indexID, cutTT, cutMsgID)
	h.wal.append(h.snRec, prepMsg)
	// Emit a TimeTick barrier at cutTT so live observe advances past T_cut.
	h.wal.append(h.snRec, e2eTimeTickMsg(cutTT+1, h.nextMsgSeq.Add(1)))

	ver := &viewpb.DataVersion{StreamingVersion: 1, CompactVersion: 1}
	h.registerPinnedDataView(ver)

	rawCutMsgID, err := proto.Marshal(message.MustMarshalMessageID(cutMsgID))
	require.NoError(h.t, err)
	err = h.ctrl.OnPrepareBackfillAck(ctx, collID, fieldID, indexID, jobID, []uniquejob.VChannelPrepareAck{
		{
			VChannel:       e2eVChannel,
			CutTimestamp:   cutTT,
			CutMessageID:   rawCutMsgID,
			AckDataVersion: ver,
		},
	}, 0, "")
	if err != nil {
		return err
	}

	if h.onPrepared != nil && !h.injectedPre {
		h.injectedPre = true
		h.onPrepared(h)
	}
	return nil
}

func (b *e2eBroadcastBridge) BroadcastActivatePKIndex(ctx context.Context, collID, fieldID, indexID, jobID int64) error {
	h := b.h
	actTT := h.nextTS()
	actMsg := e2eActivateMsg(e2eVChannel, collID, fieldID, indexID, jobID, actTT, h.nextMsgSeq.Add(1))
	h.wal.append(h.snRec, actMsg)

	outcome, reason, ok := h.snRec.TakeActivateOutcome(e2eVChannel, indexID, actTT)
	require.True(h.t, ok, "StreamingNode must record ActivatePKIndex outcome")

	switch outcome {
	case pkindexpb.ActivatePKIndexAckResult_ACTIVATED:
		h.indexState.Store(int32(commonpb.IndexState_Finished))
		return h.ctrl.OnActivateBackfillAck(ctx, collID, indexID, jobID, commonpb.IndexState_Finished, 0, "", []string{e2eVChannel})
	case pkindexpb.ActivatePKIndexAckResult_DUPLICATE_PK:
		h.indexState.Store(int32(commonpb.IndexState_Failed))
		return h.ctrl.OnActivateBackfillAck(ctx, collID, indexID, jobID, commonpb.IndexState_Failed, merr.Code(merr.ErrDuplicatePrimaryKey), reason, nil)
	default:
		h.indexState.Store(int32(commonpb.IndexState_Failed))
		return h.ctrl.OnActivateBackfillAck(ctx, collID, indexID, jobID, commonpb.IndexState_Failed, merr.Code(merr.ErrServiceInternal), reason, nil)
	}
}

type e2ePrewarmBridge struct {
	h *e2eBackfillHarness
}

func (p *e2ePrewarmBridge) StartBackfillPrewarm(ctx context.Context, req *streamingpb.StartBackfillPrewarmRequest) (*streamingpb.StartBackfillPrewarmResponse, error) {
	resp, err := p.h.snRec.StartBackfillPrewarm(ctx, req)
	if err != nil {
		return nil, err
	}
	// Advance a live TimeTick barrier so Phase 1 -> Phase 2 handoff converges
	// deterministically without sleeping.
	p.h.wal.append(p.h.snRec, e2eTimeTickMsg(p.h.nextTS(), p.h.nextMsgSeq.Add(1)))
	return resp, nil
}

func (p *e2ePrewarmBridge) QueryBackfillPrewarmState(ctx context.Context, req *streamingpb.QueryBackfillPrewarmStateRequest) (*streamingpb.QueryBackfillPrewarmStateResponse, error) {
	p.h.wal.append(p.h.snRec, e2eTimeTickMsg(p.h.nextTS(), p.h.nextMsgSeq.Add(1)))
	return p.h.snRec.QueryBackfillPrewarmState(ctx, req)
}

func (h *e2eBackfillHarness) driveUntil(cond func(*pkindexpb.PKUniqueJobMeta) bool) *pkindexpb.PKUniqueJobMeta {
	h.t.Helper()
	ctx := context.Background()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		h.ctrl.ReconcileOnce(ctx, e2eIndexID)
		paused := h.sched.stepAll(h.dnCluster)
		job := h.jobMeta.GetJob(e2eIndexID)
		if job != nil && cond(job) {
			return job
		}
		if paused {
			return job
		}
		time.Sleep(5 * time.Millisecond)
	}
	h.t.Fatalf("timed out waiting for backfill job condition; last job=%v", h.jobMeta.GetJob(e2eIndexID))
	return nil
}

func (h *e2eBackfillHarness) driveToTerminal() *pkindexpb.PKUniqueJobMeta {
	return h.driveUntil(func(job *pkindexpb.PKUniqueJobMeta) bool {
		return uniquejob.IsTerminalJobState(job.GetState())
	})
}

func e2eImm(m message.MutableMessage, tt uint64, seq int64) message.ImmutableMessage {
	id := walimplstest.NewTestMessageID(seq)
	return m.WithTimeTick(tt).WithLastConfirmed(id).IntoImmutableMessage(id)
}

func e2ePrepareMsg(vc string, collID, fieldID, indexID, jobID int64, tt uint64, seq int64) message.ImmutableMessage {
	return e2eImm(message.NewPreparePKIndexBackfillMessageBuilderV2().
		WithVChannel(vc).
		WithHeader(&message.PreparePKIndexBackfillMessageHeader{
			DbId:         1,
			CollectionId: collID,
			FieldId:      fieldID,
			IndexId:      indexID,
			JobId:        jobID,
		}).
		WithBody(&message.PreparePKIndexBackfillMessageBody{}).
		MustBuildMutable(), tt, seq)
}

func e2eActivateMsg(vc string, collID, fieldID, indexID, jobID int64, tt uint64, seq int64) message.ImmutableMessage {
	return e2eImm(message.NewActivatePKIndexMessageBuilderV2().
		WithVChannel(vc).
		WithHeader(&message.ActivatePKIndexMessageHeader{
			DbId:         1,
			CollectionId: collID,
			FieldId:      fieldID,
			IndexId:      indexID,
			JobId:        jobID,
		}).
		WithBody(&message.ActivatePKIndexMessageBody{}).
		MustBuildMutable(), tt, seq)
}

func e2eInsertV2Msg(vc string, collID, partID int64, tt uint64, seq int64, pks ...int64) message.ImmutableMessage {
	rowIDs := make([]int64, len(pks))
	for i := range pks {
		rowIDs[i] = seq*1000 + int64(i)
	}
	return e2eImm(message.NewInsertMessageBuilderV2().
		WithVChannel(vc).
		WithHeader(&message.InsertMessageHeaderV2{
			CollectionId:  collID,
			Partitions:    []*message.PartitionSegmentAssignment{{PartitionId: partID, Rows: uint64(len(pks))}},
			SchemaVersion: proto.Int32(0),
		}).
		WithBody(&message.InsertMessageBody{
			Rows: &message.InsertRows{
				PrimaryKeys:    &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: pks}}},
				RowIdsEncoding: &message.InsertRows_RowIds{RowIds: &schemapb.LongArray{Data: rowIDs}},
			},
		}).
		MustBuildMutable(), tt, seq)
}

func e2eDeleteMsg(vc string, collID, partID int64, tt uint64, seq int64, pks ...int64) message.ImmutableMessage {
	return e2eImm(message.NewDeleteMessageBuilderV1().
		WithVChannel(vc).
		WithHeader(&message.DeleteMessageHeader{CollectionId: collID, Rows: uint64(len(pks))}).
		WithBody(&msgpb.DeleteRequest{
			CollectionID: collID,
			PartitionID:  partID,
			NumRows:      int64(len(pks)),
			PrimaryKeys:  &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: pks}}},
		}).
		MustBuildMutable(), tt, seq)
}

func e2eDropIndexMsg(vc string, collID int64, tt uint64, seq int64, indexIDs ...int64) message.ImmutableMessage {
	return e2eImm(message.NewDropIndexMessageBuilderV2().
		WithVChannel(vc).
		WithHeader(&message.DropIndexMessageHeader{
			CollectionId: collID,
			IndexIds:     indexIDs,
			IndexType:    common.KVIndexType,
		}).
		WithBody(&message.DropIndexMessageBody{}).
		MustBuildMutable(), tt, seq)
}

func e2eTimeTickMsg(tt uint64, seq int64) message.ImmutableMessage {
	return e2eImm(message.NewTimeTickMessageBuilderV1().
		WithHeader(&message.TimeTickMessageHeader{}).
		WithBody(&msgpb.TimeTickMsg{Base: &commonpb.MsgBase{MsgType: commonpb.MsgType_TimeTick, Timestamp: tt}}).
		WithAllVChannel().
		MustBuildMutable(), tt, seq)
}

func probeDeciderCompanionDeletes(t *testing.T, dec dedup.Decider, pks ...int64) []int64 {
	t.Helper()
	dpks := make([]dedup.PK, len(pks))
	for i, k := range pks {
		dpks[i] = dedup.Int64PK(k)
	}
	intent, err := dec.Decide(context.Background(), dedup.DecideRequest{
		Kind:         dedup.KindPut,
		PKs:          dpks,
		PartitionIDs: []int64{e2ePart1},
	})
	require.NoError(t, err)
	defer intent.NotAppended()
	out := make([]int64, 0, len(intent.CompanionDeletePKs()))
	for _, pk := range intent.CompanionDeletePKs() {
		out = append(out, pk.Int64())
	}
	slices.Sort(out)
	return out
}

// --- End-to-End Cross-Component Scenarios (a) through (f) ---

// Scenario (a): Clean non-empty StorageV3 collection (2 batches, L1 + partition-
// scoped V3 L0 deletes, plus clean (T_cut, T_activate] WAL inserts & deletes)
// completes end-to-end across DataCoord Controller + DataNode 3 Executors +
// ManifestManager.InstallBase + StreamingNode BackfillPrewarm + ActivatePKIndex,
// and promotes an active Index whose Decider tracks every surviving key.
func TestBackfillE2E_CleanStorageV3Collection(t *testing.T) {
	h := newE2EBackfillHarness(t, 1, 4)

	// Seg 1 (p1): [1..25], L1 delete PK 3.
	h.addV3Segment(1001, e2ePart1, seqRange(1, 25), []int64{3})
	// Seg 2 (p2): [26..50], L1 delete PK 30.
	h.addV3Segment(1002, e2ePart2, seqRange(26, 25), []int64{30})
	// V3 L0 delete scoped to p1: deletes PK 5 (in p1) and attempts PK 35 (in p2 -> must NOT delete!).
	h.addV3L0Segment(2001, e2ePart1, []int64{5, 35}, h.nextTT.Add(500))

	// Inject clean (T_cut, T_activate] WAL writes after PreparePKIndexBackfill:
	// - Insert new keys [51, 52] into p1
	// - Delete key 10 from p1
	// - Wrong-partition delete of key 40 from p1 (lives in p2 -> must survive!)
	h.onPrepared = func(h *e2eBackfillHarness) {
		h.wal.append(h.snRec, e2eInsertV2Msg(e2eVChannel, e2eCollID, e2ePart1, h.nextTS(), h.nextMsgSeq.Add(1), 51, 52))
		h.wal.append(h.snRec, e2eDeleteMsg(e2eVChannel, e2eCollID, e2ePart1, h.nextTS(), h.nextMsgSeq.Add(1), 10, 40))
		h.wal.append(h.snRec, e2eTimeTickMsg(h.nextTS(), h.nextMsgSeq.Add(1)))
	}

	require.NoError(t, h.ctrl.CreateBackfillJob(context.Background(), e2eCollID, e2eFieldID, e2eIndexID, "pk_idx"))
	job := h.driveToTerminal()

	require.Equal(t, pkindexpb.PKJobState_PK_JOB_STATE_COMPLETED, job.GetState(), "fail=%s", job.GetFailReason())
	require.Equal(t, int32(commonpb.IndexState_Finished), h.indexState.Load())
	require.Equal(t, int64(0), h.dvMgr.activeRefs.Load(), "all pinned DataViewRefs must be dereferenced on completion")
	require.True(t, h.dnCluster.observedScratchDeleted, "DataNode _unique scratch must be deleted immediately on terminal")
	require.GreaterOrEqual(t, len(h.sched.dispatched[taskcommon.PKScanSort]), 2, "must run >=2 ScanSort batches")
	require.GreaterOrEqual(t, len(h.sched.dispatched[taskcommon.PKPlanSplit]), 1, "must run PlanSplit")
	require.GreaterOrEqual(t, len(h.sched.dispatched[taskcommon.PKRangeMerge]), 2, "must run multi-reducer RangeMerge")

	// Verify manifest Version=1 was durably installed via ManifestManager.InstallBase.
	ptrs := h.manifestMgr.LoadPointers(context.Background(), []manifest.Target{{CollectionID: e2eCollID, IndexID: e2eIndexID, VChannel: e2eVChannel}})
	require.Len(t, ptrs, 1)
	require.NoError(t, ptrs[0].Err)
	require.NotNil(t, ptrs[0].Pointer)
	require.Equal(t, int64(1), ptrs[0].Pointer.GetVersion())

	// Verify promoted StreamingNode active Index Decider reflects exact surviving keys.
	dec, dt, err := h.snRec.Manager().Lookup(e2eVChannel)
	require.NoError(t, err)
	require.Equal(t, schemapb.DataType_Int64, dt)
	require.False(t, h.snRec.Manager().HasBackfillPin(e2eVChannel), "backfillPin must be cleared on promotion")

	// Present keys: 1 (R_base p1), 35 (R_base p2, untouched by p1 L0 delete),
	// 40 (R_base p2, untouched by p1 WAL delete), 51 (WAL prewarm window).
	// Absent keys: 3 (L1 deleted), 5 (p1 L0 deleted), 10 (p1 WAL deleted), 30 (L1 deleted), 999 (never inserted).
	gotPresent := probeDeciderCompanionDeletes(t, dec, 1, 3, 5, 10, 30, 35, 40, 51, 999)
	require.Equal(t, []int64{1, 35, 40, 51}, gotPresent)
}

// Scenario (b): Batch-internal duplicate PK -> PKScanSort fails fast with
// ErrDuplicatePrimaryKey (704), outer QueryTaskResponse.Status == Success,
// zero data mutation, staging cleaned, DataViewRef released, backfillPin cleared.
func TestBackfillE2E_BatchInternalDuplicatePK704(t *testing.T) {
	h := newE2EBackfillHarness(t, 2, 4)

	seg := h.addV3Segment(1001, e2ePart1, []int64{10, 20, 42, 30, 42, 50}, nil)
	origManifest := seg.GetManifestPath()

	require.NoError(t, h.ctrl.CreateBackfillJob(context.Background(), e2eCollID, e2eFieldID, e2eIndexID, "pk_idx"))
	job := h.driveToTerminal()

	require.Equal(t, pkindexpb.PKJobState_PK_JOB_STATE_FAILED, job.GetState())
	require.Equal(t, merr.Code(merr.ErrDuplicatePrimaryKey), job.GetFailCode())
	require.True(t, h.dnCluster.observedOuterOKOnFailed, "Hummer contract: outer QueryTaskResponse.Status must be Success on Failed(704)")
	require.Equal(t, int64(0), h.dvMgr.activeRefs.Load(), "DataViewRefs must be released on failure")
	require.True(t, h.droppedIdx.Load(), "CleanupOnFail must notify dropFailedPKIndex")
	require.False(t, h.snRec.Manager().HasBackfillPin(e2eVChannel), "backfillPin must be cleared on rollback")
	require.Equal(t, origManifest, h.segments[1001].GetManifestPath(), "zero data mutation on original segment")

	// No manifest pointer should have been installed.
	ptrs := h.manifestMgr.LoadPointers(context.Background(), []manifest.Target{{CollectionID: e2eCollID, IndexID: e2eIndexID, VChannel: e2eVChannel}})
	require.Nil(t, ptrs[0].Pointer)
}

// Scenario (c): Cross-batch duplicate PK across 2 clean StorageV3 batches ->
// PKScanSort passes on both batches, PKPlanSplit succeeds, PKRangeMerge fails
// fast with ErrDuplicatePrimaryKey (704) + clean rollback.
func TestBackfillE2E_CrossBatchDuplicatePK704(t *testing.T) {
	h := newE2EBackfillHarness(t, 1, 4)

	// Two internally clean segments sharing duplicate PK 15.
	h.addV3Segment(1001, e2ePart1, seqRange(1, 20), nil)
	seg2PKs := append([]int64{15}, seqRange(21, 19)...)
	h.addV3Segment(1002, e2ePart2, seg2PKs, nil)

	require.NoError(t, h.ctrl.CreateBackfillJob(context.Background(), e2eCollID, e2eFieldID, e2eIndexID, "pk_idx"))
	job := h.driveToTerminal()

	require.Equal(t, pkindexpb.PKJobState_PK_JOB_STATE_FAILED, job.GetState())
	require.Equal(t, merr.Code(merr.ErrDuplicatePrimaryKey), job.GetFailCode())
	require.GreaterOrEqual(t, len(h.sched.dispatched[taskcommon.PKScanSort]), 2)
	require.GreaterOrEqual(t, len(h.sched.dispatched[taskcommon.PKPlanSplit]), 1)
	require.GreaterOrEqual(t, len(h.sched.dispatched[taskcommon.PKRangeMerge]), 1)
	require.True(t, h.dnCluster.observedOuterOKOnFailed)
	require.Equal(t, int64(0), h.dvMgr.activeRefs.Load())
	require.False(t, h.snRec.Manager().HasBackfillPin(e2eVChannel))
}

// Scenario (d): (T_cut, T_activate] prewarm-window duplicate Insert -> R_base
// is clean and InstallBase succeeds, then real StreamingNode BackfillPrewarm
// replays a WAL Insert colliding with R_base key 7 -> fails fast with 704 +
// lossless rollback (backfillPin cleared, index dropped, DataViewRefs released,
// original segments untouched).
func TestBackfillE2E_PrewarmWindowDuplicatePK704Rollback(t *testing.T) {
	h := newE2EBackfillHarness(t, 1, 2)

	h.addV3Segment(1001, e2ePart1, seqRange(1, 20), nil)
	h.addV3Segment(1002, e2ePart2, seqRange(21, 20), nil)

	// Deterministically inject a duplicate Insert of PK 7 strictly after T_cut.
	h.onPrepared = func(h *e2eBackfillHarness) {
		h.wal.append(h.snRec, e2eInsertV2Msg(e2eVChannel, e2eCollID, e2ePart1, h.nextTS(), h.nextMsgSeq.Add(1), 7))
		h.wal.append(h.snRec, e2eTimeTickMsg(h.nextTS(), h.nextMsgSeq.Add(1)))
	}

	require.NoError(t, h.ctrl.CreateBackfillJob(context.Background(), e2eCollID, e2eFieldID, e2eIndexID, "pk_idx"))
	job := h.driveToTerminal()

	require.Equal(t, pkindexpb.PKJobState_PK_JOB_STATE_FAILED, job.GetState())
	require.Equal(t, merr.Code(merr.ErrDuplicatePrimaryKey), job.GetFailCode())
	require.True(t, h.droppedIdx.Load(), "CleanupOnFail must trigger dropFailedPKIndex")
	require.Equal(t, int64(0), h.dvMgr.activeRefs.Load(), "DataViewRefs must be released")
	require.False(t, h.snRec.Manager().HasBackfillPin(e2eVChannel), "backfillPin must be cleared on rollback")
	dec, _, err := h.snRec.Manager().Lookup(e2eVChannel)
	require.NoError(t, err)
	require.Nil(t, dec, "no active PKIndex may be promoted after prewarm duplicate")
}

// Scenario (e): Hummer fault injection against REAL DataNode Executor:
//  1. Empty-payload CreateTask rejected with ErrServiceInternal (NOT ErrParameterInvalid);
//  2. QueryTask returning taskcommon.Retry rotates attempt_task_id + output_sst_id
//     and exits old attempt cleanly via taskcommon.None before completing;
//  3. QueryTask returning Failed + empty Payload (Hummer restart after TaskStateFailed)
//     rotates attempt_task_id and re-derives structured ErrDuplicatePrimaryKey (704).
func TestBackfillE2E_HummerRetryAndEmptyPayloadRestart(t *testing.T) {
	t.Run("RetryRotationRecoversCleanJob", func(t *testing.T) {
		h := newE2EBackfillHarness(t, 1, 2)
		h.addV3Segment(1001, e2ePart1, seqRange(1, 20), nil)
		h.addV3Segment(1002, e2ePart2, seqRange(21, 20), nil)

		// Inject one Hummer taskcommon.Retry on the first completed PKScanSort.
		h.dnCluster.injectRetryOnce[taskcommon.PKScanSort] = true

		require.NoError(t, h.ctrl.CreateBackfillJob(context.Background(), e2eCollID, e2eFieldID, e2eIndexID, "pk_idx"))
		job := h.driveToTerminal()

		require.Equal(t, pkindexpb.PKJobState_PK_JOB_STATE_COMPLETED, job.GetState(), "fail=%s", job.GetFailReason())
		require.Equal(t, 1, h.dnCluster.retryInjectedCount)
		// 2 scan batches + 1 rotated attempt = 3 dispatched PKScanSort attempts.
		require.Equal(t, 3, len(h.sched.dispatched[taskcommon.PKScanSort]))
		// Every dispatched attempt_task_id must be distinct (Hummer C5).
		seen := make(map[int64]struct{})
		for _, id := range h.sched.dispatched[taskcommon.PKScanSort] {
			_, dup := seen[id]
			require.False(t, dup, "attempt_task_id %d reused across Hummer retry", id)
			seen[id] = struct{}{}
		}
	})

	t.Run("EmptyPayloadCreateTaskRejectedAsSystemError", func(t *testing.T) {
		h := newE2EBackfillHarness(t, 1, 2)
		// Mirrors Hummer reloadFromKV sending an empty Payload (nil/empty fields)
		// to DataNode CreateScanSort/CreatePlanSplit/CreateRangeMerge: must be
		// rejected with SystemError ErrServiceInternal (NEVER ErrParameterInvalid).
		for _, err := range []error{
			h.dnExec.CreateScanSort(context.Background(), e2eClusterID, &pkindexpb.PKScanSortRequest{}, 8, taskcommon.Resource{}),
			h.dnExec.CreatePlanSplit(context.Background(), e2eClusterID, &pkindexpb.PKPlanSplitRequest{}, 1, 1, taskcommon.Resource{}),
			h.dnExec.CreateRangeMerge(context.Background(), e2eClusterID, &pkindexpb.PKRangeMergeRequest{}, 8, taskcommon.Resource{}),
		} {
			require.Error(t, err)
			require.ErrorIs(t, err, merr.ErrServiceInternal)
			require.False(t, errors.Is(err, merr.ErrParameterInvalid))
		}
	})

	t.Run("EmptyFailedPayloadRestartRecovers704", func(t *testing.T) {
		h := newE2EBackfillHarness(t, 1, 2)
		h.addV3Segment(1001, e2ePart1, []int64{1, 2, 99, 3, 99}, nil)

		// Simulate Hummer restart stripping Payload after TaskStateFailed(704).
		h.dnCluster.injectEmptyFailedOnce[taskcommon.PKScanSort] = true

		require.NoError(t, h.ctrl.CreateBackfillJob(context.Background(), e2eCollID, e2eFieldID, e2eIndexID, "pk_idx"))
		job := h.driveToTerminal()

		require.Equal(t, pkindexpb.PKJobState_PK_JOB_STATE_FAILED, job.GetState())
		require.Equal(t, 1, h.dnCluster.emptyFailedInjectCount)
		require.Equal(t, merr.Code(merr.ErrDuplicatePrimaryKey), job.GetFailCode(),
			"controller must rotate attempt_task_id on empty-payload Failed and recover structured 704")
		require.Equal(t, 2, len(h.sched.dispatched[taskcommon.PKScanSort]))
	})
}

// Scenario (f): MERGING restart splitCache rebuild across REAL DataNode
// PKScanSort -> PKPlanSplit -> partial PKRangeMerge:
// Finish reducer 0, restart Controller (wiping pure-RAM splitCache), call
// Reload() to re-acquire DataViewRef, verify Controller runs 1 deterministic
// PlanSplit rebuild on real Coarse-SSTs and finishes ONLY the remaining
// reducers without re-running reducer 0, then completes InstallBase -> Prewarm -> Activate.
func TestBackfillE2E_MergingRestartSplitCacheRebuild(t *testing.T) {
	h := newE2EBackfillHarness(t, 1, 4)

	// 2 clean segments with wide key range so PlanSplit creates >= 2 reducers.
	h.addV3Segment(1001, e2ePart1, seqRange(1, 100), nil)
	h.addV3Segment(1002, e2ePart2, seqRange(101, 100), nil)

	// Pause scheduler after exactly 1 PKRangeMerge reducer completes.
	h.sched.pauseKind = taskcommon.PKRangeMerge
	h.sched.pauseAfterN = 1

	require.NoError(t, h.ctrl.CreateBackfillJob(context.Background(), e2eCollID, e2eFieldID, e2eIndexID, "pk_idx"))
	midJob := h.driveUntil(func(job *pkindexpb.PKUniqueJobMeta) bool {
		if job.GetState() != pkindexpb.PKJobState_PK_JOB_STATE_MERGING {
			return false
		}
		finished := 0
		total := 0
		for _, tm := range h.jobMeta.ListTasks(e2eIndexID, e2eVChannel) {
			if tm.GetKind() == pkindexpb.PKTaskKind_PK_TASK_KIND_RANGE_MERGE {
				total++
				if tm.GetState() == pkindexpb.PKTaskState_PK_TASK_STATE_FINISHED {
					finished++
				}
			}
		}
		return total >= 2 && finished >= 1 && finished < total
	})
	require.Equal(t, pkindexpb.PKJobState_PK_JOB_STATE_MERGING, midJob.GetState())

	// Record which reducer(s) finished before restart so we verify they are NOT
	// re-run after restart.
	preRestartFinished := make(map[string]int64)
	for _, tm := range h.jobMeta.ListTasks(e2eIndexID, e2eVChannel) {
		if tm.GetKind() == pkindexpb.PKTaskKind_PK_TASK_KIND_RANGE_MERGE &&
			tm.GetState() == pkindexpb.PKTaskState_PK_TASK_STATE_FINISHED {
			preRestartFinished[tm.GetLogicalId()] = tm.GetAttemptTaskId()
		}
	}
	require.NotEmpty(t, preRestartFinished)
	preSplitDispatches := len(h.sched.dispatched[taskcommon.PKPlanSplit])
	require.Equal(t, 1, preSplitDispatches)

	// Simulate DataCoord restart: close old Controller (releasing old dvRefs and
	// wiping RAM-only splitCache), create fresh scheduler + fresh Controller,
	// and call Reload() before resuming.
	h.ctrl.Close()
	h.ctrl = nil
	require.Equal(t, int64(0), h.dvMgr.activeRefs.Load(), "old Controller.Close must release old DataViewRefs")

	h.sched = newE2EGlobalScheduler()
	h.buildController(1, 4)
	require.NoError(t, h.ctrl.Reload(context.Background()))
	require.Equal(t, int64(1), h.dvMgr.activeRefs.Load(), "Reload() must immediately re-acquire pinned DataViewRef before GC")

	// Drive restarted Controller to completion.
	finalJob := h.driveToTerminal()
	require.Equal(t, pkindexpb.PKJobState_PK_JOB_STATE_COMPLETED, finalJob.GetState(), "fail=%s", finalJob.GetFailReason())

	// Restarted Controller must have re-run exactly 1 PlanSplit to rebuild
	// splitCache, and must NOT have re-run any already-finished RangeMerge reducer.
	require.Equal(t, 1, len(h.sched.dispatched[taskcommon.PKPlanSplit]), "restarted Controller must rebuild splitCache via 1 PlanSplit")
	for logicalID, origAttemptID := range preRestartFinished {
		tm := h.jobMeta.GetTask(e2eIndexID, logicalID)
		require.NotNil(t, tm)
		require.Equal(t, origAttemptID, tm.GetAttemptTaskId(),
			"already-finished RangeMerge reducer %s must NOT be reset or re-run on MERGING restart", logicalID)
	}

	// Verify active StreamingNode index contains keys across the entire range [1..200].
	dec, _, err := h.snRec.Manager().Lookup(e2eVChannel)
	require.NoError(t, err)
	require.Equal(t, []int64{1, 50, 100, 150, 200}, probeDeciderCompanionDeletes(t, dec, 1, 50, 100, 150, 200, 999))
}

func seqRange(start int64, count int) []int64 {
	out := make([]int64, count)
	for i := range out {
		out[i] = start + int64(i)
	}
	return out
}
