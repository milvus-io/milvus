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

package compaction

import (
	"context"
	"encoding/hex"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/shirou/gopsutil/v4/disk"

	"github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/lock"
)

type taskKey struct {
	clusterID string
	taskID    int64
}

// Executor runs the compaction tasks of this node. It owns the task
// directories under Config.LocalRoot: it creates them, and it deletes them
// when a task is dropped, deleted after its TTL, or found at start. A task
// reports Finished only after every output is uploaded. The executor deletes
// LocalRoot before its first task runs: nothing of this process has written
// there before, so that removes exactly the leftovers of an earlier process.
//
// Create returns at once. At most Config.Parallelism tasks run; the others
// wait for a free worker and stay InProgress. A waiting task holds a slot
// like a running one, which is what bounds the queue from the coordinator
// side.
//
// Call SetNodeID before the first Create, and Start, or the directories of
// finished tasks nobody queries are never deleted. Call Close after the RPC
// server stops.
type Executor struct {
	ctx      context.Context
	cancel   context.CancelFunc
	wg       sync.WaitGroup
	cfg      Config
	newStore StoreFactory
	sem      chan struct{}
	nodeID   string
	freeDisk func(path string) (uint64, error)
	now      func() time.Time

	// Lifecycle operations take taskLocks before mu. Execution never takes
	// taskLocks; waiting for t.done must not hold mu.
	taskLocks    *lock.KeyLock[taskKey]
	mu           sync.Mutex
	tasks        map[taskKey]*task
	closed       bool
	diskBudget   uint64
	diskReserved uint64
	// rootReady is true once prepareRoot has succeeded.
	rootReady bool
}

// New returns an executor. It does not touch the file system: the first Create
// prepares Config.LocalRoot. Call Start to run the deletion of unqueried
// terminal tasks.
func New(ctx context.Context, cfg Config, newStore StoreFactory) (*Executor, error) {
	if cfg.DiskMargin < 0 {
		mlog.Warn(ctx, "negative pkindex compaction disk margin, using zero", mlog.Int64("diskMargin", cfg.DiskMargin))
		cfg.DiskMargin = 0
	}
	if cfg.TerminalTaskTTL <= 0 {
		mlog.Warn(ctx, "pkindex compaction terminal task ttl is not positive, using one minute", mlog.Duration("ttl", cfg.TerminalTaskTTL))
		cfg.TerminalTaskTTL = time.Minute
	}
	ctx, cancel := context.WithCancel(ctx)
	return &Executor{
		ctx: ctx, cancel: cancel, cfg: cfg, newStore: newStore,
		sem:       make(chan struct{}, max(cfg.Parallelism, 1)),
		freeDisk:  freeDisk,
		now:       time.Now,
		tasks:     map[taskKey]*task{},
		taskLocks: lock.NewKeyLock[taskKey](),
	}, nil
}

func freeDisk(path string) (uint64, error) {
	usage, err := disk.Usage(path)
	if err != nil {
		return 0, err
	}
	return usage.Free, nil
}

// SetNodeID sets the node id label of the metrics.
func (e *Executor) SetNodeID(id int64) { e.nodeID = strconv.FormatInt(id, 10) }

// Start runs the deletion of unqueried terminal tasks until Close.
func (e *Executor) Start() {
	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		interval := max(e.cfg.TerminalTaskTTL/4, 10*time.Millisecond)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-e.ctx.Done():
				return
			case <-ticker.C:
				e.reap()
			}
		}
	}()
}

// Close cancels the tasks, waits for them and deletes every task directory.
// Create fails after Close. It is safe to call Close more than once.
func (e *Executor) Close() {
	e.mu.Lock()
	e.closed = true
	e.mu.Unlock()
	e.cancel()
	e.wg.Wait()
	e.mu.Lock()
	ids := make([]taskKey, 0, len(e.tasks))
	for id := range e.tasks {
		ids = append(ids, id)
	}
	e.mu.Unlock()
	for _, id := range ids {
		e.Drop(id.clusterID, id.taskID)
	}
}

// errInvalidRequest marks a malformed compaction request.
var errInvalidRequest = errors.New("invalid pkindex compaction request")

// Create starts a task. A transport retry for the same cluster, task ID and
// output ID range is idempotent and leaves the accepted attempt untouched. A
// request with a different output ID range replaces the earlier attempt: the
// coordinator dispatched it again with new output IDs. It returns an error
// marked pkindex.ErrUnavailable when the local disk has no room for the task
// or the executor is closed, so that the scheduler tries another node later; a
// malformed request returns an unmarked error.
func (e *Executor) Create(ctx context.Context, clusterID string, req *pkindexpb.CompactionRequest, slot int64, resource taskcommon.Resource) error {
	if len(req.GetInputs()) == 0 || req.GetOutputIdEnd() <= req.GetOutputIdBegin() || req.GetTargetFileSize() <= 0 || req.GetSstBasePath() == "" {
		return errors.Wrapf(errInvalidRequest, "task %d: %d inputs, output ids [%d, %d), target file size %d, base path %q",
			req.GetTaskId(), len(req.GetInputs()), req.GetOutputIdBegin(), req.GetOutputIdEnd(), req.GetTargetFileSize(), req.GetSstBasePath())
	}
	for _, pid := range req.GetDroppedPartitionIds() {
		if pid <= 0 || pid == common.AllPartitionsID {
			return errors.Wrapf(errInvalidRequest, "task %d: invalid dropped_partition_id %d", req.GetTaskId(), pid)
		}
	}
	if req.GetExpireBeforeUs() < 0 {
		return errors.Wrapf(errInvalidRequest, "task %d: expire_before_us must not be negative, got %d", req.GetTaskId(), req.GetExpireBeforeUs())
	}
	if slot <= 0 {
		slot = e.cfg.TaskSlot
	}
	var inputBytes int64
	for _, s := range req.GetInputs() {
		inputBytes += s.GetSize()
	}
	// Disk admission calls disk.Usage on LocalRoot, which must already exist.
	if err := e.prepareRoot(); err != nil {
		return err
	}
	key := taskKey{clusterID: clusterID, taskID: req.GetTaskId()}
	e.taskLocks.Lock(key)
	defer e.taskLocks.Unlock(key)
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return errors.Mark(errors.New("pkindex compaction executor is closed"), pkindex.ErrUnavailable)
	}
	if existing, ok := e.tasks[key]; ok && sameAttempt(existing.req, req) {
		existing.lastQueried.Store(e.now().UnixNano())
		e.mu.Unlock()
		return nil
	}
	e.mu.Unlock()
	if err := e.dropLocked(key); err != nil {
		return err
	}
	tctx, cancel := context.WithCancel(e.ctx)
	// Encode the cluster identity without path separators. The output ID begin
	// also keeps attempts of the same cluster/task apart.
	dir := filepath.Join(e.cfg.LocalRoot, hex.EncodeToString([]byte(clusterID))+"-"+strconv.FormatInt(req.GetTaskId(), 10)+"-"+strconv.FormatInt(req.GetOutputIdBegin(), 10))
	t := &task{key: key, slot: slot, resource: resource, req: req, dir: dir, cancel: cancel, done: make(chan struct{}), state: taskcommon.InProgress}
	t.lastQueried.Store(e.now().UnixNano())
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		cancel()
		return errors.Mark(errors.New("pkindex compaction executor is closed"), pkindex.ErrUnavailable)
	}
	diskBytes, err := e.reserveDiskLocked(inputBytes)
	if err != nil {
		e.mu.Unlock()
		cancel()
		return err
	}
	t.diskBytes = diskBytes
	e.tasks[key] = t
	e.mu.Unlock()
	e.updateRunning()

	mlog.Info(ctx, "pkindex compaction task accepted", mlog.String("clusterID", clusterID), mlog.FieldTaskID(req.GetTaskId()), mlog.FieldCollectionID(req.GetCollectionId()),
		mlog.FieldVChannel(req.GetVchannel()), mlog.Int("inputs", len(req.GetInputs())), mlog.Int64("inputBytes", inputBytes))
	go func() {
		defer close(t.done)
		defer cancel()
		start := time.Now()
		var outputs []*pkindexpb.SSTRef
		var err error
		select {
		case e.sem <- struct{}{}:
			var store Store
			store, err = e.newStore(tctx, req.GetStorageConfig())
			if err == nil {
				outputs, err = t.run(tctx, &timedStore{Store: store, timeout: transferTimeout})
			}
			<-e.sem
		case <-tctx.Done():
			err = tctx.Err()
		}
		if err != nil && tctx.Err() != nil {
			// A cancellation is never the fault of the request.
			err = errors.Mark(err, pkindex.ErrUnavailable)
		}
		t.setDone(outputs, err)
		e.updateRunning()
		if err != nil {
			mlog.Warn(tctx, "pkindex compaction task failed", mlog.FieldTaskID(req.GetTaskId()), mlog.Duration("elapsed", time.Since(start)), mlog.Err(err))
		} else {
			mlog.Info(tctx, "pkindex compaction task finished", mlog.FieldTaskID(req.GetTaskId()), mlog.Int("outputs", len(outputs)),
				mlog.Int64("entries", t.processed.Load()), mlog.Duration("elapsed", time.Since(start)))
		}
	}()
	return nil
}

// prepareRoot empties and creates Config.LocalRoot on the first successful
// call. A failure is not remembered, so the next Create tries again.
func (e *Executor) prepareRoot() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.rootReady {
		return nil
	}
	if err := os.RemoveAll(e.cfg.LocalRoot); err != nil {
		return pkindex.MarkIO(err, "clear %s", e.cfg.LocalRoot)
	}
	if err := os.MkdirAll(e.cfg.LocalRoot, 0o755); err != nil {
		return pkindex.MarkIO(err, "create %s", e.cfg.LocalRoot)
	}
	e.rootReady = true
	return nil
}

// reserveDiskLocked checks and books the estimated input/output disk peak.
// The caller holds mu through registration, so queued tasks reserve space too.
// A pool starts with the free disk minus one margin and keeps that budget until
// all its directories are removed. Subtracting full reservations from every
// fresh free-disk sample would count already-written task files twice.
// The additional instantaneous check rejects a task that cannot fit right now;
// neither check bounds other disk users or SST size-estimation errors.
func (e *Executor) reserveDiskLocked(inputBytes int64) (uint64, error) {
	free, err := e.freeDisk(e.cfg.LocalRoot)
	if err != nil {
		return 0, pkindex.MarkIO(err, "stat %s", e.cfg.LocalRoot)
	}
	need, margin := uint64(inputBytes)*2, uint64(e.cfg.DiskMargin)
	if free < margin || need > free-margin {
		return 0, errors.Mark(errors.Newf("free disk %d cannot fit %d compaction bytes plus margin %d", free, need, margin), pkindex.ErrUnavailable)
	}
	if e.diskReserved == 0 {
		e.diskBudget = free - margin
	}
	if need > e.diskBudget-e.diskReserved {
		return 0, errors.Mark(errors.Newf("disk budget %d has %d reserved, cannot reserve %d compaction bytes", e.diskBudget, e.diskReserved, need), pkindex.ErrUnavailable)
	}
	e.diskReserved += need
	return need, nil
}

// Query returns the state of a task and refreshes its TTL. ok is false when
// the task is not here. A failed task's reason is its error translated for
// the coordinator, and retriable tells whether another attempt may succeed.
func (e *Executor) Query(clusterID string, taskID int64) (state taskcommon.State, reason string, result *pkindexpb.CompactionResult, ok bool) {
	e.mu.Lock()
	t, ok := e.tasks[taskKey{clusterID: clusterID, taskID: taskID}]
	e.mu.Unlock()
	if !ok {
		return taskcommon.None, "", nil, false
	}
	t.lastQueried.Store(e.now().UnixNano())
	state, outputs, err := t.getState()
	result = &pkindexpb.CompactionResult{EntriesProcessed: t.processed.Load()}
	switch state {
	case taskcommon.Finished:
		result.Outputs = outputs
	case taskcommon.Failed:
		reason = pkindex.ToMerr(err).Error()
		result.Retriable = retriable(err)
	}
	return state, reason, result, true
}

// Drop cancels a task, waits for it and deletes its directory. The outputs
// already uploaded stay in object storage for the GC.
func (e *Executor) Drop(clusterID string, taskID int64) {
	key := taskKey{clusterID: clusterID, taskID: taskID}
	e.taskLocks.Lock(key)
	defer e.taskLocks.Unlock(key)
	_ = e.dropLocked(key)
}

// dropLocked requires taskLocks for key. Failed cleanup leaves the task
// tracked so a later Drop or the reaper can retry, and Create cannot reuse
// the directory before cleanup succeeds.
func (e *Executor) dropLocked(key taskKey) error {
	e.mu.Lock()
	t, ok := e.tasks[key]
	e.mu.Unlock()
	if !ok {
		return nil
	}
	t.cancel()
	// Keep the booking until execution and its deferred cleanup have ended.
	<-t.done
	if err := os.RemoveAll(t.dir); err != nil {
		mlog.Warn(e.ctx, "pkindex compaction task directory is not deleted", mlog.String("clusterID", key.clusterID), mlog.FieldTaskID(key.taskID), mlog.String("dir", t.dir), mlog.Err(err))
		return pkindex.MarkIO(err, "delete task directory %s", t.dir)
	}
	e.mu.Lock()
	delete(e.tasks, key)
	e.diskReserved -= t.diskBytes
	e.mu.Unlock()
	e.updateRunning()
	return nil
}

// Resource reports the coordinator prices of all accepted, unfinished tasks,
// including those waiting for Parallelism. Terminal tasks retain no booking.
func (e *Executor) Resource() taskcommon.Resource {
	e.mu.Lock()
	defer e.mu.Unlock()
	var used taskcommon.Resource
	for _, t := range e.tasks {
		if state, _, _ := t.getState(); state == taskcommon.InProgress {
			used = used.Add(t.resource)
		}
	}
	return used
}

// Slots is the sum of per-task slots held by running tasks.
func (e *Executor) Slots() int64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	var total int64
	for _, t := range e.tasks {
		if state, _, _ := t.getState(); state == taskcommon.InProgress {
			total += t.slot
		}
	}
	return total
}

func sameAttempt(a, b *pkindexpb.CompactionRequest) bool {
	return a.GetOutputIdBegin() == b.GetOutputIdBegin() && a.GetOutputIdEnd() == b.GetOutputIdEnd()
}

func (e *Executor) running() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	n := 0
	for _, t := range e.tasks {
		if state, _, _ := t.getState(); state == taskcommon.InProgress {
			n++
		}
	}
	return n
}

func (e *Executor) updateRunning() {
	metrics.DataNodePKIndexCompactionRunning.WithLabelValues(e.nodeID).Set(float64(e.running()))
}

// reap deletes the finished and failed tasks that no query touched for
// Config.TerminalTaskTTL. A coordinator that restarted does not know them;
// without this they would keep their directories for ever.
func (e *Executor) reap() {
	cutoff := e.now().Add(-e.cfg.TerminalTaskTTL).UnixNano()
	e.mu.Lock()
	var stale []*task
	for _, t := range e.tasks {
		if state, _, _ := t.getState(); state != taskcommon.InProgress && t.lastQueried.Load() < cutoff {
			stale = append(stale, t)
		}
	}
	e.mu.Unlock()
	for _, t := range stale {
		e.reapTask(t, cutoff)
	}
}

func (e *Executor) reapTask(t *task, cutoff int64) {
	id := t.key
	e.taskLocks.Lock(id)
	defer e.taskLocks.Unlock(id)
	e.mu.Lock()
	// A Create or Query may have replaced or refreshed this task since the
	// scan. Never let a stale candidate delete the new attempt.
	stale := e.tasks[id] == t && t.lastQueried.Load() < cutoff
	e.mu.Unlock()
	if stale {
		if err := e.dropLocked(id); err == nil {
			mlog.Info(e.ctx, "pkindex compaction task deleted: nobody queried it", mlog.String("clusterID", id.clusterID), mlog.FieldTaskID(id.taskID), mlog.Duration("ttl", e.cfg.TerminalTaskTTL))
		}
	}
}
