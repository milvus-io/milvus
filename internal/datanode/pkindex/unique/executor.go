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

package unique

import (
	"context"
	"encoding/hex"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/shirou/gopsutil/v4/disk"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/lock"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type taskKey struct {
	clusterID string
	taskID    int64
	taskType  taskcommon.Type
}

type task struct {
	key      taskKey
	runID    int64
	slot     int64
	resource taskcommon.Resource
	dir      string
	cancel   context.CancelFunc
	done     chan struct{}

	// Guarded by Executor.mu:
	diskBytes      uint64
	scratchCleaned bool

	mu     sync.Mutex
	state  taskcommon.State
	result proto.Message
	err    error

	processed   atomic.Int64
	lastQueried atomic.Int64
}

func (t *task) getState() (taskcommon.State, proto.Message, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.state, t.result, t.err
}

func (t *task) setDone(result proto.Message, err error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err != nil {
		t.state, t.result, t.err = taskcommon.Failed, nil, err
		return
	}
	t.state, t.result, t.err = taskcommon.Finished, result, nil
}

// Executor runs DataNode PKUniqueJob generic tasks (PKScanSort, PKPlanSplit,
// PKRangeMerge) with isolated local scratch (<localStorage.path>/pk_index/_unique),
// separate per-type worker pools, immediate scratch deletion on terminal state,
// and bounded TerminalTaskTTL eviction for Hummer pooled workers.
type Executor struct {
	ctx      context.Context
	cancel   context.CancelFunc
	wg       sync.WaitGroup
	cfg      Config
	newStore StoreFactory

	scanSem  chan struct{}
	splitSem chan struct{}
	mergeSem chan struct{}

	transferTimeout time.Duration
	readTimeout     time.Duration

	nodeID   string
	freeDisk func(path string) (uint64, error)
	now      func() time.Time

	// Lock ordering: taskLocks before mu. Execution never acquires taskLocks,
	// and waiting on <-t.done never holds mu.
	taskLocks    *lock.KeyLock[taskKey]
	mu           sync.Mutex
	tasks        map[taskKey]*task
	closed       bool
	diskBudget   uint64
	diskReserved uint64
	rootReady    bool
}

// New constructs a new PKUniqueJob task Executor without touching the local
// filesystem until the first task is accepted. Call SetNodeID before Create*
// and Start to run periodic terminal-task eviction.
func New(ctx context.Context, cfg Config, newStore StoreFactory) (*Executor, error) {
	if cfg.DiskMargin < 0 {
		mlog.Warn(ctx, "negative pkindex unique disk margin, using zero", mlog.Int64("diskMargin", cfg.DiskMargin))
		cfg.DiskMargin = 0
	}
	if cfg.TerminalTaskTTL <= 0 {
		mlog.Warn(ctx, "pkindex unique terminal task ttl is not positive, using five minutes", mlog.Duration("ttl", cfg.TerminalTaskTTL))
		cfg.TerminalTaskTTL = 5 * time.Minute
	}
	if cfg.DefaultScanSortSlot <= 0 {
		cfg.DefaultScanSortSlot = 8
	}
	if cfg.DefaultPlanSplitSlot <= 0 {
		cfg.DefaultPlanSplitSlot = 1
	}
	if cfg.DefaultRangeMergeSlot <= 0 {
		cfg.DefaultRangeMergeSlot = 8
	}
	ctx, cancel := context.WithCancel(ctx)
	return &Executor{
		ctx:             ctx,
		cancel:          cancel,
		cfg:             cfg,
		newStore:        newStore,
		scanSem:         make(chan struct{}, max(cfg.ScanSortParallelism, 1)),
		splitSem:        make(chan struct{}, max(cfg.PlanSplitParallelism, 1)),
		mergeSem:        make(chan struct{}, max(cfg.RangeMergeParallelism, 1)),
		transferTimeout: transferTimeout,
		readTimeout:     readRequestTimeout,
		freeDisk:        freeDisk,
		now:             time.Now,
		tasks:           make(map[taskKey]*task),
		taskLocks:       lock.NewKeyLock[taskKey](),
	}, nil
}

func freeDisk(path string) (uint64, error) {
	usage, err := disk.Usage(path)
	if err != nil {
		return 0, err
	}
	return usage.Free, nil
}

// SetNodeID sets the node_id label for Prometheus metrics.
func (e *Executor) SetNodeID(id int64) {
	e.nodeID = strconv.FormatInt(id, 10)
}

// Start launches the background reaper that evicts terminal task results older
// than Config.TerminalTaskTTL (bounding memory when Hummer omits DropTask).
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

// Close cancels all running tasks, waits for workers and reaper to exit, and
// removes all tracked task state. Safe to call more than once.
func (e *Executor) Close() {
	e.mu.Lock()
	e.closed = true
	e.mu.Unlock()
	e.cancel()
	e.wg.Wait()
	e.mu.Lock()
	keys := make([]taskKey, 0, len(e.tasks))
	for k := range e.tasks {
		keys = append(keys, k)
	}
	e.mu.Unlock()
	for _, k := range keys {
		e.Drop(k.clusterID, k.taskID, k.taskType)
	}
}

// CreateScanSort validates and accepts a PKScanSortTask for async execution.
func (e *Executor) CreateScanSort(ctx context.Context, clusterID string, req *pkindexpb.PKScanSortRequest, slot int64, resource taskcommon.Resource) error {
	if err := validateScanSortRequest(req); err != nil {
		return err
	}
	if slot <= 0 {
		slot = e.cfg.DefaultScanSortSlot
	}
	sortBudget := e.effectiveSortMemoryBudget(resource)
	needDisk := uint64(sortBudget)
	if req.GetCipherContext().GetEzId() > 0 && sortBudget > 0 {
		needDisk += uint64(pkindex.EstimateSSTEnvelopeOverhead(sortBudget))
	}
	return e.submitTask(ctx, taskSubmitSpec{
		key:           taskKey{clusterID: clusterID, taskID: req.GetTaskId(), taskType: taskcommon.PKScanSort},
		runID:         req.GetRunId(),
		slot:          slot,
		resource:      resource,
		needDisk:      needDisk,
		sem:           e.scanSem,
		storageConfig: req.GetStorageConfig(),
		collectionID:  req.GetCollectionId(),
		vchannel:      req.GetVchannel(),
		run: func(tctx context.Context, t *task, store Store, cm storage.ChunkManager) (proto.Message, error) {
			return runScanSort(tctx, req, t.dir, sortBudget, store, cm, &t.processed)
		},
	})
}

// CreatePlanSplit validates and accepts a PKPlanSplitTask for async execution.
func (e *Executor) CreatePlanSplit(ctx context.Context, clusterID string, req *pkindexpb.PKPlanSplitRequest, runID, slot int64, resource taskcommon.Resource) error {
	if err := validatePlanSplitRequest(req); err != nil {
		return err
	}
	if runID < 0 {
		return merr.WrapErrServiceInternalMsg("invalid PKPlanSplit run_id %d", runID)
	}
	if slot <= 0 {
		slot = e.cfg.DefaultPlanSplitSlot
	}
	return e.submitTask(ctx, taskSubmitSpec{
		key:           taskKey{clusterID: clusterID, taskID: req.GetTaskId(), taskType: taskcommon.PKPlanSplit},
		runID:         runID,
		slot:          slot,
		resource:      resource,
		needDisk:      0, // OpenReadable streams metadata only; zero local scratch writes.
		sem:           e.splitSem,
		storageConfig: req.GetStorageConfig(),
		collectionID:  req.GetCollectionId(),
		vchannel:      req.GetVchannel(),
		run: func(tctx context.Context, _ *task, store Store, _ storage.ChunkManager) (proto.Message, error) {
			return runPlanSplit(tctx, req, store)
		},
	})
}

// CreateRangeMerge validates and accepts a PKRangeMergeTask for async execution.
func (e *Executor) CreateRangeMerge(ctx context.Context, clusterID string, req *pkindexpb.PKRangeMergeRequest, slot int64, resource taskcommon.Resource) error {
	if err := validateRangeMergeRequest(req); err != nil {
		return err
	}
	if slot <= 0 {
		slot = e.cfg.DefaultRangeMergeSlot
	}
	// OpenReadable streams Coarse-SSTs without downloading inputs to disk;
	// local peak is at most two TargetFileSize output SSTs (active writer +
	// in-flight uploader) plus CMEK envelope overhead when encrypted.
	target := req.GetTargetFileSize()
	needDisk := uint64(target) * 2
	if req.GetCipherContext().GetEzId() > 0 && target > 0 {
		needDisk += uint64(target) + uint64(pkindex.EstimateSSTEnvelopeOverhead(target))
	}
	return e.submitTask(ctx, taskSubmitSpec{
		key:           taskKey{clusterID: clusterID, taskID: req.GetTaskId(), taskType: taskcommon.PKRangeMerge},
		runID:         req.GetRunId(),
		slot:          slot,
		resource:      resource,
		needDisk:      needDisk,
		sem:           e.mergeSem,
		storageConfig: req.GetStorageConfig(),
		collectionID:  req.GetCollectionId(),
		vchannel:      req.GetVchannel(),
		run: func(tctx context.Context, t *task, store Store, _ storage.ChunkManager) (proto.Message, error) {
			return runRangeMerge(tctx, req, t.dir, store, &t.processed)
		},
	})
}

type taskSubmitSpec struct {
	key           taskKey
	runID         int64
	slot          int64
	resource      taskcommon.Resource
	needDisk      uint64
	sem           chan struct{}
	storageConfig *indexpb.StorageConfig
	collectionID  int64
	vchannel      string
	run           func(ctx context.Context, t *task, store Store, cm storage.ChunkManager) (proto.Message, error)
}

func (e *Executor) submitTask(ctx context.Context, spec taskSubmitSpec) error {
	if err := e.prepareRoot(); err != nil {
		return err
	}
	e.taskLocks.Lock(spec.key)
	defer e.taskLocks.Unlock(spec.key)

	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return errors.Mark(errors.New("pkindex unique executor is closed"), pkindex.ErrUnavailable)
	}
	if existing, ok := e.tasks[spec.key]; ok && existing.runID == spec.runID {
		existing.lastQueried.Store(e.now().UnixNano())
		e.mu.Unlock()
		return nil
	}
	e.mu.Unlock()

	if err := e.dropLocked(spec.key); err != nil {
		return err
	}

	tctx, cancel := context.WithCancel(e.ctx)
	dir := e.taskDir(spec.key.clusterID, spec.key.taskID, spec.runID)
	t := &task{
		key:      spec.key,
		runID:    spec.runID,
		slot:     spec.slot,
		resource: spec.resource,
		dir:      dir,
		cancel:   cancel,
		done:     make(chan struct{}),
		state:    taskcommon.InProgress,
	}
	t.lastQueried.Store(e.now().UnixNano())

	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		cancel()
		return errors.Mark(errors.New("pkindex unique executor is closed"), pkindex.ErrUnavailable)
	}
	if spec.needDisk > 0 {
		if err := e.reserveDiskLocked(spec.needDisk); err != nil {
			e.mu.Unlock()
			cancel()
			return err
		}
		t.diskBytes = spec.needDisk
	}
	e.tasks[spec.key] = t
	e.mu.Unlock()
	e.updateRunning(spec.key.taskType)

	mlog.Info(ctx, "pkindex unique task accepted",
		mlog.String("clusterID", spec.key.clusterID),
		mlog.String("taskType", spec.key.taskType),
		mlog.FieldTaskID(spec.key.taskID),
		mlog.Int64("runID", spec.runID),
		mlog.FieldCollectionID(spec.collectionID),
		mlog.FieldVChannel(spec.vchannel))

	go func() {
		defer close(t.done)
		defer cancel()
		start := time.Now()
		var (
			res proto.Message
			err error
		)
		select {
		case spec.sem <- struct{}{}:
			var (
				store Store
				cm    storage.ChunkManager
			)
			store, cm, err = e.newStore(tctx, spec.storageConfig)
			if err == nil {
				res, err = spec.run(tctx, t, newTimedStore(store, e.transferTimeout, e.readTimeout), cm)
			}
			<-spec.sem
		case <-tctx.Done():
			err = tctx.Err()
		}
		if err != nil && tctx.Err() != nil && !errors.Is(err, merr.ErrDuplicatePrimaryKey) {
			err = errors.Mark(err, pkindex.ErrUnavailable)
		}
		// Immediately delete local scratch and release disk reservation BEFORE
		// publishing terminal state, so Hummer pooled workers never accumulate
		// local scratch even if DropTask is never forwarded.
		_ = e.cleanupScratch(t)
		t.setDone(res, err)
		e.updateRunning(spec.key.taskType)
		if err != nil {
			mlog.Warn(tctx, "pkindex unique task failed",
				mlog.String("taskType", spec.key.taskType),
				mlog.FieldTaskID(spec.key.taskID),
				mlog.Int64("runID", spec.runID),
				mlog.Duration("elapsed", time.Since(start)),
				mlog.Err(err))
		} else {
			mlog.Info(tctx, "pkindex unique task finished",
				mlog.String("taskType", spec.key.taskType),
				mlog.FieldTaskID(spec.key.taskID),
				mlog.Int64("runID", spec.runID),
				mlog.Int64("entries", t.processed.Load()),
				mlog.Duration("elapsed", time.Since(start)))
		}
	}()
	return nil
}

func (e *Executor) taskDir(clusterID string, taskID, runID int64) string {
	return filepath.Join(
		e.cfg.LocalRoot,
		hex.EncodeToString([]byte(clusterID))+"-"+strconv.FormatInt(taskID, 10)+"-"+strconv.FormatInt(runID, 10),
	)
}

func (e *Executor) effectiveSortMemoryBudget(resource taskcommon.Resource) int64 {
	budget := e.cfg.ScanSortMemoryBudget
	if budget <= 0 {
		budget = 512 << 20
	}
	if resource.Memory > 0 {
		capFromRes := max(resource.Memory/2, 64<<20)
		if budget > capFromRes {
			budget = capFromRes
		}
	}
	return budget
}

// prepareRoot empties and recreates Config.LocalRoot (<local>/pk_index/_unique)
// once before the first task runs. Never touches _compaction or _streaming.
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

func (e *Executor) reserveDiskLocked(need uint64) error {
	free, err := e.freeDisk(e.cfg.LocalRoot)
	if err != nil {
		return pkindex.MarkIO(err, "stat %s", e.cfg.LocalRoot)
	}
	margin := uint64(e.cfg.DiskMargin)
	if free < margin || need > free-margin {
		return errors.Mark(errors.Newf("free disk %d cannot fit %d pkindex unique bytes plus margin %d", free, need, margin), pkindex.ErrUnavailable)
	}
	if e.diskReserved == 0 {
		e.diskBudget = free - margin
	}
	if need > e.diskBudget-e.diskReserved {
		return errors.Mark(errors.Newf("disk budget %d has %d reserved, cannot reserve %d pkindex unique bytes", e.diskBudget, e.diskReserved, need), pkindex.ErrUnavailable)
	}
	e.diskReserved += need
	return nil
}

// cleanupScratch deletes t.dir and releases its disk reservation. Safe to call
// repeatedly; subsequent calls after a successful cleanup are no-ops.
func (e *Executor) cleanupScratch(t *task) error {
	e.mu.Lock()
	alreadyCleaned := t.scratchCleaned
	e.mu.Unlock()
	if alreadyCleaned {
		return nil
	}
	if t.dir != "" {
		if err := os.RemoveAll(t.dir); err != nil {
			mlog.Warn(e.ctx, "pkindex unique task scratch directory is not deleted",
				mlog.String("clusterID", t.key.clusterID),
				mlog.String("taskType", t.key.taskType),
				mlog.FieldTaskID(t.key.taskID),
				mlog.String("dir", t.dir),
				mlog.Err(err))
			return pkindex.MarkIO(err, "delete task scratch directory %s", t.dir)
		}
	}
	e.mu.Lock()
	if !t.scratchCleaned {
		e.diskReserved -= t.diskBytes
		t.diskBytes = 0
		t.scratchCleaned = true
	}
	e.mu.Unlock()
	return nil
}

// QueryScanSort returns the state and typed result for a PKScanSort task.
// When state == Failed, result.Status carries the inner typed merr status
// (e.g. code 113 for ErrDuplicatePrimaryKey).
func (e *Executor) QueryScanSort(clusterID string, taskID int64) (taskcommon.State, string, *pkindexpb.PKScanSortResult, bool) {
	t, ok := e.lookupAndTouch(taskKey{clusterID: clusterID, taskID: taskID, taskType: taskcommon.PKScanSort})
	if !ok {
		return taskcommon.None, "", nil, false
	}
	state, rawRes, err := t.getState()
	switch state {
	case taskcommon.Finished:
		res, ok := rawRes.(*pkindexpb.PKScanSortResult)
		if !ok || res == nil {
			res = &pkindexpb.PKScanSortResult{}
		} else {
			res = proto.Clone(res).(*pkindexpb.PKScanSortResult)
		}
		res.Status = merr.Success()
		return state, "", res, true
	case taskcommon.Failed:
		merrErr := pkindex.ToMerr(err)
		return state, merrErr.Error(), &pkindexpb.PKScanSortResult{
			Status:           merr.Status(merrErr),
			Retriable:        isTaskRetriable(err),
			EntriesProcessed: t.processed.Load(),
		}, true
	default:
		return state, "", &pkindexpb.PKScanSortResult{
			Status:           merr.Success(),
			EntriesProcessed: t.processed.Load(),
		}, true
	}
}

// QueryPlanSplit returns the state and typed result for a PKPlanSplit task.
func (e *Executor) QueryPlanSplit(clusterID string, taskID int64) (taskcommon.State, string, *pkindexpb.PKPlanSplitResult, bool) {
	t, ok := e.lookupAndTouch(taskKey{clusterID: clusterID, taskID: taskID, taskType: taskcommon.PKPlanSplit})
	if !ok {
		return taskcommon.None, "", nil, false
	}
	state, rawRes, err := t.getState()
	switch state {
	case taskcommon.Finished:
		res, ok := rawRes.(*pkindexpb.PKPlanSplitResult)
		if !ok || res == nil {
			res = &pkindexpb.PKPlanSplitResult{}
		} else {
			res = proto.Clone(res).(*pkindexpb.PKPlanSplitResult)
		}
		res.Status = merr.Success()
		return state, "", res, true
	case taskcommon.Failed:
		merrErr := pkindex.ToMerr(err)
		return state, merrErr.Error(), &pkindexpb.PKPlanSplitResult{
			Status:    merr.Status(merrErr),
			Retriable: isTaskRetriable(err),
		}, true
	default:
		return state, "", &pkindexpb.PKPlanSplitResult{
			Status: merr.Success(),
		}, true
	}
}

// QueryRangeMerge returns the state and typed result for a PKRangeMerge task.
// When state == Failed, result.Status carries the inner typed merr status
// (e.g. code 113 for ErrDuplicatePrimaryKey).
func (e *Executor) QueryRangeMerge(clusterID string, taskID int64) (taskcommon.State, string, *pkindexpb.PKRangeMergeResult, bool) {
	t, ok := e.lookupAndTouch(taskKey{clusterID: clusterID, taskID: taskID, taskType: taskcommon.PKRangeMerge})
	if !ok {
		return taskcommon.None, "", nil, false
	}
	state, rawRes, err := t.getState()
	switch state {
	case taskcommon.Finished:
		res, ok := rawRes.(*pkindexpb.PKRangeMergeResult)
		if !ok || res == nil {
			res = &pkindexpb.PKRangeMergeResult{}
		} else {
			res = proto.Clone(res).(*pkindexpb.PKRangeMergeResult)
		}
		res.Status = merr.Success()
		return state, "", res, true
	case taskcommon.Failed:
		merrErr := pkindex.ToMerr(err)
		return state, merrErr.Error(), &pkindexpb.PKRangeMergeResult{
			Status:           merr.Status(merrErr),
			Retriable:        isTaskRetriable(err),
			EntriesProcessed: t.processed.Load(),
		}, true
	default:
		return state, "", &pkindexpb.PKRangeMergeResult{
			Status:           merr.Success(),
			EntriesProcessed: t.processed.Load(),
		}, true
	}
}

func (e *Executor) lookupAndTouch(key taskKey) (*task, bool) {
	e.mu.Lock()
	t, ok := e.tasks[key]
	e.mu.Unlock()
	if !ok {
		return nil, false
	}
	t.lastQueried.Store(e.now().UnixNano())
	return t, true
}

// Drop cancels a task, waits for it to finish, cleans any remaining scratch,
// and removes its in-memory entry.
func (e *Executor) Drop(clusterID string, taskID int64, taskType taskcommon.Type) {
	key := taskKey{clusterID: clusterID, taskID: taskID, taskType: taskType}
	e.taskLocks.Lock(key)
	defer e.taskLocks.Unlock(key)
	_ = e.dropLocked(key)
}

func (e *Executor) dropLocked(key taskKey) error {
	e.mu.Lock()
	t, ok := e.tasks[key]
	e.mu.Unlock()
	if !ok {
		return nil
	}
	t.cancel()
	<-t.done
	if err := e.cleanupScratch(t); err != nil {
		return err
	}
	e.mu.Lock()
	delete(e.tasks, key)
	e.mu.Unlock()
	e.updateRunning(key.taskType)
	return nil
}

// Slots returns the total slot booking of all InProgress tasks. Terminal tasks
// hold zero slots.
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

// Resource returns the combined resource booking of all InProgress tasks.
// Terminal tasks hold zero resources.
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

// DiskReserved returns the currently reserved local scratch disk bytes.
func (e *Executor) DiskReserved() uint64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.diskReserved
}

func (e *Executor) runningByType(taskType taskcommon.Type) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	n := 0
	for _, t := range e.tasks {
		if t.key.taskType != taskType {
			continue
		}
		if state, _, _ := t.getState(); state == taskcommon.InProgress {
			n++
		}
	}
	return n
}

func (e *Executor) updateRunning(taskType taskcommon.Type) {
	metrics.DataNodePKUniqueTaskRunning.WithLabelValues(e.nodeID, taskType).Set(float64(e.runningByType(taskType)))
}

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
	key := t.key
	e.taskLocks.Lock(key)
	defer e.taskLocks.Unlock(key)
	e.mu.Lock()
	stale := e.tasks[key] == t && t.lastQueried.Load() < cutoff
	e.mu.Unlock()
	if stale {
		if err := e.dropLocked(key); err == nil {
			mlog.Info(e.ctx, "pkindex unique terminal task evicted after ttl",
				mlog.String("clusterID", key.clusterID),
				mlog.String("taskType", key.taskType),
				mlog.FieldTaskID(key.taskID),
				mlog.Duration("ttl", e.cfg.TerminalTaskTTL))
		}
	}
}

// isTaskRetriable reports whether another attempt (potentially on another
// worker) may succeed. Deterministic domain failures (ErrDuplicatePrimaryKey,
// corruption, unsupported storage version, malformed protocol, permanent IO)
// are strictly non-retriable.
func isTaskRetriable(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, merr.ErrDuplicatePrimaryKey) ||
		errors.Is(err, pkindex.ErrCorrupted) ||
		errors.Is(err, merr.ErrDataIntegrity) ||
		errors.Is(err, merr.ErrOperationNotSupported) ||
		errors.Is(err, merr.ErrServiceInternal) ||
		errors.Is(err, merr.ErrServiceUnimplemented) ||
		errors.Is(err, merr.ErrParameterInvalid) ||
		errors.Is(err, merr.ErrParameterMissing) ||
		errors.Is(err, objectstorage.ErrLoonPermanent) ||
		merr.IsNonRetryableErr(err) {
		return false
	}
	if errors.Is(err, pkindex.ErrUnavailable) ||
		errors.Is(err, pkindex.ErrIO) ||
		errors.Is(err, objectstorage.ErrLoonTransient) ||
		errors.Is(err, merr.ErrIoTooManyRequests) ||
		errors.Is(err, merr.ErrIoUnexpectEOF) ||
		errors.Is(err, merr.ErrServiceUnavailable) ||
		errors.Is(err, merr.ErrServiceNotReady) ||
		merr.IsRetryableErr(err) ||
		merr.IsCanceledOrTimeout(err) {
		return true
	}
	return false
}
