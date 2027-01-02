// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package packed

/*
#cgo pkg-config: milvus_core milvus-storage
#include <stdlib.h>
#include "milvus-storage/ffi_c.h"
extern int32_t milvusManifestSubmit(void*, LoonAsyncTask, void*);
extern void milvusManifestOpenDone(uintptr_t, LoonFFIResult, LoonTransactionHandle);
extern void milvusManifestCommitDone(uintptr_t, LoonFFIResult, int32_t, int64_t, int64_t);
static inline void milvusRunManifestTask(LoonAsyncTask task, void* data) { task(data); }
// Returning the callbacks with the FFI's callback types, instead of casting
// them in Go, lets the C compiler reject a callback whose signature drifts.
static inline LoonTransactionOpenCallback milvusManifestOpenCallback(void) { return milvusManifestOpenDone; }
static inline LoonTransactionCommitCallback milvusManifestCommitCallback(void) { return milvusManifestCommitDone; }
*/
import "C"

import (
	"context"
	"runtime/cgo"
	"slices"
	"strconv"
	"sync"
	"time"
	"unsafe"

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type manifestTask struct {
	run  C.LoonAsyncTask
	data unsafe.Pointer
}

// ManifestIOContext belongs to a coordinator, not the process. Admission waits
// in Go; native tasks and callbacks use a bounded, caller-owned Go executor.
// Close drains callers, then native callbacks, then workers, in that order.
// Constructing a context is cheap: native resources are acquired on first use.
type ManifestIOContext struct {
	mu        sync.Mutex
	closeOnce sync.Once
	callers   sync.WaitGroup
	stopping  context.Context
	stop      context.CancelFunc
	closed    bool
	once      sync.Once
	initErr   error
	native    C.LoonAsyncContextHandle
	token     cgo.Handle
	executor  unsafe.Pointer
	tasks     chan manifestTask
	workers   sync.WaitGroup
	slots     chan struct{}
	// Timed reads own the process permit from admission through the open
	// callback. The executor mode is fixed before any workers start.
	readTimeout time.Duration
	// taskMu protects demand accounting, including tasks executing native code.
	// Workers grow to meet demand and remain available until Close joins them.
	taskMu       sync.Mutex
	workerCount  int
	pendingTasks int
}

func NewManifestIOContext(concurrency int) *ManifestIOContext {
	stopping, stop := context.WithCancel(context.Background())
	return &ManifestIOContext{slots: make(chan struct{}, max(1, concurrency)), stopping: stopping, stop: stop}
}

// NewManifestReadIOContext gives each GetManifest*Async open its own timeout
// after local and process admission. A positive timeout restricts this executor
// to reads that wait for completion. A zero timeout keeps the default mode.
func NewManifestReadIOContext(concurrency int, timeout time.Duration) *ManifestIOContext {
	io := NewManifestIOContext(concurrency)
	io.readTimeout = timeout
	return io
}

func (io *ManifestIOContext) init() {
	io.executor = C.malloc(C.size_t(unsafe.Sizeof(C.uintptr_t(0))))
	if io.executor == nil {
		io.initErr = merr.Wrap(merr.ErrServiceResourceInsufficient, "allocate manifest executor")
		return
	}
	io.token = cgo.NewHandle(io)
	*(*C.uintptr_t)(io.executor) = C.uintptr_t(io.token)
	io.tasks = make(chan manifestTask, 2*cap(io.slots))
	descriptor := C.LoonAsyncExecutor{context: io.executor, submit: (C.LoonAsyncSubmit)(C.milvusManifestSubmit)}
	io.initErr = HandleLoonFFIResult(C.loon_async_context_create(&descriptor, &io.native))
	if io.initErr != nil {
		io.initErr = merr.WrapErrStorage(io.initErr, "create manifest IO context")
		io.token.Delete()
		C.free(io.executor)
		io.executor = nil
		return
	}
}

func (io *ManifestIOContext) runWorker() {
	defer io.workers.Done()
	for task := range io.tasks {
		// Timed reads already hold a permit. Acquiring it twice would
		// deadlock even a single read with a one-slot process budget.
		if io.readTimeout <= 0 {
			acquireManifestFFI(context.Background())
		}
		C.milvusRunManifestTask(task.run, task.data)
		if io.readTimeout <= 0 {
			releaseManifestFFI()
		}
		io.taskMu.Lock()
		io.pendingTasks--
		io.taskMu.Unlock()
	}
}

// Callback submissions and commits require worker-owned admission.
func (io *ManifestIOContext) acquire(ctx context.Context) error {
	if io.readTimeout > 0 {
		return merr.WrapErrServiceInternalMsg("timed manifest reader only supports GetManifest reads")
	}
	return io.acquireLocal(ctx)
}

// Admission registers callers before waiting. Closing wakes queued callers and
// waits for active transactions without holding a lock across native callbacks.
func (io *ManifestIOContext) acquireLocal(ctx context.Context) error {
	io.mu.Lock()
	if io.closed {
		io.mu.Unlock()
		return merr.WrapErrServiceUnavailable("manifest IO context is closed")
	}
	io.callers.Add(1)
	io.mu.Unlock()
	select {
	case io.slots <- struct{}{}:
	case <-ctx.Done():
		io.callers.Done()
		return ctx.Err()
	case <-io.stopping.Done():
		io.callers.Done()
		return merr.WrapErrServiceUnavailable("manifest IO context is closed")
	}
	if err := ctx.Err(); err != nil {
		io.release()
		return err
	}
	select {
	case <-io.stopping.Done():
		io.release()
		return merr.WrapErrServiceUnavailable("manifest IO context is closed")
	default:
	}
	io.once.Do(io.init)
	if io.initErr != nil {
		io.release()
		return io.initErr
	}
	return nil
}

// Close can cancel a queued reader, but must drain a submitted native open.
// Keep the admission context separate so closing never cancels accepted I/O.
func (io *ManifestIOContext) acquireReadFFI(ctx context.Context) error {
	waitCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(io.stopping, cancel)
	defer stop()
	err := acquireManifestFFI(waitCtx)
	if io.stopping.Err() != nil {
		if err == nil {
			releaseManifestFFI()
		}
		return merr.WrapErrServiceUnavailable("manifest IO context is closed")
	}
	return err
}

func (io *ManifestIOContext) release() {
	<-io.slots
	io.callers.Done()
}

func (io *ManifestIOContext) Close() {
	io.closeOnce.Do(func() {
		io.mu.Lock()
		io.closed = true
		io.stop()
		io.mu.Unlock()
		io.callers.Wait()
		if io.native == nil {
			return
		}
		C.loon_async_context_destroy(io.native)
		close(io.tasks)
		io.workers.Wait()
		io.token.Delete()
		C.free(io.executor)
		io.native = nil
	})
}

//export milvusManifestSubmit
func milvusManifestSubmit(executor unsafe.Pointer, task C.LoonAsyncTask, data unsafe.Pointer) C.int32_t {
	io := cgo.Handle(*(*C.uintptr_t)(executor)).Value().(*ManifestIOContext)
	io.taskMu.Lock()
	defer io.taskMu.Unlock()
	select {
	case io.tasks <- manifestTask{task, data}:
		io.pendingTasks++
		if io.pendingTasks > io.workerCount && io.workerCount < cap(io.slots) {
			io.workerCount++
			io.workers.Add(1)
			go io.runWorker()
		}
		return 0
	default:
		return 1 // Native admission rolls back; never retain or execute this task.
	}
}

type manifestOpenResult struct {
	transaction C.LoonTransactionHandle
	err         error
}

//export milvusManifestOpenDone
func milvusManifestOpenDone(token C.uintptr_t, result C.LoonFFIResult, txn C.LoonTransactionHandle) {
	h := cgo.Handle(token)
	complete := h.Value().(func(manifestOpenResult))
	value := manifestOpenResult{txn, handleManifestAsyncResult(result)}
	h.Delete()
	complete(value)
}

// ManifestCommitOutcome is independent of the underlying error's retryability.
type ManifestCommitOutcome int32

const (
	ManifestNotCommitted  ManifestCommitOutcome = C.LOON_COMMIT_NOT_COMMITTED
	ManifestCommitted     ManifestCommitOutcome = C.LOON_COMMIT_COMMITTED
	ManifestCommitUnknown ManifestCommitOutcome = C.LOON_COMMIT_UNKNOWN
)

// ManifestCommitError preserves UNKNOWN through wrapping. Callers must not
// replay the consumed transaction; a coordinator may rebuild a new transaction
// from its still-published pointer under the segment lock.
type ManifestCommitError struct {
	Outcome ManifestCommitOutcome
	Err     error
}

func (e *ManifestCommitError) Error() string {
	if e.Outcome == ManifestCommitUnknown {
		return "manifest commit outcome unknown: " + e.Err.Error()
	}
	return e.Err.Error()
}
func (e *ManifestCommitError) Unwrap() error { return e.Err }

type manifestCommitResult struct {
	outcome ManifestCommitOutcome
	version int64
	// size is the byte size of the manifest object the commit wrote, -1 unless
	// committed.
	size int64
	err  error
}

//export milvusManifestCommitDone
func milvusManifestCommitDone(token C.uintptr_t, result C.LoonFFIResult, outcome C.int32_t, version C.int64_t, size C.int64_t) {
	h := cgo.Handle(token)
	complete := h.Value().(func(manifestCommitResult))
	value := manifestCommitResult{ManifestCommitOutcome(outcome), int64(version), int64(size), handleManifestAsyncResult(result)}
	h.Delete()
	complete(value)
}

// Async queue exhaustion and deadline codes are outside the native ExtendStatus
// table used by HandleLoonFFIResult. Both are transient, and their producers
// guarantee that the operation has not started execution.
func handleManifestAsyncResult(result C.LoonFFIResult) error {
	if result.err_code == C.loon_errcode_async_overloaded || result.err_code == C.loon_errcode_async_deadline {
		defer C.loon_ffi_free_result(&result)
		return merr.Wrapf(ErrLoonTransient, "manifest async operation did not start (code=%d): %s", int(result.err_code), C.GoString(result.message))
	}
	return HandleLoonFFIResult(result)
}

func manifestAsyncHandle(ctx context.Context) C.LoonAsyncHandle {
	timeout := 30 * time.Second
	if deadline, ok := ctx.Deadline(); ok {
		timeout = min(time.Until(deadline), 24*time.Hour)
	}
	return C.LoonAsyncHandle{timeout_ms: C.uint64_t(max(1, timeout.Milliseconds()))}
}

// submitOpen opens the revision manifest names, passing the manifest size it
// records like openTransaction does: loon then reads the manifest without first
// asking storage for its size, and a size that does not match the manifest
// object fails the open. loon treats a non-positive size as unknown and ignores
// it for ManifestEarliest and ManifestLatest.
//
// submitOpen never waits for I/O or callback completion. The short mutex only
// serializes access to the caller-owned handle: callback/cancellation may race
// submission, but the executor's submit hook never runs a task inline or waits.
func (io *ManifestIOContext) submitOpen(ctx context.Context, manifest ManifestJSON, config *indexpb.StorageConfig, resolver C.int32_t, complete func(manifestOpenResult)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	properties, err := MakePropertiesFromStorageConfig(config, nil)
	if err != nil {
		return err
	}
	defer C.loon_properties_free(properties)
	cBase := C.CString(manifest.BasePath)
	defer C.free(unsafe.Pointer(cBase))

	var mu sync.Mutex
	operation := manifestAsyncHandle(ctx)
	var stopCancel func() bool
	token := cgo.NewHandle(func(result manifestOpenResult) {
		mu.Lock()
		stopCancel()
		C.loon_async_release(&operation)
		mu.Unlock()
		if err := ctx.Err(); err != nil {
			if result.transaction != 0 {
				C.loon_transaction_destroy(result.transaction)
			}
			result = manifestOpenResult{err: err}
		} else if result.err != nil {
			result.err = merr.WrapErrStorage(result.err, "async manifest open")
		}
		complete(result)
	})
	mu.Lock()
	res := C.loon_transaction_open_async(io.native, cBase, properties, C.int64_t(manifest.ManifestVersion),
		C.int64_t(manifest.Size), resolver, getRetryLimit(), C.milvusManifestOpenCallback(), C.uintptr_t(token), &operation)
	if err := handleManifestAsyncResult(res); err != nil {
		mu.Unlock()
		token.Delete() // Rejected submissions never invoke a callback.
		return merr.WrapErrStorage(err, "async manifest open")
	}
	stopCancel = context.AfterFunc(ctx, func() {
		mu.Lock()
		C.loon_async_cancel(&operation)
		mu.Unlock()
	})
	mu.Unlock()
	return nil
}

func (io *ManifestIOContext) open(ctx context.Context, manifest ManifestJSON, config *indexpb.StorageConfig, resolver C.int32_t) (C.LoonTransactionHandle, error) {
	done := make(chan manifestOpenResult, 1)
	if err := io.submitOpen(ctx, manifest, config, resolver, func(result manifestOpenResult) { done <- result }); err != nil {
		return 0, err
	}
	result := <-done // Cancellation also drains the terminal callback.
	return result.transaction, result.err
}

// SubmitManifestIndexInfos waits only for admission, then loads and projects the
// manifest on the same executor that delivers the native callback. An accepted
// read calls complete exactly once, possibly before this function returns; a
// rejected read returns an error without calling complete. The callback must not
// block, submit more work, or close its own IO context. Close drains callbacks.
func SubmitManifestIndexInfos(ctx context.Context, io *ManifestIOContext, manifestPath string, config *indexpb.StorageConfig, complete func([]ManifestIndexInfo, error)) error {
	return submitManifestProjection(ctx, io, manifestPath, config, manifestIndexInfos, complete)
}

// ManifestSnapshotMeta contains the file inventories omitted by an inline snapshot.
type ManifestSnapshotMeta struct {
	Indexes        []ManifestIndexInfo
	TextIndexStats map[int64]*datapb.TextIndexStats
	JSONKeyStats   map[int64]*datapb.JsonKeyStats
}

// SubmitManifestSnapshotMeta reads the pinned revision once for both projections.
func SubmitManifestSnapshotMeta(ctx context.Context, io *ManifestIOContext, manifestPath string, config *indexpb.StorageConfig, complete func(ManifestSnapshotMeta, error)) error {
	return submitManifestProjection(ctx, io, manifestPath, config, snapshotManifestMeta, complete)
}

func snapshotManifestMeta(manifest *C.LoonManifest, manifestPath string) (ManifestSnapshotMeta, error) {
	indexes, err := manifestIndexInfos(manifest, manifestPath)
	if err != nil {
		return ManifestSnapshotMeta{}, err
	}
	text, json, err := snapshotManifestStats(manifest, manifestPath)
	if err != nil {
		return ManifestSnapshotMeta{}, err
	}
	return ManifestSnapshotMeta{Indexes: indexes, TextIndexStats: text, JSONKeyStats: json}, nil
}

func snapshotManifestStats(manifest *C.LoonManifest, manifestPath string) (map[int64]*datapb.TextIndexStats, map[int64]*datapb.JsonKeyStats, error) {
	stats, err := decodeManifestStats(manifest, manifestPath)
	if err != nil {
		return nil, nil, err
	}
	text, json := resolveManifestStatsPlaceholders(manifestPath, stats)
	// The copy worker maps complete text object keys to the target segment.
	// Query-side basenames lose the attempt directory of unified text files.
	for field, info := range text {
		info.Files = stats["text_index."+strconv.FormatInt(field, 10)].Paths
	}
	return text, json, nil
}

func submitManifestProjection[T any](ctx context.Context, io *ManifestIOContext, manifestPath string, config *indexpb.StorageConfig,
	project func(*C.LoonManifest, string) (T, error), complete func(T, error),
) error {
	manifest, err := ParseManifestPath(manifestPath)
	if err != nil {
		return err
	}
	if err := io.acquire(ctx); err != nil {
		return err
	}
	err = io.submitOpen(ctx, manifest, config, C.LOON_TRANSACTION_RESOLVE_FAIL, func(result manifestOpenResult) {
		defer io.release()
		if result.err != nil {
			var zero T
			complete(zero, result.err)
			return
		}
		defer C.loon_transaction_destroy(result.transaction)
		native, err := transactionManifest(result.transaction)
		if err != nil {
			var zero T
			complete(zero, err)
			return
		}
		defer C.loon_manifest_destroy(native)
		entries, err := project(native, manifestPath)
		complete(entries, err)
	})
	if err != nil {
		io.release()
	}
	return err
}

// submitCommit transfers completion to the executor without waiting for the
// native callback. Like submitOpen, it serializes access to the caller-owned
// handle even when completion races the return from submission.
func (io *ManifestIOContext) submitCommit(ctx context.Context, txn C.LoonTransactionHandle, complete func(manifestCommitResult)) error {
	if err := ctx.Err(); err != nil {
		return &ManifestCommitError{ManifestNotCommitted, err}
	}
	var mu sync.Mutex
	operation := manifestAsyncHandle(ctx)
	var stopCancel func() bool
	token := cgo.NewHandle(func(result manifestCommitResult) {
		mu.Lock()
		stopCancel()
		C.loon_async_release(&operation)
		mu.Unlock()
		complete(result)
	})
	mu.Lock()
	res := C.loon_transaction_commit_async(io.native, txn,
		C.milvusManifestCommitCallback(), C.uintptr_t(token), &operation)
	if err := handleManifestAsyncResult(res); err != nil {
		mu.Unlock()
		token.Delete()
		return &ManifestCommitError{ManifestNotCommitted, merr.WrapErrStorage(err, "submit manifest commit")}
	}
	stopCancel = context.AfterFunc(ctx, func() {
		mu.Lock()
		C.loon_async_cancel(&operation)
		mu.Unlock()
	})
	mu.Unlock()
	return nil
}

// finish returns the committed version and the byte size of the manifest object
// the commit wrote.
func (result manifestCommitResult) finish(ctx context.Context) (int64, int64, error) {
	if result.err != nil {
		err := merr.WrapErrStorage(result.err, "async manifest commit")
		if result.outcome == ManifestNotCommitted && ctx.Err() != nil {
			err = ctx.Err()
		}
		return -1, -1, &ManifestCommitError{result.outcome, err}
	}
	if result.outcome != ManifestCommitted || result.version < 0 {
		return -1, -1, &ManifestCommitError{result.outcome, merr.WrapErrServiceInternalMsg("invalid async manifest commit result")}
	}
	return result.version, result.size, nil
}

// GetManifestIndexInfosAsync waits in Go while OpenAsync loads the exact revision.
func GetManifestIndexInfosAsync(ctx context.Context, io *ManifestIOContext, manifestPath string, config *indexpb.StorageConfig) ([]ManifestIndexInfo, error) {
	manifest, err := getManifestAsync(ctx, io, manifestPath, config)
	if err != nil {
		return nil, err
	}
	defer C.loon_manifest_destroy(manifest)
	return manifestIndexInfos(manifest, manifestPath)
}

// GetManifestSnapshotMetaAsync loads the exact manifest revision once and
// returns both its index inventory and inline text/JSON stats metadata.
func GetManifestSnapshotMetaAsync(ctx context.Context, io *ManifestIOContext, manifestPath string, config *indexpb.StorageConfig) (ManifestSnapshotMeta, error) {
	manifest, err := getManifestAsync(ctx, io, manifestPath, config)
	if err != nil {
		return ManifestSnapshotMeta{}, err
	}
	defer C.loon_manifest_destroy(manifest)
	return snapshotManifestMeta(manifest, manifestPath)
}

func GetManifestLobFilesAsync(ctx context.Context, io *ManifestIOContext, manifestPath string, config *indexpb.StorageConfig) ([]LobFileInfo, error) {
	manifest, err := getManifestAsync(ctx, io, manifestPath, config)
	if err != nil {
		return nil, err
	}
	defer C.loon_manifest_destroy(manifest)
	return manifestLobFiles(manifest), nil
}

func getManifestAsync(ctx context.Context, io *ManifestIOContext, manifestPath string, config *indexpb.StorageConfig) (*C.LoonManifest, error) {
	revision, err := ParseManifestPath(manifestPath)
	if err != nil {
		return nil, err
	}
	if err := io.acquireLocal(ctx); err != nil {
		return nil, err
	}
	defer io.release()
	if io.readTimeout > 0 {
		if err := io.acquireReadFFI(ctx); err != nil {
			return nil, err
		}
		defer releaseManifestFFI()
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, io.readTimeout)
		defer cancel()
	}
	txn, err := io.open(ctx, revision, config, C.LOON_TRANSACTION_RESOLVE_FAIL)
	if err != nil {
		return nil, err
	}
	defer C.loon_transaction_destroy(txn)
	return transactionManifest(txn)
}

func transactionManifest(txn C.LoonTransactionHandle) (*C.LoonManifest, error) {
	var manifest *C.LoonManifest
	if err := HandleLoonFFIResult(C.loon_transaction_get_manifest(txn, &manifest)); err != nil {
		return nil, merr.WrapErrStorage(err, "get loaded manifest")
	}
	if manifest == nil {
		return nil, merr.WrapErrDataIntegrityMsg("loaded transaction returned a nil manifest")
	}
	return manifest, nil
}

// ManifestUpdateResult carries the committed path and the index-marker change.
// A nil HasIndexes means the mutation preserves the caller's existing marker.
// Marker changes are delivered only after a successful commit (or a proven no-op).
type ManifestUpdateResult struct {
	ManifestPath string
	HasIndexes   *bool
}

// SubmitManifestUpdates waits only for admission, then chains native open and
// commit on io's executor at the revision named by baseManifestPath. An
// accepted submission calls complete exactly once, possibly before returning;
// rejection returns an error without a callback. With no effective changes the
// result is baseManifestPath itself, like CommitManifestUpdates: a pointer that
// did not move keeps its exact text. Like CommitManifestUpdates, the open passes
// the manifest size baseManifestPath records, and a new revision's path records
// the size of the manifest object the commit wrote. Updates must remain
// immutable until completion. The callback must not block, submit more work, or
// close its own IO context. Close drains accepted work.
func SubmitManifestUpdates(ctx context.Context, io *ManifestIOContext, baseManifestPath string, config *indexpb.StorageConfig, updates *ManifestUpdates, complete func(ManifestUpdateResult, error)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if updates.isEmpty() {
		complete(ManifestUpdateResult{ManifestPath: baseManifestPath}, nil)
		return nil
	}
	baseManifest, parseErr := ParseManifestPath(baseManifestPath)
	if parseErr != nil {
		return merr.WrapErrDataIntegrity(parseErr, "parse base manifest path %q", baseManifestPath)
	}
	if err := io.acquire(ctx); err != nil {
		return err
	}
	err := io.submitOpen(ctx, baseManifest, config, C.LOON_TRANSACTION_RESOLVE_OVERWRITE, func(result manifestOpenResult) {
		finish := func(updateResult ManifestUpdateResult, err error) {
			defer io.release()
			if result.transaction != 0 {
				defer C.loon_transaction_destroy(result.transaction)
			}
			complete(updateResult, err)
		}
		if result.err != nil {
			finish(ManifestUpdateResult{}, result.err)
			return
		}
		changed, hasIndexes, err := applyAsyncManifestUpdates(result.transaction, baseManifestPath, updates)
		if err != nil {
			finish(ManifestUpdateResult{}, err)
			return
		}
		if !changed {
			finish(ManifestUpdateResult{baseManifestPath, hasIndexes}, nil)
			return
		}
		// Keep the original admission slot and transaction until commit completes.
		// Submitting directly avoids re-entering admission from an executor worker.
		err = io.submitCommit(ctx, result.transaction, func(result manifestCommitResult) {
			committed, size, err := result.finish(ctx)
			if err != nil {
				finish(ManifestUpdateResult{}, err)
				return
			}
			manifestPath := CommittedManifestPath(baseManifest.BasePath, committed, size, config.GetStorageType())
			finish(ManifestUpdateResult{manifestPath, hasIndexes}, nil)
		})
		if err != nil {
			finish(ManifestUpdateResult{}, err)
		}
	})
	if err != nil {
		io.release()
	}
	return err
}

// OVERWRITE applies mutations to this transaction's exact read revision, even
// when conflict retries allocate a newer version. Reuse that in-memory snapshot
// both for drop validation and for the final index-presence projection.
func applyAsyncManifestUpdates(txn C.LoonTransactionHandle, manifestPath string, updates *ManifestUpdates) (bool, *bool, error) {
	var columns []string
	if updates.NewFiles != nil {
		columns = updates.NewFiles.invalidatedIndexColumns()
	}
	var indexes []ManifestIndexInfo
	if len(updates.DropIndexes) > 0 || ((len(columns) > 0 || len(updates.DropColumns) > 0) && len(updates.Indexes) == 0) {
		manifest, err := transactionManifest(txn)
		if err != nil {
			return false, nil, err
		}
		defer C.loon_manifest_destroy(manifest)
		indexes, err = manifestIndexInfos(manifest, manifestPath)
		if err != nil {
			return false, nil, err
		}
		if len(updates.DropColumns) > 0 && len(updates.Indexes) == 0 {
			// Storage only invalidates indexes when the dropped column exists
			// in the transaction's base revision.
			columns = slices.Clone(columns)
			err = visitManifestColumnNames(manifestPath, &manifest.column_groups, func(column string) error {
				if slices.Contains(updates.DropColumns, column) {
					columns = append(columns, column)
				}
				return nil
			})
			if err != nil {
				return false, nil, err
			}
		}
	}
	drops, err := resolveManifestIndexDrops(manifestPath, indexes, updates.DropIndexes)
	if err != nil {
		return false, nil, err
	}
	hasIndexes := manifestIndexesAfterUpdates(indexes, updates, drops, columns)
	if updates.NewFiles == nil && len(updates.ColumnGroups) == 0 && len(updates.DeltaLogs) == 0 &&
		len(updates.Stats) == 0 && len(updates.Indexes) == 0 && len(drops) == 0 &&
		len(updates.DropColumns) == 0 {
		return false, hasIndexes, nil
	}
	return true, hasIndexes, applyManifestUpdates(txn, updates, drops)
}

func manifestIndexesAfterUpdates(indexes []ManifestIndexInfo, updates *ManifestUpdates, drops []int64, invalidatedColumns []string) *bool {
	// Storage applies file invalidation and drops before additions. At least one
	// addition therefore guarantees a nonempty index section after a valid commit.
	value := len(updates.Indexes) > 0
	if value {
		return &value
	}
	if len(updates.DropIndexes) == 0 && len(invalidatedColumns) == 0 {
		return nil
	}
	for _, index := range indexes {
		// Internal data columns use decimal field IDs; ColumnName retains the
		// schema name. Keep this projection aligned with storage invalidation.
		if !slices.Contains(drops, index.IndexID) && !slices.Contains(invalidatedColumns, strconv.FormatInt(index.FieldID, 10)) {
			value = true
			break
		}
	}
	return &value
}

// CommitManifestUpdatesWithResultAsync also returns the index-marker change.
func CommitManifestUpdatesWithResultAsync(ctx context.Context, io *ManifestIOContext, baseManifestPath string, config *indexpb.StorageConfig, updates *ManifestUpdates) (ManifestUpdateResult, error) {
	type commitResult struct {
		result ManifestUpdateResult
		err    error
	}
	done := make(chan commitResult, 1)
	if err := SubmitManifestUpdates(ctx, io, baseManifestPath, config, updates, func(result ManifestUpdateResult, err error) {
		done <- commitResult{result, err}
	}); err != nil {
		return ManifestUpdateResult{}, err
	}
	result := <-done
	return result.result, result.err
}
