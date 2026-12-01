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

package delegator

import (
	"context"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/querynodev2/cluster"
	"github.com/milvus-io/milvus/internal/util/grpcclient"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type searchRatioKey struct{}

// withSearchRatio captures the refreshable policy once per request. The value
// follows HybridSearch sub-requests, stage contexts and fallback through ctx.
// Helpers invoked directly (including tests) establish their own snapshot.
func withSearchRatio(ctx context.Context) (context.Context, float64) {
	if ratio, ok := ctx.Value(searchRatioKey{}).(float64); ok {
		return ctx, ratio
	}
	ratio := paramtable.Get().QueryNodeCfg.PartialResultRequiredDataRatio.GetAsFloat()
	return context.WithValue(ctx, searchRatioKey{}, ratio), ratio
}

// splitOfflineSearchSegments preserves a pinned search's coverage scope while
// separating newly offline segments from the healthy segments on each worker.
// In particular a delete-forward failure can offline just one segment between
// two search stages. Never remove its rows from the coverage denominator.
func (sd *shardDelegator) splitOfflineSearchSegments(sealed []SnapshotItem) []SnapshotItem {
	sd.distribution.mut.RLock()
	defer sd.distribution.mut.RUnlock()
	result := make([]SnapshotItem, 0, len(sealed)+1)
	var offline []SegmentEntry
	for _, item := range sealed {
		if item.NodeID == -1 {
			result = append(result, item)
			continue
		}
		online := make([]SegmentEntry, 0, len(item.Segments))
		for _, segment := range item.Segments {
			if sd.distribution.sealedSegments[segment.SegmentID].Offline {
				offline = append(offline, segment)
			} else {
				online = append(online, segment)
			}
		}
		result = append(result, SnapshotItem{NodeID: item.NodeID, Segments: online})
	}
	if len(offline) > 0 {
		result = append(result, SnapshotItem{NodeID: -1, Segments: offline})
	}
	return result
}

type workerProbation struct {
	consecFailures int
	blockedUntil   time.Time
	probing        bool
	// Completions from before a cooldown cannot clear or extend that cooldown.
	generation uint64
}

func transientSearchFailure(err error) bool {
	if err == nil || merr.GetErrorType(err) == merr.InputError {
		return false
	}
	return merr.Code(err) == merr.TimeoutCode ||
		status.Code(err) == codes.DeadlineExceeded || status.Code(err) == codes.Unavailable ||
		errors.Is(err, grpcclient.ErrConnect) || grpcclient.IsConnectionClosingErr(err)
}

// acquireWorkerProbe returns a completion callback for an admitted attempt.
// Skipped attempts do not increase failures or push back the probe deadline.
func (sd *shardDelegator) acquireWorkerProbe(workerID int64, now time.Time) (func(error, bool), bool) {
	sd.probationMut.Lock()
	defer sd.probationMut.Unlock()
	if sd.workerProbations == nil {
		sd.workerProbations = make(map[int64]*workerProbation)
	}
	p := sd.workerProbations[workerID]
	if p == nil {
		p = &workerProbation{}
		sd.workerProbations[workerID] = p
	}
	if now.Before(p.blockedUntil) || p.probing {
		return nil, false
	}
	if !p.blockedUntil.IsZero() {
		p.probing = true
	}
	generation := p.generation
	return func(err error, canceled bool) {
		sd.probationMut.Lock()
		defer sd.probationMut.Unlock()
		if sd.workerProbations[workerID] != p || p.generation != generation {
			return
		}
		p.probing = false
		if canceled {
			return
		}
		if !transientSearchFailure(err) {
			delete(sd.workerProbations, workerID)
			return
		}
		p.consecFailures++
		if p.consecFailures >= 2 {
			cooldown := min(5*time.Second<<min(p.consecFailures-2, 3), 30*time.Second)
			p.blockedUntil = time.Now().Add(cooldown)
			p.generation++
		}
	}, true
}

func (sd *shardDelegator) preparePartialSearchTask(callerCtx context.Context, task *subTask[*querypb.SearchRequest]) {
	if task.targetID == -1 {
		// No worker is assigned. Its lookup error is not a Search input error.
		task.setupErr = merr.WrapErrNodeNotFound(-1, "search segments are offline or unloaded")
		return
	}
	// Growing is required locally, and local historical tasks also do not
	// provide evidence about the health of a remote worker.
	if task.localGrowing || task.targetID == paramtable.GetNodeID() {
		return
	}
	// Worker construction takes only a node ID, not search input. For example,
	// NewClient reports an empty session address or invalid TLS configuration
	// as ParameterInvalid. These are infrastructure failures at this boundary.
	task.setupErr = merr.WrapErrAsSysError(task.setupErr)
	ids := task.req.GetSegmentIDs()
	if task.worker == nil && task.setupErr == nil {
		task.setupErr = merr.WrapErrNodeNotFound(task.targetID, "search worker missing")
	}
	isGone := func(err error) bool {
		return merr.GetErrorType(err) != merr.InputError &&
			(grpcclient.IsServerIDMismatchErr(err) || errors.Is(err, merr.ErrNodeNotFound))
	}
	if isGone(task.setupErr) {
		sd.distribution.MarkOfflineSegments(task.targetID, ids)
		return
	}
	finish, admitted := sd.acquireWorkerProbe(task.targetID, time.Now())
	if !admitted {
		task.setupErr = merr.WrapErrServiceUnavailable("search worker in probation")
		return
	}
	task.onComplete = func(ctx context.Context, err error) {
		canceled := callerCtx.Err() != nil || errors.Is(context.Cause(ctx), context.Canceled)
		if !canceled && isGone(err) {
			sd.distribution.MarkOfflineSegments(task.targetID, ids)
		}
		finish(err, canceled)
	}
}

// executePartialSearchSubTasks reserves time for reduction and limits remote
// stragglers only after enough sealed rows have succeeded. The local growing
// task keeps the caller's budget and must succeed before results are returned.
func executePartialSearchSubTasks[T any, R interface{ GetStatus() *commonpb.Status }](
	callerCtx context.Context, tasks []subTask[T], evaluator PartialResultEvaluator,
	execute func(context.Context, T, cluster.Worker) (R, error), ratio float64, log *mlog.Logger,
) ([]R, error) {
	allCtx, cancelAll := context.WithCancel(callerCtx)
	defer cancelAll()
	budgetCtx := allCtx
	if deadline, ok := callerCtx.Deadline(); ok {
		remaining := time.Until(deadline)
		if remaining > 100*time.Millisecond {
			var cancelBudget context.CancelFunc
			budgetCtx, cancelBudget = context.WithDeadline(allCtx, deadline.Add(-min(50*time.Millisecond, remaining/10)))
			defer cancelBudget()
		}
	}
	fanoutCtx, cancelFanout := context.WithCancelCause(budgetCtx)
	defer cancelFanout(context.Canceled)
	type completion struct {
		index  int
		result R
		err    error
	}
	resultCh := make(chan completion, len(tasks))
	var wg sync.WaitGroup
	var totalRows int64
	pendingRemote := 0
	for i, task := range tasks {
		totalRows += task.rowCount
		if !task.localGrowing {
			pendingRemote++
		}
		wg.Add(1)
		go func(i int, task subTask[T]) {
			defer wg.Done()
			ctx := fanoutCtx
			if task.localGrowing {
				ctx = allCtx
			}
			var result R
			err := task.setupErr
			if err == nil {
				if task.targetID == -1 || task.worker == nil {
					err = merr.WrapErrNodeNotFound(task.targetID, "search worker missing")
				} else {
					result, err = execute(ctx, task.req, task.worker)
					err = merr.CheckRPCCall(result, err)
					// Grace cancellation is a worker timeout, while cancellation
					// due to caller/fatal failure is not a health observation.
					if ctx.Err() != nil && merr.GetErrorType(err) != merr.InputError &&
						(err == nil || merr.Code(err) == merr.CanceledCode || errors.Is(err, context.Canceled) || status.Code(err) == codes.Canceled) {
						err = context.Cause(ctx)
					}
				}
			}
			if task.onComplete != nil {
				task.onComplete(ctx, err)
			}
			resultCh <- completion{i, result, err}
		}(i, task)
	}
	// No sender may outlive this call: callers unpin segments and reuse request
	// state after return. The buffer allows every sender to finish on abort.
	defer wg.Wait()

	results := make([]R, 0, len(tasks))
	successSegments := typeutil.NewSet[int64]()
	var failureSegments []int64
	var failures []error
	var successRows, failedRows int64
	var fatalErr error
	var grace *time.Timer
	var graceCh <-chan time.Time
	defer func() {
		if grace != nil {
			grace.Stop()
		}
	}()
	fanoutDone := fanoutCtx.Done()
	callerDone := callerCtx.Done()
	for received := 0; received < len(tasks); {
		if grace == nil && fanoutDone != nil && pendingRemote > 0 && successRows > 0 && totalRows > 0 && float64(successRows)/float64(totalRows) >= ratio {
			window := 300 * time.Millisecond
			if deadline, ok := fanoutCtx.Deadline(); ok {
				window = max(50*time.Millisecond, min(time.Until(deadline)/4, window))
			}
			grace = time.NewTimer(window)
			graceCh = grace.C
		}
		select {
		case item := <-resultCh:
			received++
			task := tasks[item.index]
			if !task.localGrowing {
				pendingRemote--
			}
			var ids []int64
			if req, ok := any(task.req).(interface{ GetSegmentIDs() []int64 }); ok {
				ids = req.GetSegmentIDs()
			}
			if item.err == nil {
				successRows += task.rowCount
				successSegments.Insert(ids...)
				results = append(results, item.result)
			} else {
				log.RatedWarn(callerCtx, 1, "partial search worker failed",
					mlog.FieldNodeID(task.targetID), mlog.Err(item.err))
				failedRows += task.rowCount
				failureSegments = append(failureSegments, ids...)
				failures = append(failures, item.err)
				if merr.GetErrorType(item.err) == merr.InputError || (fatalErr == nil && task.localGrowing) {
					fatalErr = item.err
				}
				if fatalErr != nil || (totalRows > 0 && float64(totalRows-failedRows)/float64(totalRows) < ratio) {
					if fatalErr == nil {
						fatalErr = item.err
					}
					cancelAll()
				}
			}
		case <-graceCh:
			cancelFanout(context.DeadlineExceeded)
			graceCh = nil
		case <-fanoutDone:
			fanoutDone = nil
		case <-callerDone:
			cancelAll()
			callerDone = nil
		}
	}
	if err := callerCtx.Err(); err != nil {
		return nil, err
	}
	if fatalErr != nil {
		return nil, fatalErr
	}
	if len(failures) == 0 {
		return results, nil
	}
	if evaluator != nil {
		if ok, coverage := evaluator("Search", successSegments, failureSegments, failures); ok {
			log.RatedInfo(callerCtx, 1, "partial search completed",
				mlog.Float64("accessedDataRatio", coverage), mlog.Int64s("failureSegmentList", failureSegments))
			return results, nil
		}
	}
	return nil, merr.Combine(failures...)
}
