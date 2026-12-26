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

package milvusclient

import (
	"context"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/internal/merr"
)

// LoadTask tracks an asynchronous [Client.LoadCollection], [Client.LoadPartitions],
// or [Client.RefreshLoad] operation. Call [LoadTask.Await] to block until the
// collection or partitions finish loading.
type LoadTask struct {
	client         *Client
	collectionName string
	partitionNames []string
	interval       time.Duration
	refresh        bool
}

// Await polls loading progress until the load reaches 100% or ctx is canceled.
func (t *LoadTask) Await(ctx context.Context) error {
	timer := time.NewTimer(t.interval)
	defer timer.Stop()
	for {
		select {
		case <-timer.C:
			loaded := false
			refreshed := false
			err := t.client.callService(func(milvusService milvuspb.MilvusServiceClient) error {
				resp, err := milvusService.GetLoadingProgress(ctx, &milvuspb.GetLoadingProgressRequest{
					CollectionName: t.collectionName,
					PartitionNames: t.partitionNames,
				})
				if err = merr.CheckRPCCall(resp, err); err != nil {
					return err
				}
				loaded = resp.GetProgress() == 100
				refreshed = resp.GetRefreshProgress() == 100
				return nil
			})
			if err != nil {
				return err
			}
			if (loaded && !t.refresh) || (refreshed && t.refresh) {
				return nil
			}
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(t.interval)
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// LoadCollection loads a collection's data and indexes into query node memory
// so it can serve search and query requests. Call Await on the returned
// [LoadTask] to wait until loading finishes.
func (c *Client) LoadCollection(ctx context.Context, option LoadCollectionOption, callOptions ...grpc.CallOption) (LoadTask, error) {
	req := option.Request()

	var task LoadTask

	err := c.callService(func(milvusService milvuspb.MilvusServiceClient) error {
		resp, err := milvusService.LoadCollection(ctx, req, callOptions...)
		if err = merr.CheckRPCCall(resp, err); err != nil {
			return err
		}

		task = LoadTask{
			client:         c,
			collectionName: req.GetCollectionName(),
			interval:       option.CheckInterval(),
			refresh:        option.IsRefresh(),
		}

		return nil
	})
	return task, err
}

// LoadPartitions loads specific partitions of a collection into memory.
// Call Await on the returned [LoadTask] to wait until loading finishes.
func (c *Client) LoadPartitions(ctx context.Context, option LoadPartitionsOption, callOptions ...grpc.CallOption) (LoadTask, error) {
	req := option.Request()

	var task LoadTask

	err := c.callService(func(milvusService milvuspb.MilvusServiceClient) error {
		resp, err := milvusService.LoadPartitions(ctx, req, callOptions...)
		if err = merr.CheckRPCCall(resp, err); err != nil {
			return err
		}

		task = LoadTask{
			client:         c,
			collectionName: req.GetCollectionName(),
			partitionNames: req.GetPartitionNames(),
			interval:       option.CheckInterval(),
			refresh:        option.IsRefresh(),
		}

		return nil
	})
	return task, err
}

// GetLoadState returns the current load state (and loading progress percentage
// while loading) for a collection or its partitions.
func (c *Client) GetLoadState(ctx context.Context, option GetLoadStateOption, callOptions ...grpc.CallOption) (entity.LoadState, error) {
	req := option.Request()

	var state entity.LoadState
	var err error

	if err = c.callService(func(milvusService milvuspb.MilvusServiceClient) error {
		resp, err := milvusService.GetLoadState(ctx, req, callOptions...)
		state.State = entity.LoadStateCode(resp.GetState())
		return merr.CheckRPCCall(resp, err)
	}); err != nil {
		return state, err
	}

	// get progress if state is loading
	if state.State == entity.LoadStateLoading {
		err = c.callService(func(milvusService milvuspb.MilvusServiceClient) error {
			resp, err := milvusService.GetLoadingProgress(ctx, option.ProgressRequest(), callOptions...)
			if err := merr.CheckRPCCall(resp, err); err != nil {
				return err
			}

			state.Progress = resp.GetProgress()
			return nil
		})
	}
	return state, err
}

// ReleaseCollection unloads a collection from query node memory to free resources.
func (c *Client) ReleaseCollection(ctx context.Context, option ReleaseCollectionOption, callOptions ...grpc.CallOption) error {
	req := option.Request()

	return c.callService(func(milvusService milvuspb.MilvusServiceClient) error {
		resp, err := milvusService.ReleaseCollection(ctx, req, callOptions...)

		return merr.CheckRPCCall(resp, err)
	})
}

// ReleasePartitions unloads specific partitions of a collection from query node memory.
func (c *Client) ReleasePartitions(ctx context.Context, option ReleasePartitionsOption, callOptions ...grpc.CallOption) error {
	req := option.Request()

	return c.callService(func(milvusService milvuspb.MilvusServiceClient) error {
		resp, err := milvusService.ReleasePartitions(ctx, req, callOptions...)
		return merr.CheckRPCCall(resp, err)
	})
}

// RefreshLoad triggers a load refresh for a loaded collection (for example, to
// pick up newly imported segments). Call Await on the returned [LoadTask] to
// wait until the refresh completes.
func (c *Client) RefreshLoad(ctx context.Context, option RefreshLoadOption, callOptions ...grpc.CallOption) (LoadTask, error) {
	req := option.Request()
	var task LoadTask

	err := c.callService(func(milvusService milvuspb.MilvusServiceClient) error {
		resp, err := milvusService.LoadCollection(ctx, req, callOptions...)
		if err = merr.CheckRPCCall(resp, err); err != nil {
			return err
		}
		task = LoadTask{
			client:         c,
			collectionName: req.GetCollectionName(),
			interval:       option.CheckInterval(),
			refresh:        true,
		}
		return nil
	})
	return task, err
}

// FlushTask tracks an asynchronous [Client.Flush] operation.
// Call [FlushTask.Await] to block until all sealed segments are persisted.
type FlushTask struct {
	client             *Client
	collectionName     string
	segmentIDs         []int64
	flusheSegIDs       []int64
	flushTs            uint64
	channelCheckpoints map[string]*msgpb.MsgPosition
	interval           time.Duration
}

// Await polls the server until the flushed segments are persisted or ctx is canceled.
func (t *FlushTask) Await(ctx context.Context) error {
	timer := time.NewTimer(t.interval)
	defer timer.Stop()
	for {
		select {
		case <-timer.C:
			flushed := false
			err := t.client.callService(func(milvusService milvuspb.MilvusServiceClient) error {
				resp, err := milvusService.GetFlushState(ctx, &milvuspb.GetFlushStateRequest{
					CollectionName: t.collectionName,
					SegmentIDs:     t.segmentIDs,
					FlushTs:        t.flushTs,
				})
				err = merr.CheckRPCCall(resp, err)
				if err != nil {
					return err
				}
				flushed = resp.GetFlushed()

				return nil
			})
			if err != nil {
				return err
			}
			if flushed {
				return nil
			}
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(t.interval)
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// GetFlushStats returns the segment IDs, already-flushed segment IDs, flush
// timestamp, and channel checkpoints reported by the Flush RPC.
func (t *FlushTask) GetFlushStats() (segIDs []int64, flushSegIDs []int64, flushTs uint64, channelCheckpoints map[string]*msgpb.MsgPosition) {
	return t.segmentIDs, t.flusheSegIDs, t.flushTs, t.channelCheckpoints
}

// FlushAllTask tracks a flush-all operation issued by Client.FlushAll. Await
// blocks until the server reports all data flushed (polling GetFlushAllState).
type FlushAllTask struct {
	client     *Client
	dbName     string
	flushAllTs uint64
	interval   time.Duration
}

// Await blocks until the flush-all state reports flushed, polling
// GetFlushAllState immediately and then every CheckInterval (default 5s), or
// until ctx is done. The immediate first poll matches pymilvus's
// _wait_for_flush_all, which checks once before sleeping between polls.
func (t *FlushAllTask) Await(ctx context.Context) error {
	for {
		flushed := false
		err := t.client.callService(func(milvusService milvuspb.MilvusServiceClient) error {
			resp, err := milvusService.GetFlushAllState(ctx, &milvuspb.GetFlushAllStateRequest{
				FlushAllTs: t.flushAllTs,
				DbName:     t.dbName,
			})
			err = merr.CheckRPCCall(resp, err)
			if err != nil {
				return err
			}
			flushed = resp.GetFlushed()

			return nil
		})
		if err != nil {
			return err
		}
		if flushed {
			return nil
		}
		if err := waitInterval(ctx, t.interval); err != nil {
			return err
		}
	}
}

// GetFlushAllTs returns the flush-all timestamp issued by the server.
func (t *FlushAllTask) GetFlushAllTs() uint64 {
	return t.flushAllTs
}

// FlushAll flushes all data. It returns a FlushAllTask that can be awaited until
// the flush completes. Matching pymilvus / Java / C++, the request carries the
// current database via the (deprecated) DbName field, and the dbname metadata
// header is always sent; note the modern server flushes at cluster level and the
// proto marks the per-db fields deprecated. FlushAll goes through the standard
// retry policy like the other SDKs.
func (c *Client) FlushAll(ctx context.Context, option FlushAllOption, callOptions ...grpc.CallOption) (*FlushAllTask, error) {
	req := option.Request()
	req.DbName = c.getCurrentDB()

	var task *FlushAllTask
	err := c.callService(func(milvusService milvuspb.MilvusServiceClient) error {
		resp, err := milvusService.FlushAll(ctx, req, callOptions...)
		err = merr.CheckRPCCall(resp, err)
		if err != nil {
			return err
		}
		task = &FlushAllTask{
			client:     c,
			dbName:     req.GetDbName(),
			flushAllTs: resp.GetFlushAllTs(),
			interval:   option.CheckInterval(),
		}
		return nil
	})
	return task, err
}

// GetFlushAllState reports whether all data has been flushed for the given
// flush-all timestamp (the request carries the current database via DbName,
// matching the sibling SDKs; the dbname metadata header is always sent). It
// returns true once the flush-all issued by Client.FlushAll has completed.
func (c *Client) GetFlushAllState(ctx context.Context, option GetFlushAllStateOption, callOptions ...grpc.CallOption) (bool, error) {
	req := option.Request()
	req.DbName = c.getCurrentDB()

	var flushed bool
	err := c.callService(func(milvusService milvuspb.MilvusServiceClient) error {
		resp, err := milvusService.GetFlushAllState(ctx, req, callOptions...)
		err = merr.CheckRPCCall(resp, err)
		if err != nil {
			return err
		}
		flushed = resp.GetFlushed()
		return nil
	})
	return flushed, err
}

// flushRetryBackoff is the retry backoff for Flush, mirroring pymilvus which
// decorates its flush RPC with @retry_on_rpc_failure(initial_back_off=1): the
// first retry waits 1s and subsequent retries wait 3s (the 1s * 3 multiplier
// immediately reaches the 3s cap). Flush is a heavy operation, so its retries
// are throttled harder than the default 10ms profile.
func flushRetryBackoff(attempt uint) time.Duration {
	if attempt <= 1 {
		return time.Second
	}
	return defaultRetryMaxBackoff
}

// Flush seals growing segments of a collection and persists inserted data to
// object storage. Call Await on the returned [FlushTask] to wait for completion.
func (c *Client) Flush(ctx context.Context, option FlushOption, callOptions ...grpc.CallOption) (*FlushTask, error) {
	req := option.Request()
	collectionName := option.CollectionName()
	var task *FlushTask

	// Flush retries with a 1s initial backoff, matching pymilvus which wraps its
	// flush RPC with @retry_on_rpc_failure(initial_back_off=1). This paces the
	// retries against the server's default flush rate limit of 1 request/sec per
	// collection.
	ctx = withRetryBackoff(ctx, flushRetryBackoff)

	err := c.callService(func(milvusService milvuspb.MilvusServiceClient) error {
		resp, err := milvusService.Flush(ctx, req, callOptions...)
		err = merr.CheckRPCCall(resp, err)
		if err != nil {
			return err
		}

		// A successful Flush response must carry an entry per requested
		// collection. If the collection is missing, the zero-value fallbacks
		// (empty segment IDs, flushTs == 0) would make Await poll GetFlushState
		// with nothing to watch; the server then reports flushed immediately,
		// fabricating a flush guarantee for data that was never flushed. Fail
		// fast instead of silently degrading the wait.
		if _, ok := resp.GetCollSegIDs()[collectionName]; !ok {
			return merr.WrapErrServiceInternalMsg("flush response missing segment IDs entry for collection %s", collectionName)
		}
		if _, ok := resp.GetFlushCollSegIDs()[collectionName]; !ok {
			return merr.WrapErrServiceInternalMsg("flush response missing flushed segment IDs entry for collection %s", collectionName)
		}
		if _, ok := resp.GetCollFlushTs()[collectionName]; !ok {
			return merr.WrapErrServiceInternalMsg("flush response missing flush timestamp entry for collection %s", collectionName)
		}

		task = &FlushTask{
			client:             c,
			collectionName:     collectionName,
			segmentIDs:         resp.GetCollSegIDs()[collectionName].GetData(),
			flusheSegIDs:       resp.GetFlushCollSegIDs()[collectionName].GetData(),
			flushTs:            resp.GetCollFlushTs()[collectionName],
			channelCheckpoints: resp.GetChannelCps(),
			interval:           option.CheckInterval(),
		}

		return nil
	})
	return task, err
}

// Compact triggers manual compaction on a collection and returns the compaction job ID.
func (c *Client) Compact(ctx context.Context, option CompactOption, callOptions ...grpc.CallOption) (int64, error) {
	req := option.Request()

	var jobID int64

	err := c.callService(func(milvusService milvuspb.MilvusServiceClient) error {
		resp, err := milvusService.ManualCompaction(ctx, req, callOptions...)
		jobID = resp.GetCompactionID()
		return merr.CheckRPCCall(resp, err)
	})
	return jobID, err
}

// GetCompactionState returns the current execution state of a compaction job.
func (c *Client) GetCompactionState(ctx context.Context, option GetCompactionStateOption, callOptions ...grpc.CallOption) (entity.CompactionState, error) {
	req := option.Request()

	var status entity.CompactionState

	err := c.callService(func(milvusService milvuspb.MilvusServiceClient) error {
		resp, err := milvusService.GetCompactionState(ctx, req, callOptions...)
		status = entity.CompactionState(resp.GetState())
		return merr.CheckRPCCall(resp, err)
	})
	return status, err
}

// parseCompactionPlans converts a GetCompactionStateWithPlans response into an
// entity.CompactionPlans result.
func parseCompactionPlans(resp *milvuspb.GetCompactionPlansResponse, compactionID int64, collectionName string) *entity.CompactionPlans {
	result := &entity.CompactionPlans{
		CompactionID:   compactionID,
		CollectionName: collectionName,
		State:          entity.CompactionState(resp.GetState()),
	}
	for _, info := range resp.GetMergeInfos() {
		result.Plans = append(result.Plans, &entity.CompactionPlan{
			Sources:       info.GetSources(),
			Target:        info.GetTarget(),
			Targets:       info.GetTargets(),
			PlanID:        info.GetPlanId(),
			TriggerID:     info.GetTriggerId(),
			CollectionID:  info.GetCollectionId(),
			PartitionID:   info.GetPartitionId(),
			Channel:       info.GetChannel(),
			Type:          entity.CompactionType(info.GetType()),
			State:         entity.CompactionTaskState(info.GetState()),
			FailureReason: info.GetFailureReason(),
		})
	}
	return result
}

// GetCompactionPlans returns the compaction plans for a compaction job,
// matching pymilvus's get_compaction_plans. Both pymilvus and this method wrap
// the server's GetCompactionStateWithPlans RPC.
func (c *Client) GetCompactionPlans(ctx context.Context, option GetCompactionPlansOption, callOptions ...grpc.CallOption) (*entity.CompactionPlans, error) {
	req := option.Request()

	var result *entity.CompactionPlans
	err := c.callService(func(milvusService milvuspb.MilvusServiceClient) error {
		resp, err := milvusService.GetCompactionStateWithPlans(ctx, req, callOptions...)
		if err = merr.CheckRPCCall(resp, err); err != nil {
			return err
		}
		result = parseCompactionPlans(resp, req.GetCompactionID(), req.GetCollectionName())
		return nil
	})
	return result, err
}

// ListCompactionTasks returns the compaction tasks for a collection, matching
// pymilvus's list_compaction_tasks. Both pymilvus and this method wrap the
// server's GetCompactionStateWithPlans RPC. The current database is carried by
// the request DbName (matching the sibling SDKs) and the dbname metadata header.
func (c *Client) ListCompactionTasks(ctx context.Context, option ListCompactionTasksOption, callOptions ...grpc.CallOption) (*entity.CompactionPlans, error) {
	req := option.Request()
	req.DbName = c.getCurrentDB()

	var result *entity.CompactionPlans
	err := c.callService(func(milvusService milvuspb.MilvusServiceClient) error {
		resp, err := milvusService.GetCompactionStateWithPlans(ctx, req, callOptions...)
		if err = merr.CheckRPCCall(resp, err); err != nil {
			return err
		}
		result = parseCompactionPlans(resp, req.GetCompactionID(), req.GetCollectionName())
		return nil
	})
	return result, err
}

// ListQuerySegments lists the query segments of a collection, matching
// pymilvus's list_loaded_segments / Java's getQuerySegmentInfo / the C++ SDK's
// ListQuerySegments. The current database is carried by the request DbName and
// the dbname metadata header.
func (c *Client) ListQuerySegments(ctx context.Context, option ListQuerySegmentsOption, callOptions ...grpc.CallOption) ([]*entity.QuerySegmentInfo, error) {
	req := option.Request()
	req.DbName = c.getCurrentDB()

	var infos []*entity.QuerySegmentInfo
	err := c.callService(func(milvusService milvuspb.MilvusServiceClient) error {
		resp, err := milvusService.GetQuerySegmentInfo(ctx, req, callOptions...)
		if err = merr.CheckRPCCall(resp, err); err != nil {
			return err
		}
		for _, info := range resp.GetInfos() {
			infos = append(infos, &entity.QuerySegmentInfo{
				SegmentID:      info.GetSegmentID(),
				CollectionID:   info.GetCollectionID(),
				PartitionID:    info.GetPartitionID(),
				MemSize:        info.GetMemSize(),
				NumRows:        info.GetNumRows(),
				IndexName:      info.GetIndexName(),
				IndexID:        info.GetIndexID(),
				NodeID:         info.GetNodeID(),
				State:          info.GetState(),
				NodeIDs:        info.GetNodeIds(),
				Level:          info.GetLevel(),
				IsSorted:       info.GetIsSorted(),
				StorageVersion: info.GetStorageVersion(),
			})
		}
		return nil
	})
	return infos, err
}

var targetSizeRegex = regexp.MustCompile(`^([0-9]+(?:\.[0-9]+)?)\s*([a-zA-Z]*)$`)

// parseOptimizeTargetSize parses a target segment size string ("512MB", "1GB",
// "1.2gb") into whole MB, mirroring the pymilvus / C++ SDKs. An empty string
// means the caller did not specify a target: like pymilvus's optimize(), the
// returned MB is the default sentinel (1<<63)-1, which drives the server's
// force-merge ManualTrigger path instead of the TargetSize==0 branch. The
// normalized string stays empty so OptimizeResult.TargetSize still reports
// "unspecified". The server interprets ManualCompactionRequest TargetSize in MB.
func parseOptimizeTargetSize(targetSize string) (int64, string, error) {
	text := strings.TrimSpace(targetSize)
	if text == "" {
		return math.MaxInt64, "", nil
	}
	m := targetSizeRegex.FindStringSubmatch(text)
	if m == nil {
		return 0, "", merr.WrapErrParameterInvalidMsg("invalid target size: %s", targetSize)
	}
	num, err := strconv.ParseFloat(m[1], 64)
	if err != nil || num <= 0 {
		return 0, "", merr.WrapErrParameterInvalidMsg("invalid target size: %s", targetSize)
	}
	var multiplier float64
	switch strings.ToUpper(m[2]) {
	case "", "B":
		multiplier = 1
	case "KB":
		multiplier = 1 << 10
	case "MB":
		multiplier = 1 << 20
	case "GB":
		multiplier = 1 << 30
	case "TB":
		multiplier = 1 << 40
	case "PB":
		multiplier = 1 << 50
	default:
		return 0, "", merr.WrapErrParameterInvalidMsg("invalid target size unit: %s", targetSize)
	}
	// Reject sizes whose MB conversion exceeds int64 (mirroring pymilvus's
	// _TARGET_SIZE_MAX_MB = (1<<63)-1) so an absurd target fails fast client-side
	// instead of overflowing on conversion to the wire.
	mbFloat := num * multiplier / (1 << 20)
	if mbFloat > float64(math.MaxInt64) {
		return 0, "", merr.WrapErrParameterInvalidMsg("target size too large: %s", targetSize)
	}
	mb := int64(mbFloat)
	if mb <= 0 {
		return 0, "", merr.WrapErrParameterInvalidMsg("target size must be at least 1MB: %s", targetSize)
	}
	return mb, strconv.FormatInt(mb, 10) + "MB", nil
}

// waitInterval waits for the given interval, returning early if ctx is done.
func waitInterval(ctx context.Context, interval time.Duration) error {
	timer := time.NewTimer(interval)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// OptimizeTask tracks an optimize operation issued by Client.Optimize. Await
// runs the whole orchestration: wait for vector indexes to build, force-merge
// compaction with an optional target size, wait for compaction to complete,
// wait for index rebuild, and refresh the collection load if it is loaded.
// Optimize progress stages, aligned with the pymilvus / Java / C++ SDKs.
const (
	optimizeProgressWaitingIndexes    = "waiting for indexes"
	optimizeProgressCompacting        = "compacting"
	optimizeProgressWaitingCompaction = "waiting for compaction"
	optimizeProgressIndexRebuild      = "waiting for index rebuild"
	optimizeProgressRefreshingLoad    = "refreshing load"
	optimizeProgressSkipRefreshLoad   = "collection not loaded; skip refreshLoad"
)

// OptimizeResult reports the outcome of an optimize orchestration, mirroring
// the pymilvus OptimizeResult / Java OptimizeResp.
type OptimizeResult struct {
	Status         string // "success"
	CollectionName string
	CompactionID   int64
	TargetSize     string   // normalized, e.g. "512MB"; empty when the server default was used
	Progress       []string // completed progress stages
}

// OptimizeTask tracks an optimize operation issued by Client.Optimize. Await
// runs the whole orchestration: wait for vector indexes to build, force-merge
// compaction with an optional target size, wait for compaction to complete,
// wait for index rebuild, and refresh the collection load if it is loaded.
// Await is idempotent: calling it again (or concurrently) returns the cached
// result instead of re-running the orchestration.
type OptimizeTask struct {
	client       *Client
	collection   string
	targetSizeMB int64
	targetSize   string
	interval     time.Duration

	mu       sync.RWMutex
	started  bool
	done     bool
	doneChan chan struct{}
	err      error
	progress []string
	result   *OptimizeResult
}

// Await runs the optimize orchestration once. A second (or concurrent) call
// returns the cached outcome instead of re-running, preventing duplicate
// force-merge compactions. If the awaiting context is canceled or expires
// mid-orchestration (after the force-merge compaction was triggered
// server-side), the cancellation is cached as a terminal outcome: a later
// Await returns it instead of resuming, because resuming would re-trigger a
// compaction. Create a new OptimizeTask to observe the server-side outcome.
func (t *OptimizeTask) Await(ctx context.Context) error {
	t.mu.Lock()
	if t.done {
		err := t.err
		t.mu.Unlock()
		return err
	}
	if t.started {
		doneChan := t.doneChan
		t.mu.Unlock()
		select {
		case <-doneChan:
			t.mu.RLock()
			defer t.mu.RUnlock()
			return t.err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	t.started = true
	t.mu.Unlock()

	err := t.run(ctx)

	t.mu.Lock()
	t.done = true
	t.err = err
	close(t.doneChan)
	t.mu.Unlock()
	return err
}

// run executes the optimize orchestration.
func (t *OptimizeTask) run(ctx context.Context) error {
	coll, err := t.client.DescribeCollection(ctx, NewDescribeCollectionOption(t.collection))
	if err != nil {
		return err
	}

	vectorFields := make([]string, 0, len(coll.Schema.Fields))
	for _, field := range coll.Schema.Fields {
		if field.DataType.IsVectorType() {
			vectorFields = append(vectorFields, field.Name)
		}
	}

	var indexNames []string
	for _, field := range vectorFields {
		names, err := t.client.ListIndexes(ctx, NewListIndexOption(t.collection).WithFieldName(field))
		if err != nil {
			return err
		}
		indexNames = append(indexNames, names...)
	}

	// If the collection has no vector indexes, waitIndexes is a no-op and the
	// orchestration proceeds without an index gate, matching pymilvus.
	t.addProgress(optimizeProgressWaitingIndexes)
	if err := t.waitIndexes(ctx, indexNames); err != nil {
		return err
	}

	compactOpt := NewCompactOption(t.collection)
	if t.targetSizeMB > 0 {
		compactOpt = compactOpt.WithTargetSize(t.targetSizeMB)
	}
	t.addProgress(optimizeProgressCompacting)
	compactionID, err := t.client.Compact(ctx, compactOpt)
	if err != nil {
		return err
	}

	t.addProgress(optimizeProgressWaitingCompaction)
	if err := t.waitCompaction(ctx, compactionID); err != nil {
		return err
	}

	t.addProgress(optimizeProgressIndexRebuild)
	if err := t.waitIndexes(ctx, indexNames); err != nil {
		return err
	}

	loadState, err := t.client.GetLoadState(ctx, NewGetLoadStateOption(t.collection))
	if err != nil {
		return err
	}
	if loadState.State == entity.LoadStateLoaded {
		t.addProgress(optimizeProgressRefreshingLoad)
		loadTask, err := t.client.RefreshLoad(ctx, NewRefreshLoadOption(t.collection))
		if err != nil {
			return err
		}
		if err := loadTask.Await(ctx); err != nil {
			return err
		}
	} else {
		t.addProgress(optimizeProgressSkipRefreshLoad)
	}

	t.mu.Lock()
	t.result = &OptimizeResult{
		Status:         "success",
		CollectionName: t.collection,
		CompactionID:   compactionID,
		TargetSize:     t.targetSize,
		Progress:       append([]string(nil), t.progress...),
	}
	t.mu.Unlock()
	return nil
}

// addProgress appends a completed stage.
func (t *OptimizeTask) addProgress(stage string) {
	t.mu.Lock()
	t.progress = append(t.progress, stage)
	t.mu.Unlock()
}

// Result returns the optimize result after Await completes successfully, or
// nil if Await failed or has not run.
func (t *OptimizeTask) Result() *OptimizeResult {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.result
}

// GetCompactionID returns the compaction ID issued by the force-merge compact
// step, once Await has completed.
func (t *OptimizeTask) GetCompactionID() int64 {
	if r := t.Result(); r != nil {
		return r.CompactionID
	}
	return 0
}

// waitIndexes polls DescribeIndex for each index until it is FINISHED (or
// NONE), failing if an index build reports FAILED.
func (t *OptimizeTask) waitIndexes(ctx context.Context, indexNames []string) error {
	for {
		allFinished := true
		for _, name := range indexNames {
			desc, err := t.client.DescribeIndex(ctx, NewDescribeIndexOption(t.collection, name))
			if err != nil {
				return err
			}
			switch commonpb.IndexState(desc.State) {
			case commonpb.IndexState_Failed:
				return merr.WrapErrServiceInternal(fmt.Sprintf("index %s failed to build during optimize", name))
			case commonpb.IndexState_Finished, commonpb.IndexState_IndexStateNone:
			default:
				allFinished = false
			}
		}
		if allFinished {
			return nil
		}
		if err := waitInterval(ctx, t.interval); err != nil {
			return err
		}
	}
}

// waitCompaction polls GetCompactionState until the compaction COMPLETES,
// failing if any plan failed.
func (t *OptimizeTask) waitCompaction(ctx context.Context, compactionID int64) error {
	for {
		var state commonpb.CompactionState
		var failedPlan int64
		err := t.client.callService(func(milvusService milvuspb.MilvusServiceClient) error {
			resp, err := milvusService.GetCompactionState(ctx, &milvuspb.GetCompactionStateRequest{
				CompactionID: compactionID,
			})
			if err = merr.CheckRPCCall(resp, err); err != nil {
				return err
			}
			state = resp.GetState()
			failedPlan = resp.GetFailedPlanNo()
			return nil
		})
		if err != nil {
			return err
		}
		if failedPlan > 0 {
			return merr.WrapErrServiceInternal(fmt.Sprintf("compaction %d failed during optimize", compactionID))
		}
		if state == commonpb.CompactionState_Completed {
			return nil
		}
		if err := waitInterval(ctx, t.interval); err != nil {
			return err
		}
	}
}

// Optimize adjusts a collection's segment sizes for better query performance.
// It waits for vector indexes to finish building, triggers a force-merge
// compaction with an optional target size, waits for the compaction and the
// index rebuild, and refreshes the collection load if it is loaded — matching
// the pymilvus / Java / C++ SDKs' optimize orchestration. It returns an
// OptimizeTask to await; the database is carried by the client's dbname
// metadata header.
func (c *Client) Optimize(ctx context.Context, option OptimizeOption, callOptions ...grpc.CallOption) (*OptimizeTask, error) {
	targetSizeMB, targetSize, err := parseOptimizeTargetSize(option.TargetSize())
	if err != nil {
		return nil, err
	}
	return &OptimizeTask{
		client:       c,
		collection:   option.CollectionName(),
		targetSizeMB: targetSizeMB,
		targetSize:   targetSize,
		interval:     option.CheckInterval(),
		doneChan:     make(chan struct{}),
	}, nil
}
