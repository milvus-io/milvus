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

package queryclient

import (
	"context"

	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/queryclient/nodes"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

var _ frame.ScanRuntime = (*shardScanner)(nil)

func newSearchScanRequest(plan frame.CompiledSearchPlan, stream bool, retryErrors []error) *searchScanRequest {
	return &searchScanRequest{
		Req: plan.Request, MVCC: plan.Binding.MVCC, BarrierMVCC: plan.Binding.BarrierMVCC,
		AllowStreaming: stream, ReduceStreamChunkBytes: plan.ReduceStreamChunkBytes, RetryErrors: retryErrors,
	}
}

func (c *shardScanner) search(ctx context.Context, plan frame.CompiledSearchPlan, stream bool, retryErrors []error) (*searchScanResult, error) {
	r, err := c.scanSearch(ctx, newSearchScanRequest(plan, stream, retryErrors))
	if err == nil && r == nil {
		return nil, merr.WrapErrServiceInternalMsg("QueryView Search returned a nil result")
	}
	return r, err
}

func (c *shardScanner) SearchBatch(ctx context.Context, plan frame.CompiledSearchPlan) ([]*internalpb.SearchResults, []frame.ShardPlan, error) {
	r, err := c.search(ctx, plan, false, nil)
	if err != nil {
		return nil, nil, c.classifyLoadError(ctx, plan.Binding, err)
	}
	return r.Results, r.GetPlans(), nil
}

func (c *shardScanner) SearchStream(ctx context.Context, plan frame.CompiledSearchPlan, consume func(context.Context, *frame.SearchStreamBundle) (*frame.SearchFrame, error)) (*frame.SearchFrame, error) {
	var fallback *frame.SearchBatch
	out, plans, err := scanStreamAttempts(ctx, c, plan.Binding, func(previous []error) (*frame.SearchStreamBundle, error) {
		return c.openSearchStream(ctx, plan, previous)
	}, func(ctx context.Context, b *frame.SearchStreamBundle) (*frame.SearchFrame, error) {
		if b.Batch != nil {
			fallback = b.Batch
			return nil, nil
		}
		return consume(ctx, b)
	})
	if err != nil {
		return nil, err
	}
	// Batch materialization records the completed scan before reduction.
	// A reducer failure must never reopen the stream or double-charge reads.
	if fallback != nil {
		out, err = nodes.ReduceSearchFallback(ctx, plan, fallback)
		if err != nil {
			return nil, c.classifyLoadError(ctx, plan.Binding, err)
		}
		return out, nil
	}
	out.AttachPlans(plans)
	if plan.OnScanned != nil {
		plan.OnScanned(out.ExecutionMeta)
	}
	return out, nil
}

func (c *shardScanner) openSearchStream(ctx context.Context, plan frame.CompiledSearchPlan, retryErrors []error) (*frame.SearchStreamBundle, error) {
	r, err := c.search(ctx, plan, true, retryErrors)
	if err != nil {
		return nil, err
	}
	return r.streamBundle(), nil
}

func (r *searchScanResult) streamBundle() *frame.SearchStreamBundle {
	if r.Stream == nil && r.SubStreams == nil {
		batch := &frame.SearchBatch{Results: r.Results, ExecutionMeta: frame.ExecutionMeta{Plans: r.GetPlans()}}
		return &frame.SearchStreamBundle{Batch: batch}
	}
	return &frame.SearchStreamBundle{Stream: r.Stream, SubStreams: r.SubStreams, GetPlans: r.GetPlans}
}

func newQueryScanRequest(plan frame.CompiledQueryPlan, stream bool, retryErrors []error) *queryScanRequest {
	return &queryScanRequest{
		Req: plan.Request, Schema: plan.Binding.ReadSchema, Plans: plan.Binding.RetainedPlans,
		MVCC: plan.Binding.MVCC, BarrierMVCC: plan.Binding.BarrierMVCC,
		AllowStreaming: stream, ReduceStreamChunkBytes: plan.ReduceStreamChunkBytes, RetryErrors: retryErrors,
	}
}

func (c *shardScanner) query(ctx context.Context, plan frame.CompiledQueryPlan, stream bool, retryErrors []error) (*queryScanResult, error) {
	r, err := c.scanQuery(ctx, newQueryScanRequest(plan, stream, retryErrors))
	if err == nil && r == nil {
		return nil, merr.WrapErrServiceInternalMsg("QueryView Query returned a nil result")
	}
	return r, err
}

func (c *shardScanner) QueryBatch(ctx context.Context, plan frame.CompiledQueryPlan) ([]*internalpb.RetrieveResults, []frame.ShardPlan, error) {
	r, err := c.query(ctx, plan, false, nil)
	if err != nil {
		return nil, nil, c.classifyLoadError(ctx, plan.Binding, err)
	}
	return r.Results, r.GetPlans(), nil
}

func (c *shardScanner) QueryStream(ctx context.Context, plan frame.CompiledQueryPlan, consume func(context.Context, *frame.QueryStreamHandle) (*frame.QueryBatch, error)) (*frame.QueryBatch, error) {
	out, plans, err := scanStreamAttempts(ctx, c, plan.Binding, func(previous []error) (*frame.QueryStreamHandle, error) {
		return c.openQueryStream(ctx, plan, previous)
	}, func(ctx context.Context, h *frame.QueryStreamHandle) (*frame.QueryBatch, error) {
		if h.Batch != nil {
			return h.Batch, nil
		}
		return consume(ctx, h)
	})
	if err != nil {
		return nil, err
	}
	if plans != nil {
		out.AttachPlans(plans)
		// A streamed page is a single result, even when it has no rows.
		if len(out.Results) == 1 {
			out.Results[0].FeatureBits = out.FeatureBits
		}
	}
	return out, nil
}

func (c *shardScanner) openQueryStream(ctx context.Context, plan frame.CompiledQueryPlan, retryErrors []error) (*frame.QueryStreamHandle, error) {
	r, err := c.query(ctx, plan, true, retryErrors)
	if err != nil {
		return nil, err
	}
	return r.streamHandle(plan), nil
}

func (r *queryScanResult) streamHandle(plan frame.CompiledQueryPlan) *frame.QueryStreamHandle {
	if r.Stream == nil {
		return &frame.QueryStreamHandle{Batch: frame.NewQueryBatch(r.Results, plan.Binding, r.GetPlans(), plan.Purpose)}
	}
	return &frame.QueryStreamHandle{Stream: r.Stream, GetPlans: r.GetPlans}
}

type scanStream interface {
	Close() error
	CloseAndMeta() ([]frame.ShardPlan, error)
}

// consumeAttempt joins the cancellation callback as well as the receivers.
// A synchronous deferred Close alone cannot wake a blocked Recv.
func consumeAttempt[S scanStream, T any](ctx context.Context, stream S, consume func(context.Context, S) (T, error)) (out T, plans []frame.ShardPlan, recvErr, closeErr error) {
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(done)
		_ = stream.Close()
	})
	defer func() {
		if !stop() {
			<-done
		}
		if recvErr != nil || ctx.Err() != nil {
			closeErr = stream.Close()
		} else {
			plans, closeErr = stream.CloseAndMeta()
		}
	}()
	out, recvErr = consume(ctx, stream)
	return
}

// scanStreamAttempts owns one logical stream. Never convert worker errors
// before retry: the shard client needs the original worker and replica IDs.
func scanStreamAttempts[S scanStream, T any](ctx context.Context, c *shardScanner, binding *frame.ReadBinding,
	open func([]error) (S, error), consume func(context.Context, S) (T, error),
) (T, []frame.ShardPlan, error) {
	var zero T
	var retryErrors []error
	var lastErr error
	for range max(1, c.MaxRetries()) {
		if err := ctx.Err(); err != nil {
			return zero, nil, err
		}
		stream, err := open(retryErrors)
		if err != nil {
			if ctx.Err() != nil {
				return zero, nil, ctx.Err()
			}
			lastErr = err
			// Some transports expose retryable ViewErrors during setup.
			// These consume budget but do not identify a failed receiver.
			if viewerror.AsViewError(err).IsRetryable() {
				continue
			}
			break
		}

		out, plans, recvErr, closeErr := consumeAttempt(ctx, stream, consume)
		if closeErr != nil && recvErr != nil {
			mlog.Warn(ctx, "failed to close result stream after receive failure", mlog.Err(closeErr))
		}
		if err := ctx.Err(); err != nil {
			return zero, nil, err
		}
		if recvErr == nil {
			if closeErr != nil {
				lastErr = closeErr
				break
			}
			return out, plans, nil
		}
		lastErr = recvErr
		if !retryableQueryError(recvErr) {
			break
		}
		retryErrors = append(retryErrors, recvErr)
	}
	err := c.classifyLoadError(ctx, binding, lastErr)
	if ctx.Err() != nil {
		return zero, nil, ctx.Err()
	}
	return zero, nil, err
}

// ScanRetained dispatches only to the winning workers. In particular an empty
// selection never falls through to channel discovery or Phase 1.
func (c *shardScanner) ScanRetained(ctx context.Context, req frame.RetainedScanRequest) (*frame.QueryBatch, error) {
	if req.Plans == nil {
		return nil, merr.WrapErrServiceInternalMsg("missing retained shard plans")
	}
	var results []*internalpb.RetrieveResults
	if len(req.Plans) > 0 {
		result, err := c.queryRetainedPlans(ctx, &queryScanRequest{
			Req: req.Req, Schema: req.Binding.ReadSchema, Plans: req.Plans, PercentileCandidates: req.PercentileCandidates,
		})
		if err != nil {
			if req.SkipLoadClassify {
				return nil, ToMilvusError(err)
			}
			return nil, c.classifyLoadError(ctx, req.Binding, err)
		}
		results = result.Results
	}
	batch := frame.NewQueryBatch(results, req.Binding, req.Plans, req.Purpose)
	if req.Req.GetCollectQueryReadUsage() {
		if err := batch.CollectReadUsage(); err != nil {
			return nil, err
		}
	}
	return batch, nil
}
