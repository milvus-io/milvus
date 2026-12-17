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
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

var _ frame.Scanner = (*shardScanner)(nil)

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
		return nil, nil, err
	}
	return r.Results, r.GetPlans(), nil
}

func (c *shardScanner) SearchStream(ctx context.Context, plan frame.CompiledSearchPlan, retryErrors []error) (*frame.SearchStreamBundle, error) {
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
		return nil, nil, err
	}
	return r.Results, r.GetPlans(), nil
}

func (c *shardScanner) QueryStream(ctx context.Context, plan frame.CompiledQueryPlan, retryErrors []error) (*frame.QueryStreamHandle, error) {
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
