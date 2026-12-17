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

package frame

import (
	"context"
	"sync"

	queryreducestream "github.com/milvus-io/milvus/internal/util/queryutil/reduce_stream"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Plans are immutable across stream attempts. The request carries the worker
// window, which can differ from the user's final window for ORDER BY.
type CompiledSearchPlan struct {
	Request                *internalpb.SearchRequest
	Binding                *ReadBinding
	Scores                 []ScoreInfo
	OrderBy                bool
	OnScanned              func(ExecutionMeta)
	Reduce                 SearchReduceSpec
	ReduceStreamChunkBytes int
	MaxOutputSize          int64
}

type CompiledQueryPlan struct {
	Request                *internalpb.RetrieveRequest
	Binding                *ReadBinding
	Purpose                QueryPurpose
	Public                 bool
	OnScanned              func(QueryMeta)
	ReduceStreamChunkBytes int
	MaxOutputSize          int64
}

// Each stream callback materializes one attempt. The runtime owns retries,
// cancellation, closing the streams and publishing the winning plans.
type SearchScanner interface {
	SearchBatch(context.Context, CompiledSearchPlan) ([]*internalpb.SearchResults, []ShardPlan, error)
	SearchStream(context.Context, CompiledSearchPlan, func(context.Context, *SearchStreamBundle) (*SearchFrame, error)) (*SearchFrame, error)
}

type QueryScanner interface {
	QueryBatch(context.Context, CompiledQueryPlan) ([]*internalpb.RetrieveResults, []ShardPlan, error)
	QueryStream(context.Context, CompiledQueryPlan, func(context.Context, *QueryStreamHandle) (*QueryBatch, error)) (*QueryBatch, error)
}

// RetainedScanRequest uses exactly the parent selection, including a non-nil
// empty slice. Candidate scans replace only the planned percentile targets.
type RetainedScanRequest struct {
	Binding              *ReadBinding
	Plans                []ShardPlan
	Req                  *internalpb.RetrieveRequest
	Purpose              QueryPurpose
	PercentileCandidates bool
	SkipLoadClassify     bool
}

type RetainedScanner interface {
	ScanRetained(context.Context, RetainedScanRequest) (*QueryBatch, error)
}

// ScanRuntime exposes materialized results and terminal Milvus errors. Only
// an ordinary scan can select a new view or retry failed workers.
type ScanRuntime interface {
	SearchScanner
	QueryScanner
	RetainedScanner
}

type Scanner = ScanRuntime

var (
	_ dag.WakeableStream = (*SearchStreamBundle)(nil)
	_ dag.WakeableStream = (*QueryStreamHandle)(nil)
)

// Snapshot the winning plans exactly once, after all producers have stopped.
// Concurrent Close calls must not wait for a metadata reader.
type streamPlans struct {
	once  sync.Once
	plans []ShardPlan
}

func (p *streamPlans) afterClose(err error, get func() []ShardPlan) ([]ShardPlan, error) {
	if err != nil || get == nil {
		return nil, err
	}
	p.once.Do(func() { p.plans = get() })
	return p.plans, nil
}

// SearchStreamBundle owns either Stream or all SubStreams, including a
// one-path hybrid. An adapter for an optional streaming transport can instead
// supply a materialized Batch. No live stream escapes into a frame.
type SearchStreamBundle struct {
	Stream     searchreducestream.ReduceStream
	SubStreams []searchreducestream.ReduceStream
	Batch      *SearchBatch
	GetPlans   func() []ShardPlan

	once     sync.Once
	closeErr error
	final    streamPlans
}

func (b *SearchStreamBundle) Close() error {
	b.once.Do(func() {
		if b.Stream != nil {
			b.closeErr = closeStream(b.Stream)
			return
		}
		// A child may wait for a sibling's receiver during Close. Wake every
		// child before joining and combine errors in request order.
		errs := make([]error, len(b.SubStreams))
		var wg sync.WaitGroup
		for i, stream := range b.SubStreams {
			if stream != nil {
				wg.Go(func() { errs[i] = closeStream(stream) })
			}
		}
		wg.Wait()
		b.closeErr = merr.Combine(errs...)
	})
	return b.closeErr
}

func (b *SearchStreamBundle) CloseAndMeta() ([]ShardPlan, error) {
	return b.final.afterClose(b.Close(), b.GetPlans)
}

// QueryStreamHandle reads the winning plans only after a possible pre-output
// shard restart has stopped writing them.
type QueryStreamHandle struct {
	Stream   queryreducestream.ReduceStream
	Batch    *QueryBatch
	GetPlans func() []ShardPlan

	once     sync.Once
	closeErr error
	final    streamPlans
}

func (h *QueryStreamHandle) Close() error {
	h.once.Do(func() {
		if h.Stream != nil {
			h.closeErr = closeStream(h.Stream)
		}
	})
	return h.closeErr
}

func (h *QueryStreamHandle) CloseAndMeta() ([]ShardPlan, error) {
	return h.final.afterClose(h.Close(), h.GetPlans)
}

// Close can run in a cancellation callback outside the DAG worker.
func closeStream(s dag.WakeableStream) (err error) {
	defer func() {
		if v := recover(); v != nil {
			err = merr.WrapErrServiceInternalMsg("panic closing reduce stream: %v", v)
		}
	}()
	return s.Close()
}

// Layout is derived after applying packed placeholders, before changing the
// worker offset for grouped ORDER BY.
func (p CompiledSearchPlan) Layout() SearchLayout {
	r := p.Request
	ids := r.GetGroupByFieldIds()
	if len(ids) == 0 && r.GetGroupByFieldId() > 0 {
		ids = []int64{r.GetGroupByFieldId()}
	}
	advanced := len(r.GetSubReqs()) > 0
	layout := SearchLayout{
		IsAdvanced: advanced, SubReqs: r.GetSubReqs(), NQ: r.GetNq(), TopK: r.GetTopk(), Offset: r.GetOffset(), Scores: p.Scores,
		GroupByFieldIDs: ids, GroupSize: r.GetGroupSize(), PreserveCandidates: advanced && len(ids) > 0,
	}
	for _, sub := range r.GetSubReqs() {
		if sub.GetGroupByFieldId() > 0 {
			layout.PreserveCandidates = true
			break
		}
	}
	return layout
}
