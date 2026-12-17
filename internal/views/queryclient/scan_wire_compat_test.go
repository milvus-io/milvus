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

	"github.com/bytedance/mockey"
	"go.opentelemetry.io/otel/trace"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	queryreducestream "github.com/milvus-io/milvus/internal/util/queryutil/reduce_stream"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/queryclient/nodes"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// Preserve the fixtures' pre-migration boundaries without duplicating any
// stream consumption, retry logic, cursor encoding or result processing.
var (
	appendFinalSearchChunk = nodes.AppendFinalSearchChunk
	lastPageCursorState    = frame.LastPageCursorState
	encodeSearchIterCursor = frame.EncodeSearchIterCursor
	decodeSearchIterCursor = frame.DecodeSearchIterCursor
	int64ToBigEndianBytes  = frame.Int64ToBigEndianBytes
)

func (t *queryScanFixture) consumeQueryResultStream(stream queryreducestream.ReduceStream) (*internalpb.RetrieveResults, error) {
	return nodes.ConsumeQueryResultStream(stream, t.RetrieveRequest, paramtable.Get().QuotaConfig.MaxOutputSize.GetAsInt64())
}

func (t *searchFixture) consumeSearchResultStream(stream searchreducestream.ReduceStream, request *internalpb.SearchRequest, info searchScoreInfo, collect func(*internalpb.SearchResults)) (*milvuspb.SearchResults, searchScoreInfo, error) {
	data, info, err := nodes.ConsumeSearchResultStream(stream, request, info, t.searchScanPlan(), collect)
	if err != nil {
		return nil, info, err
	}
	return &milvuspb.SearchResults{Status: merr.Success(), Results: data}, info, nil
}

func (t *searchFixture) consumeHybridResultStreams(streams []searchreducestream.ReduceStream, _ func(*internalpb.SearchResults)) ([]*milvuspb.SearchResults, []searchScoreInfo, error) {
	client := &fakeShardScanner{searchResult: &searchScanResult{SubStreams: streams}}
	defer mockey.Mock((*shardScanner).scanSearch).To(client.scanSearch).Build().UnPatch()
	scan := nodes.StreamSearchNode{Plan: t.searchScanPlan(), Scanner: client.runtime(nil)}
	ctx := t.TraceCtx()
	if ctx == nil {
		ctx = context.TODO()
	}
	out, err := scan.Run(ctx, nil, nil)
	if err != nil {
		return nil, nil, err
	}
	return searchResultsFromFrame(out.Output), out.Output.Scores, nil
}

func pipelineResult(f *frame.SearchFrame, cost segcore.StorageCost, err error) (*milvuspb.SearchResults, segcore.StorageCost, error) {
	if err != nil {
		return nil, cost, err
	}
	return searchResultsFromFrame(f)[0], cost, nil
}

func (p *pipelineFixture) Run(ctx context.Context, span trace.Span, parts []*internalpb.SearchResults, cost segcore.StorageCost) (*milvuspb.SearchResults, segcore.StorageCost, error) {
	return pipelineResult(p.runBatch(ctx, span, parts, cost))
}

func (p *pipelineFixture) RunFromReduced(ctx context.Context, span trace.Span, reduced []*milvuspb.SearchResults, infos []searchScoreInfo, cost segcore.StorageCost) (*milvuspb.SearchResults, segcore.StorageCost, error) {
	return pipelineResult(p.runFromReduced(ctx, span, reduced, infos, cost))
}
