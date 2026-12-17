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

package nodes

import (
	"context"
	"io"
	"sync"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type BatchSearchScanNode struct {
	ID          dag.NodeID
	Plan        frame.CompiledSearchPlan
	Placeholder dag.Ref[*frame.PackedPlaceholder]
	Scanner     frame.SearchScanner
	Classify    frame.LoadErrorClassifier
}

func (n BatchSearchScanNode) Spec() dag.NodeSpec {
	spec := dag.NodeSpec{ID: n.ID, Kind: frame.KindScan}
	if n.Placeholder.NodeID() != "" {
		spec = spec.WithDeps(n.Placeholder)
	}
	return spec
}

func (n BatchSearchScanNode) prepare(in dag.Inputs) (frame.CompiledSearchPlan, error) {
	plan := n.Plan
	var packed *frame.PackedPlaceholder
	if n.Placeholder.NodeID() != "" {
		var err error
		packed, err = dag.MustRead(in, n.Placeholder)
		if err != nil {
			return plan, err
		}
	}
	if packed != nil {
		req, err := packed.ApplyToSearchRequest(plan.Request)
		if err != nil {
			return plan, err
		}
		plan.Request = req
	} else {
		plan.Request = frame.CopySearchRequest(plan.Request)
	}
	plan.Request.IsAdvanced = len(plan.Request.SubReqs) > 0
	return plan, nil
}

func (n BatchSearchScanNode) Run(ctx context.Context, _ *dag.ExecContext, in dag.Inputs) (dag.Result[*frame.SearchBatch], error) {
	plan, err := n.prepare(in)
	if err != nil {
		return dag.Result[*frame.SearchBatch]{}, err
	}
	results, plans, err := n.Scanner.SearchBatch(ctx, plan)
	if err != nil {
		return dag.Result[*frame.SearchBatch]{}, terminalScanError(ctx, n.Classify, err)
	}
	batch, err := MaterializeSearchBatch(ctx, plan, results, plans)
	if err != nil {
		return dag.Result[*frame.SearchBatch]{}, err
	}
	return dag.Continue(batch, batch.ScanCost), nil
}

// MaterializeSearchBatch also supports tasks with an already populated raw
// result buffer. Record completed reads once, before any processing can fail.
func MaterializeSearchBatch(ctx context.Context, plan frame.CompiledSearchPlan, results []*internalpb.SearchResults, plans []frame.ShardPlan) (*frame.SearchBatch, error) {
	b := &frame.SearchBatch{ExecutionMeta: frame.NewExecutionMeta(plan.Binding, plans), SearchLayout: plan.Layout(), Results: results}
	for _, r := range results {
		collectSearchMetadata(&b.ExecutionMeta, r)
	}
	if plan.Request.GetCollectSearchReadUsage() {
		usage, err := querymeter.CollectSearchUsage(results)
		if err != nil {
			return nil, err
		}
		if meter := querymeter.SearchUsageFromContext(ctx); meter != nil {
			if err := meter.AddRead(usage); err != nil {
				return nil, err
			}
		}
		b.ReadUsage = usage
	}
	if plan.OnScanned != nil {
		plan.OnScanned(b.ExecutionMeta)
	}
	return b, nil
}

func collectSearchMetadata(meta *frame.ExecutionMeta, r *internalpb.SearchResults) {
	meta.FeatureBits |= r.GetFeatureBits()
	meta.IsTopkReduce = meta.IsTopkReduce || r.GetIsTopkReduce()
	meta.IsRecallEvaluation = meta.IsRecallEvaluation || r.GetIsRecallEvaluation()
	meta.RelatedDataSize += r.GetCostAggregation().GetTotalRelatedDataSize()
	meta.ScanCost.ScannedRemoteBytes += r.GetScannedRemoteBytes()
	meta.ScanCost.ScannedTotalBytes += r.GetScannedTotalBytes()
	for ch, ts := range r.GetChannelsMvcc() {
		if meta.ChannelSnapshots == nil {
			meta.ChannelSnapshots = make(map[string]uint64)
		}
		meta.ChannelSnapshots[ch] = ts
	}
}

type StreamSearchNode BatchSearchScanNode

func (n StreamSearchNode) Spec() dag.NodeSpec {
	return BatchSearchScanNode(n).Spec()
}

func (n StreamSearchNode) Run(ctx context.Context, _ *dag.ExecContext, in dag.Inputs) (dag.Result[*frame.SearchFrame], error) {
	out, batch, err := n.Scan(ctx, in)
	if err != nil {
		return dag.Result[*frame.SearchFrame]{}, err
	}
	if batch != nil {
		out, err = reduceSearchBatch(ctx, batch, n.Plan.Reduce)
		if err != nil {
			return dag.Result[*frame.SearchFrame]{}, err
		}
	} else {
		if n.Plan.OnScanned != nil {
			n.Plan.OnScanned(out.ExecutionMeta)
		}
		for i, data := range out.Results {
			out.Results[i] = WithFieldNames(out.Binding.ReadSchema, data)
		}
	}
	return dag.Continue(out, out.ScanCost), nil
}

// Scan lets the split Execute/PostExecute host defer reduction when a client
// accepts AllowStreaming but returns a batch. The host names columns at its
// RunFromReduced boundary. Run names them before publishing to the DAG.
func (n StreamSearchNode) Scan(ctx context.Context, in dag.Inputs) (*frame.SearchFrame, *frame.SearchBatch, error) {
	plan, err := BatchSearchScanNode(n).prepare(in)
	if err != nil {
		return nil, nil, err
	}
	layout := plan.Layout()
	if !layout.IsAdvanced && plan.OrderBy && len(layout.GroupByFieldIDs) > 0 {
		// Final ORDER BY still needs the original window in layout.
		plan.Request.Offset = 0
	}
	var fallback *frame.SearchBatch
	out, plans, err := scanStreamAttempts(ctx, n.Scanner.MaxRetries(), n.Classify,
		func(previous []error) (*frame.SearchStreamBundle, error) {
			return n.Scanner.SearchStream(ctx, plan, previous)
		}, func(b *frame.SearchStreamBundle) (*frame.SearchFrame, error) {
			if b.Batch != nil {
				fallback = b.Batch
				return nil, nil
			}
			return consumeSearchBundle(b, plan, layout)
		})
	if err != nil {
		return nil, nil, err
	}
	if fallback != nil {
		batch, err := MaterializeSearchBatch(ctx, plan, fallback.Results, fallback.Plans)
		if err != nil {
			return nil, nil, err
		}
		batch.SearchLayout = layout
		return nil, batch, nil
	}
	// Pre-output recovery can replace plans. Preserve timestamps supplied
	// by received chunks, adding frontiers for empty shards after Close.
	out.Plans = plans
	for _, p := range plans {
		out.FeatureBits |= frame.ExecutionSummaryFeatureBits(p.ExecutionSummary)
		if _, ok := out.ChannelSnapshots[p.ShardID.VChannel]; !ok {
			out.ChannelSnapshots[p.ShardID.VChannel] = max(p.Mvcc.GetGrowingTimetick(), p.Mvcc.GetTransformingTimetick())
		}
	}
	return out, nil, nil
}

func consumeSearchBundle(b *frame.SearchStreamBundle, plan frame.CompiledSearchPlan, layout frame.SearchLayout) (*frame.SearchFrame, error) {
	requests := []*internalpb.SearchRequest{plan.Request}
	streams := []searchreducestream.ReduceStream{b.Stream}
	if layout.IsAdvanced {
		var err error
		requests, err = viewquery.BuildSubSearchRequests(plan.Request)
		if err != nil {
			return nil, err
		}
		streams = b.SubStreams
		if len(streams) != len(requests) {
			return nil, merr.WrapErrServiceInternalMsg("Hybrid result stream count does not match sub-search count")
		}
	}
	for _, stream := range streams {
		if stream == nil {
			return nil, merr.WrapErrServiceInternalMsg("Hybrid result contains a nil sub-search stream")
		}
	}
	out := &frame.SearchFrame{SearchLayout: layout, Results: make([]*schemapb.SearchResultData, len(streams))}
	out.Binding = plan.Binding
	out.ChannelSnapshots = make(map[string]uint64)
	out.Scores = make([]frame.ScoreInfo, len(streams))
	var mu sync.Mutex
	collect := func(chunk *internalpb.SearchResults) {
		mu.Lock()
		defer mu.Unlock()
		collectSearchMetadata(&out.ExecutionMeta, chunk)
	}
	consume := func(i int) (err error) {
		defer func() {
			if v := recover(); v != nil {
				err = merr.WrapErrServiceInternalMsg("panic consuming Search stream %d: %v", i, v)
			}
		}()
		info := frame.ScoreInfo{MetricType: requests[i].GetMetricType()}
		if i < len(plan.Scores) {
			info.ScoreRewritten = plan.Scores[i].ScoreRewritten
		}
		data, score, err := ConsumeSearchResultStream(streams[i], requests[i], info, plan, collect)
		if err != nil {
			return err
		}
		out.Results[i] = data
		out.Scores[i] = score
		return nil
	}
	if !layout.IsAdvanced {
		if err := consume(0); err != nil {
			return nil, err
		}
	} else {
		var wg sync.WaitGroup
		var once sync.Once
		var first error
		for i := range streams {
			wg.Go(func() {
				if err := consume(i); err != nil {
					once.Do(func() {
						first = err
						_ = b.Close()
					})
				}
			})
		}
		wg.Wait()
		if first != nil {
			return nil, first
		}
	}
	for _, data := range out.Results {
		out.AllSearchCount += data.GetAllSearchCount()
	}
	return out, nil
}

// AppendFinalSearchChunk appends one already-reduced, ordered CHUNK to the final unary Search response.
// It does not rank or reduce hits. It applies offset and limit per query across CHUNK boundaries,
// copies the selected result data and metadata, restores non-rewritten distances,
// and returns appended field-data bytes for maxOutputSize accounting.
func AppendFinalSearchChunk(
	output *schemapb.SearchResultData,
	chunk *schemapb.SearchResultData,
	seenPerQuery []int64,
	offset int64,
	limit int64,
	scoreInfo frame.ScoreInfo,
	preserveCandidates bool,
) (int64, error) {
	if chunk.GetNumQueries() != output.GetNumQueries() {
		return 0, merr.WrapErrServiceInternalMsg("Search CHUNK nq %d does not match final result nq %d", chunk.GetNumQueries(), output.GetNumQueries())
	}
	chunkTopks := chunk.GetTopks()
	if len(chunkTopks) != len(seenPerQuery) || len(chunkTopks) != len(output.Topks) {
		return 0, merr.WrapErrServiceInternalMsg("Search CHUNK has %d per-query hit counts, expected %d counters and %d output counts", len(chunkTopks), len(seenPerQuery), len(output.Topks))
	}

	hitCount := typeutil.GetSizeOfIDs(chunk.GetIds())
	if len(chunk.GetScores()) != hitCount {
		return 0, merr.WrapErrServiceInternalMsg("Search CHUNK score count %d does not match hit count %d", len(chunk.GetScores()), hitCount)
	}
	if chunk.GetElementIndices() != nil && len(chunk.GetElementIndices().GetData()) != hitCount {
		return 0, merr.WrapErrServiceInternalMsg("Search CHUNK element index count %d does not match hit count %d", len(chunk.GetElementIndices().GetData()), hitCount)
	}

	totalTopK := int64(0)
	for _, count := range chunkTopks {
		if count < 0 {
			return 0, merr.WrapErrServiceInternalMsg("Search CHUNK contains a negative per-query hit count %d", count)
		}
		totalTopK += count
	}
	if totalTopK != int64(hitCount) {
		return 0, merr.WrapErrServiceInternalMsg("Search CHUNK Topks total %d does not match hit count %d", totalTopK, hitCount)
	}

	if len(output.GetOutputFields()) == 0 {
		output.OutputFields = append([]string(nil), chunk.GetOutputFields()...)
	}
	if output.GetPrimaryFieldName() == "" {
		output.PrimaryFieldName = chunk.GetPrimaryFieldName()
	}
	output.AllSearchCount += chunk.GetAllSearchCount()

	previous := typeutil.GetSizeOfIDs(output.GetIds())
	if previous > 0 && hitCount > 0 {
		if !sameIDLayout(output.GetIds(), chunk.GetIds()) {
			return 0, merr.WrapErrServiceInternalMsg("Search CHUNKs have inconsistent primary keys")
		}
		if (chunk.GetElementIndices() == nil) != (output.GetElementIndices() == nil) {
			return 0, merr.WrapErrServiceInternalMsg("Search CHUNKs have inconsistent element-level results")
		}
	}
	fields := chunk.GetFieldsData()
	var fieldIndexComputer *typeutil.FieldDataIdxComputer
	if len(chunk.GetFieldsData()) > 0 {
		if len(output.GetFieldsData()) > 0 && len(output.GetFieldsData()) != len(chunk.GetFieldsData()) {
			return 0, merr.WrapErrServiceInternalMsg("Search CHUNK field count %d does not match final result field count %d", len(chunk.GetFieldsData()), len(output.GetFieldsData()))
		}
		var err error
		fields, err = alignChunkFields(output.FieldsData, fields, hitCount, previous)
		if err != nil {
			return 0, err
		}
		if len(output.GetFieldsData()) == 0 {
			output.FieldsData = typeutil.PrepareResultFieldData(fields, output.GetNumQueries()*limit)
		}
		fieldIndexComputer = typeutil.NewFieldDataIdxComputer(fields)
	} else if len(output.GetFieldsData()) > 0 && hitCount > 0 {
		return 0, merr.WrapErrServiceInternalMsg("Search CHUNK is missing fields present in earlier CHUNKs")
	}
	chunkGroups := chunk.GetGroupByFieldValues()
	if len(chunkGroups) == 0 && chunk.GetGroupByFieldValue() != nil {
		chunkGroups = []*schemapb.FieldData{chunk.GetGroupByFieldValue()}
	}
	var groupIndexComputer *typeutil.FieldDataIdxComputer
	if len(chunkGroups) > 0 {
		if len(output.GetGroupByFieldValues()) > 0 && len(output.GetGroupByFieldValues()) != len(chunkGroups) {
			return 0, merr.WrapErrServiceInternalMsg("Search Chunk group-by field count changed")
		}
		var err error
		chunkGroups, err = alignChunkFields(output.GroupByFieldValues, chunkGroups, hitCount, previous)
		if err != nil {
			return 0, err
		}
		if len(output.GetGroupByFieldValues()) == 0 {
			output.GroupByFieldValues = typeutil.PrepareResultFieldData(chunkGroups, output.GetNumQueries()*limit)
		}
		groupIndexComputer = typeutil.NewFieldDataIdxComputer(chunkGroups)
	} else if len(output.GetGroupByFieldValues()) > 0 && hitCount > 0 {
		return 0, merr.WrapErrServiceInternalMsg("Search Chunk is missing group-by fields")
	}

	negateScore := !scoreInfo.LargerIsBetter()
	rowIndex := int64(0)
	var appendedSize int64
	for queryIndex := range seenPerQuery {
		seen := &seenPerQuery[queryIndex]
		count := chunkTopks[queryIndex]
		for i := int64(0); i < count; i++ {
			include := preserveCandidates || (*seen >= offset && output.Topks[queryIndex] < limit)
			*seen++
			if !include {
				rowIndex++
				continue
			}

			if fieldIndexComputer != nil {
				fieldIndexes := fieldIndexComputer.Compute(rowIndex)
				appendedSize += typeutil.AppendFieldData(output.FieldsData, fields, rowIndex, fieldIndexes...)
			}
			if groupIndexComputer != nil {
				fieldIndexes := groupIndexComputer.Compute(rowIndex)
				appendedSize += typeutil.AppendFieldData(output.GroupByFieldValues, chunkGroups, rowIndex, fieldIndexes...)
			}
			typeutil.AppendPKs(output.Ids, typeutil.GetPK(chunk.GetIds(), rowIndex))
			score := chunk.GetScores()[rowIndex]
			if negateScore {
				score *= -1
			}
			output.Scores = append(output.Scores, score)
			if chunk.GetElementIndices() != nil {
				if output.ElementIndices == nil {
					output.ElementIndices = &schemapb.LongArray{Data: make([]int64, 0, output.GetNumQueries()*limit)}
				}
				output.ElementIndices.Data = append(output.ElementIndices.Data, chunk.GetElementIndices().GetData()[rowIndex])
			}
			output.Topks[queryIndex]++
			rowIndex++
		}
	}
	return appendedSize, nil
}

func ConsumeSearchResultStream(
	stream searchreducestream.ReduceStream,
	request *internalpb.SearchRequest,
	scoreInfo frame.ScoreInfo,
	plan frame.CompiledSearchPlan,
	collectMetadata func(*internalpb.SearchResults),
) (*schemapb.SearchResultData, frame.ScoreInfo, error) {
	preserveCandidates := plan.Request.GetIsAdvanced() && (plan.Request.GetGroupByFieldId() > 0 || len(plan.Request.GetGroupByFieldIds()) > 0 || request.GetGroupByFieldId() > 0 || len(request.GetGroupByFieldIds()) > 0)
	offset := request.GetOffset()
	limit := request.GetTopk() - offset
	groupByFieldIDs := request.GetGroupByFieldIds()
	if len(groupByFieldIDs) == 0 && request.GetGroupByFieldId() > 0 {
		groupByFieldIDs = []int64{request.GetGroupByFieldId()}
	}
	if len(groupByFieldIDs) > 0 {
		offset = 0 // The final ReduceStream applies group offset before emitting hits.
		if plan.OrderBy {
			limit = request.GetTopk()
		}
		limit *= max(1, request.GetGroupSize())
	} else if plan.OrderBy {
		offset = 0
		limit = request.GetTopk()
	}
	if limit <= 0 {
		return nil, scoreInfo, merr.WrapErrServiceInternalMsg("invalid final Search limit %d", limit)
	}

	data := &schemapb.SearchResultData{
		NumQueries: request.GetNq(),
		TopK:       limit,
		Ids:        &schemapb.IDs{},
		Scores:     make([]float32, 0, request.GetNq()*limit),
		Topks:      make([]int64, request.GetNq()),
	}
	seenPerQuery := make([]int64, request.GetNq())
	var resultSize int64
	for {
		chunk, recvErr := stream.Recv()
		if errors.Is(recvErr, io.EOF) {
			break
		}
		if recvErr != nil {
			return nil, scoreInfo, recvErr
		}
		if chunk == nil || chunk.GetResultData() == nil {
			return nil, scoreInfo, merr.WrapErrServiceInternalMsg("final ReduceStream returned a CHUNK without result data")
		}

		collectMetadata(chunk)
		if chunk.GetMetricType() != "" {
			scoreInfo.MetricType = chunk.GetMetricType()
		}
		appendedSize, appendErr := AppendFinalSearchChunk(
			data,
			chunk.GetResultData(),
			seenPerQuery,
			offset,
			limit,
			scoreInfo,
			preserveCandidates,
		)
		if appendErr != nil {
			return nil, scoreInfo, appendErr
		}
		resultSize += appendedSize
		if resultSize > plan.MaxOutputSize {
			return nil, scoreInfo, merr.WrapErrParameterInvalidMsg(
				"search results exceed the maxOutputSize Limit %d", plan.MaxOutputSize)
		}

		// Hits arrive in query order: earlier vectors are complete even if they had fewer hits.
		if !preserveCandidates && (len(data.Topks) == 0 || data.Topks[len(data.Topks)-1] == limit) {
			break
		}
	}
	if preserveCandidates {
		data.TopK = request.GetTopk()
	} else if len(data.GetTopks()) > 0 {
		data.TopK = data.GetTopks()[len(data.GetTopks())-1]
	}
	// Composite-key aggregation preserves Batch's accepted-hit walk order.
	if !preserveCandidates && len(groupByFieldIDs) > 0 && (!plan.Reduce.Aggregation || len(groupByFieldIDs) == 1) {
		var err error
		data, err = RegroupFinalSearchResult(data, groupByFieldIDs)
		if err != nil {
			return nil, scoreInfo, err
		}
	}
	return data, scoreInfo, nil
}
