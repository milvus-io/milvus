/*
 * Licensed to the LF AI & Data foundation under one
 * or more contributor license agreements. See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership. The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License. You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package execution

import (
	"context"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"golang.org/x/sync/errgroup"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/util/function/chain"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/resource"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
)

func (t *Search) exportSearchResultsAsArrow(
	results []*segments.SearchResult,
	plan *segcore.SearchPlan,
	inputPlan *chain.DataFrameInputPlan,
) (segDFs []*chain.DataFrame, retErr error) {
	segDFs = make([]*chain.DataFrame, len(results))
	defer func() {
		if retErr != nil {
			for _, df := range segDFs {
				if df != nil {
					df.Release()
				}
			}
		}
	}()

	inputPlanBlob, err := segcore.MarshalFunctionChainInputPlan(inputPlan)
	if err != nil {
		return nil, err
	}

	exportOne := func(ctx context.Context, idx int, result *segments.SearchResult) error {
		record, chunkSizes, err := segcore.ExportSearchResultAsArrowRecordBatchWithInputPlan(ctx, result, plan, inputPlanBlob)
		if err != nil {
			mlog.Warn(ctx, "failed to export search result as Arrow", mlog.Err(err))
			return err
		}
		defer record.Release()

		df, err := dataFrameFromArrowRecordBatch(record, chunkSizes)
		if err != nil {
			return err
		}
		segDFs[idx] = df
		return nil
	}

	if len(results) == 1 {
		if err := exportOne(t.ctx, 0, results[0]); err != nil {
			return nil, err
		}
	} else {
		errGroup, groupCtx := errgroup.WithContext(t.ctx)
		for i, res := range results {
			idx := i
			result := res
			errGroup.Go(func() error {
				return exportOne(groupCtx, idx, result)
			})
		}
		if err := errGroup.Wait(); err != nil {
			return segDFs, err
		}
	}
	if err := validateL0InputDataFrames(segDFs, inputPlan); err != nil {
		return segDFs, err
	}
	return segDFs, nil
}

func validateL0InputDataFrames(segDFs []*chain.DataFrame, inputPlan *chain.DataFrameInputPlan) error {
	if inputPlan == nil || len(inputPlan.Inputs) == 0 {
		return nil
	}
	var expectedSchema *arrow.Schema
	for segmentIndex, df := range segDFs {
		if df == nil {
			return merr.WrapErrServiceInternalMsg("l0_rerank: segment dataframe %d is nil", segmentIndex)
		}
		if expectedSchema == nil {
			expectedSchema = df.Schema()
		} else if !expectedSchema.Equal(df.Schema()) {
			return merr.WrapErrServiceInternalMsg("l0_rerank: segment dataframe %d has inconsistent Arrow schema", segmentIndex)
		}

		for _, input := range inputPlan.Inputs {
			if err := chain.ValidateMaterializedInput(df, input); err != nil {
				return merr.Wrapf(err, "l0_rerank: segment dataframe %d", segmentIndex)
			}
		}
	}
	return nil
}

func resolveGroupByOptions(segDFs []*chain.DataFrame, results []*segments.SearchResult) *groupByOptions {
	if len(segDFs) == 0 || len(results) == 0 {
		return nil
	}
	groupByColumns := groupByColumnNames(segDFs[0])
	if len(groupByColumns) == 0 {
		return nil
	}
	return &groupByOptions{
		GroupSize: resolveGroupSizeFromSearchResults(results),
		Columns:   groupByColumns,
	}
}

// executeGoReduce only performs cross-segment reduction. L1 rerank, late
// materialization, and result encoding are separate stages in Search.Execute.
func (t *Search) executeGoReduce(
	segDFs []*chain.DataFrame,
	topK int64,
	groupByOpts *groupByOptions,
	nqOffset int,
	nq int,
) (*mergeResult, error) {
	reduceStart := time.Now()
	result, err := heapMergeReduceRange(defaultAllocator, segDFs, topK, groupByOpts, nqOffset, nq)
	reduceheapStage.Observe(time.Since(reduceStart), stage.Outcome(err))
	if err != nil {
		mlog.Warn(t.ctx, "failed to heapMergeReduce", mlog.Err(err))
		return nil, err
	}
	return result, nil
}

func resolveGroupSizeFromSearchResults(results []*segments.SearchResult) int64 {
	metadata := make([]segcore.SearchResultMetadata, 0, len(results))
	for _, result := range results {
		if result == nil {
			continue
		}
		metadata = append(metadata, result.GetMetadata())
	}
	return resolveGroupSizeFromMetadata(metadata)
}

func resolveGroupSizeFromMetadata(metadata []segcore.SearchResultMetadata) int64 {
	for _, md := range metadata {
		if md.GroupSize > 0 {
			return md.GroupSize
		}
	}
	return 1
}

// attributeStorageCost splits the total storage cost across sub-tasks
// proportionally to NQ. Must run AFTER every slice's Late Mat finishes —
// FillOutputFieldsOrdered accumulates bytes on the C++ SearchResult, so
// GetMetadata().StorageCost is only final after late mat completes.
//
// Every sub-task also gets the execution feature bits of the shared plan,
// whole rather than split: a feature one merged request used is reported to
// each. A cold read is added from the total before the split, since the
// split rounds a small byte count down to zero.
func (t *Search) attributeStorageCost(results []*segments.SearchResult, featureBits uint64) {
	var totalNq int64
	for _, n := range t.originNqs {
		totalNq += n
	}
	if totalNq == 0 {
		return
	}
	var totalCost segcore.StorageCost
	for _, r := range results {
		c := r.GetMetadata().StorageCost
		totalCost.ScannedRemoteBytes += c.ScannedRemoteBytes
		totalCost.ScannedTotalBytes += c.ScannedTotalBytes
	}
	featureBits |= segments.ColdReadFeatureBit(totalCost.ScannedRemoteBytes)
	for i, sliceNq := range t.originNqs {
		task := t.subTaskAt(i)
		ratio := float64(sliceNq) / float64(totalNq)
		task.result.ScannedRemoteBytes = int64(float64(totalCost.ScannedRemoteBytes) * ratio)
		task.result.ScannedTotalBytes = int64(float64(totalCost.ScannedTotalBytes) * ratio)
		task.result.FeatureBits = featureBits
	}
}

func (t *Search) marshalReducedResult(
	i int,
	reduced *mergeResult,
	allSearchCount int64,
) (*schemapb.SearchResultData, error) {
	marshalStart := time.Now()
	searchResultData, err := marshalReduceResult(reduced)
	reducemarshalStage.Observe(time.Since(marshalStart), stage.Outcome(err))
	if err != nil {
		return nil, err
	}
	// Force SearchResultData.TopK to the requested topK. The chain converter
	// derives TopK from the max chunk size, which is 0 on empty results and
	// would be < originTopks[i] whenever a sub-task exhausts fewer rows than
	// requested. Proxy.checkSearchResultData compares against the requested
	// topK — match the legacy C++ reduce contract (Reduce.cpp
	// set_top_k(slice_topKs_[slice_index])).
	searchResultData.TopK = t.originTopks[i]
	searchResultData.AllSearchCount = allSearchCount
	return searchResultData, nil
}

func (t *Search) executeFastReduce(req *segcore.SearchRequest, results []*segments.SearchResult, metricType string, tr *timerecord.TimeRecorder, relatedDataSize int64) error {
	fastReduceTimer := taskFastReduce.Begin()
	reduced, err := segcore.ReduceSearchResultsFast(t.ctx, req.Plan(), req.PlaceholderGroup(), results, t.originNqs, t.originTopks)
	fastReduceTimer.End(err)
	if err != nil {
		return err
	}
	var q, row int64
	for i, nq := range t.originNqs {
		if err := t.ctx.Err(); err != nil {
			return err
		}
		topks := reduced.Topks[q : q+nq : q+nq]
		end := row
		for _, k := range topks {
			end += k
		}
		data := &schemapb.SearchResultData{
			NumQueries:     nq,
			TopK:           t.originTopks[i],
			Topks:          topks,
			Scores:         reduced.Scores[row:end:end],
			Ids:            &schemapb.IDs{},
			FieldsData:     []*schemapb.FieldData{},
			AllSearchCount: reduced.AllSearchCount,
		}
		if reduced.IsStringPK {
			data.Ids.IdField = &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: reduced.StrIDs[row:end:end]}}
		} else {
			data.Ids.IdField = &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: reduced.Int64IDs[row:end:end]}}
		}
		if reduced.ElementLevel && row < end {
			data.ElementIndices = &schemapb.LongArray{Data: reduced.ElementIndices[row:end:end]}
		}
		if reduced.HasTargetEntries {
			if err := lateMaterializeOutputFieldsOrdered(t.ctx, results, req.Plan(), reduced.SegIndices[row:end], reduced.SegOffsets[row:end], data); err != nil {
				return err
			}
		}
		if err := t.encodeAndAssignReducedResult(i, data, metricType, tr, relatedDataSize); err != nil {
			return err
		}
		row = end
		q += nq
	}
	return nil
}

func (t *Search) encodeAndAssignReducedResult(
	i int,
	searchResultData *schemapb.SearchResultData,
	metricType string,
	tr *timerecord.TimeRecorder,
	relatedDataSize int64,
) error {
	encodeStart := time.Now()
	searchResults, err := segments.EncodeSearchResultData(
		t.ctx,
		searchResultData,
		t.originNqs[i],
		t.originTopks[i],
		metricType,
	)
	reduceencodeStage.Observe(time.Since(encodeStart), stage.Outcome(err))
	if err != nil {
		return err
	}
	searchResults.Base = &commonpb.MsgBase{
		SourceID: t.serverID,
	}
	searchResults.SlicedOffset = 1
	searchResults.SlicedNumCount = 1
	searchResults.CostAggregation = &internalpb.CostAggregation{
		ServiceTime:          tr.ElapseSpan().Milliseconds(),
		TotalRelatedDataSize: relatedDataSize,
	}

	task := t.subTaskAt(i)
	searchResults.IsTopkReduce = task.req.GetReq().GetIsTopkReduce()
	searchResults.IsRecallEvaluation = task.req.GetReq().GetIsRecallEvaluation()
	task.result = searchResults
	return nil
}

// lateMaterializeOutputFields reads output fields from C++ segments in a single
// CGO call and assembles them into the final SearchResultData. C++ does the
// per-segment FillTargetEntry + MergeDataArray scatter + serialize.
func lateMaterializeOutputFields(
	ctx context.Context,
	results []*segments.SearchResult,
	plan *segcore.SearchPlan,
	sources [][]segmentSource,
	searchResultData *schemapb.SearchResultData,
) error {
	mappingStart := time.Now()
	if err := ctx.Err(); err != nil {
		return err
	}
	if !plan.HasTargetEntries() {
		return nil
	}

	totalRows := 0
	for _, chunk := range sources {
		totalRows += len(chunk)
	}

	segIndices := make([]int32, totalRows)
	segOffsets := make([]int64, totalRows)
	pos := 0
	for _, chunk := range sources {
		for _, src := range chunk {
			segIndices[pos] = int32(src.InputIdx)
			segOffsets[pos] = src.SegOffset
			pos++
		}
	}
	reducesourceMappingStage.Observe(time.Since(mappingStart), stage.Success)

	return lateMaterializeOutputFieldsOrdered(ctx, results, plan, segIndices, segOffsets, searchResultData)
}

func lateMaterializeOutputFieldsOrdered(ctx context.Context, results []*segments.SearchResult, plan *segcore.SearchPlan, segIndices []int32, segOffsets []int64, searchResultData *schemapb.SearchResultData) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	fillStart := time.Now()
	protoBytes, err := segcore.FillOutputFieldsOrdered(ctx, results, plan, segIndices, segOffsets)
	reducefillStage.Observe(time.Since(fillStart), stage.Outcome(err))
	if err != nil {
		return err
	}
	if len(protoBytes) == 0 {
		return nil
	}

	var fieldResult schemapb.SearchResultData
	// Decode with the configured fast or standard protobuf decoder.
	decodeStart := time.Now()
	decodeErr := resource.UnmarshalSearchResultData(protoBytes, &fieldResult)
	reducedecodeStage.Observe(time.Since(decodeStart), stage.Outcome(decodeErr))
	if err := decodeErr; err != nil {
		return err
	}
	searchResultData.FieldsData = fieldResult.FieldsData
	return nil
}

// emptyDF creates an empty DataFrame for empty slices.
func emptyDF() *chain.DataFrame {
	return chain.NewDataFrameBuilder().Build()
}

var (
	taskFastReduce           = stage.New("queryNode", "search_task", "fast_reduce")
	reducesourceMappingStage = stage.New("queryNode", "reduce", "source_mapping")
	reduceheapStage          = stage.New("queryNode", "reduce", "heap_merge")
	reducemarshalStage       = stage.New("queryNode", "reduce", "marshal_reduce")
	reducefillStage          = stage.New("queryNode", "reduce", "fill_output_fields")
	reduceencodeStage        = stage.New("queryNode", "reduce", "encode_result")
	reducedecodeStage        = stage.New("queryNode", "reduce", "decode_output_fields")
)
