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

package execution

import (
	"context"
	"fmt"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"

	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/util/function/chain"
	chaintypes "github.com/milvus-io/milvus/internal/util/function/chain/types"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const l1SourceIndexColumn = "$l1_source_index"

var fillL1FieldsOrdered = segcore.FillFieldsOrderedAsArrowRecordBatchWithInputPlan

func validateL1FunctionChain(repr *chain.ChainRepr) error {
	if repr == nil {
		return merr.WrapErrParameterInvalidMsg("function chain repr is nil")
	}
	for opIdx, op := range repr.Operators {
		switch op.Type {
		case chaintypes.OpTypeMap:
			if err := validateQueryNodeMapOp(&op, chaintypes.StageL1Rerank); err != nil {
				return merr.Wrapf(err, "op[%d]", opIdx)
			}
		case chaintypes.OpTypeSort:
			if op.Function != nil || len(op.Outputs) > 0 {
				return merr.WrapErrParameterInvalidMsg("op[%d] sort does not accept expression or outputs", opIdx)
			}
			if _, err := chain.NewSortOpFromRepr(&op); err != nil {
				return merr.WrapErrParameterInvalidMsg("op[%d]: %v", opIdx, err)
			}
		case chaintypes.OpTypeLimit:
			if op.Function != nil || len(op.Inputs) > 0 || len(op.Outputs) > 0 {
				return merr.WrapErrParameterInvalidMsg("op[%d] limit does not accept expression, inputs, or outputs", opIdx)
			}
			if _, err := chain.NewLimitOpFromRepr(&op); err != nil {
				return merr.WrapErrParameterInvalidMsg("op[%d]: %v", opIdx, err)
			}
		default:
			return merr.WrapErrParameterInvalidMsg("op[%d] type %q is not supported by L1 rerank function chain", opIdx, op.Type)
		}
	}
	return validateQueryNodeFunctionChainSystemOutputs(repr, "L1")
}

func (t *Search) applyL1Rerank(reduced *mergeResult, results []*segments.SearchResult, plan *segcore.SearchPlan, prepared *preparedL1FunctionChain) (result *mergeResult, retErr error) {
	return t.runL1Rerank(reduced, prepared, func() (*chain.DataFrame, error) {
		return buildL1InputDataFrame(t.ctx, defaultAllocator, reduced, results, plan, prepared.inputPlan)
	})
}

func (t *Search) runL1Rerank(reduced *mergeResult, prepared *preparedL1FunctionChain, buildInput func() (*chain.DataFrame, error)) (result *mergeResult, retErr error) {
	if prepared == nil || prepared.chain == nil {
		return nil, merr.WrapErrServiceInternalMsg("l1_rerank: prepared L1 function chain is nil")
	}

	start := time.Now()
	defer func() {
		status := metrics.SuccessLabel
		if retErr != nil {
			status = metrics.FailLabel
		}
		metrics.QueryNodeFunctionChainLatency.WithLabelValues(
			fmt.Sprint(t.serverID),
			metrics.FunctionChainLevelL1,
			status,
		).Observe(float64(time.Since(start).Microseconds()) / 1000.0)
	}()

	if err := validateL1MergeResult(reduced); err != nil {
		return nil, err
	}

	input, err := buildInput()
	if err != nil {
		return nil, err
	}
	defer input.Release()

	userChain, err := chain.FuncChainFromReprWithContext(prepared.chain, defaultAllocator, chaintypes.FunctionBuildContext{})
	if err != nil {
		return nil, merr.Wrap(err, "l1_rerank: build function chain")
	}

	userResult, err := userChain.ExecuteWithOptions(t.ctx, chain.ExecuteOptions{
		EnableColumnPruning: true,
		SystemColumnPolicy:  chain.SystemColumnPolicy{KeepAllSystemColumns: true},
	}, input)
	if err != nil {
		return nil, merr.Wrap(err, "l1_rerank: execute function chain")
	}
	if userResult != input {
		defer userResult.Release()
	}

	// Restore the reduce ordering contract after the user chain: score DESC,
	// with PK ASC as the deterministic tie-breaker.
	normalize := chain.NewFuncChainWithAllocator(defaultAllocator).
		SetStage(chaintypes.StageL1Rerank).
		Sort(chaintypes.ScoreFieldName, true, chaintypes.IDFieldName)
	reranked, err := normalize.ExecuteWithContext(t.ctx, userResult)
	if err != nil {
		return nil, merr.Wrap(err, "l1_rerank: normalize reduce order")
	}
	if reranked != userResult {
		defer reranked.Release()
	}

	sources, err := rebuildL1Sources(reduced.Sources, reranked)
	if err != nil {
		return nil, err
	}
	var distances [][]float32
	if reduced.Distances != nil {
		if distances, err = rebuildL1Sources(reduced.Distances, reranked); err != nil {
			return nil, err
		}
	}
	finalDF, err := stripL1InternalColumns(reranked)
	if err != nil {
		return nil, err
	}
	return &mergeResult{DF: finalDF, Sources: sources, Distances: distances}, nil
}

func validateL1MergeResult(reduced *mergeResult) error {
	if reduced == nil {
		return merr.WrapErrServiceInternal("l1_rerank: merge result is nil")
	}
	if reduced.DF == nil {
		return merr.WrapErrServiceInternal("l1_rerank: merged DataFrame is nil")
	}
	if reduced.DF.NumChunks() != len(reduced.Sources) {
		return merr.WrapErrServiceInternalMsg("l1_rerank: DataFrame chunks %d does not match source chunks %d", reduced.DF.NumChunks(), len(reduced.Sources))
	}
	chunkSizes := reduced.DF.ChunkSizes()
	for i, size := range chunkSizes {
		if int64(len(reduced.Sources[i])) != size {
			return merr.WrapErrServiceInternalMsg("l1_rerank: chunk %d has %d rows but %d sources", i, size, len(reduced.Sources[i]))
		}
	}
	if reduced.DF.HasColumn(l1SourceIndexColumn) {
		return merr.WrapErrServiceInternalMsg("l1_rerank: reserved column %q already exists", l1SourceIndexColumn)
	}
	return nil
}

func buildL1InputDataFrame(
	ctx context.Context,
	pool memory.Allocator,
	reduced *mergeResult,
	results []*segments.SearchResult,
	plan *segcore.SearchPlan,
	inputPlan *chain.DataFrameInputPlan,
) (*chain.DataFrame, error) {
	return assembleL1Input(pool, reduced, inputPlan, func() (arrow.Record, error) {
		inputPlanBlob, err := segcore.MarshalFunctionChainInputPlan(inputPlan)
		if err != nil {
			return nil, merr.Wrap(err, "l1_rerank: encode input plan")
		}
		segIndices, segOffsets := flattenL1Sources(reduced.Sources)
		return fillL1FieldsOrdered(
			ctx,
			results,
			plan,
			inputPlanBlob,
			segIndices,
			segOffsets,
		)
	})
}

func assembleL1Input(pool memory.Allocator, reduced *mergeResult, inputPlan *chain.DataFrameInputPlan, fetch func() (arrow.Record, error)) (*chain.DataFrame, error) {
	builder := chain.NewDataFrameBuilder()
	defer builder.Release()
	builder.SetChunkSizes(reduced.DF.ChunkSizes())
	builder.CopyAllMetadata(reduced.DF)

	for _, name := range reduced.DF.ColumnNames() {
		if err := builder.AddColumnFrom(reduced.DF, name); err != nil {
			return nil, err
		}
	}

	if inputPlan != nil && len(inputPlan.Inputs) > 0 {
		record, err := fetch()
		if err != nil {
			return nil, merr.Wrap(err, "l1_rerank: materialize input fields")
		}
		defer record.Release()

		fields, err := dataFrameFromArrowRecordBatch(record, reduced.DF.ChunkSizes())
		if err != nil {
			return nil, merr.Wrap(err, "l1_rerank: build input fields dataframe")
		}
		defer fields.Release()
		if fields.NumColumns() != len(inputPlan.Inputs) {
			return nil, merr.WrapErrServiceInternalMsg("l1_rerank: materialized %d input fields, expected %d", fields.NumColumns(), len(inputPlan.Inputs))
		}
		for _, input := range inputPlan.Inputs {
			name := input.LogicalName
			if reduced.DF.HasColumn(name) {
				return nil, merr.WrapErrServiceInternalMsg("l1_rerank: materialized field %q conflicts with reduced dataframe column", name)
			}
			if err := chain.ValidateMaterializedInput(fields, input); err != nil {
				return nil, merr.Wrap(err, "l1_rerank")
			}
			if err := builder.AddColumnFrom(fields, name); err != nil {
				return nil, err
			}
		}
	}

	tokenChunks := make([]arrow.Array, len(reduced.Sources))
	for chunkIdx, sources := range reduced.Sources {
		b := array.NewInt64Builder(pool)
		for rowIdx := range sources {
			b.Append(int64(rowIdx))
		}
		tokenChunks[chunkIdx] = b.NewArray()
		b.Release()
	}
	if err := builder.AddColumnFromChunks(l1SourceIndexColumn, tokenChunks); err != nil {
		return nil, err
	}
	return builder.Build(), nil
}

func flattenL1Sources(sources [][]segmentSource) ([]int32, []int64) {
	totalRows := 0
	for _, chunk := range sources {
		totalRows += len(chunk)
	}
	segIndices := make([]int32, 0, totalRows)
	segOffsets := make([]int64, 0, totalRows)
	for _, chunk := range sources {
		for _, source := range chunk {
			segIndices = append(segIndices, int32(source.InputIdx))
			segOffsets = append(segOffsets, source.SegOffset)
		}
	}
	return segIndices, segOffsets
}

// rebuildL1Sources puts per-row values of the reduced result, such as its
// sources, in the row order of the reranked result.
func rebuildL1Sources[T any](original [][]T, reranked *chain.DataFrame) ([][]T, error) {
	tokens := reranked.Column(l1SourceIndexColumn)
	if tokens == nil {
		return nil, merr.WrapErrServiceInternalMsg("l1_rerank: provenance column %q is missing", l1SourceIndexColumn)
	}
	if tokens.DataType().ID() != arrow.INT64 {
		return nil, merr.WrapErrServiceInternalMsg("l1_rerank: provenance column has type %s, expected int64", tokens.DataType())
	}
	if len(tokens.Chunks()) != len(original) || reranked.NumChunks() != len(original) {
		return nil, merr.WrapErrServiceInternalMsg("l1_rerank: provenance chunks do not match source chunks")
	}

	result := make([][]T, len(original))
	chunkSizes := reranked.ChunkSizes()
	for chunkIdx, sourceChunk := range original {
		arr, ok := tokens.Chunk(chunkIdx).(*array.Int64)
		if !ok {
			return nil, merr.WrapErrServiceInternalMsg("l1_rerank: provenance chunk %d is not int64", chunkIdx)
		}
		if int64(arr.Len()) != chunkSizes[chunkIdx] {
			return nil, merr.WrapErrServiceInternalMsg("l1_rerank: provenance chunk %d has %d rows, expected %d", chunkIdx, arr.Len(), chunkSizes[chunkIdx])
		}
		result[chunkIdx] = make([]T, arr.Len())
		for row := 0; row < arr.Len(); row++ {
			if arr.IsNull(row) {
				return nil, merr.WrapErrServiceInternalMsg("l1_rerank: provenance token is null at chunk %d row %d", chunkIdx, row)
			}
			idx := arr.Value(row)
			if idx < 0 || idx >= int64(len(sourceChunk)) {
				return nil, merr.WrapErrServiceInternalMsg("l1_rerank: provenance token %d out of range at chunk %d row %d", idx, chunkIdx, row)
			}
			result[chunkIdx][row] = sourceChunk[int(idx)]
		}
	}
	return result, nil
}

func stripL1InternalColumns(df *chain.DataFrame) (*chain.DataFrame, error) {
	builder := chain.NewDataFrameBuilder()
	defer builder.Release()
	builder.SetChunkSizes(df.ChunkSizes())
	builder.CopyAllMetadata(df)
	for _, name := range df.ColumnNames() {
		if name == l1SourceIndexColumn || !isL1DownstreamColumn(name) {
			continue
		}
		if err := builder.AddColumnFrom(df, name); err != nil {
			return nil, err
		}
	}
	return builder.Build(), nil
}

func isL1DownstreamColumn(name string) bool {
	return name == chaintypes.IDFieldName ||
		name == chaintypes.ScoreFieldName ||
		name == chaintypes.SegOffsetFieldName ||
		isReduceOutputColumn(name)
}

func isReduceOutputColumn(name string) bool {
	return name == elementIndicesCol || isGroupByColumnName(name)
}
