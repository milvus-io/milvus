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

package segments

import (
	"context"

	"github.com/apache/arrow/go/v17/arrow"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/internal/util/queryutil"
	"github.com/milvus-io/milvus/internal/util/queryutil/neighbors"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/util/reduce/orderby"
	"github.com/milvus-io/milvus/internal/util/segcore"
	typeutil2 "github.com/milvus-io/milvus/internal/util/typeutil"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// RunQNQueryPipeline is the single entry point for all QN-level query reduction.
// It replaces the reducer factory pattern with direct pipeline execution.
//
// Pipeline patterns at QN level:
//
//	IgnoreNonPk=true (plain query, multi-segment):
//	  [MergeByPKWithOffsets(topK)] → [FetchFieldsData] → output
//
//	Plain / ORDER BY / GROUP BY / GROUP BY+ORDER BY:
//	  Uses BuildQueryReducePipeline (see pipeline_builders.go)
func RunQNQueryPipeline(
	ctx context.Context,
	req *querypb.QueryRequest,
	schema *schemapb.CollectionSchema,
	plan *planpb.PlanNode,
	segcoreResults []*segcorepb.RetrieveResults,
	// arrowRecords is positionally aligned with segcoreResults: entry i carries
	// the user output columns of result i, or nil. The CALLER owns them and must
	// release them after this returns.
	arrowRecords []arrow.Record,
	segments []Segment,
	manager *Manager,
	retrievePlan *segcore.RetrievePlan,
) (*segcorepb.RetrieveResults, *queryutil.ArrowSelection, error) {
	if p := plan.GetContextTopk(); p != nil {
		if len(arrowRecords) > 0 {
			return nil, nil, merr.WrapErrParameterInvalidMsg("context candidates require field data")
		}
		ids, fields, count, err := neighbors.ReduceContextRuns(ctx, p, segcoreResults, paramtable.Get().QuotaConfig.MaxOutputSize.GetAsInt64())
		if err != nil {
			return nil, nil, err
		}
		out := &segcorepb.RetrieveResults{
			Ids: ids, FieldsData: fields, AllRetrieveCount: count,
			ScannedRemoteBytes: sumInt64Field(segcoreResults, (*segcorepb.RetrieveResults).GetScannedRemoteBytes),
			ScannedTotalBytes:  sumInt64Field(segcoreResults, (*segcorepb.RetrieveResults).GetScannedTotalBytes),
		}
		return out, nil, nil
	}
	// Early empty check before any pipeline construction
	if allSegcoreResultsEmpty(segcoreResults) {
		res, err := emptySegcoreResult(req, schema)
		return res, nil, err
	}

	// Build pipeline + input msg — the only branching point
	var pipeline *queryutil.Pipeline
	var msg queryutil.OpMsg
	var err error

	// selection is filled by the plain reduce when the Arrow path ran. It is
	// returned UNMATERIALIZED: the caller turns the chosen rows into FieldData
	// once, at response assembly, while it still holds the records.
	selection := &queryutil.ArrowSelection{}

	if retrievePlan.IsIgnoreNonPk() {
		pipeline, msg, err = buildIgnoreNonPkPipeline(req, schema, segcoreResults, segments, manager, retrievePlan)
	} else {
		pipeline, msg, err = buildStandardQNPipeline(req, schema, plan, segcoreResults, arrowRecords, selection)
	}
	if err != nil {
		return nil, nil, err
	}

	// Common: run pipeline
	finalMsg, err := pipeline.Run(ctx, nil, msg)
	if err != nil {
		return nil, nil, merr.Wrap(err, "QN query pipeline failed")
	}

	// Common: extract output + aggregate stats + fill empty fields
	merged, err := extractSegcoreResult(finalMsg, segcoreResults, req, schema)
	if err != nil {
		return nil, nil, err
	}
	if selection.Empty() {
		return merged, nil, nil
	}
	return merged, selection, nil
}

// buildIgnoreNonPkPipeline builds the two-phase pipeline for IgnoreNonPk=true:
// [MergeByPKWithOffsets(topK)] → [FetchFieldsData] → output
func buildIgnoreNonPkPipeline(
	req *querypb.QueryRequest,
	schema *schemapb.CollectionSchema,
	segcoreResults []*segcorepb.RetrieveResults,
	segments []Segment,
	manager *Manager,
	retrievePlan *segcore.RetrievePlan,
) (*queryutil.Pipeline, queryutil.OpMsg, error) {
	topK := req.GetReq().GetLimit()
	reduceType := reduce.ToReduceType(req.GetReq().GetReduceType())

	// Filter valid results (with offsets and non-zero PKs) and corresponding segments
	validResults := make([]*segcorepb.RetrieveResults, 0, len(segcoreResults))
	validSegments := make([]Segment, 0, len(segments))
	for i, r := range segcoreResults {
		size := typeutil.GetSizeOfIDs(r.GetIds())
		if r == nil || len(r.GetOffset()) == 0 || size == 0 {
			continue
		}
		validResults = append(validResults, r)
		validSegments = append(validSegments, segments[i])
	}

	allFields := typeutil.GetAllFieldSchemas(schema)
	fieldSchemaMap := make(map[int64]*schemapb.FieldSchema, len(allFields))
	for _, f := range allFields {
		fieldSchemaMap[f.GetFieldID()] = f
	}

	builder := queryutil.NewPipelineBuilder(queryutil.PipelineNameQNIgnoreNonPk)
	builder.Add(
		queryutil.OpMergeByPKOffsets,
		[]string{queryutil.PipelineInput},
		[]string{queryutil.ChannelMerged},
		NewMergeByPKWithOffsetsOperator(topK, reduceType),
	)
	builder.Add(
		queryutil.OpFetchFields,
		[]string{queryutil.ChannelMerged},
		[]string{queryutil.PipelineOutput},
		NewFetchFieldsDataOperator(validSegments, manager, retrievePlan, fieldSchemaMap),
	)

	msg := queryutil.OpMsg{queryutil.PipelineInput: validResults}
	return builder.Build(), msg, nil
}

// buildStandardQNPipeline builds the pipeline for non-IgnoreNonPk queries
// (plain, ORDER BY, GROUP BY, GROUP BY+ORDER BY).
func buildStandardQNPipeline(
	req *querypb.QueryRequest,
	schema *schemapb.CollectionSchema,
	plan *planpb.PlanNode,
	segcoreResults []*segcorepb.RetrieveResults,
	arrowRecords []arrow.Record,
	arrowOut *queryutil.ArrowSelection,
) (*queryutil.Pipeline, queryutil.OpMsg, error) {
	topK := req.GetReq().GetLimit()

	orderByFields, err := orderby.ConvertFromPlanOrderByFields(
		req.GetReq().GetOrderByFields(), schema,
	)
	if err != nil {
		return nil, nil, merr.Wrap(err, "failed to convert ORDER BY fields")
	}

	// Convert segcore results to internal format.
	// For regular queries, filter by IDs; for aggregation/count, filter by FieldsData.
	hasAggregation := len(req.GetReq().GetGroupByFieldIds()) > 0 || len(req.GetReq().GetAggregates()) > 0
	// filteredRecords must be built by the SAME predicate and in the same order
	// as internalResults: the reduce addresses rows by (resultIdx, rowIdx) into
	// this slice, so dropping a result from one list and not the other
	// misattributes every column after it.
	internalResults := make([]*internalpb.RetrieveResults, 0, len(segcoreResults))
	var filteredRecords []arrow.Record
	if len(arrowRecords) > 0 {
		// Indexing arrowRecords[i] below is only safe because the caller builds
		// one entry per segcoreResult, nil included.
		if len(arrowRecords) != len(segcoreResults) {
			return nil, nil, merr.WrapErrServiceInternalMsg(
				"arrow records (%d) are not positionally aligned with results (%d)",
				len(arrowRecords), len(segcoreResults))
		}
		filteredRecords = make([]arrow.Record, 0, len(arrowRecords))
	}
	for i, res := range segcoreResults {
		if res == nil {
			continue
		}
		if hasAggregation {
			if len(res.GetFieldsData()) == 0 {
				continue
			}
		} else {
			if typeutil.GetSizeOfIDs(res.GetIds()) == 0 {
				continue
			}
		}
		if filteredRecords != nil {
			filteredRecords = append(filteredRecords, arrowRecords[i])
		}
		internalResults = append(internalResults, &internalpb.RetrieveResults{
			Ids:              res.GetIds(),
			FieldsData:       res.GetFieldsData(),
			HasMoreResult:    res.GetHasMoreResult(),
			AllRetrieveCount: res.GetAllRetrieveCount(),
			ElementLevel:     res.GetElementLevel(),
			ElementIndices:   convertSegcoreElementIndicesToInternal(res.GetElementIndices()),
		})
	}

	reduceType := reduce.ToReduceType(req.GetReq().GetReduceType())
	maxOutputSize := paramtable.Get().QuotaConfig.MaxOutputSize.GetAsInt64()
	pipeline, err := queryutil.BuildQueryReducePipeline(
		queryutil.PipelineNameQN, schema, topK, reduceType,
		orderByFields,
		req.GetReq().GetGroupByFieldIds(),
		req.GetReq().GetAggregates(),
		maxOutputSize,
		filteredRecords,
		arrowOut,
	)
	if err != nil {
		return nil, nil, err
	}

	msg := queryutil.OpMsg{queryutil.PipelineInput: internalResults}
	return pipeline, msg, nil
}

// extractSegcoreResult extracts the pipeline output (either segcore or internal format),
// aggregates stats from original segcore results, and fills empty fields.
func extractSegcoreResult(
	finalMsg queryutil.OpMsg,
	segcoreResults []*segcorepb.RetrieveResults,
	req *querypb.QueryRequest,
	schema *schemapb.CollectionSchema,
) (*segcorepb.RetrieveResults, error) {
	rawOutput := finalMsg[queryutil.PipelineOutput]

	var ids *schemapb.IDs
	var fieldsData []*schemapb.FieldData
	var elementLevel bool
	var elementIndices []*segcorepb.ElementIndices

	switch output := rawOutput.(type) {
	case *segcorepb.RetrieveResults:
		ids = output.GetIds()
		fieldsData = output.GetFieldsData()
		elementLevel = output.GetElementLevel()
		elementIndices = output.GetElementIndices()
	case *internalpb.RetrieveResults:
		ids = output.GetIds()
		fieldsData = output.GetFieldsData()
		elementLevel = output.GetElementLevel()
		// Convert internalpb.ElementIndices back to segcorepb.ElementIndices
		if elementLevel {
			elementIndices = make([]*segcorepb.ElementIndices, len(output.GetElementIndices()))
			for i, ei := range output.GetElementIndices() {
				if ei != nil {
					elementIndices[i] = &segcorepb.ElementIndices{Indices: ei.GetIndices()}
				}
			}
		}
	default:
		return nil, merr.WrapErrServiceInternalMsg("unexpected pipeline output type: %T", rawOutput)
	}

	merged := &segcorepb.RetrieveResults{
		Ids:                ids,
		FieldsData:         fieldsData,
		ElementLevel:       elementLevel,
		ElementIndices:     elementIndices,
		AllRetrieveCount:   sumInt64Field(segcoreResults, func(r *segcorepb.RetrieveResults) int64 { return r.GetAllRetrieveCount() }),
		HasMoreResult:      anyFieldTrue(segcoreResults, func(r *segcorepb.RetrieveResults) bool { return r.GetHasMoreResult() }),
		ScannedRemoteBytes: sumInt64Field(segcoreResults, func(r *segcorepb.RetrieveResults) int64 { return r.GetScannedRemoteBytes() }),
		ScannedTotalBytes:  sumInt64Field(segcoreResults, func(r *segcorepb.RetrieveResults) int64 { return r.GetScannedTotalBytes() }),
	}

	// Only fill empty fields when result has no data at all.
	// Aggregation results (e.g., count(*)) have FieldsData but no Ids;
	// FillRetrieveResultIfEmpty would incorrectly clear FieldsData via PreHandle()
	// because it checks only Ids to determine emptiness.
	if len(fieldsData) == 0 {
		if err := typeutil2.FillRetrieveResultIfEmpty(typeutil2.NewSegcoreResults(merged), req.GetReq().GetOutputFieldsId(), schema); err != nil {
			return nil, err
		}
	}
	if agg.RequiresSelection(req.GetReq().GetAggregates()) {
		if err := CheckAggregationOutputSize(merged); err != nil {
			return nil, err
		}
	}

	return merged, nil
}

// RunDelegatorQueryPipeline is the single entry point for Delegator-level query reduction.
// Input is already []*internalpb.RetrieveResults from multiple QN workers.
func RunDelegatorQueryPipeline(
	ctx context.Context,
	req *querypb.QueryRequest,
	schema *schemapb.CollectionSchema,
	results []*internalpb.RetrieveResults,
) (*internalpb.RetrieveResults, error) {
	p, err := contextTopKPlan(req.GetReq().GetSerializedExprPlan())
	if err != nil {
		return nil, err
	}
	if p != nil {
		ids, fields, count, err := neighbors.ReduceContextRuns(ctx, p, results, paramtable.Get().QuotaConfig.MaxOutputSize.GetAsInt64())
		if err != nil {
			return nil, err
		}
		output := &internalpb.RetrieveResults{Ids: ids, FieldsData: fields, AllRetrieveCount: count}
		mergeScanStats(output, results)
		return output, nil
	}
	topK := req.GetReq().GetLimit()

	// Read ORDER BY fields directly from RetrieveRequest (populated by proxy),
	// avoiding expensive proto.Unmarshal of the full plan on the hot path.
	orderByFields, err := orderby.ConvertFromPlanOrderByFields(
		req.GetReq().GetOrderByFields(), schema,
	)
	if err != nil {
		return nil, merr.Wrap(err, "failed to convert ORDER BY fields")
	}

	// Build and run pipeline
	reduceType := reduce.ToReduceType(req.GetReq().GetReduceType())
	maxOutputSize := paramtable.Get().QuotaConfig.MaxOutputSize.GetAsInt64()
	pipeline, err := queryutil.BuildQueryReducePipeline(
		queryutil.PipelineNameDelegator, schema, topK, reduceType,
		orderByFields,
		req.GetReq().GetGroupByFieldIds(),
		req.GetReq().GetAggregates(),
		maxOutputSize,
		// The delegator reduces FieldData; carrying Arrow across the RPC is a
		// separate change that needs the wire format to carry it.
		nil, nil,
	)
	if err != nil {
		return nil, merr.Wrap(err, "failed to build delegator query pipeline")
	}

	msg := queryutil.OpMsg{queryutil.PipelineInput: results}
	finalMsg, err := pipeline.Run(ctx, nil, msg)
	if err != nil {
		return nil, merr.Wrap(err, "delegator query pipeline failed")
	}

	output := finalMsg[queryutil.PipelineOutput].(*internalpb.RetrieveResults)

	// Preserve aggregated stats from inputs
	output.AllRetrieveCount = sumInt64FieldInternal(results, func(r *internalpb.RetrieveResults) int64 { return r.GetAllRetrieveCount() })
	output.HasMoreResult = anyFieldTrueInternal(results, func(r *internalpb.RetrieveResults) bool { return r.GetHasMoreResult() })
	mergeScanStats(output, results)

	// Only fill empty fields when result has no data at all (same guard as QN level).
	if len(output.GetFieldsData()) == 0 {
		if err := typeutil2.FillRetrieveResultIfEmpty(typeutil2.NewInternalResult(output), req.GetReq().GetOutputFieldsId(), schema); err != nil {
			return nil, err
		}
	}

	return output, nil
}

func mergeScanStats(output *internalpb.RetrieveResults, results []*internalpb.RetrieveResults) {
	output.ScannedRemoteBytes = sumInt64FieldInternal(results, func(r *internalpb.RetrieveResults) int64 { return r.GetScannedRemoteBytes() })
	output.ScannedTotalBytes = sumInt64FieldInternal(results, func(r *internalpb.RetrieveResults) int64 { return r.GetScannedTotalBytes() })
	output.FeatureBits = orFeatureBits(results)
}

// CheckAggregationOutputSize runs on the aggregation pipeline output, after
// any user-requested ORDER BY/LIMIT selection. A non-positive quota disables
// the check, matching the generic query reduce contract.
func CheckAggregationOutputSize(result proto.Message) error {
	maxOutputSize := paramtable.Get().QuotaConfig.MaxOutputSize.GetAsInt64()
	if maxOutputSize > 0 && int64(proto.Size(result)) > maxOutputSize {
		return merr.WrapErrServiceQuotaExceededMsg("query aggregate result exceeds maximum output size")
	}
	return nil
}

// allSegcoreResultsEmpty checks if all segcore results have no data.
// IDs or ordinary result columns distinguish results from an empty response.
func allSegcoreResultsEmpty(results []*segcorepb.RetrieveResults) bool {
	for _, r := range results {
		if r != nil && (typeutil.GetSizeOfIDs(r.GetIds()) > 0 || len(r.GetFieldsData()) > 0) {
			return false
		}
	}
	return true
}

// convertSegcoreElementIndicesToInternal converts segcorepb.ElementIndices to internalpb.ElementIndices.
func convertSegcoreElementIndicesToInternal(src []*segcorepb.ElementIndices) []*internalpb.ElementIndices {
	if src == nil {
		return nil
	}
	dst := make([]*internalpb.ElementIndices, len(src))
	for i, s := range src {
		if s != nil {
			dst[i] = &internalpb.ElementIndices{Indices: s.GetIndices()}
		}
	}
	return dst
}

// emptySegcoreResult creates an empty result with proper field schema.
// For aggregation queries (GROUP BY / count(*) / sum / etc.), it generates
// an aggregate identity payload, because FillRetrieveResultIfEmpty relies
// on OutputFieldsId which is intentionally empty for aggregation queries.
func emptySegcoreResult(req *querypb.QueryRequest, schema *schemapb.CollectionSchema) (*segcorepb.RetrieveResults, error) {
	hasAggregation := len(req.GetReq().GetGroupByFieldIds()) > 0 || len(req.GetReq().GetAggregates()) > 0
	if hasAggregation {
		reducer := agg.NewGroupAggReducer(req.GetReq().GetGroupByFieldIds(), req.GetReq().GetAggregates(), -1, schema)
		wire, err := reducer.EncodePartial(&agg.PartialAggregationResult{})
		if err != nil {
			return nil, err
		}
		return &segcorepb.RetrieveResults{FieldsData: wire.FieldsData, AllRetrieveCount: wire.AllRetrieveCount}, nil
	}

	empty := &segcorepb.RetrieveResults{}
	if err := typeutil2.FillRetrieveResultIfEmpty(typeutil2.NewSegcoreResults(empty), req.GetReq().GetOutputFieldsId(), schema); err != nil {
		return nil, err
	}
	return empty, nil
}
