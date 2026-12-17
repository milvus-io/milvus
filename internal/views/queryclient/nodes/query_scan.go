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

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/internal/util/queryutil"
	queryreducestream "github.com/milvus-io/milvus/internal/util/queryutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type BatchQueryScanNode struct {
	ID       dag.NodeID
	Plan     frame.CompiledQueryPlan
	Scanner  frame.QueryScanner
	Classify frame.LoadErrorClassifier
}

func (n BatchQueryScanNode) Spec() dag.NodeSpec {
	return dag.NodeSpec{ID: n.ID, Kind: frame.KindScan}
}

func (n BatchQueryScanNode) Run(ctx context.Context, _ *dag.ExecContext, _ dag.Inputs) (dag.Result[*frame.QueryBatch], error) {
	results, plans, err := n.Scanner.QueryBatch(ctx, n.Plan)
	if err != nil {
		return dag.Result[*frame.QueryBatch]{}, terminalScanError(ctx, n.Classify, err)
	}
	if plans == nil {
		plans = n.Plan.Binding.RetainedPlans
	}
	batch := frame.NewQueryBatch(results, n.Plan.Binding, plans, n.Plan.Purpose)
	return finishQueryScan(n.Plan, batch)
}

func finishQueryScan(plan frame.CompiledQueryPlan, batch *frame.QueryBatch) (dag.Result[*frame.QueryBatch], error) {
	batch.Public = plan.Public
	if plan.Request.GetCollectQueryReadUsage() {
		batch.ReadUsage = &internalpb.QueryReadUsage{}
		for _, result := range batch.Results {
			if err := querymeter.AddReadUsage(batch.ReadUsage, result.GetCostAggregation().GetQueryReadUsage()); err != nil {
				return dag.Result[*frame.QueryBatch]{}, err
			}
		}
	}
	if plan.OnScanned != nil {
		plan.OnScanned(batch.QueryMeta)
	}
	return dag.Continue(batch, batch.ScanCost), nil
}

// StreamQueryNode keeps the final, already merged page in a single batch
// element. The query pipeline still owns projection, offset and pagination.
type StreamQueryNode BatchQueryScanNode

func (n StreamQueryNode) Spec() dag.NodeSpec {
	return BatchQueryScanNode(n).Spec()
}

func (n StreamQueryNode) Run(ctx context.Context, _ *dag.ExecContext, _ dag.Inputs) (dag.Result[*frame.QueryBatch], error) {
	var fallback *frame.QueryBatch
	result, plans, err := scanStreamAttempts(ctx, n.Scanner.MaxRetries(), n.Classify,
		func(previous []error) (*frame.QueryStreamHandle, error) {
			return n.Scanner.QueryStream(ctx, n.Plan, previous)
		},
		func(h *frame.QueryStreamHandle) (*internalpb.RetrieveResults, error) {
			if h.Batch != nil {
				fallback = h.Batch
				return nil, nil
			}
			return ConsumeQueryResultStream(h.Stream, n.Plan.Request, n.Plan.MaxOutputSize)
		})
	if err != nil {
		return dag.Result[*frame.QueryBatch]{}, err
	}
	if fallback != nil {
		return finishQueryScan(n.Plan, fallback)
	}
	batch := frame.NewQueryBatch([]*internalpb.RetrieveResults{result}, n.Plan.Binding, plans, n.Plan.Purpose)
	result.FeatureBits = batch.FeatureBits
	return finishQueryScan(n.Plan, batch)
}

// ConsumeQueryResultStream materializes the ordered window without closing
// the stream. The attempt owner closes it and reads the final shard plans.
func ConsumeQueryResultStream(stream queryreducestream.ReduceStream, req *internalpb.RetrieveRequest, maxOutputSize int64) (*internalpb.RetrieveResults, error) {
	output := &internalpb.RetrieveResults{
		Status: merr.Success(),
		Ids:    &schemapb.IDs{},
	}
	var outputSize int64
	// For bounded Query, the internal limit includes the offset. The shared
	// pipeline, not the stream, applies the offset when it slices the page.
	limit := req.GetLimit()
	if len(req.GetGroupByFieldIds()) > 0 && len(req.GetOrderByFields()) > 0 {
		// Grouped Chunks are unordered. Retain every group for final ordering and pagination.
		limit = typeutil.Unlimited
	}
	// ORDER BY can separate duplicate PKs. Drain finalized vchannel candidates
	// so cross-vchannel integrity checks also cover rows beyond the client page.
	drainOrderBy := len(req.GetOrderByFields()) > 0 && len(req.GetGroupByFieldIds()) == 0
	var collected int64
	for drainOrderBy || limit <= 0 || collected < limit {
		chunk, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		if chunk == nil {
			return nil, merr.WrapErrServiceInternalMsg("final Query ReduceStream returned a nil Chunk")
		}
		if !merr.Ok(chunk.GetStatus()) {
			return nil, merr.Error(chunk.GetStatus())
		}

		computed, err := queryutil.PrepareComputedResults([]*internalpb.RetrieveResults{chunk})
		if err != nil {
			return nil, err
		}
		// Check only headers against accumulated output; never rescan earlier rows.
		_, computedSources, err := queryutil.IndexComputedResults([]*internalpb.RetrieveResults{output, chunk})
		if err != nil {
			return nil, err
		}
		if len(output.GetComputedResults()) == 0 {
			output.ComputedResults = computed
		}
		computedSize := queryutil.NewRowSizeCalculator(&internalpb.RetrieveResults{ComputedResults: chunk.GetComputedResults()})
		idCount := typeutil.GetSizeOfIDs(chunk.GetIds())
		if idCount > 0 && len(chunk.GetFieldsData()) == 0 {
			return nil, merr.WrapErrServiceInternalMsg("final Query Chunk contains rows without field data")
		}
		// Validate every column against the ID count, even when draining
		// beyond the page. Aggregated rows can arrive without primary keys.
		rowCount := idCount
		if idCount == 0 && len(chunk.GetFieldsData()) > 0 {
			rowCount, err = chunkFieldRows(chunk.GetFieldsData()[0])
			if err != nil {
				return nil, err
			}
		}
		if chunk.GetElementLevel() && len(chunk.GetElementIndices()) != rowCount {
			return nil, merr.WrapErrServiceInternalMsg("final Query Chunk element index count %d does not match row count %d", len(chunk.GetElementIndices()), rowCount)
		}
		if rowCount == 0 && len(output.GetFieldsData()) == 0 && chunk.GetElementLevel() {
			output.ElementLevel = true
		}
		if rowCount > 0 {
			previousRows := queryutil.GetRowCount(output)
			if previousRows > 0 && !sameIDLayout(output.GetIds(), chunk.GetIds()) {
				return nil, merr.WrapErrServiceInternalMsg("final Query Chunks have inconsistent primary keys")
			}
			if (len(output.GetFieldsData()) > 0 || output.GetElementLevel()) && output.GetElementLevel() != chunk.GetElementLevel() {
				return nil, merr.WrapErrServiceInternalMsg("final Query Chunks have inconsistent element-level flags")
			}
			if len(output.GetFieldsData()) > 0 && len(output.GetFieldsData()) != len(chunk.GetFieldsData()) {
				return nil, merr.WrapErrServiceInternalMsg(
					"final Query Chunk field count %d does not match %d", len(chunk.GetFieldsData()), len(output.GetFieldsData()))
			}
			fields, err := alignChunkFields(output.FieldsData, chunk.GetFieldsData(), rowCount, previousRows)
			if err != nil {
				return nil, err
			}
			if len(output.GetFieldsData()) == 0 {
				output.ElementLevel = chunk.GetElementLevel()
				capacity := limit
				if capacity <= 0 {
					capacity = int64(rowCount)
				}
				output.FieldsData = typeutil.PrepareResultFieldData(fields, capacity)
			}
			indexComputer := typeutil.NewFieldDataIdxComputer(fields)
			// ORDER BY keeps receiving Chunks for duplicate validation after the
			// requested window is full, but must not append rows from those Chunks.
			for row := 0; row < rowCount && (limit <= 0 || collected < limit); row++ {
				previous := queryutil.GetRowCount(output)
				for _, column := range output.GetComputedResults() {
					queryutil.AppendComputedField(column, computedSources[1][column.GetFieldName()], int64(row), previous)
				}
				outputSize += computedSize.RowSize(int64(row))
				fieldIndexes := indexComputer.Compute(int64(row))
				outputSize += typeutil.AppendFieldData(output.FieldsData, fields, int64(row), fieldIndexes...)
				if idCount > 0 {
					typeutil.AppendPKs(output.Ids, typeutil.GetPK(chunk.GetIds(), int64(row)))
				}
				if chunk.GetElementLevel() {
					indices := chunk.GetElementIndices()[row]
					output.ElementIndices = append(output.ElementIndices, indices)
					outputSize += int64(proto.Size(indices))
					collected += int64(len(indices.GetIndices()))
				} else {
					collected++
				}
				if outputSize > maxOutputSize {
					return nil, merr.WrapErrParameterInvalidMsg(
						"query results exceed the maxOutputSize Limit %d", maxOutputSize)
				}
				if limit > 0 && collected >= limit {
					break
				}
			}
		}

		if output.GetBase() == nil && chunk.GetBase() != nil {
			output.Base = proto.Clone(chunk.GetBase()).(*commonpb.MsgBase)
		}
		if output.GetReqID() == 0 {
			output.ReqID = chunk.GetReqID()
		}
		output.SealedSegmentIDsRetrieved = append(output.SealedSegmentIDsRetrieved, chunk.GetSealedSegmentIDsRetrieved()...)
		output.ChannelIDsRetrieved = append(output.ChannelIDsRetrieved, chunk.GetChannelIDsRetrieved()...)
		output.GlobalSealedSegmentIDs = append(output.GlobalSealedSegmentIDs, chunk.GetGlobalSealedSegmentIDs()...)
		output.AllRetrieveCount += chunk.GetAllRetrieveCount()
		output.HasMoreResult = output.GetHasMoreResult() || chunk.GetHasMoreResult()
		output.ScannedRemoteBytes += chunk.GetScannedRemoteBytes()
		output.ScannedTotalBytes += chunk.GetScannedTotalBytes()
		output.FeatureBits |= chunk.GetFeatureBits()
		output.MvccTimestamp = max(output.GetMvccTimestamp(), chunk.GetMvccTimestamp())
		if cost := chunk.GetCostAggregation(); cost != nil {
			totalRelatedDataSize := output.GetCostAggregation().GetTotalRelatedDataSize() + cost.GetTotalRelatedDataSize()
			if output.GetCostAggregation() == nil || output.GetCostAggregation().GetResponseTime() < cost.GetResponseTime() {
				output.CostAggregation = proto.Clone(cost).(*internalpb.CostAggregation)
			}
			output.CostAggregation.TotalRelatedDataSize = totalRelatedDataSize
		}
	}
	return output, nil
}
