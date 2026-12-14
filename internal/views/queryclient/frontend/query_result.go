package frontend

import (
	"context"
	"io"
	"slices"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/internal/util/fieldvalidator"
	"github.com/milvus-io/milvus/internal/util/queryutil"
	queryreducestream "github.com/milvus-io/milvus/internal/util/queryutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/util/reduce/orderby"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func (t *QueryPlan) Reduce(ctx context.Context, results []*internalpb.RetrieveResults, rescan agg.PercentileRescan) (*milvuspb.QueryResults, error) {
	var err error
	var orderByFields []*orderby.OrderByField
	if len(t.OrderByFields) > 0 {
		orderByFields, err = orderby.ConvertFromPlanOrderByFields(t.OrderByFields, t.schema.CollectionSchema)
		if err != nil {
			mlog.Warn(ctx, "fail to convert order by fields", mlog.Err(err))
			return nil, err
		}
	}
	pipeline, err := NewQueryPipeline(
		t.schema.CollectionSchema,
		t.queryParams.limit,
		t.queryParams.offset,
		t.queryParams.reduceType,
		orderByFields,
		t.GetGroupByFieldIds(),
		t.GetAggregates(),
		t.aggregationFieldMap,
		filterSystemFields(t.GetOutputFieldsId()),
		rescan,
	)
	if err != nil {
		mlog.Warn(ctx, "fail to create query pipeline", mlog.Err(err))
		return nil, err
	}
	pipeline.maxOutputSize = t.maxOutputSize
	result, err := pipeline.Execute(ctx, results)
	if err != nil {
		mlog.Warn(ctx, "fail to reduce query result", mlog.Err(err))
		return nil, err
	}

	return result, nil
}

func (t *QueryPlan) Finalize(ctx context.Context, reduced *milvuspb.QueryResults) (*milvuspb.QueryResults, error) {
	// Rendering changes protobuf columns in place. Detach them from the immutable reduction output.
	result := proto.CloneOf(reduced)
	pk, err := t.schema.GetPkField()
	if err != nil {
		return nil, err
	}
	// Only geometry WKB→WKT conversion still needs to happen here.
	for i, fieldData := range result.FieldsData {
		if fieldData.Type == schemapb.DataType_Geometry {
			if err := fieldvalidator.ValidateGeometryFieldSearchResult(&result.FieldsData[i]); err != nil {
				mlog.Warn(ctx, "fail to validate geometry field search result", mlog.Err(err))
				return nil, err
			}
		}
	}
	result.OutputFields = t.userOutputFields
	if !t.retained {
		ReconstructStructFieldDataForQuery(result, t.schema.CollectionSchema)
	}

	result.CollectionName = t.request.GetCollectionName()
	result.PrimaryFieldName = pk.GetName()

	if t.queryParams.isIterator && t.request.GetGuaranteeTimestamp() == 0 {
		result.SessionTs = t.MvccTimestamp
	}
	if !t.retained {
		if len(t.queryParams.extractTimeFields) > 0 {
			err = ExtractFieldsFromResults(result.GetFieldsData(), t.resolvedTimezoneStr, t.queryParams.extractTimeFields)
		} else {
			err = TimestamptzUTC2IsoStr(result.GetFieldsData(), t.resolvedTimezoneStr)
		}
		if err != nil {
			return nil, err
		}
	}
	return result, nil
}

func checkQueryOutputSize(output *internalpb.RetrieveResults, maxOutputSize int64) error {
	if maxOutputSize <= 0 {
		return nil
	}
	sizes := queryutil.NewOrderedRowSizeCalculator(output.GetFieldsData(), output.GetComputedResults(), nil)
	var size int64
	for row := range queryutil.GetRowCount(output) {
		size += sizes.RowSize(int64(row))
		if output.GetElementLevel() && row < len(output.GetElementIndices()) {
			size += int64(proto.Size(output.GetElementIndices()[row]))
		}
		if size > maxOutputSize {
			return queryOutputSizeError(maxOutputSize)
		}
	}
	return nil
}

func queryOutputSizeError(limit int64) error {
	return merr.WrapErrParameterInvalidMsg("query results exceed the maxOutputSize Limit %d", limit)
}

func (t *QueryPlan) streamRowSize(chunk *internalpb.RetrieveResults) func(int64) int64 {
	// Aggregate chunks carry intermediate states. The group reducer bounds their
	// cardinality before emitting them. Only the final pipeline knows the sorted page.
	if len(t.GroupByFieldIds) > 0 || len(t.Aggregates) > 0 {
		return nil
	}
	// Match the pipeline's projection without copying column data.
	fields := chunk.GetFieldsData()
	projected := make([]*schemapb.FieldData, 0, len(fields))
	for _, field := range fields {
		if field.GetFieldId() == common.TimeStampField {
			continue
		}
		if len(t.OrderByFields) > 0 && len(t.OutputFieldsId) > 0 && !slices.Contains(t.OutputFieldsId, field.GetFieldId()) {
			continue
		}
		projected = append(projected, field)
	}
	return queryutil.NewOrderedRowSizeCalculator(projected, chunk.GetComputedResults(), nil).RowSize
}

// MaxOutputSize is the plan's client limit. Internal reads may be exempt.
func (t *QueryPlan) MaxOutputSize() int64 { return t.maxOutputSize }

// ConsumeStream materializes the final reduce stream, preserving its exact page and execution metadata.
func (t *QueryPlan) ConsumeStream(stream queryreducestream.ReduceStream, maxOutputSize int64) (*internalpb.RetrieveResults, error) {
	output := &internalpb.RetrieveResults{
		Status: merr.Success(),
		Ids:    &schemapb.IDs{},
	}

	var outputSize, offset int64
	if t.queryParams != nil {
		offset = t.queryParams.offset
	}
	// For bounded Query, the internal limit includes the offset. The shared
	// pipeline, not the stream, applies the offset when it slices the page.
	limit := t.GetLimit()
	if len(t.GetGroupByFieldIds()) > 0 && len(t.GetOrderByFields()) > 0 {
		// Grouped Chunks are unordered. Retain every group for final ordering and pagination.
		limit = typeutil.Unlimited
	}
	// ORDER BY can separate duplicate PKs. Drain finalized vchannel candidates
	// so cross-vchannel integrity checks also cover rows beyond the client page.
	drainOrderBy := len(t.GetOrderByFields()) > 0 && len(t.GetGroupByFieldIds()) == 0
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
		rowCount := queryutil.GetRowCount(chunk)
		if rowCount == 0 && len(output.GetFieldsData()) == 0 && chunk.GetElementLevel() {
			output.ElementLevel = true
		}
		if rowCount > 0 {
			if len(chunk.GetFieldsData()) == 0 {
				return nil, merr.WrapErrServiceInternalMsg("final Query Chunk contains rows without field data")
			}
			idCount := typeutil.GetSizeOfIDs(chunk.GetIds())
			if idCount > 0 && idCount != rowCount {
				return nil, merr.WrapErrServiceInternalMsg(
					"final Query Chunk ID count %d does not match row count %d", idCount, rowCount)
			}
			if chunk.GetElementLevel() && len(chunk.GetElementIndices()) != rowCount {
				return nil, merr.WrapErrServiceInternalMsg(
					"final Query Chunk element index count %d does not match row count %d", len(chunk.GetElementIndices()), rowCount)
			}
			if (len(output.GetFieldsData()) > 0 || output.GetElementLevel()) && output.GetElementLevel() != chunk.GetElementLevel() {
				return nil, merr.WrapErrServiceInternalMsg("final Query Chunks have inconsistent element-level flags")
			}
			if len(output.GetFieldsData()) == 0 {
				output.ElementLevel = chunk.GetElementLevel()
				capacity := int64(rowCount)
				if limit > 0 {
					capacity = min(capacity, limit)
				}
				output.FieldsData = typeutil.PrepareResultFieldData(chunk.GetFieldsData(), capacity)
			}
			if len(output.GetFieldsData()) != len(chunk.GetFieldsData()) {
				return nil, merr.WrapErrServiceInternalMsg(
					"final Query Chunk field count %d does not match %d", len(chunk.GetFieldsData()), len(output.GetFieldsData()))
			}
			indexComputer := typeutil.NewFieldDataIdxComputer(chunk.GetFieldsData())
			var rowSize func(int64) int64
			if maxOutputSize > 0 {
				rowSize = t.streamRowSize(chunk)
			}
			// ORDER BY keeps receiving Chunks for duplicate validation after the
			// requested window is full, but must not append rows from those Chunks.
			for row := 0; row < rowCount && (limit <= 0 || collected < limit); row++ {
				// Stop on the first over-budget row, including on unbounded streams.
				// The pipeline still needs the offset prefix to slice the page.
				next := collected + 1
				if chunk.GetElementLevel() {
					indices := chunk.GetElementIndices()[row].GetIndices()
					next = collected + int64(len(indices))
					if next > offset && rowSize != nil {
						start, end := max(0, offset-collected), next-collected
						if limit > 0 {
							end = min(end, limit-collected)
						}
						outputSize += int64(proto.Size(&internalpb.ElementIndices{Indices: indices[start:end]}))
					}
				}
				// Once the offset is consumed, even an empty index list returns the row.
				if rowSize != nil && (collected >= offset || next > offset) {
					outputSize += rowSize(int64(row))
					if outputSize > maxOutputSize {
						return nil, queryOutputSizeError(maxOutputSize)
					}
				}
				previous := queryutil.GetRowCount(output)
				for _, column := range output.GetComputedResults() {
					queryutil.AppendComputedField(column, computedSources[1][column.GetFieldName()], int64(row), previous)
				}
				fieldIndexes := indexComputer.Compute(int64(row))
				typeutil.AppendFieldData(output.FieldsData, chunk.GetFieldsData(), int64(row), fieldIndexes...)
				if idCount > 0 {
					typeutil.AppendPKs(output.Ids, typeutil.GetPK(chunk.GetIds(), int64(row)))
				}
				if chunk.GetElementLevel() {
					output.ElementIndices = append(output.ElementIndices, chunk.GetElementIndices()[row])
				}
				collected = next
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

func (t *QueryPlan) RecordExecution(bits uint64, remoteBytes int64) {
	RecordExecFeatures(t.collectFeatures && t.plan.GetPlanOptions().GetCollectFeatureBits(), bits, remoteBytes)
}
