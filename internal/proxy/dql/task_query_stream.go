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

package dql

import (
	"context"
	"io"
	"math"
	"sync"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/proxy/shardclient"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/internal/util/queryutil"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func (t *QueryTask) executeQueryStream(ctx context.Context, workload shardclient.CollectionWorkLoad, chunkBytes int64) error {
	invalidate := func() {
		if t.shardclientMgr != nil {
			t.shardclientMgr.InvalidateShardLeaderCache([]int64{t.GetCollectionID()})
		}
	}
	return runReduceStreamWithRetry(ctx, invalidate, func() (bool, error) {
		return t.executeQueryStreamAttempt(ctx, workload, chunkBytes)
	})
}

func (t *QueryTask) executeQueryStreamAttempt(ctx context.Context, workload shardclient.CollectionWorkLoad, chunkBytes int64) (bool, error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	var mu sync.Mutex
	var streams []queryutil.ReduceStream
	workload.CancelOnFailure = cancel
	// Serial overload failover only; Query stream open does not publish via CommitAttempt.
	workload.OverloadRetryable = true
	workload.Exec = func(ctx context.Context, nodeID int64, qn types.QueryNodeClient, channel string) error {
		req := t.shardQueryRequest(nodeID, channel)
		if req == nil {
			return nil
		}
		ctx = retry.WithMaxAttemptsContext(ctx, 1)
		first, stream, err := queryutil.OpenQueryReduceStream(ctx, qn, req, int32(min(chunkBytes, math.MaxInt32)), false)
		if err != nil {
			if ctx.Err() == nil && t.shardclientMgr != nil {
				t.shardclientMgr.InvalidateShardLeaderCache([]int64{t.GetCollectionID()})
			}
			return err
		}
		if err := merr.Error(first.GetStatus()); err != nil {
			if (first.GetStatus().GetErrorCode() == commonpb.ErrorCode_NotShardLeader || errors.Is(err, merr.ErrCollectionNotLoaded)) && t.shardclientMgr != nil {
				t.shardclientMgr.InvalidateShardLeaderCache([]int64{t.GetCollectionID()})
			}
			return err
		}
		if t.actualChannelsMvcc != nil {
			t.actualChannelsMvcc.Insert(channel, first.GetMvccTimestamp())
		}
		t.lb.UpdateCostMetrics(nodeID, first.GetCostAggregation())
		mu.Lock()
		streams = append(streams, stream)
		mu.Unlock()
		return nil
	}
	if err := t.executeQuery(ctx, workload); err != nil {
		for _, stream := range streams {
			_ = stream.Close()
		}
		if cause := context.Cause(ctx); cause != nil && !errors.Is(cause, ctx.Err()) {
			return false, cause
		}
		return false, err
	}

	if !queryutil.CanMergeQueryStream(t.RetrieveRequest) {
		results, err := queryutil.DrainRetrieveStreams(ctx, streams)
		if err != nil {
			return true, err
		}
		for _, result := range results {
			t.resultBuf.Insert(result)
		}
		return true, nil
	}
	stream := queryutil.NewOrderedReduceStream(t.RetrieveRequest, t.schema.CollectionSchema, streams, false, chunkBytes)
	var offset int64
	if t.queryParams != nil {
		offset = t.queryParams.offset
	}
	result, err := consumeQueryResultStream(ctx, stream, t.RetrieveRequest, offset)
	if err != nil {
		return true, err
	}
	// Keep output field organization, geometry conversion and offset in PostExecute.
	t.resultBuf.Insert(result)
	return true, nil
}

// The final SDK result is unary. Append selected rows immediately so consumed
// source Chunks are not kept alive by the final merge.
func consumeQueryResultStream(ctx context.Context, stream queryutil.ReduceStream, req *internalpb.RetrieveRequest, offset int64) (_ *internalpb.RetrieveResults, err error) {
	defer func() {
		if closeErr := stream.Close(); closeErr != nil {
			if err == nil {
				err = closeErr
			} else {
				mlog.Warn(ctx, "failed to close Query stream", mlog.Err(closeErr))
			}
		}
	}()
	var result *internalpb.RetrieveResults
	var units, outputBytes int64
	reused := false
	maxOutputBytes := paramtable.Get().QuotaConfig.MaxOutputSize.GetAsInt64()
	positional := len(req.GetGroupByFieldIds()) != 0 || len(req.GetAggregates()) != 0
	limit := req.GetLimit()
	skipQuota := false
	if len(req.GetGroupByFieldIds()) > 0 && len(req.GetOrderByFields()) > 0 {
		// Grouped Chunks are unordered. Retain every group for final ordering and pagination
		// without charging the unsliced full group set against maxOutputBytes.
		limit = typeutil.Unlimited
		skipQuota = true
	}
	// ORDER BY keys need not follow PK order. A later candidate can still
	// reveal a cross-vchannel duplicate after the client window is full.
	drain := len(req.GetOrderByFields()) != 0 && len(req.GetGroupByFieldIds()) == 0
	for drain || limit <= 0 || units < limit {
		chunk, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		if limit > 0 && units >= limit {
			continue
		}
		rows := queryutil.GetRowCount(chunk)
		if rows == 0 {
			if result == nil {
				result = chunk
			}
			continue
		}
		chunkUnits := int64(rows)
		if chunk.GetElementLevel() {
			chunkUnits = 0
			for _, indices := range chunk.GetElementIndices()[:rows] {
				chunkUnits += int64(len(indices.GetIndices()))
			}
		}
		if units == 0 && (limit <= 0 || chunkUnits <= limit) {
			var chunkBytes int64
			if !skipQuota {
				startRow := queryChunkQuotaStartRow(chunk, rows, offset)
				chunkBytes = queryChunkQuotaBytes(chunk, startRow, rows)
				if chunkBytes > maxOutputBytes {
					return nil, merr.WrapErrParameterInvalidMsg("query results exceed the maxOutputSize Limit %d", maxOutputBytes)
				}
			}
			if result == nil {
				result = chunk
			} else {
				result.Ids = chunk.GetIds()
				result.FieldsData = chunk.GetFieldsData()
				result.ElementLevel = chunk.GetElementLevel()
				result.ElementIndices = chunk.GetElementIndices()
			}
			units, outputBytes, reused = chunkUnits, chunkBytes, true
			continue
		}
		if reused {
			// A second data-bearing Chunk arrived; detach the reused first Chunk
			// into freshly owned slices before appending so sub-sliced Chunks
			// cannot alias across Chunks.
			firstRows := queryutil.GetRowCount(result)
			first := &internalpb.RetrieveResults{
				Ids:            result.Ids,
				FieldsData:     result.FieldsData,
				ElementLevel:   result.ElementLevel,
				ElementIndices: result.ElementIndices,
			}
			result.Ids, result.FieldsData, result.ElementIndices = nil, nil, nil
			capHint := queryResultCapHint(limit, firstRows+rows, chunk.GetElementLevel())
			result.FieldsData = typeutil.PrepareResultFieldData(first.FieldsData, capHint)
			if first.Ids != nil {
				result.Ids = &schemapb.IDs{}
			}
			if first.ElementLevel {
				result.ElementIndices = make([]*internalpb.ElementIndices, 0, firstRows+rows)
			}
			if _, _, err := appendQueryChunkRows(result, first, firstRows, positional, typeutil.Unlimited, 0, 0, 0, math.MaxInt64, true); err != nil {
				return nil, err
			}
			reused = false
		}
		src := chunk
		if result == nil {
			result = chunk
			src = &internalpb.RetrieveResults{
				Ids:            chunk.Ids,
				FieldsData:     chunk.FieldsData,
				ElementLevel:   chunk.ElementLevel,
				ElementIndices: chunk.ElementIndices,
			}
			result.Ids, result.FieldsData, result.ElementIndices = nil, nil, nil
		}
		if len(result.FieldsData) == 0 {
			result.ElementLevel = src.ElementLevel
			result.FieldsData = typeutil.PrepareResultFieldData(src.GetFieldsData(), queryResultCapHint(limit, rows, src.ElementLevel))
		}
		if len(result.FieldsData) != len(src.GetFieldsData()) {
			return nil, merr.WrapErrServiceInternalMsg("final Query Chunks have different field counts")
		}
		if src.GetIds() != nil && result.Ids == nil {
			result.Ids = &schemapb.IDs{}
		}
		units, outputBytes, err = appendQueryChunkRows(result, src, rows, positional, limit, offset, units, outputBytes, maxOutputBytes, skipQuota)
		if err != nil {
			return nil, err
		}
	}
	if result == nil {
		return &internalpb.RetrieveResults{Status: merr.Success()}, nil
	}
	return result, nil
}

func queryResultCapHint(limit int64, rows int, elementLevel bool) int64 {
	capHint := int64(rows)
	if !elementLevel && limit > 0 && limit < capHint {
		return limit
	}
	return capHint
}

func appendQueryChunkRows(
	dst, src *internalpb.RetrieveResults,
	rows int,
	positional bool,
	limit, offset, units, outputBytes, maxOutputBytes int64,
	skipQuota bool,
) (int64, int64, error) {
	ids, columns, elements := src.GetIds(), src.GetFieldsData(), src.GetElementIndices()
	fields := typeutil.NewFieldDataIdxComputer(columns)
	for row := 0; row < rows && (limit <= 0 || units < limit); row++ {
		if ids != nil {
			typeutil.AppendIDs(dst.Ids, ids, row)
		}
		idx := int64(row)
		var rowBytes int64
		if positional {
			// Aggregates on the same field can have the same ID but distinct columns.
			for i := range columns {
				rowBytes += typeutil.AppendFieldData(dst.FieldsData[i:i+1], columns[i:i+1], idx)
			}
		} else {
			rowBytes += typeutil.AppendFieldData(dst.FieldsData, columns, idx, fields.Compute(idx)...)
		}
		if src.GetElementLevel() {
			indices := elements[row]
			dst.ElementIndices = append(dst.ElementIndices, indices)
			rowBytes += int64(proto.Size(indices))
			units += int64(len(indices.GetIndices()))
		} else {
			units++
		}
		if !skipQuota && units > offset {
			outputBytes += rowBytes
			if outputBytes > maxOutputBytes {
				return units, outputBytes, merr.WrapErrParameterInvalidMsg("query results exceed the maxOutputSize Limit %d", maxOutputBytes)
			}
		}
	}
	return units, outputBytes, nil
}

func queryChunkQuotaStartRow(chunk *internalpb.RetrieveResults, rows int, offset int64) int {
	if offset <= 0 {
		return 0
	}
	if !chunk.GetElementLevel() {
		return min(rows, int(offset))
	}
	var seen int64
	start := 0
	for start < rows {
		n := int64(len(chunk.GetElementIndices()[start].GetIndices()))
		if seen+n > offset {
			break
		}
		seen += n
		start++
	}
	return start
}

// queryChunkQuotaBytes matches the quota byte accounting of AppendFieldData
// plus ElementIndices proto sizes for rows [startRow, rows) without copying Chunk 0 row-by-row.
func queryChunkQuotaBytes(chunk *internalpb.RetrieveResults, startRow, rows int) int64 {
	if startRow >= rows {
		return 0
	}
	chargedRows := int64(rows - startRow)
	var total int64
	columns := chunk.GetFieldsData()
	for _, col := range columns {
		switch field := col.GetField().(type) {
		case *schemapb.FieldData_Scalars:
			switch data := field.Scalars.GetData().(type) {
			case *schemapb.ScalarField_BoolData:
				total += chargedRows
			case *schemapb.ScalarField_IntData, *schemapb.ScalarField_FloatData:
				total += chargedRows * 4
			case *schemapb.ScalarField_LongData, *schemapb.ScalarField_DoubleData, *schemapb.ScalarField_TimestamptzData:
				total += chargedRows * 8
			case *schemapb.ScalarField_StringData:
				vals := data.StringData.GetData()
				for i := startRow; i < rows && i < len(vals); i++ {
					total += int64(len(vals[i]))
				}
			case *schemapb.ScalarField_BytesData:
				vals := data.BytesData.GetData()
				for i := startRow; i < rows && i < len(vals); i++ {
					total += int64(len(vals[i]))
				}
			case *schemapb.ScalarField_ArrayData:
				vals := data.ArrayData.GetData()
				for i := startRow; i < rows && i < len(vals); i++ {
					total += int64(proto.Size(vals[i]))
				}
			case *schemapb.ScalarField_JsonData:
				vals := data.JsonData.GetData()
				for i := startRow; i < rows && i < len(vals); i++ {
					total += int64(len(vals[i]))
				}
			case *schemapb.ScalarField_GeometryData:
				vals := data.GeometryData.GetData()
				for i := startRow; i < rows && i < len(vals); i++ {
					total += int64(len(vals[i]))
				}
			case *schemapb.ScalarField_GeometryWktData:
				vals := data.GeometryWktData.GetData()
				for i := startRow; i < rows && i < len(vals); i++ {
					total += int64(len(vals[i]))
				}
			case *schemapb.ScalarField_MolData:
				vals := data.MolData.GetData()
				for i := startRow; i < rows && i < len(vals); i++ {
					total += int64(len(vals[i]))
				}
			}
		case *schemapb.FieldData_Vectors:
			valid := typeutil.GetFieldDataValidData(col)
			priorValid := int64(startRow)
			nonNull := chargedRows
			if len(valid) > 0 {
				priorValid = 0
				for _, v := range valid[:startRow] {
					if v {
						priorValid++
					}
				}
				nonNull = 0
				for _, v := range valid[startRow:rows] {
					if v {
						nonNull++
					}
				}
			}
			dim := field.Vectors.GetDim()
			switch vec := field.Vectors.GetData().(type) {
			case *schemapb.VectorField_BinaryVector:
				total += nonNull * (dim / 8)
			case *schemapb.VectorField_FloatVector:
				total += nonNull * (dim * 4)
			case *schemapb.VectorField_Float16Vector, *schemapb.VectorField_Bfloat16Vector:
				total += nonNull * (dim * 2)
			case *schemapb.VectorField_Int8Vector:
				total += nonNull * dim
			case *schemapb.VectorField_SparseFloatVector:
				contents := vec.SparseFloatVector.GetContents()
				if len(valid) == 0 || typeutil.IsCompactNullableVectorFieldData(col) {
					from := min(int(priorValid), len(contents))
					to := min(int(priorValid+nonNull), len(contents))
					for _, row := range contents[from:to] {
						if typeutil.SparseFloatRowDim(row) > 0 {
							total += int64(len(row))
						}
					}
				} else {
					for i := startRow; i < rows && i < len(contents); i++ {
						if valid[i] && typeutil.SparseFloatRowDim(contents[i]) > 0 {
							total += int64(len(contents[i]))
						}
					}
				}
			case *schemapb.VectorField_VectorArray:
				vals := vec.VectorArray.GetData()
				if len(valid) > 0 && typeutil.IsCompactNullableVectorFieldData(col) {
					from := min(int(priorValid), len(vals))
					to := min(int(priorValid+nonNull), len(vals))
					for _, elem := range vals[from:to] {
						total += int64(proto.Size(elem))
					}
				} else {
					for i := startRow; i < rows && i < len(vals); i++ {
						total += int64(proto.Size(vals[i]))
					}
				}
			}
		}
	}
	if chunk.GetElementLevel() {
		for _, indices := range chunk.GetElementIndices()[startRow:rows] {
			total += int64(proto.Size(indices))
		}
	}
	return total
}
