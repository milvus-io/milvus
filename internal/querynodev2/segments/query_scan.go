// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package segments

import (
	"context"
	"runtime"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/arrowconv"
	"github.com/milvus-io/milvus/internal/util/function/chain"
	"github.com/milvus-io/milvus/internal/util/function/chain/types"
	"github.com/milvus-io/milvus/internal/util/function/grep/native"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// RunQueryScanPipeline executes independent segment chains, merges matching
// identities, then materializes only final output rows. Caller owns segment pins.
func RunQueryScanPipeline(ctx context.Context, req *querypb.QueryRequest, schema *schemapb.CollectionSchema,
	prepared *chain.QueryChainPlan, results []RetrieveSegmentResult, plan *segcore.RetrievePlan,
) (*segcorepb.RetrieveResults, error) {
	work, err := PrepareQueryScan(req, schema, prepared, results, plan)
	if err != nil {
		return nil, err
	}
	defer work.Release()
	// One observation for all segment chains, matching L0 rerank's task-level
	// wall time. Includes segment preparation, pool waits and read-gate retries;
	// excludes the subsequent cross-segment merge and output materialization.
	start := time.Now()
	scan := work.Scan
	if dispatch := SegmentContinuation(ctx); dispatch != nil {
		err = dispatch(ctx, len(results), scan)
	} else {
		group, runCtx := errgroup.WithContext(ctx)
		group.SetLimit(runtime.GOMAXPROCS(0))
		for i := range results {
			group.Go(func() error { return scan(runCtx, i) })
		}
		err = group.Wait()
	}
	status := metrics.SuccessLabel
	if err != nil {
		status = metrics.FailLabel
	}
	metrics.QueryNodeFunctionChainLatency.WithLabelValues(
		paramtable.GetStringNodeID(), metrics.FunctionChainLevelQueryScan, status,
	).Observe(float64(time.Since(start).Microseconds()) / 1000.0)
	if err != nil {
		return nil, err
	}
	output, err := work.reduce(ctx, false)
	if err != nil {
		return nil, err
	}
	defer output.Release()
	return output.Finish(ctx)
}

type QueryScan struct {
	req      *querypb.QueryRequest
	schema   *schemapb.CollectionSchema
	prepared *chain.QueryChainPlan
	results  []RetrieveSegmentResult
	plan     *segcore.RetrievePlan
	repr     *chain.ChainRepr
	scanned  []*chain.DataFrame
}

func PrepareQueryScan(req *querypb.QueryRequest, schema *schemapb.CollectionSchema, prepared *chain.QueryChainPlan, results []RetrieveSegmentResult, plan *segcore.RetrievePlan) (*QueryScan, error) {
	if prepared == nil || prepared.Chain == nil || prepared.InputPlan == nil || len(prepared.InputPlan.Inputs) != 1 || prepared.OutputSchema == nil || plan == nil {
		return nil, merr.WrapErrServiceInternalMsg("QueryScan requires a prepared chain with one resolved input and a retrieve plan")
	}
	repr, err := chain.ProtoChainToRepr(prepared.Chain)
	if err != nil {
		return nil, err
	}
	return &QueryScan{req: req, schema: schema, prepared: prepared, results: results, plan: plan, repr: repr, scanned: make([]*chain.DataFrame, len(results))}, nil
}

func (q *QueryScan) Scan(ctx context.Context, i int) error {
	frame, err := runQueryScanSegment(ctx, q.prepared.InputPlan.Inputs[0].SourceFieldID, q.req.GetReq().GetLimit(), q.repr, q.results[i], q.plan)
	q.scanned[i] = frame
	return err
}

func (q *QueryScan) Release() {
	for _, f := range q.scanned {
		if f != nil {
			f.Release()
		}
	}
}

func (q *QueryScan) Reduce(ctx context.Context) (*QueryOutputPlan, error) {
	return q.reduce(ctx, true)
}

func (q *QueryScan) reduce(ctx context.Context, split bool) (*QueryOutputPlan, error) {
	req, schema, results, scanned := q.req, q.schema, q.results, q.scanned
	segs := make([]Segment, 0, len(results))
	valid := make([]*chain.DataFrame, 0, len(results))
	for i, r := range scanned {
		if r.NumRows() == 0 {
			continue
		}
		segs = append(segs, results[i].Segment)
		valid = append(valid, r)
	}
	fields := make(map[int64]*schemapb.FieldSchema)
	for _, field := range typeutil.GetAllFieldSchemas(schema) {
		fields[field.FieldID] = field
	}
	var outputFields []*schemapb.FieldSchema
	for _, id := range req.GetReq().GetOutputFieldsId() {
		if id == common.TimeStampField {
			continue // Exported from the retained $timestamp identity column.
		}
		field, ok := fields[id]
		if !ok {
			return nil, merr.WrapErrServiceInternalMsg("missing retrieve output field %d", id)
		}
		outputFields = append(outputFields, field)
	}
	elementLevel := len(scanned) > 0 && scanned[0].HasColumn(types.QueryElementIndicesFieldName)
	empty := &QueryOutputPlan{Finish: func(context.Context) (*segcorepb.RetrieveResults, error) {
		frame, err := emptyQueryFrame(schema, outputFields, q.prepared.OutputSchema, elementLevel)
		if err != nil {
			return nil, err
		}
		defer frame.Release()
		return finishQueryScan(frame, results)
	}}
	if len(valid) == 0 {
		return empty, nil
	}
	selected, err := mergeQueryScanResults(valid, req.GetReq().GetLimit(), reduce.ToReduceType(req.GetReq().GetReduceType()))
	if err != nil {
		return nil, err
	}
	if selected.Frame.NumRows() == 0 {
		selected.Frame.Release()
		return empty, nil
	}
	if !split {
		return &QueryOutputPlan{release: selected.Frame.Release, Finish: func(ctx context.Context) (*segcorepb.RetrieveResults, error) {
			frame, err := materializeQueryFrame(ctx, segs, q.plan, selected, outputFields)
			if err != nil {
				return nil, err
			}
			defer frame.Release()
			return finishQueryScan(frame, results)
		}}, nil
	}
	limit, err := queryFrameBudget(selected)
	if err != nil {
		selected.Frame.Release()
		return nil, err
	}
	reads, err := newQueryFieldReads(q.plan, segs, &MergedResultWithOffsets{Selections: selected.Selections}, true, limit)
	if err != nil {
		selected.Frame.Release()
		return nil, err
	}
	return &QueryOutputPlan{Fields: reads, release: selected.Frame.Release, Finish: func(ctx context.Context) (*segcorepb.RetrieveResults, error) {
		rec, err := reads.record()
		if err != nil {
			return nil, err
		}
		defer rec.Release()
		frame, err := assembleQueryFrame(selected, outputFields, rec)
		if err != nil {
			return nil, err
		}
		defer frame.Release()
		return finishQueryScan(frame, results)
	}}, nil
}

func finishQueryScan(finalFrame *chain.DataFrame, results []RetrieveSegmentResult) (*segcorepb.RetrieveResults, error) {
	merged, err := chain.ToRetrieveResults(finalFrame)
	if err != nil {
		return nil, err
	}
	// Ordinary and computed columns share the same output budget.
	var size int64
	for _, field := range merged.FieldsData {
		size += int64(proto.Size(field))
	}
	for _, field := range merged.ComputedResults {
		size += int64(proto.Size(field))
	}
	maxOutputSize := paramtable.Get().QuotaConfig.MaxOutputSize.GetAsInt64()
	if size > maxOutputSize {
		return nil, merr.WrapErrParameterInvalidMsg("query results exceed the maxOutputSize Limit %d", maxOutputSize)
	}
	for _, input := range results {
		merged.AllRetrieveCount += input.Result.GetAllRetrieveCount()
		merged.HasMoreResult = merged.HasMoreResult || input.Result.GetHasMoreResult()
		merged.ScannedRemoteBytes += input.Result.GetScannedRemoteBytes()
		merged.ScannedTotalBytes += input.Result.GetScannedTotalBytes()
	}
	return merged, nil
}

// emptyQueryFrame preserves the complete export schema even when no segment
// produced rows. It uses the same column names and physical types as a populated DF.
func emptyQueryFrame(schema *schemapb.CollectionSchema, outputs []*schemapb.FieldSchema, computed *arrow.Schema, elementLevel bool) (*chain.DataFrame, error) {
	var pk *schemapb.FieldSchema
	for _, field := range schema.GetFields() {
		if field.IsPrimaryKey {
			pk = field
			break
		}
	}
	if pk == nil {
		return nil, merr.WrapErrServiceInternalMsg("missing QueryScan primary field schema")
	}
	builder := chain.NewDataFrameBuilder().SetChunkSizes([]int64{0})
	defer builder.Release()
	if elementLevel {
		col := arrow.NewChunked(arrow.ListOf(arrow.PrimitiveTypes.Int32), nil)
		if err := builder.AddColumns([]string{types.QueryElementIndicesFieldName}, []*arrow.Chunked{col}); err != nil {
			return nil, err
		}
	}
	add := func(name string, field *schemapb.FieldSchema) error {
		dtype, err := arrowconv.NativeColumnType(field)
		if err != nil {
			return err
		}
		builder.SetFieldSchema(name, field)
		return builder.AddColumns([]string{name}, []*arrow.Chunked{arrow.NewChunked(dtype, nil)})
	}
	if err := add(types.IDFieldName, pk); err != nil {
		return nil, err
	}
	if err := add(types.TimestampFieldName, &schemapb.FieldSchema{DataType: schemapb.DataType_Int64}); err != nil {
		return nil, err
	}
	for _, field := range computed.Fields() {
		if err := builder.SetComputedField(field); err != nil {
			return nil, err
		}
		if err := builder.AddColumns([]string{field.Name}, []*arrow.Chunked{arrow.NewChunked(field.Type, nil)}); err != nil {
			return nil, err
		}
	}
	for _, field := range outputs {
		if err := add(field.Name, field); err != nil {
			return nil, err
		}
	}
	return builder.Build(), nil
}

// queryScanGrepSegment runs each native attempt on the dedicated chain pool.
// Read-gate backoff stays outside the pool and does not rerun the chain.
// The query task keeps the underlying segment pinned across attempts.
type queryScanGrepSegment struct {
	native.Segment
	segmentType SegmentType
}

func (s *queryScanGrepSegment) ScanGrep(ctx context.Context, input arrow.Record, req native.ScanRequest) (*native.ScanResult, error) {
	return retrySegmentReadGate(ctx, s.segmentType, func() (*native.ScanResult, error) {
		var result *native.ScanResult
		_, err := GetChainPool().Submit(func() (any, error) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			var err error
			result, err = s.Segment.ScanGrep(ctx, input, req)
			return nil, err
		}).Await()
		if err != nil {
			// ScanResult owns its buffers even on failure. Release them before
			// retrying, including when cancellation interrupts the backoff.
			result.Release()
			return nil, err
		}
		return result, nil
	}, waitSegmentReadGateRetry)
}

// queryScanNativeSegment borrows the exact native handle retained by retrieval.
// The caller owns the legacy segment pin or QueryView lease through scanning,
// identity retrieval and final materialization; this helper must not release it.
func queryScanNativeSegment(segment Segment) (segcore.CSegment, SegmentType, error) {
	var csegment segcore.CSegment
	var segmentType SegmentType
	switch s := segment.(type) {
	case *LocalSegment:
		if s != nil {
			csegment, segmentType = s.csegment, s.segmentType
		}
	case *sealedReadState:
		// Never use parent.csegment: it may already expose a newer read state.
		if s != nil {
			csegment, segmentType = s.native, SegmentTypeSealed
		}
	case *viewQueryGrowingSegment:
		if s != nil {
			csegment, segmentType = s.csegment, SegmentTypeGrowing
		}
	default:
		return nil, segmentType, merr.WrapErrServiceInternalMsg("QueryScan does not support segment type %T", segment)
	}
	if csegment == nil {
		return nil, segmentType, merr.WrapErrServiceInternalMsg("QueryScan segment %T has nil native handle", segment)
	}
	return csegment, segmentType, nil
}

// importQueryScanCandidates borrows the native record and retains its arrays.
// Element mode remains explicit even for typed zero-row candidate lists.
func importQueryScanCandidates(input RetrieveSegmentResult) (*chain.DataFrame, error) {
	columns := []arrow.Field{{Name: types.SegOffsetFieldName, Type: arrow.PrimitiveTypes.Int64}}
	if input.Result.GetElementLevel() {
		columns = append(columns, arrow.Field{Name: types.QueryElementIndicesFieldName, Type: arrow.ListOf(arrow.PrimitiveTypes.Int32)})
	}
	builder := chain.NewDataFrameBuilder()
	defer builder.Release()
	for _, field := range columns {
		col, err := queryScanColumn(input.Record, field.Name)
		if err != nil {
			return nil, err
		}
		if !arrow.TypeEqual(col.DataType(), field.Type) {
			return nil, merr.WrapErrServiceInternalMsg("candidate column %s must be %s", field.Name, field.Type)
		}
		builder.SetChunkSizes([]int64{int64(col.Len())})
		col.Retain()
		if err := builder.AddColumnFromChunks(field.Name, []arrow.Array{col}); err != nil {
			return nil, err
		}
	}
	return builder.Build(), nil
}

func runQueryScanSegment(ctx context.Context, fieldID, queryLimit int64, repr *chain.ChainRepr,
	input RetrieveSegmentResult, plan *segcore.RetrievePlan,
) (*chain.DataFrame, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	csegment, segmentType, err := queryScanNativeSegment(input.Segment)
	if err != nil {
		return nil, err
	}
	binding := types.FunctionBuildContext{QueryScan: &types.QueryScanBuildContext{
		FieldID: fieldID, QueryLimit: queryLimit, Segment: &queryScanGrepSegment{
			Segment: segcore.NewGrepSegment(csegment), segmentType: segmentType,
		},
	}}
	fc, err := chain.FuncChainFromReprWithContext(repr, memory.DefaultAllocator, binding)
	if err != nil {
		return nil, err
	}
	frame, err := importQueryScanCandidates(input)
	if err != nil {
		return nil, err
	}
	defer frame.Release()
	output, err := fc.ExecuteWithOptions(ctx, chain.ExecuteOptions{
		EnableColumnPruning: true,
		Downstream:          chain.DownstreamSpec{RequiredColumns: repr.OutputColumns},
		SystemColumnPolicy:  chain.SystemColumnPolicy{KeepAllSystemColumns: true},
	}, frame)
	if err != nil {
		return nil, err
	}
	defer func() {
		if output != nil {
			output.Release()
		}
	}()
	offsets, err := queryFrameInt64Column(output, types.SegOffsetFieldName)
	if err != nil {
		return nil, err
	}
	if offsets.Len() == 0 {
		result := output
		output = nil
		return result, nil
	}
	selected := offsets.Int64Values()
	takeLimit := paramtable.Get().QueryNodeCfg.TakeForOutputResultCountLimit.GetAsInt64()
	takeAllowed := takeLimit == 0 || int64(len(selected)) <= takeLimit
	nativeResult, err := retrySegmentReadGate(ctx, segmentType, func() (*segcore.RetrieveArrowResult, error) {
		return segcore.RetrieveIdentitiesByOffsets(ctx, csegment, &segcore.RetrievePlanWithOffsets{RetrievePlan: plan, Offsets: selected}, takeAllowed)
	}, waitSegmentReadGateRetry)
	if err != nil {
		return nil, err
	}
	defer nativeResult.Release()
	_, identities, err := nativeResult.GetResult()
	if err != nil {
		return nil, err
	}
	defer identities.Release()
	return withQueryIdentities(output, identities)
}

// withQueryIdentities borrows both inputs. Only retained column references are
// added to the returned frame; no payload buffers are copied.
func withQueryIdentities(output *chain.DataFrame, identities arrow.Record) (*chain.DataFrame, error) {
	selected, err := queryFrameInt64Column(output, types.SegOffsetFieldName)
	if err != nil {
		return nil, err
	}
	col, err := queryScanColumn(identities, types.SegOffsetFieldName)
	if err != nil {
		return nil, err
	}
	offsets, ok := col.(*array.Int64)
	if !ok || offsets.Len() != selected.Len() {
		return nil, merr.WrapErrServiceInternalMsg("query identity offsets do not match selected rows")
	}
	for i, offset := range selected.Int64Values() {
		if offsets.Value(i) != offset {
			return nil, merr.WrapErrServiceInternalMsg("query identity offsets changed row order")
		}
	}
	builder := chain.NewDataFrameBuilder().SetChunkSizes(output.ChunkSizes())
	defer builder.Release()
	for _, name := range output.ColumnNames() {
		if err := builder.AddColumnFrom(output, name); err != nil {
			return nil, err
		}
	}
	for _, name := range []string{types.IDFieldName, types.TimestampFieldName} {
		column, err := queryScanColumn(identities, name)
		if err != nil {
			return nil, err
		}
		column.Retain()
		if err := builder.AddColumnFromChunks(name, []arrow.Array{column}); err != nil {
			return nil, err
		}
	}
	builder.CopyAllMetadata(output)
	return builder.Build(), nil
}

// materializeQueryFrame attaches the late-read ordinary fields without copying
// their Arrow buffers. Source segment indices and offsets are reducer metadata.
// The caller handles empty results before materialization.
func materializeQueryFrame(ctx context.Context, segments []Segment, plan *segcore.RetrievePlan, selected *queryScanMergeResult, outputFields []*schemapb.FieldSchema) (*chain.DataFrame, error) {
	limit, err := queryFrameBudget(selected)
	if err != nil {
		return nil, err
	}
	record, err := fetchFieldsAsRecord(ctx, segments, plan, &MergedResultWithOffsets{Selections: selected.Selections}, limit)
	if err != nil {
		return nil, err
	}
	defer record.Release()
	return assembleQueryFrame(selected, outputFields, record)
}

func queryFrameBudget(selected *queryScanMergeResult) (int64, error) {
	maxOutputSize := paramtable.Get().QuotaConfig.MaxOutputSize.GetAsInt64()
	if maxOutputSize < 0 {
		return 0, merr.WrapErrServiceInternalMsg("negative QueryScan output budget")
	}
	var computedSize int64
	for _, name := range selected.Frame.ColumnNames() {
		if chain.IsFunctionChainSystemName(name) || !selected.Frame.IsComputedColumn(name) {
			continue
		}
		for _, chunk := range selected.Frame.Column(name).Chunks() {
			computedSize += int64(chunk.Data().SizeInBytes())
		}
	}
	if computedSize > maxOutputSize {
		return 0, merr.WrapErrParameterInvalidMsg("computed query results exceed the maxOutputSize Limit %d", maxOutputSize)
	}
	return maxOutputSize - computedSize, nil
}

func assembleQueryFrame(selected *queryScanMergeResult, outputFields []*schemapb.FieldSchema, record arrow.Record) (*chain.DataFrame, error) {
	builder := chain.NewDataFrameBuilder().SetChunkSizes(selected.Frame.ChunkSizes())
	defer builder.Release()
	for _, name := range selected.Frame.ColumnNames() {
		if err := builder.AddColumnFrom(selected.Frame, name); err != nil {
			return nil, err
		}
	}
	builder.CopyAllMetadata(selected.Frame)
	if record.NumRows() != selected.Frame.NumRows() {
		return nil, merr.WrapErrServiceInternalMsg("materialized query fields do not align with selected rows")
	}
	definitions := make(map[string]*schemapb.FieldSchema, len(outputFields))
	for _, field := range outputFields {
		definitions[field.Name] = field
	}
	for i, field := range record.Schema().Fields() {
		// Identities already carry the winning row's timestamp under its chain
		// system name. Do not attach a second column using the native name.
		if field.Name == common.TimeStampFieldName {
			continue
		}
		definition := definitions[field.Name]
		if definition == nil {
			return nil, merr.WrapErrServiceInternalMsg("missing materialized field definition %s", field.Name)
		}
		builder.SetFieldSchema(field.Name, definition)
		col := record.Column(i)
		col.Retain()
		if err := builder.AddColumnFromChunks(field.Name, []arrow.Array{col}); err != nil {
			return nil, err
		}
	}
	return builder.Build(), nil
}
