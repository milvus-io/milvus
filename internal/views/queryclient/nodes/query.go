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

// Package nodes adapts query operators to immutable dataflow frames.
package nodes

import (
	"context"
	"slices"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/internal/util/queryutil"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/util/reduce/orderby"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// queryNode keeps the legacy operator error context and enforces one typed
// input. A node only receives values from edges declared in its spec.
func queryNode[T any](id dag.NodeID, kind dag.NodeKind, input dag.Ref[T], run func(context.Context, T) (*frame.QueryFrame, error)) dag.Node[*frame.QueryFrame] {
	spec := dag.NodeSpec{ID: id, Kind: kind}.WithDeps(input)
	return dag.NewFuncNode(spec, func(ctx context.Context, _ *dag.ExecContext, in dag.Inputs) (dag.Result[*frame.QueryFrame], error) {
		value, err := dag.MustRead(in, input)
		if err != nil {
			return dag.Result[*frame.QueryFrame]{}, err
		}
		out, err := run(ctx, value)
		if err != nil {
			return dag.Result[*frame.QueryFrame]{}, merr.Wrapf(err, "node [%s] operator failed", id)
		}
		return dag.Continue(out), nil
	})
}

// The legacy operators start their own spans from ctx. Only this adapter
// deals with their variadic argument and output convention.
func apply(ctx context.Context, op queryutil.Operator, input any) (*internalpb.RetrieveResults, error) {
	output, err := op.Run(ctx, nil, input)
	if err != nil {
		return nil, err
	}
	return output[0].(*internalpb.RetrieveResults), nil
}

// copyResult makes a private protobuf envelope. The caller copies only the
// fields it writes. In particular, IDs and large column payloads stay shared.
func copyResult(r *internalpb.RetrieveResults) *internalpb.RetrieveResults {
	if r == nil {
		return nil
	}
	out := &internalpb.RetrieveResults{
		Base: r.Base, Status: r.Status, ReqID: r.ReqID, Ids: r.Ids, FieldsData: r.FieldsData,
		SealedSegmentIDsRetrieved: r.SealedSegmentIDsRetrieved, ChannelIDsRetrieved: r.ChannelIDsRetrieved,
		GlobalSealedSegmentIDs: r.GlobalSealedSegmentIDs, CostAggregation: r.CostAggregation,
		AllRetrieveCount: r.AllRetrieveCount, HasMoreResult: r.HasMoreResult,
		ScannedRemoteBytes: r.ScannedRemoteBytes, ScannedTotalBytes: r.ScannedTotalBytes,
		ElementLevel: r.ElementLevel, ElementIndices: r.ElementIndices, MvccTimestamp: r.MvccTimestamp,
		FeatureBits: r.FeatureBits, ComputedResults: r.ComputedResults,
	}
	out.ProtoReflect().SetUnknown(slices.Clone(r.ProtoReflect().GetUnknown()))
	return out
}

type MergeSpec struct {
	Mode          frame.QueryMode
	Schema        *schemapb.CollectionSchema
	ReduceType    reduce.IReduceType
	Limit, Offset int64
}

func QueryMergeNode(id dag.NodeID, input dag.Ref[*frame.QueryBatch], spec MergeSpec) dag.Node[*frame.QueryFrame] {
	return queryNode(id, frame.KindCompute, input, spec.merger())
}

func (spec MergeSpec) merger() func(context.Context, *frame.QueryBatch) (*frame.QueryFrame, error) {
	var op queryutil.Operator
	switch spec.Mode {
	case frame.QueryPlain:
		op = queryutil.NewSortAndCheckPKPageOperator(spec.ReduceType, spec.Schema, spec.Limit, spec.Offset)
	case frame.QueryOrderBy:
		op = queryutil.NewConcatAndCheckPKOperator(spec.Schema)
	}
	return func(ctx context.Context, b *frame.QueryBatch) (*frame.QueryFrame, error) {
		if op == nil {
			return nil, merr.WrapErrServiceInternalMsg("unsupported query merge mode %d", spec.Mode)
		}
		results := slices.Clone(b.Results)
		for i, r := range results {
			// Concat may OR HasMoreResult into its only valid input. Both
			// operators normalize computed validity. The fused plain page
			// may replace per-document indices in a single-source slice.
			if r == nil || (spec.Mode == frame.QueryPlain && !r.ElementLevel && r.ComputedResults == nil) {
				continue
			}
			local := copyResult(r)
			local.ComputedResults = typeutil.CopyFieldDataMetadata(r.ComputedResults)
			if spec.Mode == frame.QueryPlain && r.ElementLevel {
				local.ElementIndices = slices.Clone(r.ElementIndices)
			}
			results[i] = local
		}
		result, err := apply(ctx, op, results)
		if err != nil {
			return nil, err
		}
		return &frame.QueryFrame{QueryMeta: b.QueryMeta, Result: result, Mode: spec.Mode}, nil
	}
}

type OrderSpec struct {
	Fields    []*orderby.OrderByField
	Positions []int // nil selects the field-ID layout
}

func QueryOrderByNode(id dag.NodeID, input dag.Ref[*frame.QueryFrame], order OrderSpec, topK int64) dag.Node[*frame.QueryFrame] {
	op := queryutil.NewOrderByLimitOperatorWithPositions(order.Fields, order.Positions, topK)
	return queryNode(id, frame.KindCompute, input, func(ctx context.Context, f *frame.QueryFrame) (*frame.QueryFrame, error) {
		out := *f
		result, err := apply(ctx, op, f.Result)
		out.Result = result
		return &out, err
	})
}

func QuerySliceNode(id dag.NodeID, input dag.Ref[*frame.QueryFrame], limit, offset int64) dag.Node[*frame.QueryFrame] {
	op := queryutil.NewSliceOperator(limit, offset)
	return queryNode(id, frame.KindCompute, input, func(ctx context.Context, f *frame.QueryFrame) (*frame.QueryFrame, error) {
		out := *f
		r := f.Result
		if r.GetElementLevel() {
			r = copyResult(r)
			r.ElementIndices = slices.Clone(r.ElementIndices)
		}
		result, err := apply(ctx, op, r)
		out.Result = result
		return &out, err
	})
}

// QueryRemapNode resolves dynamic field subkeys by field ID. For a raw
// aggregate layout, Finalize projects keys and computes derived columns.
func QueryRemapNode(id dag.NodeID, input dag.Ref[*frame.QueryFrame], outputIDs []int64, outputMap *agg.AggregationFieldMap) dag.Node[*frame.QueryFrame] {
	op := queryutil.NewFieldIDRemapOperator(outputIDs)
	return queryNode(id, frame.KindCompute, input, func(ctx context.Context, f *frame.QueryFrame) (*frame.QueryFrame, error) {
		out := *f
		if f.Mode == frame.QueryGroupRaw {
			out.Mode = frame.QueryGroupFinal
			if len(f.Result.GetFieldsData()) == 0 {
				return &out, nil
			}
			// Finalize writes output names on pass-through columns.
			fields, err := outputMap.Finalize(typeutil.CopyFieldDataMetadata(f.Result.FieldsData))
			if err != nil {
				return nil, err
			}
			out.Result = &internalpb.RetrieveResults{FieldsData: fields}
			return &out, nil
		}
		result, err := apply(ctx, op, copyResult(f.Result))
		out.Result = result
		return &out, err
	})
}

func QueryComplementFieldsNode(id dag.NodeID, input dag.Ref[*frame.QueryFrame], schema *schemapb.CollectionSchema) dag.Node[*frame.QueryFrame] {
	return queryNode(id, frame.KindCompute, input, func(_ context.Context, f *frame.QueryFrame) (*frame.QueryFrame, error) {
		return complementQueryFields(f, schema), nil
	})
}

func complementQueryFields(f *frame.QueryFrame, schema *schemapb.CollectionSchema) *frame.QueryFrame {
	if f.Result == nil {
		return f
	}
	out := *f
	out.Result = copyResult(f.Result)
	fields := typeutil.CopyFieldDataMetadata(f.Result.FieldsData)
	for _, fd := range fields {
		if fd == nil {
			continue
		}
		if field := typeutil.GetField(schema, fd.GetFieldId()); field != nil {
			fd.FieldName = field.GetName()
			fd.Type = field.GetDataType()
			fd.IsDynamic = field.GetIsDynamic()
		}
	}
	out.Result.FieldsData = slices.DeleteFunc(fields, func(fd *schemapb.FieldData) bool {
		return fd.GetFieldId() == common.TimeStampField
	})
	return &out
}
