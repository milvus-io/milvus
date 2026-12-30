/*
 * # Licensed to the LF AI & Data foundation under one
 * # or more contributor license agreements. See the NOTICE file
 * # distributed with this work for additional information
 * # regarding copyright ownership. The ASF licenses this file
 * # to you under the Apache License, Version 2.0 (the
 * # "License"); you may not use this file except in compliance
 * # with the License. You may obtain a copy of the License at
 * #
 * #     http://www.apache.org/licenses/LICENSE-2.0
 * #
 * # Unless required by applicable law or agreed to in writing, software
 * # distributed under the License is distributed on an "AS IS" BASIS,
 * # WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * # See the License for the specific language governing permissions and
 * # limitations under the License.
 */

package chain

import (
	"cmp"
	"math"
	"strings"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/function/chain/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// =============================================================================
// Generic Array Helpers
// =============================================================================

// typedArray is an Arrow array that provides typed value access.
type typedArray[T any] interface {
	Len() int
	IsNull(int) bool
	Value(int) T
}

// typedBuilder is an Arrow builder that supports typed append.
type typedBuilder[T any] interface {
	Append(T)
	AppendNull()
	NewArray() arrow.Array
	Release()
}

// pickByIndices creates a new array by picking elements at the given indices.
func pickByIndices[T any, A typedArray[T], B typedBuilder[T]](arr A, builder B, indices []int) (arrow.Array, error) {
	defer builder.Release()
	arrLen := arr.Len()
	for _, idx := range indices {
		if idx < 0 || idx >= arrLen {
			return nil, merr.WrapErrServiceInternalMsg("index out of bounds: %d (array length: %d)", idx, arrLen)
		}
		if arr.IsNull(idx) {
			builder.AppendNull()
		} else {
			builder.Append(arr.Value(idx))
		}
	}
	return builder.NewArray(), nil
}

// pickInt32Lists preserves both list and child validity, including sliced inputs.
// Copy only selected values rather than using Arrow v17's generic Take path.
func pickInt32Lists(pool memory.Allocator, arr *array.List, indices []int) (arrow.Array, error) {
	values, ok := arr.ListValues().(*array.Int32)
	if !ok {
		return nil, merr.WrapErrServiceInternalMsg("unsupported array type %T with child type %s", arr, arr.ListValues().DataType())
	}
	var count int64
	for _, idx := range indices {
		if idx < 0 || idx >= arr.Len() {
			return nil, merr.WrapErrServiceInternalMsg("index out of bounds: %d (array length: %d)", idx, arr.Len())
		}
		if !arr.IsNull(idx) {
			start, end := arr.ValueOffsets(idx)
			if end-start > math.MaxInt32-count {
				return nil, merr.WrapErrServiceInternalMsg("selected List<Int32> values exceed Arrow list offset capacity")
			}
			count += end - start
		}
	}
	builder := array.NewListBuilderWithField(pool, arr.DataType().(*arrow.ListType).ElemField())
	defer builder.Release()
	builder.Reserve(len(indices))
	child := builder.ValueBuilder().(*array.Int32Builder)
	child.Reserve(int(count))
	for _, idx := range indices {
		if arr.IsNull(idx) {
			builder.AppendNull()
			continue
		}
		builder.Append(true)
		start, end := arr.ValueOffsets(idx)
		if values.NullN() == 0 {
			child.AppendValues(values.Int32Values()[start:end], nil)
			continue
		}
		for i := start; i < end; i++ {
			if values.IsNull(int(i)) {
				child.AppendNull()
			} else {
				child.Append(values.Value(int(i)))
			}
		}
	}
	return builder.NewArray(), nil
}

// compareTyped compares two values in a typed array using cmp.Ordered.
func compareTyped[T cmp.Ordered, A typedArray[T]](arr A, i, j int) int {
	return cmp.Compare(arr.Value(i), arr.Value(j))
}

// =============================================================================
// Type Dispatch Functions
// =============================================================================

// dispatchPickByIndices dispatches pickByIndices to the correct Arrow type.
func dispatchPickByIndices(pool memory.Allocator, data arrow.Array, indices []int) (arrow.Array, error) {
	switch arr := data.(type) {
	case *array.Boolean:
		return pickByIndices(arr, array.NewBooleanBuilder(pool), indices)
	case *array.Int8:
		return pickByIndices(arr, array.NewInt8Builder(pool), indices)
	case *array.Int16:
		return pickByIndices(arr, array.NewInt16Builder(pool), indices)
	case *array.Int32:
		return pickByIndices(arr, array.NewInt32Builder(pool), indices)
	case *array.Int64:
		return pickByIndices(arr, array.NewInt64Builder(pool), indices)
	case *array.Uint8:
		return pickByIndices(arr, array.NewUint8Builder(pool), indices)
	case *array.Uint16:
		return pickByIndices(arr, array.NewUint16Builder(pool), indices)
	case *array.Uint32:
		return pickByIndices(arr, array.NewUint32Builder(pool), indices)
	case *array.Uint64:
		return pickByIndices(arr, array.NewUint64Builder(pool), indices)
	case *array.Float32:
		return pickByIndices(arr, array.NewFloat32Builder(pool), indices)
	case *array.Float64:
		return pickByIndices(arr, array.NewFloat64Builder(pool), indices)
	case *array.String:
		return pickByIndices(arr, array.NewStringBuilder(pool), indices)
	case *array.List:
		return pickInt32Lists(pool, arr, indices)
	case *array.Binary:
		return pickByIndices(arr, array.NewBinaryBuilder(pool, arrow.BinaryTypes.Binary), indices)
	default:
		return nil, merr.WrapErrServiceInternalMsg("unsupported array type %T", data)
	}
}

// =============================================================================
// BaseOp
// =============================================================================

// BaseOp is the base operator with common fields.
type BaseOp struct {
	inputs   []string
	outputs  []string
	exprArgs []*schemapb.FunctionChainExprArg
}

func (o *BaseOp) Inputs() []string  { return o.inputs }
func (o *BaseOp) Outputs() []string { return o.outputs }

// ReadInputColumns reads all input columns declared in o.inputs from the DataFrame.
// Returns an error if any declared input column is missing.
func (o *BaseOp) ReadInputColumns(opName string, df *DataFrame) ([]*arrow.Chunked, error) {
	cols := make([]*arrow.Chunked, len(o.inputs))
	for i, name := range o.inputs {
		col := df.Column(name)
		if col == nil {
			return nil, merr.WrapErrServiceInternalMsg("%s: column %q not found", opName, name)
		}
		cols[i] = col
	}
	return cols, nil
}

// bindExprInputs appends runtime columns without modifying the public inputs.
// Mixed expressions also need these columns after the user-supplied arguments.
func bindExprInputs(fn types.FunctionExpr, public []string) (inputs, internalInputs []string) {
	inputs = append([]string(nil), public...)
	if provider, ok := fn.(types.FunctionInternalInputs); ok {
		internalInputs = provider.InternalInputs()
		inputs = append(inputs, internalInputs...)
	}
	return inputs, internalInputs
}

func (o *BaseOp) setExprArgs(args []*schemapb.FunctionChainExprArg, internalInputs []string) {
	hasLiteral := false
	for _, arg := range args {
		if _, ok := arg.GetArg().(*schemapb.FunctionChainExprArg_Literal); ok {
			hasLiteral = true
			break
		}
	}
	if !hasLiteral {
		o.exprArgs = nil
		return
	}
	exprArgs := make([]*schemapb.FunctionChainExprArg, 0, len(args)+len(internalInputs))
	exprArgs = append(exprArgs, args...)
	for _, name := range internalInputs {
		exprArgs = append(exprArgs, &schemapb.FunctionChainExprArg{
			Arg: &schemapb.FunctionChainExprArg_Column{Column: &schemapb.FunctionChainColumnArg{Name: name}},
		})
	}
	o.exprArgs = exprArgs
}

func (o *BaseOp) ReadExprInputs(opName string, df *DataFrame) ([]types.ExprInput, error) {
	if len(o.exprArgs) == 0 {
		inputs := make([]types.ExprInput, len(o.inputs))
		for i, name := range o.inputs {
			col := df.Column(name)
			if col == nil {
				return nil, merr.WrapErrServiceInternalMsg("%s: column %q not found", opName, name)
			}
			inputs[i] = types.ColumnInput(col)
		}
		return inputs, nil
	}
	inputs := make([]types.ExprInput, 0, len(o.exprArgs))
	for i, arg := range o.exprArgs {
		switch v := arg.GetArg().(type) {
		case *schemapb.FunctionChainExprArg_Column:
			name := strings.TrimSpace(v.Column.GetName())
			col := df.Column(name)
			if col == nil {
				return nil, merr.WrapErrServiceInternalMsg("%s: column %q not found", opName, name)
			}
			inputs = append(inputs, types.ColumnInput(col))
		case *schemapb.FunctionChainExprArg_Literal:
			switch v.Literal.GetValue().(type) {
			case *schemapb.FunctionParamValue_Int64Value,
				*schemapb.FunctionParamValue_DoubleValue,
				*schemapb.FunctionParamValue_StringValue:
				inputs = append(inputs, types.ScalarInput(v.Literal))
			default:
				return nil, merr.WrapErrParameterInvalidMsg("%s: arg[%d]: unsupported literal arg type %T", opName, i, v.Literal.GetValue())
			}
		default:
			return nil, merr.WrapErrParameterInvalidMsg("%s: expr arg[%d] is unset", opName, i)
		}
	}
	return inputs, nil
}

func releaseChunkedColumns(cols []*arrow.Chunked) {
	for _, col := range cols {
		if col != nil {
			col.Release()
		}
	}
}

// sliceArray slices an array from start to end using zero-copy.
func sliceArray(data arrow.Array, start, end int) (arrow.Array, error) {
	return array.NewSlice(data, int64(start), int64(end)), nil
}

// getArrayValue extracts value from an array at given index.
func getArrayValue(arr arrow.Array, idx int) any {
	if arr.IsNull(idx) {
		return nil
	}

	switch a := arr.(type) {
	case *array.Boolean:
		return a.Value(idx)
	case *array.Int8:
		return a.Value(idx)
	case *array.Int16:
		return a.Value(idx)
	case *array.Int32:
		return a.Value(idx)
	case *array.Int64:
		return a.Value(idx)
	case *array.Uint8:
		return a.Value(idx)
	case *array.Uint16:
		return a.Value(idx)
	case *array.Uint32:
		return a.Value(idx)
	case *array.Uint64:
		return a.Value(idx)
	case *array.Float32:
		return a.Value(idx)
	case *array.Float64:
		return a.Value(idx)
	case *array.String:
		return a.Value(idx)
	default:
		return nil
	}
}
