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

// Package types provides core interfaces and types for the function chain system.
// This package is designed to be imported by both the chain package and its sub-packages
// (like expr) to avoid circular dependencies.
package types

import (
	"context"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/memory"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	boostnative "github.com/milvus-io/milvus/internal/util/function/boost/native"
	"github.com/milvus-io/milvus/internal/util/function/grep/native"
	"github.com/milvus-io/milvus/internal/util/function/models"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// =============================================================================
// Stage Constants
// =============================================================================

const (
	StageQueryScan   = "query_scan"   // per-segment Query candidates before output-field materialization
	StageIngestion   = "ingestion"    // insert/upsert/import stage
	StageL2Rerank    = "L2_rerank"    // proxy rerank stage
	StageL1Rerank    = "L1_rerank"    // QN/SN rerank stage
	StageL0Rerank    = "L0_rerank"    // segment rerank stage
	StagePreProcess  = "pre_process"  // pre-processing stage
	StagePostProcess = "post_process" // post-processing stage
)

// =============================================================================
// FuncContext
// =============================================================================

// FuncContext is the execution context for function chains.
// The pool is immutable after creation.
type FuncContext struct {
	ctx   context.Context // context for cancellation and timeouts
	pool  memory.Allocator
	stage string // execution stage for filtering operators
}

// NewFuncContext creates a new FuncContext with the given allocator.
// If pool is nil, uses memory.DefaultAllocator.
func NewFuncContext(pool memory.Allocator) *FuncContext {
	return NewFuncContextWithContext(context.Background(), pool)
}

// NewFuncContextWithContext creates a new FuncContext with context and allocator.
// If pool is nil, uses memory.DefaultAllocator.
func NewFuncContextWithContext(ctx context.Context, pool memory.Allocator) *FuncContext {
	if pool == nil {
		pool = memory.DefaultAllocator
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return &FuncContext{ctx: ctx, pool: pool}
}

// NewFuncContextWithStage creates a new FuncContext with allocator and stage.
// If pool is nil, uses memory.DefaultAllocator.
func NewFuncContextWithStage(pool memory.Allocator, stage string) *FuncContext {
	ctx := NewFuncContext(pool)
	ctx.stage = stage
	return ctx
}

// NewFuncContextFull creates a new FuncContext with all parameters.
// If pool is nil, uses memory.DefaultAllocator.
func NewFuncContextFull(ctx context.Context, pool memory.Allocator, stage string) *FuncContext {
	fctx := NewFuncContextWithContext(ctx, pool)
	fctx.stage = stage
	return fctx
}

// Context returns the context for cancellation and timeouts.
func (ctx *FuncContext) Context() context.Context {
	return ctx.ctx
}

// Pool returns the memory allocator.
func (ctx *FuncContext) Pool() memory.Allocator {
	return ctx.pool
}

// Stage returns the execution stage.
func (ctx *FuncContext) Stage() string {
	return ctx.stage
}

// =============================================================================
// Interfaces
// =============================================================================

// ExprInput represents one positional input to a FunctionExpr:
// either a columnar Arrow Chunked array or a constant scalar literal.
type ExprInput struct {
	column *arrow.Chunked
	scalar *schemapb.FunctionParamValue
}

func ColumnInput(col *arrow.Chunked) ExprInput               { return ExprInput{column: col} }
func ScalarInput(val *schemapb.FunctionParamValue) ExprInput { return ExprInput{scalar: val} }
func ColumnInputs(cols ...*arrow.Chunked) []ExprInput {
	inputs := make([]ExprInput, len(cols))
	for i, col := range cols {
		inputs[i] = ExprInput{column: col}
	}
	return inputs
}
func (in ExprInput) Column() *arrow.Chunked               { return in.column }
func (in ExprInput) Scalar() *schemapb.FunctionParamValue { return in.scalar }
func (in ExprInput) IsScalar() bool                       { return in.scalar != nil }

// RequireColumns extracts columnar Arrow inputs for functions that do not accept scalar literals.
func RequireColumns(fnName string, inputs []ExprInput) ([]*arrow.Chunked, error) {
	cols := make([]*arrow.Chunked, len(inputs))
	for i, in := range inputs {
		if in.IsScalar() {
			return nil, merr.WrapErrParameterInvalidMsg("%s: scalar input at arg[%d] is not supported", fnName, i)
		}
		if in.column == nil {
			return nil, merr.WrapErrServiceInternalMsg("%s: input column %d is nil", fnName, i)
		}
		cols[i] = in.column
	}
	return cols, nil
}

// FunctionExpr is a function expression interface that processes columns.
// Functions are stateless and only focus on computation logic.
// Column mapping is handled by the Operator layer (MapOp).
type FunctionExpr interface {
	// Name returns the function name (e.g., "decay", "num_combine").
	Name() string

	// OutputDataTypes returns the data types of output columns.
	// The length determines how many output columns the function produces.
	// Returns nil for dynamic output types (e.g., UDF functions where output
	// types are determined at execution time). When nil is returned, the
	// Operator layer skips compile-time validation and relies on Execute()
	// results for type information.
	OutputDataTypes() []arrow.DataType

	// Execute executes the function on positional inputs (columns or constant scalars)
	// and returns output columns.
	// inputs: ExprInputs passed from the Operator
	// returns: ChunkedArrays, one for each OutputDataTypes() (or dynamically determined)
	Execute(ctx *FuncContext, inputs []ExprInput) ([]*arrow.Chunked, error)

	// IsRunnable checks if the function can run in the given stage.
	IsRunnable(stage string) bool
}

// FunctionArgValidator validates public expression args for functions that have
// per-expression arg policy.
type FunctionArgValidator interface {
	ValidateArgs(args []*schemapb.FunctionChainExprArg) error
}

// SearchRuntimeInfo contains runtime-only facts about the search inputs used
// while constructing a function chain. MetricTypes are ordered exactly like
// the DataFrames passed to multi-input operators.
type SearchRuntimeInfo struct {
	MetricTypes     []string
	ScoresRewritten []bool
}

// QueryScanBuildContext binds one segment to its own chain and operators.
// The caller keeps Segment pinned until execution returns. The factory owns
// configuration and budget snapshots. FieldID is resolved and validated during
// Query chain preparation; no native resource is stored here.
type QueryScanBuildContext struct {
	// QueryLimit is the worker Query limit (including offset); -1 means unlimited.
	QueryLimit  int64
	Segment     native.Segment
	FieldID     int64
	JSONPointer string
}

// L0BuildContext borrows one segment for constructing executable expressions.
type L0BuildContext struct{ Segment boostnative.Segment }

// FunctionBuildContext contains request-local context for static preparation and
// execution construction. It is never serialized in public FunctionChain params.
type FunctionBuildContext struct {
	// Stage identifies the target execution stage during preparation and construction.
	Stage string
	// Timezone is the effective request timezone resolved by Proxy.
	Timezone string
	// Schema is available during static preparation; L0 only during execution.
	Schema         *typeutil.SchemaHelper
	L0             *L0BuildContext
	ModelExtraInfo *models.ModelExtraInfo
	QueryScan      *QueryScanBuildContext
	Search         *SearchRuntimeInfo
}

// FunctionConfig contains the public function expression configuration from FunctionChain proto.
type FunctionConfig struct {
	// Prepared is function-owned, immutable request-local state. Never serialized.
	Prepared any
	Name     string
	Params   map[string]*schemapb.FunctionParamValue
	Args     []*schemapb.FunctionChainExprArg
}

// FunctionFactory is a factory function that creates a FunctionExpr from typed config.
type FunctionFactory func(ctx FunctionBuildContext, cfg FunctionConfig) (FunctionExpr, error)

// FunctionPreparer prepares reusable data, checking the parameters needed for
// preparation. It does not replace expression construction or ValidateArgs.
// The returned data must be immutable and must not contain segment execution state.
type FunctionPreparer func(FunctionBuildContext, FunctionConfig) (any, error)

// FunctionInternalInputs optionally declares built-in columns to bind when constructing
// a Map or Filter. These runtime columns follow the public expression arguments.
type FunctionInternalInputs interface {
	InternalInputs() []string
}

// FunctionDefinition groups the capabilities registered for one function.
// Factory is required; Prepare is optional for functions with static preparation.
type FunctionDefinition struct {
	Factory FunctionFactory
	Prepare FunctionPreparer
}
