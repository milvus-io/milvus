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

package types

import (
	"context"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestNewFuncContext(t *testing.T) {
	pool := memory.NewGoAllocator()
	ctx := NewFuncContext(pool)
	assert.NotNil(t, ctx)
	assert.Equal(t, pool, ctx.Pool())
	assert.NotNil(t, ctx.Context())
	assert.Equal(t, "", ctx.Stage())
}

func TestNewFuncContext_NilPool(t *testing.T) {
	// nil pool should use DefaultAllocator
	ctx := NewFuncContext(nil)
	assert.NotNil(t, ctx)
	assert.Equal(t, memory.DefaultAllocator, ctx.Pool())
}

func TestNewFuncContextWithContext(t *testing.T) {
	pool := memory.NewGoAllocator()
	goCtx := context.Background()
	ctx := NewFuncContextWithContext(goCtx, pool)
	assert.NotNil(t, ctx)
	assert.Equal(t, pool, ctx.Pool())
	assert.Equal(t, goCtx, ctx.Context())
}

func TestNewFuncContextWithContext_NilPool(t *testing.T) {
	// nil pool should use DefaultAllocator
	ctx := NewFuncContextWithContext(context.TODO(), nil)
	assert.NotNil(t, ctx)
	assert.Equal(t, memory.DefaultAllocator, ctx.Pool())
}

func TestNewFuncContextWithContext_NilContext(t *testing.T) {
	pool := memory.NewGoAllocator()
	ctx := NewFuncContextWithContext(context.TODO(), pool)
	assert.NotNil(t, ctx)
	assert.NotNil(t, ctx.Context())
	assert.Equal(t, pool, ctx.Pool())
}

func TestNewFuncContextWithStage(t *testing.T) {
	pool := memory.NewGoAllocator()
	ctx := NewFuncContextWithStage(pool, StageL2Rerank)
	assert.NotNil(t, ctx)
	assert.Equal(t, pool, ctx.Pool())
	assert.Equal(t, StageL2Rerank, ctx.Stage())
}

func TestNewFuncContextFull(t *testing.T) {
	pool := memory.NewGoAllocator()
	goCtx := context.Background()
	ctx := NewFuncContextFull(goCtx, pool, StageIngestion)
	assert.NotNil(t, ctx)
	assert.Equal(t, pool, ctx.Pool())
	assert.Equal(t, goCtx, ctx.Context())
	assert.Equal(t, StageIngestion, ctx.Stage())
}

func TestStageConstants(t *testing.T) {
	// Verify all stage constants are defined
	assert.Equal(t, "ingestion", StageIngestion)
	assert.Equal(t, "L2_rerank", StageL2Rerank)
	assert.Equal(t, "L1_rerank", StageL1Rerank)
	assert.Equal(t, "L0_rerank", StageL0Rerank)
	assert.Equal(t, "pre_process", StagePreProcess)
	assert.Equal(t, "post_process", StagePostProcess)
}

func TestExprInputHelpers(t *testing.T) {
	col1 := arrow.NewChunked(arrow.PrimitiveTypes.Int64, nil)
	defer col1.Release()
	col2 := arrow.NewChunked(arrow.PrimitiveTypes.Float64, nil)
	defer col2.Release()
	scalarVal := &schemapb.FunctionParamValue{
		Value: &schemapb.FunctionParamValue_Int64Value{Int64Value: 7},
	}

	cIn := ColumnInput(col1)
	assert.False(t, cIn.IsScalar())
	assert.Same(t, col1, cIn.Column())
	assert.Nil(t, cIn.Scalar())

	sIn := ScalarInput(scalarVal)
	assert.True(t, sIn.IsScalar())
	assert.Nil(t, sIn.Column())
	assert.Same(t, scalarVal, sIn.Scalar())

	inputs := ColumnInputs(col1, nil, col2)
	require.Len(t, inputs, 3)
	assert.Same(t, col1, inputs[0].Column())
	assert.Nil(t, inputs[1].Column())
	assert.Same(t, col2, inputs[2].Column())

	cols, err := RequireColumns("test_fn", ColumnInputs(col1, col2))
	require.NoError(t, err)
	require.Len(t, cols, 2)
	assert.Same(t, col1, cols[0])
	assert.Same(t, col2, cols[1])
	for _, bad := range []ExprInput{{}, ColumnInput(nil), ScalarInput(nil)} {
		cols, err := RequireColumns("test_fn", []ExprInput{bad})
		require.ErrorIs(t, err, merr.ErrServiceInternal)
		assert.Nil(t, cols)
	}
	cols, err = RequireColumns("test_fn", []ExprInput{cIn, sIn})
	assert.Nil(t, cols)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	assert.ErrorContains(t, err, "test_fn: scalar input at arg[1] is not supported")
}
