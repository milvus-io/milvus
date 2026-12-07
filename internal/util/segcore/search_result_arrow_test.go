package segcore

import (
	"context"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/cdata"
	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/function/chain"
	"github.com/milvus-io/milvus/pkg/v3/proto/cgopb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func marshalInputPlanForTest(t *testing.T, plan *chain.DataFrameInputPlan) []byte {
	t.Helper()
	blob, err := MarshalFunctionChainInputPlan(plan)
	require.NoError(t, err)
	return blob
}

func TestFunctionChainInputPlanMarshalling(t *testing.T) {
	path := []string{"a/b", "~c", "0", "", "中文", "nul\x00key"}
	inputPlan := &chain.DataFrameInputPlan{Inputs: []chain.ResolvedChainInput{
		{LogicalName: "scalar", SourceFieldID: 100, DataType: schemapb.DataType_Int8},
		{
			LogicalName: `metadata["a/b"]`, SourceFieldID: 101,
			DataType: schemapb.DataType_JSON, NestedPath: path, DataTypeHint: schemapb.DataType_VarChar,
		},
	}}
	blob := marshalInputPlanForTest(t, inputPlan)
	var decoded cgopb.FunctionChainInputPlan
	require.NoError(t, proto.Unmarshal(blob, &decoded))
	require.Len(t, decoded.GetInputs(), 2)
	scalar, jsonPath := decoded.Inputs[0], decoded.Inputs[1]
	assert.Equal(t, int64(100), scalar.GetSourceFieldId())
	assert.Equal(t, "scalar", scalar.GetLogicalName())
	assert.Equal(t, schemapb.DataType_Int8, scalar.GetTargetDataType())
	assert.False(t, scalar.GetIsJsonPath())
	assert.Empty(t, scalar.GetNestedPath())
	assert.Equal(t, int64(101), jsonPath.GetSourceFieldId())
	assert.Equal(t, inputPlan.Inputs[1].LogicalName, jsonPath.GetLogicalName())
	assert.Equal(t, schemapb.DataType_VarChar, jsonPath.GetTargetDataType())
	assert.True(t, jsonPath.GetIsJsonPath())
	assert.Equal(t, path, jsonPath.GetNestedPath())
	for _, emptyPlan := range []*chain.DataFrameInputPlan{nil, {}} {
		assert.Empty(t, marshalInputPlanForTest(t, emptyPlan))
	}
}

func TestFunctionChainInputPlanMarshallingRejectsInvalidPlan(t *testing.T) {
	for _, input := range []chain.ResolvedChainInput{
		{SourceFieldID: 100, DataType: schemapb.DataType_Int64},
		{LogicalName: "metadata", SourceFieldID: 100, DataType: schemapb.DataType_JSON},
		{LogicalName: "scalar", SourceFieldID: 100, DataType: schemapb.DataType_Int64, NestedPath: []string{"key"}},
	} {
		blob, err := MarshalFunctionChainInputPlan(&chain.DataFrameInputPlan{Inputs: []chain.ResolvedChainInput{input}})
		require.ErrorIs(t, err, merr.ErrServiceInternal)
		assert.Nil(t, blob)
	}
	blob, err := MarshalFunctionChainInputPlan(&chain.DataFrameInputPlan{Inputs: []chain.ResolvedChainInput{{
		LogicalName: "invalid\xff", DataType: schemapb.DataType_Int64,
	}}})
	require.ErrorIs(t, err, merr.ErrSerializationFailed)
	assert.Equal(t, merr.SystemError, merr.GetErrorType(err))
	assert.Nil(t, blob)
}

func TestFunctionChainMalformedInputPlanIsSystemError(t *testing.T) {
	plan := NewDummySearchPlanForTest(t)
	blob := []byte{0xff}
	record, chunks, err := ExportSearchResultAsArrowRecordBatchWithInputPlan(t.Context(), &SearchResult{}, plan, blob)
	require.Error(t, err)
	assert.Nil(t, record)
	assert.Nil(t, chunks)
	assert.Contains(t, err.Error(), "failed to parse function chain input plan")
	assert.Equal(t, merr.SystemError, merr.GetErrorType(err))
	assert.False(t, merr.IsSegcoreDataFormatBroken(err))
	record, err = FillFieldsOrderedAsArrowRecordBatchWithInputPlan(t.Context(), []*SearchResult{{}}, plan, blob, []int32{0}, []int64{0})
	require.Error(t, err)
	assert.Nil(t, record)
	assert.Contains(t, err.Error(), "failed to parse function chain input plan")
	assert.Equal(t, merr.SystemError, merr.GetErrorType(err))
	assert.False(t, merr.IsSegcoreDataFormatBroken(err))
}

func TestClassifyFunctionChainProjectionError(t *testing.T) {
	corrupt := merr.SegcoreError(2024, "malformed persisted JSON")
	err := classifyFunctionChainProjectionError(corrupt)
	require.Error(t, err)
	assert.ErrorIs(t, err, merr.ErrDataIntegrity)
	assert.True(t, merr.IsSegcoreDataFormatBroken(err))
	assert.Equal(t, merr.SystemError, merr.GetErrorType(err))
	assert.False(t, merr.Status(err).GetRetriable())

	other := merr.SegcoreError(2001, "unexpected")
	assert.Same(t, other, classifyFunctionChainProjectionError(other))
	assert.False(t, merr.Status(other).GetRetriable())

	for _, code := range []int32{2034, 2014} {
		resourceErr := merr.SegcoreError(code, "simdjson allocation or IO failure")
		classified := classifyFunctionChainProjectionError(resourceErr)
		assert.Same(t, resourceErr, classified)
		assert.Equal(t, merr.SystemError, merr.GetErrorType(classified))
		assert.True(t, merr.Status(classified).GetRetriable())
	}
}

func TestExportSearchResultAsArrowRecordBatchWithInputPlanValidation(t *testing.T) {
	record, chunkSizes, err := ExportSearchResultAsArrowRecordBatchWithInputPlan(context.Background(), nil, NewDummySearchPlanForTest(t), nil)
	require.Error(t, err)
	assert.Nil(t, record)
	assert.Nil(t, chunkSizes)
	assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	assert.Contains(t, err.Error(), "nil search result")

	record, chunkSizes, err = ExportSearchResultAsArrowRecordBatchWithInputPlan(context.Background(), &SearchResult{}, nil, nil)
	require.Error(t, err)
	assert.Nil(t, record)
	assert.Nil(t, chunkSizes)
	assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	assert.Contains(t, err.Error(), "nil search plan")
}

func TestFillFieldsOrderedAsArrowRecordBatchWithInputPlanValidation(t *testing.T) {
	inputPlan := &chain.DataFrameInputPlan{Inputs: []chain.ResolvedChainInput{{
		LogicalName: "scalar", SourceFieldID: 100, DataType: schemapb.DataType_Int64,
	}}}
	record, err := FillFieldsOrderedAsArrowRecordBatchWithInputPlan(context.Background(), []*SearchResult{{}}, nil, marshalInputPlanForTest(t, inputPlan), nil, nil)
	require.Error(t, err)
	assert.Nil(t, record)
	assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	assert.Contains(t, err.Error(), "nil search plan")

	plan := NewDummySearchPlanForTest(t)
	record, err = FillFieldsOrderedAsArrowRecordBatchWithInputPlan(context.Background(), nil, plan, marshalInputPlanForTest(t, inputPlan), nil, nil)
	require.Error(t, err)
	assert.Nil(t, record)
	assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	assert.Contains(t, err.Error(), "empty search results")

	record, err = FillFieldsOrderedAsArrowRecordBatchWithInputPlan(context.Background(), []*SearchResult{{}}, plan, nil, nil, nil)
	require.Error(t, err)
	assert.Nil(t, record)
	assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	assert.Contains(t, err.Error(), "empty function chain input plan")

	record, err = FillFieldsOrderedAsArrowRecordBatchWithInputPlan(context.Background(), []*SearchResult{{}}, plan, marshalInputPlanForTest(t, inputPlan), []int32{0}, nil)
	require.Error(t, err)
	assert.Nil(t, record)
	assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	assert.Contains(t, err.Error(), "unaligned segment indices")

	record, err = FillFieldsOrderedAsArrowRecordBatchWithInputPlan(context.Background(), []*SearchResult{nil}, plan, marshalInputPlanForTest(t, inputPlan), nil, nil)
	require.Error(t, err)
	assert.Nil(t, record)
	assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	assert.Contains(t, err.Error(), "nil search result at index 0")
}

func TestFillOutputFieldsOrderedValidation(t *testing.T) {
	blob, err := FillOutputFieldsOrdered(context.Background(), []*SearchResult{{}}, nil, nil, nil)
	require.Error(t, err)
	assert.Nil(t, blob)
	assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	assert.Contains(t, err.Error(), "nil search plan")

	plan := NewDummySearchPlanForTest(t)
	blob, err = FillOutputFieldsOrdered(context.Background(), nil, plan, nil, nil)
	require.Error(t, err)
	assert.Nil(t, blob)
	assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	assert.Contains(t, err.Error(), "empty search results")

	blob, err = FillOutputFieldsOrdered(context.Background(), []*SearchResult{{}}, plan, []int32{0}, nil)
	require.Error(t, err)
	assert.Nil(t, blob)
	assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	assert.Contains(t, err.Error(), "unaligned segment indices")

	blob, err = FillOutputFieldsOrdered(context.Background(), []*SearchResult{nil}, plan, nil, nil)
	require.Error(t, err)
	assert.Nil(t, blob)
	assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	assert.Contains(t, err.Error(), "nil search result at index 0")
}

func TestExportSearchResultWithEmptyInputPlan(t *testing.T) {
	plan := NewDummySearchPlanForTest(t)
	for _, inputPlan := range []*chain.DataFrameInputPlan{nil, {}} {
		blob := marshalInputPlanForTest(t, inputPlan)
		record, chunks, err := ExportSearchResultAsArrowRecordBatchWithInputPlan(t.Context(), &SearchResult{}, plan, blob)
		require.Error(t, err)
		assert.Nil(t, record)
		assert.Nil(t, chunks)
		assert.Contains(t, err.Error(), "null search result")
		assert.Equal(t, merr.SystemError, merr.GetErrorType(err))
	}
}

func TestExportSearchResultWithInputPlanCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, blob := range [][]byte{nil, {}, {0xff}} {
		record, chunks, err := ExportSearchResultAsArrowRecordBatchWithInputPlan(ctx, nil, nil, blob)
		require.ErrorIs(t, err, context.Canceled)
		assert.Nil(t, record)
		assert.Nil(t, chunks)
	}
}

func TestImportSearchResultSchema(t *testing.T) {
	check := func(source *arrow.Schema, cached bool) {
		t.Helper()
		var cSchema, reference cdata.CArrowSchema
		exportSearchSchemaForTest(source, &cSchema)
		defer cdata.ReleaseCArrowSchema(&cSchema)
		exportSearchSchemaForTest(source, &reference)
		want, err := cdata.ImportCArrowSchema(&reference)
		require.NoError(t, err)
		got, err := importSearchResultSchema(&cSchema)
		require.NoError(t, err)
		require.True(t, want.Equal(got))
		require.True(t, want.Metadata().Equal(got.Metadata()))
		for i, field := range want.Fields() {
			require.True(t, field.Metadata.Equal(got.Field(i).Metadata))
		}
		hit := false
		for _, s := range systemColumnSchemas {
			hit = hit || got == s
		}
		require.Equal(t, cached, hit)
	}
	for _, schema := range systemColumnSchemas {
		check(schema, true)
	}
	base := systemColumnSchemas[0]
	meta := arrow.MetadataFrom(map[string]string{"milvus.field_id": "10"})
	check(arrow.NewSchema(base.Fields(), &meta), false)
	fields := base.Fields()
	fields[0].Metadata = meta
	check(arrow.NewSchema(fields, nil), false)
	fields = base.Fields()
	fields[0].Nullable = false
	check(arrow.NewSchema(fields, nil), false)
	check(arrow.NewSchema(append(base.Fields(), arrow.Field{Name: "$group_by_10", Type: arrow.PrimitiveTypes.Int64, Nullable: true}), nil), false)
}

func TestConsumeArrowRecordBatchImportFailures(t *testing.T) {
	schemaImport := mockey.Mock(importSearchResultSchema).Return(nil, merr.ErrServiceInternal).Build()
	defer schemaImport.UnPatch()
	record, err := consumeArrowRecordBatch(nil, nil, nil)
	require.Nil(t, record)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.ErrorContains(t, err, "failed to import Arrow schema")

	schemaImport.Return(systemColumnSchemas[0], nil)
	recordImport := mockey.Mock(cdata.ImportCRecordBatchWithSchema).Return(nil, merr.ErrServiceInternal).Build()
	defer recordImport.UnPatch()
	record, err = consumeArrowRecordBatch(nil, nil, nil)
	require.Nil(t, record)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.ErrorContains(t, err, "failed to import Arrow RecordBatch")
}

func BenchmarkSearchResultSchemaImport(b *testing.B) {
	for _, cached := range []bool{true, false} {
		name := "uncached"
		if cached {
			name = "cached"
		}
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			var schema cdata.CArrowSchema
			for i := 0; i < b.N; i++ {
				exportSearchSchemaForTest(systemColumnSchemas[0], &schema)
				if cached {
					_, err := importSearchResultSchema(&schema)
					if err != nil {
						b.Fatal(err)
					}
				} else {
					_, err := cdata.ImportCArrowSchema(&schema)
					if err != nil {
						b.Fatal(err)
					}
				}
				cdata.ReleaseCArrowSchema(&schema)
			}
		})
	}
}

func TestFastReduceValidationAndNativeFailure(t *testing.T) {
	plan := NewDummySearchPlanForTest(t)
	placeholder := NewDummyPlaceholderGroupForTest()
	_, err := ReduceSearchResultsFast(t.Context(), nil, nil, nil, nil, nil)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = ReduceSearchResultsFast(ctx, plan, placeholder, nil, nil, nil)
	require.ErrorIs(t, err, context.Canceled)
	_, err = ReduceSearchResultsFast(t.Context(), plan, placeholder, []*SearchResult{nil}, []int64{1}, []int64{1})
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	// An empty C result is rejected by the native read-lease check before the
	// plan is dereferenced. Preserve the native failure across the wrapper.
	_, err = ReduceSearchResultsFast(t.Context(), plan, placeholder, []*SearchResult{{}}, []int64{1}, []int64{1})
	require.ErrorContains(t, err, "null search result")
}
