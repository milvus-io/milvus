package compactor

import (
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/function"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type materializerTestRecord struct {
	columns      map[storage.FieldID]arrow.Array
	len          int
	releaseCount int
	retainCount  int
}

func (r *materializerTestRecord) Column(fieldID storage.FieldID) arrow.Array {
	return r.columns[fieldID]
}

func (r *materializerTestRecord) Len() int {
	return r.len
}

func (r *materializerTestRecord) Release() {
	r.releaseCount++
}

func (r *materializerTestRecord) Retain() {
	r.retainCount++
}

type materializerTestReader struct {
	records []*materializerTestRecord
	idx     int
	closed  bool
	current *materializerTestRecord
}

func (r *materializerTestReader) Next() (storage.Record, error) {
	if r.current != nil {
		r.current.Release()
		r.current = nil
	}
	if r.idx >= len(r.records) {
		return nil, errors.New("no more records")
	}
	record := r.records[r.idx]
	r.idx++
	r.current = record
	return record, nil
}

func (r *materializerTestReader) Close() error {
	if r.current != nil {
		r.current.Release()
		r.current = nil
	}
	r.closed = true
	return nil
}

func materializeTestRecord(t *testing.T, m *RecordMaterializer, rec storage.Record, selection *recordSelection) (storage.Record, error) {
	t.Helper()
	next := func() (storage.Record, error) {
		if rec == nil {
			return nil, errors.New("no more records")
		}
		current := rec
		rec = nil
		return current, nil
	}
	batches := newMaterializedBatches(next, m, 0)
	t.Cleanup(batches.release)
	batches.selectRows = func(storage.Record) (*recordSelection, error) { return selection, nil }
	return batches.Next()
}

type selectedColumnMaterializer struct {
	fieldID int64
}

func (m selectedColumnMaterializer) Materialize(rec storage.Record) (map[int64]storage.FieldData, error) {
	rec.Column(m.fieldID)
	return nil, nil
}

func (m selectedColumnMaterializer) Close() {}

type inputViewMaterializer struct {
	inputFieldID  int64
	hiddenFieldID int64
	outputFieldID int64
	output        storage.FieldData
	view          storage.Record
	input         arrow.Array
	hidden        arrow.Array
}

func (m *inputViewMaterializer) Materialize(rec storage.Record) (map[int64]storage.FieldData, error) {
	m.view = rec
	m.input = rec.Column(m.inputFieldID)
	if m.input == nil {
		return nil, merr.WrapErrFunctionFailedMsg("input field %d not found", m.inputFieldID)
	}
	if m.hiddenFieldID != 0 {
		m.hidden = rec.Column(m.hiddenFieldID)
	}
	if m.output == nil {
		return nil, nil
	}
	return map[int64]storage.FieldData{m.outputFieldID: m.output}, nil
}

func (m *inputViewMaterializer) Close() {}

type materializerTestFunctionRunner struct {
	schema       *schemapb.FunctionSchema
	inputFields  []*schemapb.FieldSchema
	outputFields []*schemapb.FieldSchema
	outputs      []any
	err          error
	closed       bool
	inputs       []any
}

func (r *materializerTestFunctionRunner) BatchRun(inputs ...any) ([]any, error) {
	r.inputs = inputs
	return r.outputs, r.err
}

func (r *materializerTestFunctionRunner) GetSchema() *schemapb.FunctionSchema {
	return r.schema
}

func (r *materializerTestFunctionRunner) GetOutputFields() []*schemapb.FieldSchema {
	return r.outputFields
}

func (r *materializerTestFunctionRunner) GetInputFields() []*schemapb.FieldSchema {
	return r.inputFields
}

func (r *materializerTestFunctionRunner) Close() {
	r.closed = true
}

var _ function.FunctionRunner = (*materializerTestFunctionRunner)(nil)

func TestRecordMaterializerWrapNoOpWhenAllFieldsExist(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar},
		{FieldID: 101, Name: "score", DataType: schemapb.DataType_Int64},
	}}
	materializer, err := NewRecordMaterializer(schema, nil, map[int64]struct{}{100: {}, 101: {}})
	require.NoError(t, err)
	defer materializer.Close()

	record := &materializerTestRecord{len: 2}
	wrapped, err := materializeTestRecord(t, materializer, record, nil)
	require.NoError(t, err)
	require.Same(t, record, wrapped)
}

func TestRecordMaterializerWrapLeavesAbsentOrdinaryToReader(t *testing.T) {
	// Contract pin: absent ordinary fields are reader-filled before records
	// reach the materializer, so with no functions to run the reader must hand the
	// record back untouched even when the schema lists fields the record does
	// not carry.
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar},
		{FieldID: 101, Name: "added", DataType: schemapb.DataType_Int64, Nullable: true},
	}}
	materializer, err := NewRecordMaterializer(schema, nil, map[int64]struct{}{100: {}})
	require.NoError(t, err)
	defer materializer.Close()

	record := &materializerTestRecord{len: 3}
	wrapped, err := materializeTestRecord(t, materializer, record, nil)
	require.NoError(t, err)
	require.Same(t, record, wrapped)
	require.Equal(t, 0, record.releaseCount)
}

func TestRecordMaterializerWrapWithSelectionMaterializesKeptRowsOnly(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar},
		{FieldID: 101, Name: "added", DataType: schemapb.DataType_Int64, Nullable: true},
	}}
	materializer, err := NewRecordMaterializer(schema, nil, map[int64]struct{}{100: {}})
	require.NoError(t, err)
	defer materializer.Close()

	input := newStringArray(t, []string{"drop-0", "keep-1", "drop-2", "keep-3"})
	defer input.Release()
	// The reader contract delivers records readSchema-wide: the absent-ordinary
	// field arrives reader-filled (all-null here).
	added, err := storage.GenerateEmptyArrayFromSchema(schema.GetFields()[1], 4)
	require.NoError(t, err)
	defer added.Release()
	record := &materializerTestRecord{len: 4, columns: map[storage.FieldID]arrow.Array{100: input, 101: added}}
	selection := &recordSelection{ranges: []rowRange{{start: 1, end: 2}, {start: 3, end: 4}}, length: 2}

	wrapped, err := materializeTestRecord(t, materializer, record, selection)
	require.NoError(t, err)
	require.Equal(t, 2, wrapped.Len())

	textColumn := wrapped.Column(100).(*array.String)
	require.Equal(t, []string{"keep-1", "keep-3"}, []string{textColumn.Value(0), textColumn.Value(1)})
	addedColumn := wrapped.Column(101)
	require.NotNil(t, addedColumn)
	require.Equal(t, 2, addedColumn.Len())
	require.Equal(t, 2, addedColumn.NullN())

	cleanupMaterializedRecord(wrapped)
	require.Equal(t, 0, record.releaseCount)
}

func TestRecordMaterializerWrapWithSelectionReturnsColumnBuildError(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar},
	}}
	materializer := &RecordMaterializer{
		schema:        schema,
		materializers: []FunctionMaterializer{selectedColumnMaterializer{fieldID: 100}},
	}

	input := newInt64Array(t, []int64{1, 2})
	defer input.Release()
	record := &materializerTestRecord{len: 2, columns: map[storage.FieldID]arrow.Array{100: input}}
	selection := &recordSelection{ranges: []rowRange{{start: 0, end: 1}}, length: 1}

	wrapped, err := materializeTestRecord(t, materializer, record, selection)
	require.Nil(t, wrapped)
	require.ErrorContains(t, err, "failed to append value")
	require.Equal(t, 0, record.releaseCount)
}

func TestRecordMaterializerSelectionColumnsFixedBeforeTimestampOverwrite(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar},
		{FieldID: 101, Name: "added", DataType: schemapb.DataType_Int64, Nullable: true},
	}}
	materializer, err := NewRecordMaterializer(schema, nil, map[int64]struct{}{100: {}})
	require.NoError(t, err)
	defer materializer.Close()

	input := newStringArray(t, []string{"drop-0", "keep-1", "drop-2", "keep-3"})
	defer input.Release()
	added, err := storage.GenerateEmptyArrayFromSchema(schema.GetFields()[1], 4)
	require.NoError(t, err)
	defer added.Release()
	record := &materializerTestRecord{len: 4, columns: map[storage.FieldID]arrow.Array{100: input, 101: added}}
	selection := &recordSelection{ranges: []rowRange{{start: 1, end: 2}, {start: 3, end: 4}}, length: 2}

	wrapped, err := materializeTestRecord(t, materializer, record, selection)
	require.NoError(t, err)

	// commit-ts wrapper snapshots refcounts via Retain; a writer only pulls
	// columns afterwards. Every column must exist before the snapshot, or the
	// late-created ones escape it and get released more than they were retained.
	selected := wrapped.(*selectedRecord)
	require.Len(t, selected.columns, 2)

	out := overwriteRecordTimestamps(wrapped, 12345)
	require.NotSame(t, wrapped, out)
	require.NotNil(t, out.Column(100))
	require.NotNil(t, out.Column(101))
	require.Equal(t, 2, out.Column(100).Len())

	out.Release()
	cleanupMaterializedRecord(wrapped)
	require.Equal(t, record.retainCount, record.releaseCount)
}

func TestRecordMaterializerSelectionColumnLifecycleExact(t *testing.T) {
	alloc := memory.NewCheckedAllocator(memory.NewGoAllocator())
	original := memory.DefaultAllocator
	memory.DefaultAllocator = alloc
	defer func() { memory.DefaultAllocator = original }()

	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar},
		{FieldID: 101, Name: "added", DataType: schemapb.DataType_Int64, Nullable: true},
	}}
	materializer, err := NewRecordMaterializer(schema, nil, map[int64]struct{}{100: {}})
	require.NoError(t, err)
	defer materializer.Close()

	func() {
		builder := array.NewStringBuilder(alloc)
		defer builder.Release()
		builder.AppendValues([]string{"drop-0", "keep-1", "drop-2", "keep-3"}, nil)
		input := builder.NewStringArray()
		defer input.Release()
		// Reader contract: the absent-ordinary field arrives reader-filled.
		added, err := storage.GenerateEmptyArrayFromSchema(schema.GetFields()[1], 4)
		require.NoError(t, err)
		defer added.Release()

		record := &materializerTestRecord{len: 4, columns: map[storage.FieldID]arrow.Array{100: input, 101: added}}
		selection := &recordSelection{ranges: []rowRange{{start: 1, end: 2}, {start: 3, end: 4}}, length: 2}

		wrapped, err := materializeTestRecord(t, materializer, record, selection)
		require.NoError(t, err)
		out := overwriteRecordTimestamps(wrapped, 12345)
		require.NotNil(t, out.Column(100))
		require.NotNil(t, out.Column(101))
		out.Release()
		cleanupMaterializedRecord(wrapped)
	}()
	alloc.AssertSize(t, 0)

	// a mid-build failure (int64 data under a varchar field) must not leak
	// the partially built selection columns either
	func() {
		builder := array.NewInt64Builder(alloc)
		defer builder.Release()
		builder.AppendValues([]int64{1, 2}, nil)
		input := builder.NewInt64Array()
		defer input.Release()

		record := &materializerTestRecord{len: 2, columns: map[storage.FieldID]arrow.Array{100: input}}
		selection := &recordSelection{ranges: []rowRange{{start: 0, end: 1}}, length: 1}

		wrapped, err := materializeTestRecord(t, materializer, record, selection)
		require.Error(t, err)
		require.Nil(t, wrapped)
	}()
	alloc.AssertSize(t, 0)
}

func TestRecordMaterializerSelectionPartialBuildFailureReleasesBuiltColumns(t *testing.T) {
	alloc := memory.NewCheckedAllocator(memory.NewGoAllocator())
	original := memory.DefaultAllocator
	memory.DefaultAllocator = alloc
	defer func() { memory.DefaultAllocator = original }()

	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "text_ok", DataType: schemapb.DataType_VarChar},
		{FieldID: 101, Name: "text_bad", DataType: schemapb.DataType_VarChar},
	}}
	materializer, err := NewRecordMaterializer(schema, nil, map[int64]struct{}{100: {}, 101: {}})
	require.NoError(t, err)
	defer materializer.Close()

	func() {
		good := array.NewStringBuilder(alloc)
		defer good.Release()
		good.AppendValues([]string{"a", "b"}, nil)
		goodArr := good.NewStringArray()
		defer goodArr.Release()

		bad := array.NewInt64Builder(alloc)
		defer bad.Release()
		bad.AppendValues([]int64{1, 2}, nil)
		badArr := bad.NewInt64Array()
		defer badArr.Release()

		record := &materializerTestRecord{len: 2, columns: map[storage.FieldID]arrow.Array{100: goodArr, 101: badArr}}
		selection := &recordSelection{ranges: []rowRange{{start: 0, end: 1}}, length: 1}

		// field 100 builds, field 101 fails: the already built column must be
		// released by the eager constructor's error path
		wrapped, err := materializeTestRecord(t, materializer, record, selection)
		require.Error(t, err)
		require.Nil(t, wrapped)
	}()
	alloc.AssertSize(t, 0)
}

func TestRecordMaterializerWrapSkipsMissingSystemFields(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: common.RowIDField, Name: common.RowIDFieldName, DataType: schemapb.DataType_Int64},
		{FieldID: common.TimeStampField, Name: common.TimeStampFieldName, DataType: schemapb.DataType_Int64},
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64},
	}}
	materializer, err := NewRecordMaterializer(schema, nil, map[int64]struct{}{100: {}})
	require.NoError(t, err)
	defer materializer.Close()

	record := &materializerTestRecord{len: 3}
	wrapped, err := materializeTestRecord(t, materializer, record, nil)
	require.NoError(t, err)
	require.Same(t, record, wrapped)
}

func TestRecordMaterializerFunctionsShareOrdinaryInputView(t *testing.T) {
	ordinaryField := &schemapb.FieldSchema{
		FieldID: 101, Name: "added_input", DataType: schemapb.DataType_VarChar,
		Nullable: true,
	}
	output := &storage.Int64FieldData{Data: []int64{10, 20}}
	first := &inputViewMaterializer{
		inputFieldID:  ordinaryField.GetFieldID(),
		outputFieldID: 102,
		output:        output,
	}
	second := &inputViewMaterializer{
		inputFieldID:  ordinaryField.GetFieldID(),
		hiddenFieldID: first.outputFieldID,
	}
	materializer := &RecordMaterializer{
		schema:        &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 102, DataType: schemapb.DataType_Int64}}},
		materializers: []FunctionMaterializer{first, second},
	}

	// Per the reader contract the absent-ordinary input arrives on the base
	// record null-filled; functions read it from there.
	input, err := storage.GenerateEmptyArrayFromSchema(ordinaryField, 2)
	require.NoError(t, err)
	defer input.Release()
	record := &materializerTestRecord{len: 2, columns: map[storage.FieldID]arrow.Array{ordinaryField.GetFieldID(): input}}
	wrapped, err := materializeTestRecord(t, materializer, record, nil)
	require.NoError(t, err)
	defer cleanupMaterializedRecord(wrapped)

	require.Same(t, storage.Record(record), first.view, "functions read inputs straight from the base record")
	require.Same(t, first.view, second.view)
	require.Nil(t, second.hidden, "one function must not observe another function's new output")
	for _, in := range []arrow.Array{first.input, second.input} {
		column := in.(*array.String)
		require.Equal(t, 2, column.Len())
		require.Equal(t, 2, column.NullN(), "null-filled absent input stays null")
	}
	require.Nil(t, first.view.Column(first.outputFieldID), "the function input view must remain output-free")
	require.Equal(t, output.Data, wrapped.Column(first.outputFieldID).(*array.Int64).Int64Values())
}

func TestRecordMaterializerFunctionOutputLifecycleExact(t *testing.T) {
	alloc := memory.NewCheckedAllocator(memory.NewGoAllocator())
	original := memory.DefaultAllocator
	memory.DefaultAllocator = alloc
	defer func() { memory.DefaultAllocator = original }()

	func() {
		output := &storage.Int64FieldData{Data: []int64{10, 20}}

		ordinaryField := &schemapb.FieldSchema{
			FieldID: 101, Name: "added_input", DataType: schemapb.DataType_VarChar,
			Nullable: true,
		}
		functionMaterializer := &inputViewMaterializer{
			inputFieldID:  ordinaryField.GetFieldID(),
			outputFieldID: 102,
			output:        output,
		}
		materializer := &RecordMaterializer{
			schema:        &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 102, DataType: schemapb.DataType_Int64}}},
			materializers: []FunctionMaterializer{functionMaterializer},
		}
		// Reader-null-filled ordinary input lives on the base record.
		input, err := storage.GenerateEmptyArrayFromSchema(ordinaryField, 2)
		require.NoError(t, err)
		defer input.Release()
		record := &materializerTestRecord{len: 2, columns: map[storage.FieldID]arrow.Array{ordinaryField.GetFieldID(): input}}

		wrapped, err := materializeTestRecord(t, materializer, record, nil)
		require.NoError(t, err)
		wrapped.Retain()
		cleanupMaterializedRecord(wrapped)

		// The retained view must keep the output layer alive after the reader's
		// original derived references have been cleaned up; the ordinary input
		// stays readable through the base record.
		require.True(t, wrapped.Column(ordinaryField.GetFieldID()).(*array.String).IsNull(0))
		require.Equal(t, int64(10), wrapped.Column(functionMaterializer.outputFieldID).(*array.Int64).Value(0))
		wrapped.Release()
		require.Equal(t, record.retainCount, record.releaseCount)
	}()

	alloc.AssertSize(t, 0)
}

func TestBM25FunctionMaterializerMaterializesSparseOutput(t *testing.T) {
	schema, functionSchema, inputField, outputField := materializerBM25Schema()
	runner := &materializerTestFunctionRunner{
		schema:       functionSchema,
		inputFields:  []*schemapb.FieldSchema{inputField},
		outputFields: []*schemapb.FieldSchema{outputField},
		outputs: []any{&schemapb.SparseFloatArray{
			Dim: 16,
			Contents: [][]byte{
				typeutil.CreateSparseFloatRow([]uint32{1}, []float32{0.5}),
				typeutil.CreateSparseFloatRow([]uint32{2}, []float32{0.8}),
			},
		}},
	}
	materializer, err := newBM25FunctionMaterializer(schema, runner, []int{0}, false)
	require.NoError(t, err)
	defer materializer.Close()

	input := newStringArray(t, []string{"hello", "world"})
	defer input.Release()
	record := &materializerTestRecord{len: 2, columns: map[storage.FieldID]arrow.Array{100: input}}

	wrapped, err := materializeTestRecord(t, &RecordMaterializer{schema: schema, materializers: []FunctionMaterializer{materializer}}, record, nil)
	require.NoError(t, err)
	defer cleanupMaterializedRecord(wrapped)
	require.NotNil(t, wrapped.Column(101))
	require.Equal(t, 2, wrapped.Column(101).Len())
	require.Equal(t, []any{[]string{"hello", "world"}}, runner.inputs)
}

func TestBM25FunctionMaterializerRejectsTextInputWithoutLOBDecoding(t *testing.T) {
	schema, functionSchema, inputField, outputField := materializerBM25Schema()
	inputField.DataType = schemapb.DataType_Text
	runner := &materializerTestFunctionRunner{
		schema:       functionSchema,
		inputFields:  []*schemapb.FieldSchema{inputField},
		outputFields: []*schemapb.FieldSchema{outputField},
		outputs: []any{&schemapb.SparseFloatArray{
			Dim:      16,
			Contents: [][]byte{typeutil.CreateSparseFloatRow([]uint32{1}, []float32{0.5})},
		}},
	}
	materializer, err := newBM25FunctionMaterializer(schema, runner, []int{0}, false)
	require.Nil(t, materializer)
	require.ErrorContains(t, err, "text input requires LOB decoding")
	require.Nil(t, runner.inputs)
}

func TestStringInputsFromRecordRejectsBinaryTextWithoutLOBDecoding(t *testing.T) {
	input := newBinaryArray(t, [][]byte{[]byte("encoded-lob-ref")})
	defer input.Release()

	_, err := stringInputsFromRecord(
		&materializerTestRecord{len: 1, columns: map[storage.FieldID]arrow.Array{100: input}}, 100)
	require.ErrorContains(t, err, "cannot materialize bm25 from text binary values without lob decoding")
}

func TestBM25FunctionMaterializerMaterializesNullableInputAsNonNullableOutput(t *testing.T) {
	schema, functionSchema, inputField, outputField := materializerBM25Schema()
	inputField.Nullable = true
	firstRow := typeutil.CreateSparseFloatRow([]uint32{1}, []float32{0.5})
	emptyRow := typeutil.CreateSparseFloatRow(nil, nil)
	thirdRow := typeutil.CreateSparseFloatRow([]uint32{2}, []float32{0.8})
	runner := &materializerTestFunctionRunner{
		schema:       functionSchema,
		inputFields:  []*schemapb.FieldSchema{inputField},
		outputFields: []*schemapb.FieldSchema{outputField},
		outputs: []any{&schemapb.SparseFloatArray{
			Dim:      16,
			Contents: [][]byte{firstRow, emptyRow, thirdRow},
		}},
	}
	materializer, err := newBM25FunctionMaterializer(schema, runner, []int{0}, false)
	require.NoError(t, err)
	defer materializer.Close()

	input := newNullableStringArray(t, []string{"hello", "", "world"}, []bool{true, false, true})
	defer input.Release()
	record := &materializerTestRecord{len: 3, columns: map[storage.FieldID]arrow.Array{100: input}}

	wrapped, err := materializeTestRecord(t, &RecordMaterializer{schema: schema, materializers: []FunctionMaterializer{materializer}}, record, nil)
	require.NoError(t, err)
	defer cleanupMaterializedRecord(wrapped)
	output := wrapped.Column(101)
	require.Equal(t, 3, output.Len())
	require.Zero(t, output.NullN())
	require.True(t, output.IsValid(0))
	require.True(t, output.IsValid(1))
	require.True(t, output.IsValid(2))
	binaryOutput := output.(*array.Binary)
	require.Equal(t, firstRow, binaryOutput.Value(0))
	require.Equal(t, emptyRow, binaryOutput.Value(1))
	require.Equal(t, thirdRow, binaryOutput.Value(2))
	require.Equal(t, []any{[]string{"hello", "", "world"}}, runner.inputs)
}

func TestBM25FunctionMaterializerRejectsNullableOutput(t *testing.T) {
	schema, functionSchema, inputField, outputField := materializerBM25Schema()
	outputField.Nullable = true
	runner := &materializerTestFunctionRunner{
		schema:       functionSchema,
		inputFields:  []*schemapb.FieldSchema{inputField},
		outputFields: []*schemapb.FieldSchema{outputField},
	}

	_, err := newBM25FunctionMaterializer(schema, runner, []int{0}, false)
	require.ErrorContains(t, err, "function output field cannot be nullable")
}

func TestBM25FunctionMaterializerRejectsBadRunnerOutput(t *testing.T) {
	schema, functionSchema, inputField, outputField := materializerBM25Schema()

	newMaterializer := func(outputs []any) *bm25FunctionMaterializer {
		runner := &materializerTestFunctionRunner{
			schema:       functionSchema,
			inputFields:  []*schemapb.FieldSchema{inputField},
			outputFields: []*schemapb.FieldSchema{outputField},
			outputs:      outputs,
		}
		materializer, err := newBM25FunctionMaterializer(schema, runner, []int{0}, false)
		require.NoError(t, err)
		return materializer
	}

	t.Run("output count mismatch", func(t *testing.T) {
		input := newStringArray(t, []string{"hello"})
		defer input.Release()
		_, err := newMaterializer(nil).Materialize(&materializerTestRecord{len: 1, columns: map[storage.FieldID]arrow.Array{100: input}})
		require.ErrorContains(t, err, "expects 1 outputs")
	})

	t.Run("output type not sparse float array", func(t *testing.T) {
		input := newStringArray(t, []string{"hello"})
		defer input.Release()
		_, err := newMaterializer([]any{&schemapb.FloatArray{Data: []float32{1}}}).Materialize(&materializerTestRecord{len: 1, columns: map[storage.FieldID]arrow.Array{100: input}})
		require.ErrorContains(t, err, "unexpected output type")
	})

	t.Run("output row count mismatch", func(t *testing.T) {
		input := newStringArray(t, []string{"hello", "world"})
		defer input.Release()
		_, err := newMaterializer([]any{&schemapb.SparseFloatArray{
			Dim:      16,
			Contents: [][]byte{typeutil.CreateSparseFloatRow([]uint32{1}, []float32{0.5})},
		}}).Materialize(&materializerTestRecord{len: 2, columns: map[storage.FieldID]arrow.Array{100: input}})
		require.ErrorContains(t, err, "bm25 function output row count mismatch")
	})

	t.Run("input field column missing", func(t *testing.T) {
		_, err := newMaterializer([]any{}).Materialize(&materializerTestRecord{len: 1, columns: map[storage.FieldID]arrow.Array{}})
		require.ErrorContains(t, err, "input field 100 not found")
	})

	t.Run("input column not string or binary", func(t *testing.T) {
		input := newInt64Array(t, []int64{1})
		defer input.Release()
		_, err := newMaterializer([]any{}).Materialize(&materializerTestRecord{len: 1, columns: map[storage.FieldID]arrow.Array{100: input}})
		require.ErrorContains(t, err, "data type must be varchar or text")
	})
}

func TestFunctionOutputIndexesToMaterialize(t *testing.T) {
	functionSchema := &schemapb.FunctionSchema{Name: "multi_output", OutputFieldIds: []int64{101, 102}}

	indexes, err := functionOutputIndexesToMaterialize(functionSchema, map[int64]struct{}{101: {}, 102: {}})
	require.NoError(t, err)
	require.Nil(t, indexes)

	indexes, err = functionOutputIndexesToMaterialize(functionSchema, nil)
	require.NoError(t, err)
	require.Equal(t, []int{0, 1}, indexes)

	indexes, err = functionOutputIndexesToMaterialize(functionSchema, map[int64]struct{}{101: {}})
	require.Nil(t, indexes)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.ErrorContains(t, err, "partially materialized output fields")
}

func TestNewRecordMaterializerRejectsPartiallyPresentFunctionOutputs(t *testing.T) {
	functionSchema := &schemapb.FunctionSchema{Name: "multi_output", OutputFieldIds: []int64{101, 102}}
	materializer, err := NewRecordMaterializer(
		&schemapb.CollectionSchema{},
		[]*schemapb.FunctionSchema{functionSchema},
		map[int64]struct{}{101: {}},
	)
	require.Nil(t, materializer)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}

func TestNewRecordMaterializerRejectsDuplicateFunctionOutputOwnership(t *testing.T) {
	functions := []*schemapb.FunctionSchema{
		{Name: "first", OutputFieldIds: []int64{102}},
		{Name: "second", OutputFieldIds: []int64{102}},
	}

	materializer, err := NewRecordMaterializer(&schemapb.CollectionSchema{}, functions, nil)
	require.Nil(t, materializer)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.ErrorContains(t, err, "field 102")
	require.ErrorContains(t, err, "first")
	require.ErrorContains(t, err, "second")

	functions[1].OutputFieldIds = []int64{103}
	materializer, err = NewRecordMaterializer(
		&schemapb.CollectionSchema{},
		functions,
		map[int64]struct{}{102: {}, 103: {}},
	)
	require.NoError(t, err)
	require.NotNil(t, materializer)
	materializer.Close()
}

func TestMaterializedRecordReaderReleasesPreviousRecordOnNextAndClose(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar},
		{FieldID: 101, Name: "added", DataType: schemapb.DataType_Int64, Nullable: true},
	}}
	materializer, err := NewRecordMaterializer(schema, nil, map[int64]struct{}{100: {}})
	require.NoError(t, err)

	first := &materializerTestRecord{len: 1}
	second := &materializerTestRecord{len: 1}
	base := &materializerTestReader{records: []*materializerTestRecord{first, second}}
	reader := newMaterializedRecordReader(base, materializer, 0)

	_, err = reader.Next()
	require.NoError(t, err)
	require.Equal(t, 0, first.releaseCount)

	_, err = reader.Next()
	require.NoError(t, err)
	require.Equal(t, 1, first.releaseCount)
	require.Equal(t, 0, second.releaseCount)

	require.NoError(t, reader.Close())
	require.Equal(t, 1, second.releaseCount)
	require.True(t, base.closed)
}

// A consumer that keeps a wrapped record across a reader advance must Retain it;
// the retained composite stays readable after the reader releases its own base
// reference and the wrapper cleans its derived arrays, and every reference
// balances to zero at the end.
// freshOutputMaterializer emits a newly-allocated output column per call, so the
// materialized record's function output is what makes the reader return a
// materializedRecord and no arrow array is shared between successive records.
type freshOutputMaterializer struct {
	outputFieldID int64
}

func (m freshOutputMaterializer) Materialize(storage.Record) (map[int64]storage.FieldData, error) {
	return map[int64]storage.FieldData{m.outputFieldID: &storage.Int64FieldData{Data: []int64{7}}}, nil
}

func (m freshOutputMaterializer) Close() {}

func TestMaterializedRecordReaderRetainedRecordSurvivesAdvance(t *testing.T) {
	// Absent ordinary fields are reader-filled now, so the materializer only
	// produces function outputs. Use a function output (field 101) as the
	// materialized column to verify a retained wrapped record survives the
	// reader advancing (its base ref is kept until the retained record is
	// released).
	materializer := &RecordMaterializer{
		schema:        &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 101, DataType: schemapb.DataType_Int64}}},
		materializers: []FunctionMaterializer{freshOutputMaterializer{outputFieldID: 101}},
	}

	first := &materializerTestRecord{len: 1}
	second := &materializerTestRecord{len: 1}
	base := &materializerTestReader{records: []*materializerTestRecord{first, second}}
	reader := newMaterializedRecordReader(base, materializer, 0)

	retained, err := reader.Next()
	require.NoError(t, err)
	retained.Retain()

	_, err = reader.Next()
	require.NoError(t, err)
	require.Equal(t, 1, first.releaseCount)
	require.Equal(t, 1, first.retainCount)
	require.Equal(t, 1, retained.Column(101).Len())

	retained.Release()
	require.Equal(t, 2, first.releaseCount)
	require.NoError(t, reader.Close())
	require.Equal(t, 1, second.releaseCount)
}

func materializerBM25Schema() (*schemapb.CollectionSchema, *schemapb.FunctionSchema, *schemapb.FieldSchema, *schemapb.FieldSchema) {
	inputField := &schemapb.FieldSchema{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar}
	outputField := &schemapb.FieldSchema{FieldID: 101, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector}
	functionSchema := &schemapb.FunctionSchema{
		Name:           "bm25",
		Type:           schemapb.FunctionType_BM25,
		InputFieldIds:  []int64{100},
		OutputFieldIds: []int64{101},
	}
	return &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{inputField, outputField}, Functions: []*schemapb.FunctionSchema{functionSchema}}, functionSchema, inputField, outputField
}

func materializerMinHashSchema() (*schemapb.CollectionSchema, *schemapb.FunctionSchema, *schemapb.FieldSchema, *schemapb.FieldSchema) {
	inputField := &schemapb.FieldSchema{
		FieldID:  100,
		Name:     "text",
		DataType: schemapb.DataType_VarChar,
	}
	outputField := &schemapb.FieldSchema{
		FieldID:  101,
		Name:     "minhash",
		DataType: schemapb.DataType_BinaryVector,
		TypeParams: []*commonpb.KeyValuePair{
			{Key: common.DimKey, Value: "32"},
		},
	}
	functionSchema := &schemapb.FunctionSchema{
		Name:           "minhash_func",
		Type:           schemapb.FunctionType_MinHash,
		InputFieldIds:  []int64{inputField.GetFieldID()},
		OutputFieldIds: []int64{outputField.GetFieldID()},
	}
	schema := &schemapb.CollectionSchema{
		Fields:    []*schemapb.FieldSchema{inputField, outputField},
		Functions: []*schemapb.FunctionSchema{functionSchema},
	}
	return schema, functionSchema, inputField, outputField
}

func TestMinHashFunctionMaterializerMaterializesBinaryOutput(t *testing.T) {
	schema, functionSchema, inputField, outputField := materializerMinHashSchema()
	runner := &materializerTestFunctionRunner{
		schema:       functionSchema,
		inputFields:  []*schemapb.FieldSchema{inputField},
		outputFields: []*schemapb.FieldSchema{outputField},
		outputs: []any{&schemapb.FieldData{
			Type:    schemapb.DataType_BinaryVector,
			FieldId: outputField.GetFieldID(),
			Field: &schemapb.FieldData_Vectors{
				Vectors: &schemapb.VectorField{
					Dim: 32,
					Data: &schemapb.VectorField_BinaryVector{
						BinaryVector: []byte{
							0x01, 0x02, 0x03, 0x04,
							0x05, 0x06, 0x07, 0x08,
						},
					},
				},
			},
		}},
	}
	materializer, err := newFunctionMaterializer(schema, runner, []int{0}, false)
	require.NoError(t, err)
	defer materializer.Close()

	input := newStringArray(t, []string{"hello", "world"})
	defer input.Release()
	record := &materializerTestRecord{len: 2, columns: map[storage.FieldID]arrow.Array{100: input}}

	wrapped, err := materializeTestRecord(t, &RecordMaterializer{schema: schema, materializers: []FunctionMaterializer{materializer}}, record, nil)
	require.NoError(t, err)
	defer cleanupMaterializedRecord(wrapped)

	output := wrapped.Column(101)
	require.NotNil(t, output)
	require.Equal(t, 2, output.Len())
	binary, ok := output.(*array.FixedSizeBinary)
	require.True(t, ok)
	require.Equal(t, []byte{0x01, 0x02, 0x03, 0x04}, binary.Value(0))
	require.Equal(t, []byte{0x05, 0x06, 0x07, 0x08}, binary.Value(1))
	require.Len(t, runner.inputs, 1)
	require.Equal(t, []string{"hello", "world"}, runner.inputs[0])
}

func TestMinHashFunctionMaterializerRejectsNonBinaryOutputField(t *testing.T) {
	schema, functionSchema, inputField, outputField := materializerMinHashSchema()
	outputField.DataType = schemapb.DataType_FloatVector
	runner := &materializerTestFunctionRunner{
		schema:       functionSchema,
		inputFields:  []*schemapb.FieldSchema{inputField},
		outputFields: []*schemapb.FieldSchema{outputField},
	}

	_, err := newFunctionMaterializer(schema, runner, []int{0}, false)
	require.Error(t, err)
	require.ErrorContains(t, err, "output field data type must be binary vector for minhash function materialization")
}

func TestMinHashFunctionMaterializerRejectsRowCountMismatch(t *testing.T) {
	schema, functionSchema, inputField, outputField := materializerMinHashSchema()
	runner := &materializerTestFunctionRunner{
		schema:       functionSchema,
		inputFields:  []*schemapb.FieldSchema{inputField},
		outputFields: []*schemapb.FieldSchema{outputField},
		outputs: []any{&schemapb.FieldData{
			Type:    schemapb.DataType_BinaryVector,
			FieldId: outputField.GetFieldID(),
			Field: &schemapb.FieldData_Vectors{
				Vectors: &schemapb.VectorField{
					Dim: 32,
					Data: &schemapb.VectorField_BinaryVector{
						BinaryVector: []byte{0x01, 0x02, 0x03, 0x04},
					},
				},
			},
		}},
	}
	materializer, err := newFunctionMaterializer(schema, runner, []int{0}, false)
	require.NoError(t, err)
	defer materializer.Close()

	input := newStringArray(t, []string{"hello", "world"})
	defer input.Release()
	record := &materializerTestRecord{len: 2, columns: map[storage.FieldID]arrow.Array{100: input}}

	arrays, err := materializer.Materialize(record)
	require.Nil(t, arrays)
	require.Error(t, err)
	require.ErrorContains(t, err, "minhash function output row count mismatch")
}

func TestRecordMaterializerMaterializesBM25AndMinHashOutputs(t *testing.T) {
	bm25Schema, bm25Function, inputField, bm25Output := materializerBM25Schema()
	minHashOutput := &schemapb.FieldSchema{
		FieldID:  102,
		Name:     "minhash",
		DataType: schemapb.DataType_BinaryVector,
		TypeParams: []*commonpb.KeyValuePair{
			{Key: common.DimKey, Value: "32"},
		},
	}
	minHashFunction := &schemapb.FunctionSchema{
		Name:           "minhash_func",
		Type:           schemapb.FunctionType_MinHash,
		InputFieldIds:  []int64{inputField.GetFieldID()},
		OutputFieldIds: []int64{minHashOutput.GetFieldID()},
	}
	bm25Schema.Fields = append(bm25Schema.Fields, minHashOutput)
	bm25Schema.Functions = []*schemapb.FunctionSchema{bm25Function, minHashFunction}

	input := newStringArray(t, []string{"hello", "world"})
	defer input.Release()
	record := &materializerTestRecord{len: 2, columns: map[storage.FieldID]arrow.Array{100: input}}

	bm25Runner := &materializerTestFunctionRunner{
		schema:       bm25Function,
		inputFields:  []*schemapb.FieldSchema{inputField},
		outputFields: []*schemapb.FieldSchema{bm25Output},
		outputs: []any{&schemapb.SparseFloatArray{
			Dim: 16,
			Contents: [][]byte{
				typeutil.CreateSparseFloatRow([]uint32{1}, []float32{0.5}),
				typeutil.CreateSparseFloatRow([]uint32{2}, []float32{0.8}),
			},
		}},
	}
	minHashRunner := &materializerTestFunctionRunner{
		schema:       minHashFunction,
		inputFields:  []*schemapb.FieldSchema{inputField},
		outputFields: []*schemapb.FieldSchema{minHashOutput},
		outputs: []any{&schemapb.FieldData{
			Type:    schemapb.DataType_BinaryVector,
			FieldId: minHashOutput.GetFieldID(),
			Field: &schemapb.FieldData_Vectors{
				Vectors: &schemapb.VectorField{
					Dim:  32,
					Data: &schemapb.VectorField_BinaryVector{BinaryVector: []byte{1, 2, 3, 4, 5, 6, 7, 8}},
				},
			},
		}},
	}
	bm25Materializer, err := newFunctionMaterializer(bm25Schema, bm25Runner, []int{0}, false)
	require.NoError(t, err)
	minHashMaterializer, err := newFunctionMaterializer(bm25Schema, minHashRunner, []int{0}, false)
	require.NoError(t, err)
	materializer := &RecordMaterializer{
		schema:        bm25Schema,
		materializers: []FunctionMaterializer{bm25Materializer, minHashMaterializer},
	}
	defer materializer.Close()

	wrapped, err := materializeTestRecord(t, materializer, record, nil)
	require.NoError(t, err)
	defer cleanupMaterializedRecord(wrapped)

	require.NotNil(t, wrapped.Column(bm25Output.GetFieldID()))
	require.NotNil(t, wrapped.Column(minHashOutput.GetFieldID()))
	require.Equal(t, 2, wrapped.Len())
}

func newStringArray(t *testing.T, values []string) *array.String {
	builder := array.NewStringBuilder(memory.DefaultAllocator)
	t.Cleanup(builder.Release)
	builder.AppendValues(values, nil)
	return builder.NewStringArray()
}

func newNullableStringArray(t *testing.T, values []string, valid []bool) *array.String {
	builder := array.NewStringBuilder(memory.DefaultAllocator)
	t.Cleanup(builder.Release)
	builder.AppendValues(values, valid)
	return builder.NewStringArray()
}

func newBinaryArray(t *testing.T, values [][]byte) *array.Binary {
	builder := array.NewBinaryBuilder(memory.DefaultAllocator, arrow.BinaryTypes.Binary)
	t.Cleanup(builder.Release)
	builder.AppendValues(values, nil)
	return builder.NewBinaryArray()
}

func newInt64Array(t *testing.T, values []int64) *array.Int64 {
	builder := array.NewInt64Builder(memory.DefaultAllocator)
	t.Cleanup(builder.Release)
	builder.AppendValues(values, nil)
	return builder.NewInt64Array()
}

func TestMaterializedBatchesSplitGeneratedSparseColumn(t *testing.T) {
	schema, fn, in, out := materializerBM25Schema()
	values := [][]byte{typeutil.CreateSparseFloatRow([]uint32{1, 2}, []float32{1, 2}), {}, {}}
	runner := &materializerTestFunctionRunner{
		schema:       fn,
		inputFields:  []*schemapb.FieldSchema{in},
		outputFields: []*schemapb.FieldSchema{out},
		outputs:      []any{&schemapb.SparseFloatArray{Dim: 16, Contents: values}},
	}
	m, err := newBM25FunctionMaterializer(schema, runner, []int{0}, false)
	require.NoError(t, err)
	input := newStringArray(t, []string{"a", "b", "c"})
	defer input.Release()
	base := &materializerTestReader{records: []*materializerTestRecord{{len: 3, columns: map[storage.FieldID]arrow.Array{100: input}}}}
	reader := newMaterializedRecordReader(base, &RecordMaterializer{schema: schema, materializers: []FunctionMaterializer{m}}, 18)
	defer reader.Close()
	// The first row exceeds this tiny budget. The remaining two fit together.
	first, err := reader.Next()
	require.NoError(t, err)
	require.Equal(t, 1, first.Len())
	first.Retain()
	defer first.Release()
	second, err := reader.Next()
	require.NoError(t, err)
	require.Equal(t, 2, second.Len())
	require.Equal(t, "b", second.Column(100).(*array.String).Value(0))
	require.Equal(t, 2, second.Column(101).Len())
	require.Equal(t, values[0], first.Column(101).(*array.Binary).Value(0))
	require.Equal(t, []any{[]string{"a", "b", "c"}}, runner.inputs)
}

func TestMaterializedBatchesPreserveSelectionAndLifetime(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar},
	}}
	for _, filter := range []bool{false, true} {
		input := newStringArray(t, []string{"a", "drop", "b"})
		base := &materializerTestRecord{len: 3, columns: map[int64]arrow.Array{100: input}}
		reader := &materializerTestReader{records: []*materializerTestRecord{base}}
		batches := newMaterializedBatches(reader.Next, &RecordMaterializer{schema: schema}, 5)
		want := []string{"a", "drop", "b"}
		if filter {
			want = []string{"a", "b"}
			batches.selectRows = func(storage.Record) (*recordSelection, error) {
				return &recordSelection{length: 2, ranges: []rowRange{{start: 0, end: 1}, {start: 2, end: 3}}}, nil
			}
		}
		var retained []storage.Record
		for range want {
			row, err := batches.Next()
			require.NoError(t, err)
			require.Equal(t, 1, row.Len())
			row.Retain()
			retained = append(retained, row)
		}
		batches.release()
		require.NoError(t, reader.Close())
		input.Release()
		for i, row := range retained {
			require.Equal(t, want[i], row.Column(100).(*array.String).Value(0))
			row.Release()
		}
		require.Equal(t, base.retainCount+1, base.releaseCount)
	}
}

type sparseWindowMaterializer struct {
	inputs [][]string
}

func (m *sparseWindowMaterializer) Materialize(rec storage.Record) (map[int64]storage.FieldData, error) {
	values, err := stringInputsFromRecord(rec, 100)
	if err != nil {
		return nil, err
	}
	m.inputs = append(m.inputs, values)
	return map[int64]storage.FieldData{101: &storage.SparseFloatVectorFieldData{
		SparseFloatArray: schemapb.SparseFloatArray{Contents: make([][]byte, len(values))},
	}}, nil
}

func (*sparseWindowMaterializer) Close() {}

func TestMaterializedBatchesLimitRunnerInput(t *testing.T) {
	schema, _, _, _ := materializerBM25Schema()
	input := newStringArray(t, []string{"a", "b", "c", "d", "e"})
	defer input.Release()
	base := &materializerTestReader{records: []*materializerTestRecord{{len: 5, columns: map[int64]arrow.Array{100: input}}}}
	runner := &sparseWindowMaterializer{}
	m := &RecordMaterializer{schema: schema, pendingOutputs: map[int64]struct{}{101: {}}, materializers: []FunctionMaterializer{runner}}
	// Eight bytes fit two binary offsets, but only one complete output row.
	reader := newMaterializedRecordReader(base, m, 8)
	defer reader.Close()
	for _, want := range []string{"a", "b", "c", "d", "e"} {
		got, err := reader.Next()
		require.NoError(t, err)
		require.Equal(t, 1, got.Len())
		require.Equal(t, want, got.Column(100).(*array.String).Value(0))
		require.Equal(t, 1, got.Column(101).Len())
	}
	require.Equal(t, [][]string{{"a", "b"}, {"c", "d"}, {"e"}}, runner.inputs)
}

func TestStringInputsFromRecordRejectsMismatchedLength(t *testing.T) {
	input := newStringArray(t, []string{"a", "b"})
	defer input.Release()
	rec := &materializerTestRecord{len: 1, columns: map[int64]arrow.Array{100: input}}
	_, err := stringInputsFromRecord(rec, 100)
	require.ErrorContains(t, err, "input field 100 row count mismatch")
}

func TestMaterializedBatchesAdditiveFunctionWindows(t *testing.T) {
	schema, bm25, in, sparse := materializerBM25Schema()
	_, minHash, _, binary := materializerMinHashSchema()
	binary.FieldID = 102
	minHash.OutputFieldIds = []int64{binary.FieldID}
	schema.Fields = append(schema.Fields, binary)
	schema.Functions = append(schema.Functions, minHash)

	texts := []string{"first text alpha", "second text bravo", "third text charlie", "fourth text delta", "last text echo"}
	input := newStringArray(t, texts)
	defer input.Release()
	record := &materializerTestRecord{len: len(texts), columns: map[int64]arrow.Array{in.FieldID: input}}
	reader := &materializerTestReader{records: []*materializerTestRecord{record}}
	defer reader.Close()
	m, err := NewRecordMaterializer(schema, schema.Functions, map[int64]struct{}{in.FieldID: {}})
	require.NoError(t, err)
	defer m.Close()

	batches := newMaterializedBatches(reader.Next, m, 0)
	defer batches.release()
	// The existing text column is read for both functions but is not rewritten.
	batches.inputSchema = &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{in}}
	batches.outputSchema = &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{sparse, binary}}
	batches.computeRows = 2
	wantSparse := expectedBM25SparseRows(t, schema, bm25, texts)
	wantBinary := expectedMinHashRows(t, schema, minHash, texts)
	stats := storage.NewBM25Stats()
	for start := 0; start < len(texts); start += batches.computeRows {
		rec, err := batches.Next()
		require.NoError(t, err)
		require.Equal(t, min(batches.computeRows, len(texts)-start), rec.Len())
		col := rec.Column(sparse.FieldID)
		_, err = appendBM25StatsFromArrowArray(stats, col)
		require.NoError(t, err)
		for i := 0; i < rec.Len(); i++ {
			assert.Equal(t, wantSparse[start+i], col.(*array.Binary).Value(i), "BM25 row %d", start+i)
			assert.Equal(t, wantBinary[start+i], rec.Column(binary.FieldID).(*array.FixedSizeBinary).Value(i), "MinHash row %d", start+i)
		}
	}
	wantStats := storage.NewBM25Stats()
	wantStats.AppendBytes(wantSparse...)
	require.Equal(t, wantStats, stats)
}

func TestFunctionBatchRowsFixedVectors(t *testing.T) {
	for _, tc := range []struct {
		dtype schemapb.DataType
		dim   string
		width uint64
	}{
		{schemapb.DataType_BinaryVector, "4096", 512},
		{schemapb.DataType_FloatVector, "1536", 6144},
	} {
		fields := []*schemapb.FieldSchema{{DataType: tc.dtype, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: tc.dim}}}}
		require.Equal(t, 2, storage.FunctionBatchRows(fields, 2*tc.width+1))
		require.Equal(t, 1, storage.FunctionBatchRows(fields, 1))
	}
}
