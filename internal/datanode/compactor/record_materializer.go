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

package compactor

import (
	"slices"
	"sync"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/function"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type FunctionMaterializer interface {
	Materialize(rec storage.Record) (map[int64]arrow.Array, error)
	Close()
}

type rowRange struct {
	start int
	end   int
}

type recordSelection struct {
	ranges []rowRange
	length int
}

func (s *recordSelection) Len() int {
	if s == nil {
		return 0
	}
	return s.length
}

type RecordMaterializer struct {
	materializers []FunctionMaterializer
	schema        *schemapb.CollectionSchema
	// pendingOutputs are the function-output fields this materializer computes:
	// the only schema fields absent from the records it wraps. Absent ordinary
	// fields are already reader-filled (default/null) per the reader contract.
	pendingOutputs map[int64]struct{}
	refresh        []functionRefresh
}

func NewRecordMaterializer(schema *schemapb.CollectionSchema, functions []*schemapb.FunctionSchema, existingFields map[int64]struct{}) (*RecordMaterializer, error) {
	// Output ownership is a construction invariant. Validate it before creating
	// any function runner so corrupted metadata cannot reach the record hot path.
	outputOwners := make(map[int64]string)
	for _, functionSchema := range functions {
		for _, outputFieldID := range functionSchema.GetOutputFieldIds() {
			if owner, ok := outputOwners[outputFieldID]; ok {
				return nil, merr.WrapErrDataIntegrityMsg(
					"function output field %d is declared by both function %s and function %s",
					outputFieldID, owner, functionSchema.GetName(),
				)
			}
			outputOwners[outputFieldID] = functionSchema.GetName()
		}
	}

	materializer := &RecordMaterializer{schema: schema}
	materializedFields := make(map[int64]struct{})
	for _, functionSchema := range functions {
		outputIndexes, err := functionOutputIndexesToMaterialize(functionSchema, existingFields)
		if err != nil {
			materializer.Close()
			return nil, err
		}
		if len(outputIndexes) == 0 {
			if canReplayFunctionInput(functionSchema) {
				materializer.refresh = append(materializer.refresh, functionRefresh{fn: functionSchema})
			}
			continue
		}
		for _, outputIndex := range outputIndexes {
			materializedFields[functionSchema.GetOutputFieldIds()[outputIndex]] = struct{}{}
		}

		functionMaterializer, err := newOwnedFunctionMaterializer(schema, functionSchema, outputIndexes)
		if err != nil {
			materializer.Close()
			return nil, err
		}
		materializer.materializers = append(materializer.materializers, functionMaterializer)
	}
	materializer.pendingOutputs = materializedFields
	return materializer, nil
}

func newOwnedFunctionMaterializer(schema *schemapb.CollectionSchema, fn *schemapb.FunctionSchema, indexes []int) (rowFunctionMaterializer, error) {
	// MinHash can populate default parameters. Parallel readers share the plan.
	runner, err := function.NewFunctionRunner(schema, proto.Clone(fn).(*schemapb.FunctionSchema))
	if err != nil {
		return nil, err
	}
	if runner == nil {
		return nil, merr.WrapErrFunctionFailedMsg("failed to set up function runner for %s", fn.GetName())
	}
	m, err := newFunctionMaterializer(schema, runner, indexes, true)
	if err != nil {
		runner.Close()
		return nil, err
	}
	return m, nil
}

type rowFunctionMaterializer interface {
	FunctionMaterializer
	materializeRows(rec storage.Record, rows []int) (map[int64]arrow.Array, error)
}

// Construct the runner lazily. Most segments do not update a Function input.
type functionRefresh struct {
	fn       *schemapb.FunctionSchema
	inputIDs []int64
	mat      rowFunctionMaterializer
	builder  *storage.RecordBuilder
}

// Wrap handles missing outputs for the entire slice. Only existing outputs
// need a sparse refresh when one or more inputs changed.
func (m *RecordMaterializer) refreshOutputs(rec *materializedRecord, changes map[int64]columnChanges) error {
	for i := range m.refresh {
		f := &m.refresh[i]
		if f.inputIDs == nil {
			// Include implicit inputs such as a BM25 multi-analyzer selector.
			_, ids, err := functionInputFields(m.schema, []*schemapb.FunctionSchema{f.fn})
			if err != nil {
				return err
			}
			f.inputIDs = ids
		}
		// A nil selection tells the runner to use the whole record.
		var count int
		var full bool
		for _, id := range f.inputIDs {
			n := len(changes[id].values)
			count += n
			if n == rec.Len() {
				full = true
				break
			}
		}
		if count == 0 {
			continue
		}
		var rows []int
		if !full {
			rows = make([]int, 0, count)
			for _, id := range f.inputIDs {
				for _, change := range changes[id].values {
					rows = append(rows, change.A)
				}
			}
			if len(f.inputIDs) > 1 {
				slices.Sort(rows)
				rows = slices.Compact(rows)
			}
		}
		if f.mat == nil {
			indexes, err := functionOutputIndexesToMaterialize(f.fn, nil)
			if err != nil {
				return err
			}
			mat, err := newOwnedFunctionMaterializer(m.schema, f.fn, indexes)
			if err != nil {
				return err
			}
			f.mat = mat
		}
		if err := f.apply(m.schema, rec, rows); err != nil {
			return err
		}
	}
	return nil
}

func (f *functionRefresh) apply(schema *schemapb.CollectionSchema, rec *materializedRecord, rows []int) (err error) {
	computed, err := f.mat.materializeRows(rec, rows)
	if err != nil {
		return err
	}
	if rows == nil || len(rows) == rec.Len() {
		for id, col := range computed {
			rec.computed[id] = col
		}
		return nil
	}
	defer releaseArrowArrays(computed)
	replacements := &selectedRecord{base: rec, columns: computed, selection: &recordSelection{length: len(rows)}}

	// Arrow arrays are immutable. Copy unchanged spans and splice in the
	// corresponding rows from the compact Function result.
	if f.builder == nil {
		outputs := &schemapb.CollectionSchema{}
		for _, id := range f.fn.GetOutputFieldIds() {
			outputs.Fields = append(outputs.Fields, typeutil.GetField(schema, id))
		}
		f.builder = storage.NewRecordBuilder(outputs)
	}
	builder := f.builder
	// Build resets the builder. Discard a partial append on error.
	defer func() {
		if err != nil {
			builder.Release()
			f.builder = nil
		}
	}()
	start := 0
	for i := 0; i < len(rows); {
		if start < rows[i] {
			if err := builder.Append(rec, start, rows[i]); err != nil {
				return err
			}
		}
		end := i + 1
		for end < len(rows) && rows[end] == rows[end-1]+1 {
			end++
		}
		if err := builder.Append(replacements, i, end); err != nil {
			return err
		}
		start = rows[end-1] + 1
		i = end
	}
	if start < rec.Len() {
		if err := builder.Append(rec, start, rec.Len()); err != nil {
			return err
		}
	}
	patched := builder.Build()
	defer patched.Release()
	for _, id := range f.fn.GetOutputFieldIds() {
		col := patched.Column(id)
		col.Retain()
		rec.computed[id] = col
	}
	return nil
}

func (m *RecordMaterializer) Wrap(rec storage.Record) (storage.Record, error) {
	return m.WrapWithSelection(rec, nil)
}

// WrapWithSelection wraps rec — optionally filtered to selection — filling
// absent function outputs. Ordinary fields, including reader-filled defaults
// and nulls for fields absent from storage, arrive complete on rec per the
// reader contract, so functions read their inputs from it directly. rec stays
// borrowed from its reader and is valid until the reader's next Next/Close;
// the caller must clean up only the derived arrays owned by the returned
// record (cleanupMaterializedRecord), never the input record itself. Callers
// that keep the returned record across a reader advance must Retain/Release
// it explicitly (see storage.Sort).
func (m *RecordMaterializer) WrapWithSelection(rec storage.Record, selection *recordSelection) (storage.Record, error) {
	base := rec
	if selection != nil {
		selected, err := newSelectedRecord(rec, m.schema, m.pendingOutputs, selection)
		if err != nil {
			return nil, err
		}
		base = selected
	}
	return m.materialize(base, base)
}

func (m *RecordMaterializer) materialize(base, inputs storage.Record) (storage.Record, error) {
	if !m.hasMaterialization() {
		return base, nil
	}

	functionOutputs := make(map[int64]arrow.Array)
	for _, materializer := range m.materializers {
		arrays, err := materializer.Materialize(inputs)
		if err != nil {
			releaseArrowArrays(functionOutputs)
			cleanupMaterializedRecord(base)
			return nil, err
		}
		for fieldID, arr := range arrays {
			functionOutputs[fieldID] = arr
		}
	}
	if len(functionOutputs) == 0 {
		return base, nil
	}
	return &materializedRecord{base: base, computed: functionOutputs}, nil
}

func (m *RecordMaterializer) Close() {
	if m == nil {
		return
	}
	for _, materializer := range m.materializers {
		materializer.Close()
	}
	for i := range m.refresh {
		f := &m.refresh[i]
		if f.builder != nil {
			f.builder.Release()
			f.builder = nil
		}
		if f.mat != nil {
			f.mat.Close()
		}
	}
}

func (m *RecordMaterializer) hasMaterialization() bool {
	return m != nil && len(m.materializers) > 0
}

type materializedRecord struct {
	base        storage.Record
	computed    map[int64]arrow.Array
	cleanupOnce sync.Once
}

var _ storage.Record = (*materializedRecord)(nil)

func (r *materializedRecord) Column(fieldID storage.FieldID) arrow.Array {
	if col, ok := r.computed[fieldID]; ok {
		return col
	}
	return r.base.Column(fieldID)
}

func (r *materializedRecord) TryColumn(fieldID storage.FieldID) (arrow.Array, bool) {
	if col, ok := r.computed[fieldID]; ok {
		return col, true
	}
	return storage.TryRecordColumn(r.base, fieldID)
}

func (r *materializedRecord) Len() int {
	return r.base.Len()
}

func (r *materializedRecord) Retain() {
	r.base.Retain()
	for _, col := range r.computed {
		col.Retain()
	}
}

func (r *materializedRecord) Release() {
	r.base.Release()
	for _, col := range r.computed {
		col.Release()
	}
}

func (r *materializedRecord) cleanupDerived() {
	r.cleanupOnce.Do(func() {
		releaseArrowArrays(r.computed)
		cleanupMaterializedRecord(r.base)
	})
}

type selectedRecord struct {
	base        storage.Record
	selection   *recordSelection
	columns     map[int64]arrow.Array
	cleanupOnce sync.Once
}

var _ storage.Record = (*selectedRecord)(nil)

// newSelectedRecord eagerly slices every readSchema field of base down to the
// selection ranges. The column set must be fixed for the record's lifetime: a
// column created lazily after a wrapper Retain-snapshot (e.g.
// timestampOverwriteRecord) would escape the snapshot and be released once
// more than it was retained. Per the reader contract base is readSchema-wide
// (absent ordinary fields arrive reader-filled), so the only schema fields to
// skip are the function outputs this materializer has yet to compute —
// declared by pendingOutputs, never decided by probing base.Column.
func newSelectedRecord(base storage.Record, schema *schemapb.CollectionSchema, pendingOutputs map[int64]struct{}, selection *recordSelection) (*selectedRecord, error) {
	columns := make(map[int64]arrow.Array)
	for _, field := range typeutil.GetAllFieldSchemas(schema) {
		fieldID := field.GetFieldID()
		if _, pending := pendingOutputs[fieldID]; pending {
			continue
		}
		col, err := buildSelectedColumn(base, field, selection)
		if err != nil {
			releaseArrowArrays(columns)
			return nil, err
		}
		columns[fieldID] = col
	}
	return &selectedRecord{
		base:      base,
		selection: selection,
		columns:   columns,
	}, nil
}

func buildSelectedColumn(base storage.Record, field *schemapb.FieldSchema, selection *recordSelection) (arrow.Array, error) {
	builder := storage.NewRecordBuilder(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{field}})
	defer builder.Release()
	for _, rowRange := range selection.ranges {
		if err := builder.Append(base, rowRange.start, rowRange.end); err != nil {
			return nil, err
		}
	}
	built := builder.Build()
	defer built.Release()
	// built holds exactly this field (single-field builder), so Column never returns nil.
	col := built.Column(field.GetFieldID())
	col.Retain()
	return col, nil
}

func (r *selectedRecord) Column(fieldID storage.FieldID) arrow.Array {
	return r.columns[fieldID]
}

func (r *selectedRecord) Len() int {
	return r.selection.Len()
}

func (r *selectedRecord) Retain() {
	r.base.Retain()
	for _, col := range r.columns {
		col.Retain()
	}
}

func (r *selectedRecord) Release() {
	r.base.Release()
	for _, col := range r.columns {
		col.Release()
	}
}

func (r *selectedRecord) cleanupDerived() {
	r.cleanupOnce.Do(func() {
		releaseArrowArrays(r.columns)
	})
}

type materializedRecordReader struct {
	base         storage.RecordReader
	materializer *RecordMaterializer
	current      storage.Record
}

var _ storage.RecordReader = (*materializedRecordReader)(nil)

func newMaterializedRecordReader(base storage.RecordReader, materializer *RecordMaterializer) storage.RecordReader {
	if !materializer.hasMaterialization() {
		return base
	}
	return &materializedRecordReader{base: base, materializer: materializer}
}

func (r *materializedRecordReader) Next() (storage.Record, error) {
	if r.current != nil {
		cleanupMaterializedRecord(r.current)
		r.current = nil
	}
	rec, err := r.base.Next()
	if err != nil {
		return nil, err
	}
	wrapped, err := r.materializer.Wrap(rec)
	if err != nil {
		// rec stays owned by the base reader; it is released on its next
		// Next/Close, never here.
		return nil, err
	}
	r.current = wrapped
	return wrapped, nil
}

func (r *materializedRecordReader) Close() error {
	if r.current != nil {
		cleanupMaterializedRecord(r.current)
		r.current = nil
	}
	r.materializer.Close()
	return r.base.Close()
}

type bm25FunctionMaterializer struct {
	runner               function.FunctionRunner
	inputFieldIDs        []int64
	outputFieldIDs       []int64
	missingOutputIndexes []int
	outputFields         map[int64]*schemapb.FieldSchema
	ownRunner            bool
}

type minHashFunctionMaterializer struct {
	runner               function.FunctionRunner
	inputFieldIDs        []int64
	outputFieldIDs       []int64
	missingOutputIndexes []int
	outputFields         map[int64]*schemapb.FieldSchema
	ownRunner            bool
}

var (
	_ FunctionMaterializer = (*bm25FunctionMaterializer)(nil)
	_ FunctionMaterializer = (*minHashFunctionMaterializer)(nil)
)

func newFunctionMaterializer(schema *schemapb.CollectionSchema, runner function.FunctionRunner, missingOutputIndexes []int, ownRunner bool) (rowFunctionMaterializer, error) {
	functionSchema := runner.GetSchema()
	switch functionSchema.GetType() {
	case schemapb.FunctionType_BM25:
		return newBM25FunctionMaterializer(schema, runner, missingOutputIndexes, ownRunner)
	case schemapb.FunctionType_MinHash:
		return newMinHashFunctionMaterializer(schema, runner, missingOutputIndexes, ownRunner)
	default:
		return nil, merr.WrapErrParameterInvalidMsg("unsupported function type %s", functionSchema.GetType().String())
	}
}

func newMinHashFunctionMaterializer(schema *schemapb.CollectionSchema, runner function.FunctionRunner, missingOutputIndexes []int, ownRunner bool) (*minHashFunctionMaterializer, error) {
	functionSchema := runner.GetSchema()
	inputFields := runner.GetInputFields()
	if len(inputFields) == 0 {
		return nil, merr.WrapErrFunctionFailedMsg("minhash function should have input fields")
	}
	inputFieldIDs := make([]int64, 0, len(inputFields))
	for _, inputField := range inputFields {
		if inputField == nil || typeutil.GetField(schema, inputField.GetFieldID()) == nil {
			return nil, merr.WrapErrFunctionFailedMsg("input field not found in schema")
		}
		if inputField.GetDataType() != schemapb.DataType_VarChar {
			return nil, merr.WrapErrFunctionFailedMsg("input field data type must be varchar for minhash function materialization; text input requires LOB decoding")
		}
		inputFieldIDs = append(inputFieldIDs, inputField.GetFieldID())
	}

	outputFieldIDs := functionSchema.GetOutputFieldIds()
	if len(outputFieldIDs) == 0 {
		return nil, merr.WrapErrFunctionFailedMsg("minhash function should have output fields")
	}

	outputFields := make(map[int64]*schemapb.FieldSchema, len(outputFieldIDs))
	for _, outputFieldID := range outputFieldIDs {
		outputField := typeutil.GetField(schema, outputFieldID)
		if outputField == nil {
			return nil, merr.WrapErrFunctionFailedMsg("output field not found in schema")
		}
		if outputField.GetDataType() != schemapb.DataType_BinaryVector {
			return nil, merr.WrapErrFunctionFailedMsg("output field data type must be binary vector for minhash function materialization")
		}
		if outputField.GetNullable() {
			return nil, merr.WrapErrFunctionFailedMsg("function output field cannot be nullable: function %s, field %s", functionSchema.GetName(), outputField.GetName())
		}
		outputFields[outputFieldID] = outputField
	}

	return &minHashFunctionMaterializer{
		runner:               runner,
		inputFieldIDs:        inputFieldIDs,
		outputFieldIDs:       outputFieldIDs,
		missingOutputIndexes: missingOutputIndexes,
		outputFields:         outputFields,
		ownRunner:            ownRunner,
	}, nil
}

func newBM25FunctionMaterializer(schema *schemapb.CollectionSchema, runner function.FunctionRunner, missingOutputIndexes []int, ownRunner bool) (*bm25FunctionMaterializer, error) {
	functionSchema := runner.GetSchema()
	inputFields := runner.GetInputFields()
	if len(inputFields) == 0 {
		return nil, merr.WrapErrParameterInvalidMsg("bm25 function should have input fields")
	}
	inputFieldIDs := make([]int64, 0, len(inputFields))
	for _, inputField := range inputFields {
		if inputField == nil || typeutil.GetField(schema, inputField.GetFieldID()) == nil {
			return nil, merr.WrapErrParameterInvalidMsg("input field not found in schema")
		}
		if inputField.GetDataType() != schemapb.DataType_VarChar {
			return nil, merr.WrapErrParameterInvalidMsg("input field data type must be varchar for bm25 function materialization; text input requires LOB decoding")
		}
		inputFieldIDs = append(inputFieldIDs, inputField.GetFieldID())
	}

	outputFieldIDs := functionSchema.GetOutputFieldIds()
	if len(outputFieldIDs) == 0 {
		return nil, merr.WrapErrParameterInvalidMsg("bm25 function should have output fields")
	}

	outputFields := make(map[int64]*schemapb.FieldSchema, len(outputFieldIDs))
	for _, outputFieldID := range outputFieldIDs {
		outputField := typeutil.GetField(schema, outputFieldID)
		if outputField == nil {
			return nil, merr.WrapErrParameterInvalidMsg("output field not found in schema")
		}
		if outputField.GetDataType() != schemapb.DataType_SparseFloatVector {
			return nil, merr.WrapErrParameterInvalidMsg("output field data type must be sparse float vector for bm25 function materialization")
		}
		if outputField.GetNullable() {
			return nil, merr.WrapErrParameterInvalidMsg("function output field cannot be nullable: function %s, field %s", functionSchema.GetName(), outputField.GetName())
		}
		outputFields[outputFieldID] = outputField
	}

	return &bm25FunctionMaterializer{
		runner:               runner,
		inputFieldIDs:        inputFieldIDs,
		outputFieldIDs:       outputFieldIDs,
		missingOutputIndexes: missingOutputIndexes,
		outputFields:         outputFields,
		ownRunner:            ownRunner,
	}, nil
}

func (m *bm25FunctionMaterializer) Materialize(rec storage.Record) (map[int64]arrow.Array, error) {
	return m.materializeRows(rec, nil)
}

func (m *bm25FunctionMaterializer) materializeRows(rec storage.Record, rows []int) (map[int64]arrow.Array, error) {
	outputs, rowCount, err := runFunctionRows(m.runner, m.inputFieldIDs, rec, rows)
	if err != nil {
		return nil, err
	}
	if len(outputs) != len(m.outputFieldIDs) {
		return nil, merr.WrapErrFunctionFailedMsg("bm25 function materialization expects %d outputs, got %d", len(m.outputFieldIDs), len(outputs))
	}

	result := make(map[int64]arrow.Array, len(m.missingOutputIndexes))
	for _, outputIndex := range m.missingOutputIndexes {
		outputFieldID := m.outputFieldIDs[outputIndex]
		outputSparseArray, ok := outputs[outputIndex].(*schemapb.SparseFloatArray)
		if !ok {
			releaseArrowArrays(result)
			return nil, merr.WrapErrFunctionFailedMsg("unexpected output type from BM25 function runner, expected SparseFloatArray, got %T", outputs[outputIndex])
		}
		arr, err := buildSparseFloatVectorArrowArray(m.outputFields[outputFieldID], outputSparseArray, rowCount)
		if err != nil {
			releaseArrowArrays(result)
			return nil, err
		}
		result[outputFieldID] = arr
	}
	return result, nil
}

func (m *bm25FunctionMaterializer) Close() {
	if m.ownRunner && m.runner != nil {
		m.runner.Close()
	}
}

func (m *minHashFunctionMaterializer) Materialize(rec storage.Record) (map[int64]arrow.Array, error) {
	return m.materializeRows(rec, nil)
}

func (m *minHashFunctionMaterializer) materializeRows(rec storage.Record, rows []int) (map[int64]arrow.Array, error) {
	outputs, rowCount, err := runFunctionRows(m.runner, m.inputFieldIDs, rec, rows)
	if err != nil {
		return nil, err
	}
	if len(outputs) != len(m.outputFieldIDs) {
		return nil, merr.WrapErrFunctionFailedMsg("minhash function materialization expects %d outputs, got %d", len(m.outputFieldIDs), len(outputs))
	}

	result := make(map[int64]arrow.Array, len(m.missingOutputIndexes))
	for _, outputIndex := range m.missingOutputIndexes {
		outputFieldID := m.outputFieldIDs[outputIndex]
		outputFieldData, ok := outputs[outputIndex].(*schemapb.FieldData)
		if !ok {
			releaseArrowArrays(result)
			return nil, merr.WrapErrFunctionFailedMsg("unexpected output type from MinHash function runner, expected FieldData, got %T", outputs[outputIndex])
		}
		vectorField := outputFieldData.GetVectors()
		if vectorField == nil || vectorField.GetBinaryVector() == nil {
			releaseArrowArrays(result)
			return nil, merr.WrapErrFunctionFailedMsg("unexpected output from MinHash function runner, expected binary vector field data")
		}
		fieldData := &storage.BinaryVectorFieldData{
			Data: vectorField.GetBinaryVector(),
			Dim:  int(vectorField.GetDim()),
		}
		if fieldData.RowNum() != rowCount {
			releaseArrowArrays(result)
			return nil, merr.WrapErrFunctionFailedMsg("minhash function output row count mismatch, expected %d, got %d", rowCount, fieldData.RowNum())
		}
		arr, err := buildArrowArrayFromFieldData(m.outputFields[outputFieldID], fieldData, rowCount)
		if err != nil {
			releaseArrowArrays(result)
			return nil, err
		}
		result[outputFieldID] = arr
	}
	return result, nil
}

func (m *minHashFunctionMaterializer) Close() {
	if m.ownRunner && m.runner != nil {
		m.runner.Close()
	}
}

func functionOutputIndexesToMaterialize(functionSchema *schemapb.FunctionSchema, existingFields map[int64]struct{}) ([]int, error) {
	outputFieldIDs := functionSchema.GetOutputFieldIds()
	// A persisted function with no output fields is schema corruption; reject
	// before the all-present early-return treats the empty set as "nothing to
	// materialize" and silently drops it.
	if len(outputFieldIDs) == 0 {
		return nil, merr.WrapErrDataIntegrityMsg("persisted function %s has no output fields", functionSchema.GetName())
	}
	indexes := make([]int, 0, len(outputFieldIDs))
	presentCount := 0
	for idx, outputFieldID := range outputFieldIDs {
		indexes = append(indexes, idx)
		if _, ok := existingFields[outputFieldID]; ok {
			presentCount++
		}
	}
	if presentCount == len(outputFieldIDs) {
		return nil, nil
	}
	if presentCount != 0 {
		return nil, merr.WrapErrDataIntegrityMsg(
			"function %s has partially materialized output fields: %d of %d are physically present",
			functionSchema.GetName(), presentCount, len(outputFieldIDs),
		)
	}
	return indexes, nil
}

func runFunctionRows(runner function.FunctionRunner, inputIDs []int64, rec storage.Record, rows []int) ([]any, int, error) {
	inputs := make([]any, 0, len(inputIDs))
	for _, id := range inputIDs {
		input, err := stringInputsFromRecord(rec, id, rows...)
		if err != nil {
			return nil, 0, err
		}
		inputs = append(inputs, input)
	}
	n := rec.Len()
	if rows != nil {
		n = len(rows)
	}
	outputs, err := runner.BatchRun(inputs...)
	return outputs, n, err
}

// Borrow the effective strings directly. As in full materialization, a NULL
// input becomes an empty string even if the field has a default.
func stringInputsFromRecord(rec storage.Record, fieldID int64, rows ...int) ([]string, error) {
	col := rec.Column(fieldID)
	if col == nil {
		return nil, merr.WrapErrFunctionFailedMsg("input field %d not found in record", fieldID)
	}
	n := rec.Len()
	if rows != nil {
		n = len(rows)
	}
	inputs := make([]string, n)
	switch values := col.(type) {
	case *array.String:
		for i := range inputs {
			row := i
			if rows != nil {
				row = rows[i]
			}
			if values.IsValid(row) {
				inputs[i] = values.Value(row)
			}
		}
	case *array.Binary:
		return nil, merr.WrapErrFunctionFailedMsg("cannot materialize bm25 from text binary values without lob decoding")
	default:
		return nil, merr.WrapErrFunctionFailedMsg("input field %d data type must be varchar or text for bm25 function materialization, got %T", fieldID, col)
	}
	return inputs, nil
}

func buildSparseFloatVectorArrowArray(field *schemapb.FieldSchema, outputSparseArray *schemapb.SparseFloatArray, rowCount int) (arrow.Array, error) {
	if len(outputSparseArray.GetContents()) != rowCount {
		return nil, merr.WrapErrFunctionFailedMsg("bm25 function output row count mismatch, expected %d, got %d", rowCount, len(outputSparseArray.GetContents()))
	}

	fieldData := &storage.SparseFloatVectorFieldData{
		SparseFloatArray: schemapb.SparseFloatArray{
			Contents: outputSparseArray.GetContents(),
			Dim:      outputSparseArray.GetDim(),
		},
	}

	return buildArrowArrayFromFieldData(field, fieldData, rowCount)
}

func buildArrowArrayFromFieldData(field *schemapb.FieldSchema, fieldData storage.FieldData, rowCount int) (arrow.Array, error) {
	if fieldData.RowNum() != rowCount {
		return nil, merr.WrapErrFunctionFailedMsg("function output row count mismatch for field %d, expected %d, got %d", field.GetFieldID(), rowCount, fieldData.RowNum())
	}

	outputSchema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{field}}
	arrowSchema, err := storage.ConvertToArrowSchema(outputSchema, true)
	if err != nil {
		return nil, err
	}
	builder := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
	defer builder.Release()

	insertData := &storage.InsertData{Data: map[int64]storage.FieldData{
		field.GetFieldID(): fieldData,
	}}
	if err := storage.BuildRecord(builder, insertData, outputSchema); err != nil {
		return nil, err
	}
	record := builder.NewRecord()
	defer record.Release()

	col := record.Column(0)
	col.Retain()
	return col, nil
}

func releaseArrowArrays(arrays map[int64]arrow.Array) {
	for _, arr := range arrays {
		arr.Release()
	}
}

type derivedRecord interface {
	cleanupDerived()
}

// cleanupMaterializedRecord releases only the arrays created by materialization
// or selection. The base record stays borrowed from and owned by its reader.
func cleanupMaterializedRecord(record storage.Record) {
	if derived, ok := record.(derivedRecord); ok {
		derived.cleanupDerived()
	}
}
