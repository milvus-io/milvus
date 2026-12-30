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
	"sync"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/function"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type FunctionMaterializer interface {
	Materialize(rec storage.Record) (map[int64]storage.FieldData, error)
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
			continue
		}
		for _, outputIndex := range outputIndexes {
			materializedFields[functionSchema.GetOutputFieldIds()[outputIndex]] = struct{}{}
		}

		runner, err := function.NewFunctionRunner(schema, functionSchema)
		if err != nil {
			materializer.Close()
			return nil, err
		}
		if runner == nil {
			materializer.Close()
			return nil, merr.WrapErrFunctionFailedMsg("failed to set up function runner for %s", functionSchema.GetName())
		}
		functionMaterializer, err := newFunctionMaterializer(schema, runner, outputIndexes, true)
		if err != nil {
			runner.Close()
			materializer.Close()
			return nil, err
		}
		materializer.materializers = append(materializer.materializers, functionMaterializer)
	}
	materializer.pendingOutputs = materializedFields
	return materializer, nil
}

// Run functions once per input window. Keep their native row data until we
// know the actual output widths, before constructing any Arrow value buffers.
func (m *RecordMaterializer) compute(rec storage.Record) (map[int64]storage.FieldData, error) {
	if !m.hasMaterialization() {
		return nil, nil
	}
	if len(m.materializers) == 1 {
		return m.materializers[0].Materialize(rec)
	}
	outputs := make(map[int64]storage.FieldData)
	for _, materializer := range m.materializers {
		fields, err := materializer.Materialize(rec)
		if err != nil {
			return nil, err
		}
		for id, field := range fields {
			outputs[id] = field
		}
	}
	return outputs, nil
}

func (m *RecordMaterializer) Close() {
	if m == nil {
		return
	}
	for _, materializer := range m.materializers {
		materializer.Close()
	}
}

func (m *RecordMaterializer) hasMaterialization() bool {
	return m != nil && len(m.materializers) > 0
}

type materializedRecord struct {
	rows        int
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
	return r.rows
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
	base storage.RecordReader
	materializedBatches
}

// Keep each borrowed input alive until its last batch. The iterator owns the
// source record. We own only the selection, slices and function outputs.
type materializedBatches struct {
	next         func() (storage.Record, error)
	inputSchema  *schemapb.CollectionSchema
	outputSchema *schemapb.CollectionSchema
	materializer *RecordMaterializer
	limit        uint64
	selectRows   func(storage.Record) (*recordSelection, error)

	source       storage.Record
	sourceOffset int
	computeRows  int
	window       *materializedRecord
	input        storage.Record
	selected     *selectedRecord
	outputs      map[int64]storage.FieldData
	offset       int
	current      storage.Record
}

func newMaterializedRecordReader(base storage.RecordReader, materializer *RecordMaterializer, limit uint64) storage.RecordReader {
	if !materializer.hasMaterialization() {
		return base
	}
	return &materializedRecordReader{
		base:                base,
		materializedBatches: newMaterializedBatches(base.Next, materializer, limit),
	}
}

func newMaterializedBatches(next func() (storage.Record, error), m *RecordMaterializer, limit uint64) materializedBatches {
	var outputs []*schemapb.FieldSchema
	for _, field := range typeutil.GetAllFieldSchemas(m.schema) {
		if _, pending := m.pendingOutputs[field.GetFieldID()]; pending {
			outputs = append(outputs, field)
		}
	}
	return materializedBatches{
		next:         next,
		materializer: m,
		inputSchema:  m.schema,
		outputSchema: m.schema,
		limit:        limit,
		computeRows:  storage.FunctionBatchRows(outputs, limit),
	}
}

// Apply the row filter once per source. Each computation window borrows
// the selected record until all of its output batches have been consumed.
func (r *materializedBatches) nextSource() error {
	for {
		rec, err := r.next()
		if err != nil {
			return err
		}
		if rec.Len() == 0 {
			continue
		}
		if r.selectRows != nil {
			selection, err := r.selectRows(rec)
			if err != nil {
				return err
			}
			if selection != nil {
				if selection.Len() == 0 {
					continue
				}
				r.selected, err = newSelectedRecord(rec, r.inputSchema, r.materializer.pendingOutputs, selection)
				if err != nil {
					return err
				}
				rec = r.selected
			}
		}
		r.source = rec
		return nil
	}
}

func (r *materializedBatches) nextWindow() error {
	if r.source == nil || r.sourceOffset == r.source.Len() {
		r.releaseInput()
		if err := r.nextSource(); err != nil {
			return err
		}
	} else {
		r.releaseWindow()
	}
	start := r.sourceOffset
	end := start + min(r.computeRows, r.source.Len()-start)
	r.input = r.source
	var err error
	if start != 0 || end != r.source.Len() {
		r.window, err = r.batch(r.source, r.inputSchema, nil, start, end)
		if err != nil {
			return err
		}
		r.input = r.window
	}
	r.sourceOffset = end
	r.outputs, err = r.materializer.compute(r.input)
	return err
}

func (r *materializedBatches) Next() (storage.Record, error) {
	cleanupMaterializedRecord(r.current)
	r.current = nil
	if r.input == nil || r.offset == r.input.Len() {
		if err := r.nextWindow(); err != nil {
			r.releaseInput()
			return nil, err
		}
	}
	end := r.input.Len()
	if r.limit != 0 {
		var err error
		end, err = storage.OutputBatchEnd(r.input, r.outputSchema, r.outputs, r.offset, end, r.limit)
		if err != nil {
			return nil, err
		}
	}
	if r.offset == 0 && end == r.input.Len() && len(r.outputs) == 0 {
		r.offset = end
		return r.input, nil
	}
	out, err := r.batch(r.input, r.outputSchema, r.outputs, r.offset, end)
	if err != nil {
		return nil, err
	}
	if end == r.input.Len() {
		// The Arrow arrays now own the last slice of the runner results.
		r.outputs = nil
	}
	r.current, r.offset = out, end
	return out, nil
}

// A split batch shares the source buffers. All columns are sliced at the
// same row boundaries so stats, timestamps and function results stay aligned.
func (r *materializedBatches) batch(input storage.Record, schema *schemapb.CollectionSchema, outputs map[int64]storage.FieldData, start, end int) (*materializedRecord, error) {
	full := start == 0 && end == input.Len()
	columns := make(map[int64]arrow.Array)
	for _, field := range typeutil.GetAllFieldSchemas(schema) {
		id := field.GetFieldID()
		if data, ok := outputs[id]; ok {
			col, err := buildArrowArrayFromFieldData(field, data, start, end)
			if err != nil {
				releaseArrowArrays(columns)
				return nil, err
			}
			columns[id] = col
		} else if !full {
			// Pending columns do not exist on the runner's input.
			if _, pending := r.materializer.pendingOutputs[id]; pending {
				continue
			}
			col, ok := storage.TryRecordColumn(input, id)
			if !ok {
				releaseArrowArrays(columns)
				return nil, merr.WrapErrDataIntegrityMsg("missing source column for field %d", id)
			}
			columns[id] = array.NewSlice(col, int64(start), int64(end))
		}
	}
	return &materializedRecord{base: input, computed: columns, rows: end - start}, nil
}

func (r *materializedBatches) releaseWindow() {
	if r.window != nil {
		r.window.cleanupDerived()
		r.window = nil
	}
	r.input, r.outputs, r.offset = nil, nil, 0
}

func (r *materializedBatches) releaseInput() {
	r.releaseWindow()
	if r.selected != nil {
		r.selected.cleanupDerived()
		r.selected = nil
	}
	r.source, r.sourceOffset = nil, 0
}

func (r *materializedBatches) release() {
	cleanupMaterializedRecord(r.current)
	r.current = nil
	r.releaseInput()
}

func (r *materializedRecordReader) Close() error {
	r.release()
	r.materializer.Close()
	return r.base.Close()
}

type bm25FunctionMaterializer struct {
	runner               function.FunctionRunner
	inputFieldIDs        []int64
	outputFieldIDs       []int64
	missingOutputIndexes []int
	ownRunner            bool
}

type minHashFunctionMaterializer struct {
	runner               function.FunctionRunner
	inputFieldIDs        []int64
	outputFieldIDs       []int64
	missingOutputIndexes []int
	ownRunner            bool
}

var (
	_ FunctionMaterializer = (*bm25FunctionMaterializer)(nil)
	_ FunctionMaterializer = (*minHashFunctionMaterializer)(nil)
)

func newFunctionMaterializer(schema *schemapb.CollectionSchema, runner function.FunctionRunner, missingOutputIndexes []int, ownRunner bool) (FunctionMaterializer, error) {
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
	}

	return &minHashFunctionMaterializer{
		runner:               runner,
		inputFieldIDs:        inputFieldIDs,
		outputFieldIDs:       outputFieldIDs,
		missingOutputIndexes: missingOutputIndexes,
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
	}

	return &bm25FunctionMaterializer{
		runner:               runner,
		inputFieldIDs:        inputFieldIDs,
		outputFieldIDs:       outputFieldIDs,
		missingOutputIndexes: missingOutputIndexes,
		ownRunner:            ownRunner,
	}, nil
}

func (m *bm25FunctionMaterializer) Materialize(rec storage.Record) (map[int64]storage.FieldData, error) {
	inputs := make([]any, 0, len(m.inputFieldIDs))
	for _, inputFieldID := range m.inputFieldIDs {
		input, err := stringInputsFromRecord(rec, inputFieldID)
		if err != nil {
			return nil, err
		}
		inputs = append(inputs, input)
	}
	outputs, err := m.runner.BatchRun(inputs...)
	if err != nil {
		return nil, err
	}
	if len(outputs) != len(m.outputFieldIDs) {
		return nil, merr.WrapErrFunctionFailedMsg("bm25 function materialization expects %d outputs, got %d", len(m.outputFieldIDs), len(outputs))
	}

	result := make(map[int64]storage.FieldData, len(m.missingOutputIndexes))
	for _, outputIndex := range m.missingOutputIndexes {
		outputFieldID := m.outputFieldIDs[outputIndex]
		outputSparseArray, ok := outputs[outputIndex].(*schemapb.SparseFloatArray)
		if !ok {
			return nil, merr.WrapErrFunctionFailedMsg("unexpected output type from BM25 function runner, expected SparseFloatArray, got %T", outputs[outputIndex])
		}
		if len(outputSparseArray.GetContents()) != rec.Len() {
			return nil, merr.WrapErrFunctionFailedMsg("bm25 function output row count mismatch, expected %d, got %d", rec.Len(), len(outputSparseArray.GetContents()))
		}
		result[outputFieldID] = &storage.SparseFloatVectorFieldData{
			SparseFloatArray: schemapb.SparseFloatArray{Contents: outputSparseArray.GetContents(), Dim: outputSparseArray.GetDim()},
		}
	}
	return result, nil
}

func (m *bm25FunctionMaterializer) Close() {
	if m.ownRunner && m.runner != nil {
		m.runner.Close()
	}
}

func (m *minHashFunctionMaterializer) Materialize(rec storage.Record) (map[int64]storage.FieldData, error) {
	inputs := make([]any, 0, len(m.inputFieldIDs))
	for _, inputFieldID := range m.inputFieldIDs {
		input, err := stringInputsFromRecord(rec, inputFieldID)
		if err != nil {
			return nil, err
		}
		inputs = append(inputs, input)
	}
	outputs, err := m.runner.BatchRun(inputs...)
	if err != nil {
		return nil, err
	}
	if len(outputs) != len(m.outputFieldIDs) {
		return nil, merr.WrapErrFunctionFailedMsg("minhash function materialization expects %d outputs, got %d", len(m.outputFieldIDs), len(outputs))
	}

	result := make(map[int64]storage.FieldData, len(m.missingOutputIndexes))
	for _, outputIndex := range m.missingOutputIndexes {
		outputFieldID := m.outputFieldIDs[outputIndex]
		outputFieldData, ok := outputs[outputIndex].(*schemapb.FieldData)
		if !ok {
			return nil, merr.WrapErrFunctionFailedMsg("unexpected output type from MinHash function runner, expected FieldData, got %T", outputs[outputIndex])
		}
		vectorField := outputFieldData.GetVectors()
		if vectorField == nil || vectorField.GetBinaryVector() == nil {
			return nil, merr.WrapErrFunctionFailedMsg("unexpected output from MinHash function runner, expected binary vector field data")
		}
		fieldData := &storage.BinaryVectorFieldData{
			Data: vectorField.GetBinaryVector(),
			Dim:  int(vectorField.GetDim()),
		}
		if fieldData.RowNum() != rec.Len() {
			return nil, merr.WrapErrFunctionFailedMsg("minhash function output row count mismatch, expected %d, got %d", rec.Len(), fieldData.RowNum())
		}
		result[outputFieldID] = fieldData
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

func stringInputsFromRecord(rec storage.Record, fieldID int64) ([]string, error) {
	col := rec.Column(fieldID)
	if col == nil {
		return nil, merr.WrapErrFunctionFailedMsg("input field %d not found in record", fieldID)
	}
	if col.Len() != rec.Len() {
		return nil, merr.WrapErrFunctionFailedMsg("input field %d row count mismatch, expected %d, got %d", fieldID, rec.Len(), col.Len())
	}
	inputs := make([]string, rec.Len())
	switch values := col.(type) {
	case *array.String:
		for i := 0; i < rec.Len(); i++ {
			if values.IsValid(i) {
				inputs[i] = values.Value(i)
			}
		}
	case *array.Binary:
		return nil, merr.WrapErrFunctionFailedMsg("cannot materialize bm25 from text binary values without lob decoding")
	default:
		return nil, merr.WrapErrFunctionFailedMsg("input field %d data type must be varchar or text for bm25 function materialization, got %T", fieldID, col)
	}
	return inputs, nil
}

func buildArrowArrayFromFieldData(field *schemapb.FieldSchema, data storage.FieldData, start, end int) (arrow.Array, error) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{field}}
	view, err := storage.FunctionOutputRange(field, data, start, end)
	if err != nil {
		return nil, err
	}
	insert := &storage.InsertData{Data: map[int64]storage.FieldData{field.GetFieldID(): view}}
	record, err := storage.NewSelectedRecord(insert, schema, nil, true)
	if err != nil {
		return nil, err
	}
	defer record.Release()
	col := record.Column(field.GetFieldID())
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
