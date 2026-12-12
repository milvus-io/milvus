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

package milvusclient

import (
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/client/v3/column"
	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/internal/merr"
	"github.com/milvus-io/milvus/client/v3/internal/rowutil"
	"github.com/milvus-io/milvus/client/v3/internal/typeutil"
	"github.com/milvus-io/milvus/client/v3/row"
)

type InsertOption interface {
	InsertRequest(coll *entity.Collection) (*milvuspb.InsertRequest, error)
	CollectionName() string
	WriteBackPKs(schema *entity.Schema, pks column.Column) error
}

type UpsertOption interface {
	UpsertRequest(coll *entity.Collection) (*milvuspb.UpsertRequest, error)
	CollectionName() string
}

var (
	_ UpsertOption = (*columnBasedDataOption)(nil)
	_ InsertOption = (*columnBasedDataOption)(nil)
)

// WriteConditionOp specifies the comparison operator for a conditional upsert.
type WriteConditionOp = milvuspb.WriteCondition_Op

const (
	WriteConditionOpGT  WriteConditionOp = milvuspb.WriteCondition_GT
	WriteConditionOpGTE WriteConditionOp = milvuspb.WriteCondition_GTE
)

// MissingRowPolicy specifies how a conditional upsert handles rows whose primary key
// does not exist yet.
type MissingRowPolicy = milvuspb.WriteCondition_MissingRowPolicy

const (
	InsertIfMissing MissingRowPolicy = milvuspb.WriteCondition_INSERT_IF_MISSING
	SkipIfMissing   MissingRowPolicy = milvuspb.WriteCondition_SKIP_IF_MISSING
	ErrorIfMissing  MissingRowPolicy = milvuspb.WriteCondition_ERROR_IF_MISSING
)

// WriteCondition specifies a business-version guard for conditional upsert.
// When configured, Proxy compares the incoming integer version in Field against
// the stored version using Op and writes only qualifying rows.
//
// Upgrade all serving Proxies before using a condition. Older Proxies can
// ignore the condition and perform an unconditional upsert.
// With streaming.partialUpdate.enableCAS disabled, a concurrent write can
// invalidate the version comparison before commit. Each channel commits
// independently, so a request spanning channels can partially commit.
type WriteCondition struct {
	Field     string
	Op        WriteConditionOp
	OnMissing MissingRowPolicy
}

type columnBasedDataOption struct {
	collName      string
	partitionName string
	namespace     *string
	rlsPrincipal  string
	skipRLS       bool
	columns       []column.Column
	partialUpdate bool

	// idempotencyKey is only honored by Insert. A non-empty option key overrides
	// the call's existing outgoing metadata key; with no option key, Client.Insert
	// preserves callers that set the gRPC header directly on ctx. Upsert rejects a
	// configured option key and Delete has no way to set it.
	idempotencyKey string

	// writeCondition is only honored by Upsert. Insert rejects a configured
	// writeCondition rather than silently dropping it.
	writeCondition *WriteCondition

	// deferredErr captures construction-time errors from builder helpers (e.g. WithStructArrayColumn)
	// so they surface on InsertRequest/UpsertRequest rather than panicking in the chain.
	deferredErr error

	// partialOps carries per-field FieldPartialUpdateOp directives. Keyed by
	// field name. Entries with REPLACE (or nil) are treated as no-ops and are
	// not serialized onto the wire.
	partialOps map[string]*schemapb.FieldPartialUpdateOp
}

// errIdempotencyKeyUnsupportedForDML is a sentinel marking the "idempotency key
// is only valid for Insert" rejection. Upsert matches it precisely so it does
// not swallow other parameter errors that should trigger a schema retry.
var errIdempotencyKeyUnsupportedForDML = errors.New("idempotency key is only supported for Insert")

func unsupportedDMLIdempotencyKeyError(operation string) error {
	// Keep ErrParameterInvalid for caller classification, but also mark it with
	// the sentinel so the Upsert path can match exactly via errors.Is.
	return errors.Mark(
		merr.WrapErrParameterInvalid("Insert", operation, "idempotency key is only supported for Insert"),
		errIdempotencyKeyUnsupportedForDML,
	)
}

// errWriteConditionUnsupportedForDML is a sentinel marking the "write condition
// is only valid for Upsert" rejection so Insert short-circuits schema retry.
var errWriteConditionUnsupportedForDML = errors.New("write condition is only supported for Upsert")

func unsupportedDMLWriteConditionError(operation string) error {
	return errors.Mark(
		merr.WrapErrParameterInvalid("Upsert", operation, "write condition is only supported for Upsert"),
		errWriteConditionUnsupportedForDML,
	)
}

func (opt *columnBasedDataOption) WriteBackPKs(_ *entity.Schema, _ column.Column) error {
	// column based data option need not write back pk
	return nil
}

func (opt *columnBasedDataOption) processInsertColumns(colSchema *entity.Schema, columns ...column.Column) ([]*schemapb.FieldData, int, error) {
	// setup dynamic related var
	isDynamic := colSchema.EnableDynamicField

	inputDynamicColumn := lo.FindOrElse(columns, nil, func(col column.Column) bool {
		return col.FieldData().GetIsDynamic()
	})

	// check columns and field matches
	var rowSize int
	mNameField := make(map[string]*entity.Field)
	for _, field := range colSchema.Fields {
		mNameField[field.Name] = field
	}
	mNameColumn := make(map[string]column.Column)
	var dynamicColumns []column.Column
	for _, col := range columns {
		_, dup := mNameColumn[col.Name()]
		if dup {
			return nil, 0, fmt.Errorf("duplicated column %s found", col.Name())
		}
		l := col.Len()
		if rowSize == 0 {
			rowSize = l
		} else if rowSize != l {
			return nil, 0, errors.New("column size not match")
		}
		field, has := mNameField[col.Name()]
		if !has {
			if !isDynamic {
				return nil, 0, fmt.Errorf("field %s does not exist in collection %s", col.Name(), colSchema.CollectionName)
			}
			if inputDynamicColumn != nil {
				if col == inputDynamicColumn {
					continue
				}
				return nil, 0, errors.New("cannot pass pre-composed dynamic json column with other dynamic columns")
			}
			// add to dynamic column list for further processing
			dynamicColumns = append(dynamicColumns, col)
			continue
		}
		// make non-nullable created column fit nullable field definition
		if field.Nullable {
			col.SetNullable(true)
		}
		// likewise for element-nullable struct sub-fields
		if field.DataType == entity.FieldTypeArray && field.ElementType == entity.FieldTypeStruct && field.StructSchema != nil {
			if err := column.ApplyStructSchema(col, field.StructSchema); err != nil {
				return nil, 0, err
			}
		}

		mNameColumn[col.Name()] = col
		if col.Type() != field.DataType {
			return nil, 0, fmt.Errorf("param column %s has type %s but collection field definition is %s", col.Name(), col.Type().Name(), field.DataType.Name())
		}
		if field.DataType == entity.FieldTypeFloatVector || field.DataType == entity.FieldTypeBinaryVector ||
			field.DataType == entity.FieldTypeFloat16Vector || field.DataType == entity.FieldTypeBFloat16Vector ||
			field.DataType == entity.FieldTypeInt8Vector {
			dim := 0
			switch column := col.(type) {
			case *column.ColumnFloatVector:
				dim = column.Dim()
			case *column.ColumnBinaryVector:
				dim = column.Dim()
			case *column.ColumnFloat16Vector:
				dim = column.Dim()
			case *column.ColumnBFloat16Vector:
				dim = column.Dim()
			case *column.ColumnInt8Vector:
				dim = column.Dim()
			}
			if fmt.Sprintf("%d", dim) != field.TypeParams[entity.TypeParamDim] {
				return nil, 0, fmt.Errorf("params column %s vector dim %d not match collection definition, which has dim of %s", field.Name, dim, field.TypeParams[entity.TypeParamDim])
			}
		}
	}

	// missing field shall be checked in server side
	// // check all fixed field pass value
	// for _, field := range colSchema.Fields {
	// 	_, has := mNameColumn[field.Name]
	// 	if !has &&
	// 		!field.AutoID && !field.IsDynamic {
	// 		return nil, 0, fmt.Errorf("field %s not passed", field.Name)
	// 	}
	// }

	fieldsData := make([]*schemapb.FieldData, 0, len(mNameColumn)+1)
	for _, fixedColumn := range mNameColumn {
		// make sure the field data in compact mode
		fixedColumn.CompactNullableValues()
		fieldsData = append(fieldsData, fixedColumn.FieldData())
	}
	if inputDynamicColumn != nil {
		fieldsData = append(fieldsData, inputDynamicColumn.FieldData())
	}
	if len(dynamicColumns) > 0 {
		// use empty column name here
		col, err := opt.mergeDynamicColumns("", rowSize, dynamicColumns)
		if err != nil {
			return nil, 0, err
		}
		fieldsData = append(fieldsData, col)
	}

	return fieldsData, rowSize, nil
}

func (opt *columnBasedDataOption) mergeDynamicColumns(dynamicName string, rowSize int, columns []column.Column) (*schemapb.FieldData, error) {
	values := make([][]byte, 0, rowSize)
	for i := 0; i < rowSize; i++ {
		m := make(map[string]interface{})
		for _, column := range columns {
			// range guaranteed
			m[column.Name()], _ = column.Get(i)
		}
		bs, err := json.Marshal(m)
		if err != nil {
			return nil, err
		}
		values = append(values, bs)
	}
	return &schemapb.FieldData{
		Type:      schemapb.DataType_JSON,
		FieldName: dynamicName,
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_JsonData{
					JsonData: &schemapb.JSONArray{
						Data: values,
					},
				},
			},
		},
		IsDynamic: true,
	}, nil
}

func (opt *columnBasedDataOption) WithColumns(columns ...column.Column) *columnBasedDataOption {
	opt.columns = append(opt.columns, columns...)
	return opt
}

func (opt *columnBasedDataOption) WithBoolColumn(colName string, data []bool) *columnBasedDataOption {
	column := column.NewColumnBool(colName, data)
	return opt.WithColumns(column)
}

func (opt *columnBasedDataOption) WithInt8Column(colName string, data []int8) *columnBasedDataOption {
	column := column.NewColumnInt8(colName, data)
	return opt.WithColumns(column)
}

func (opt *columnBasedDataOption) WithInt16Column(colName string, data []int16) *columnBasedDataOption {
	column := column.NewColumnInt16(colName, data)
	return opt.WithColumns(column)
}

func (opt *columnBasedDataOption) WithInt32Column(colName string, data []int32) *columnBasedDataOption {
	column := column.NewColumnInt32(colName, data)
	return opt.WithColumns(column)
}

func (opt *columnBasedDataOption) WithInt64Column(colName string, data []int64) *columnBasedDataOption {
	column := column.NewColumnInt64(colName, data)
	return opt.WithColumns(column)
}

// WithTimestamptzColumn appends a TIMESTAMPTZ column for Insert or Upsert.
// Times are normalized to UTC and truncated to microsecond precision.
func (opt *columnBasedDataOption) WithTimestamptzColumn(colName string, data []time.Time) *columnBasedDataOption {
	column := column.NewColumnTimestamptz(colName, data)
	return opt.WithColumns(column)
}

func (opt *columnBasedDataOption) WithVarcharColumn(colName string, data []string) *columnBasedDataOption {
	column := column.NewColumnVarChar(colName, data)
	return opt.WithColumns(column)
}

// WithTextColumn appends a native TEXT column to the write request.
func (opt *columnBasedDataOption) WithTextColumn(colName string, data []string) *columnBasedDataOption {
	column := column.NewColumnText(colName, data)
	return opt.WithColumns(column)
}

func (opt *columnBasedDataOption) WithFloatVectorColumn(colName string, dim int, data [][]float32) *columnBasedDataOption {
	column := column.NewColumnFloatVector(colName, dim, data)
	return opt.WithColumns(column)
}

func (opt *columnBasedDataOption) WithFloat16VectorColumn(colName string, dim int, data [][]float32) *columnBasedDataOption {
	f16v := make([][]byte, 0, len(data))
	for i := 0; i < len(data); i++ {
		f16v = append(f16v, typeutil.Float32ArrayToFloat16Bytes(data[i]))
	}
	column := column.NewColumnFloat16Vector(colName, dim, f16v)
	return opt.WithColumns(column)
}

func (opt *columnBasedDataOption) WithBFloat16VectorColumn(colName string, dim int, data [][]float32) *columnBasedDataOption {
	bf16v := make([][]byte, 0, len(data))
	for i := 0; i < len(data); i++ {
		bf16v = append(bf16v, typeutil.Float32ArrayToBFloat16Bytes(data[i]))
	}
	column := column.NewColumnBFloat16Vector(colName, dim, bf16v)
	return opt.WithColumns(column)
}

func (opt *columnBasedDataOption) WithBinaryVectorColumn(colName string, dim int, data [][]byte) *columnBasedDataOption {
	column := column.NewColumnBinaryVector(colName, dim, data)
	return opt.WithColumns(column)
}

func (opt *columnBasedDataOption) WithInt8VectorColumn(colName string, dim int, data [][]int8) *columnBasedDataOption {
	column := column.NewColumnInt8Vector(colName, dim, data)
	return opt.WithColumns(column)
}

// WithStructArrayColumn appends a struct-array column built from a row-based representation,
// inferring the per-sub-field array type from the corresponding field in `structSchema`.
//
// `rows` is a per-collection-row list; a nil entry represents a null StructArray row. Each
// non-null entry is a map keyed by sub-field name. The value for a scalar sub-field must be
// `[]<T>` (e.g. []int32, []string); the value for a vector sub-field must be
// `[][]float32` / `[][]byte` / `[][]int8` matching the vector type; the value for an Array<T>
// sub-field must be `[][]<T>`.
//
// For a nullable sub-field, a null element is a nil pointer in `[]*<T>`, a nil vector, or a nil
// inner array; a null leaf of an element-nullable Array<T> sub-field is a nil pointer in
// `[][]*<T>`. A nullable sub-field may be omitted from a row, making all its elements null.
//
// Example:
//
//	structSchema := entity.NewStructSchema().
//	    WithField(entity.NewField().WithName("clip_str").WithDataType(entity.FieldTypeVarChar).WithMaxLength(256)).
//	    WithField(entity.NewField().WithName("clip_emb").WithDataType(entity.FieldTypeFloatVector).WithDim(8))
//	rows := []map[string]any{
//	    {"clip_str": []string{"a", "b"}, "clip_emb": [][]float32{v1, v2}},
//	    {"clip_str": []string{"c"},      "clip_emb": [][]float32{v3}},
//	}
//	opt.WithStructArrayColumn("clips", structSchema, rows)
func (opt *columnBasedDataOption) WithStructArrayColumn(colName string, structSchema *entity.StructSchema, rows []map[string]any) *columnBasedDataOption {
	col, err := buildStructArrayColumn(colName, structSchema, rows)
	if err != nil {
		// Defer error reporting to InsertRequest/UpsertRequest so the builder chain stays valid.
		if opt.deferredErr == nil {
			opt.deferredErr = errors.Wrapf(err, "WithStructArrayColumn(%q)", colName)
		}
		return opt
	}
	return opt.WithColumns(col)
}

func buildStructArrayColumn(colName string, structSchema *entity.StructSchema, rows []map[string]any) (column.Column, error) {
	structCol, err := column.NewColumnStructArrayFromSchema(colName, structSchema)
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		if row == nil {
			structCol.SetNullable(true)
			break
		}
	}
	for i, row := range rows {
		if err := structCol.AppendValue(row); err != nil {
			return nil, errors.Wrapf(err, "row %d", i)
		}
	}
	return structCol, nil
}

func (opt *columnBasedDataOption) WithPartition(partitionName string) *columnBasedDataOption {
	opt.partitionName = partitionName
	return opt
}

// WithNamespace sets the collection namespace on the request.
//
// Deprecated: Collection namespace has been removed and is no longer supported by Milvus.
func (opt *columnBasedDataOption) WithNamespace(namespace string) *columnBasedDataOption {
	opt.namespace = &namespace
	return opt
}

func (opt *columnBasedDataOption) WithRLSPrincipal(principal string) *columnBasedDataOption {
	opt.rlsPrincipal = principal
	return opt
}

func (opt *columnBasedDataOption) WithSkipRLS(skip bool) *columnBasedDataOption {
	opt.skipRLS = skip
	return opt
}

func (opt *columnBasedDataOption) WithPartialUpdate(partialUpdate bool) *columnBasedDataOption {
	opt.partialUpdate = partialUpdate
	return opt
}

// WithWriteCondition attaches a business-version guard to an Upsert request.
// Presence of a condition automatically enables partial_update on the request.
// Passing nil clears any previously configured condition. Insert rejects a
// configured write condition.
func (opt *columnBasedDataOption) WithWriteCondition(condition *WriteCondition) *columnBasedDataOption {
	if condition == nil {
		opt.writeCondition = nil
		return opt
	}
	cloned := *condition
	opt.writeCondition = &cloned
	return opt
}

func (opt *columnBasedDataOption) buildWriteCondition() *milvuspb.WriteCondition {
	if opt.writeCondition == nil {
		return nil
	}
	return &milvuspb.WriteCondition{
		Field:     opt.writeCondition.Field,
		Op:        opt.writeCondition.Op,
		OnMissing: opt.writeCondition.OnMissing,
	}
}

// WithIdempotencyKey attaches an idempotency key to this insert. The key is
// scoped to exactly this logical insert: Client.Insert derives a per-call
// context carrying it as gRPC metadata, so the caller's context is never
// mutated. A non-empty option key overrides an existing idempotency-key header
// on ctx for this call; with no option key, Client.Insert preserves a header
// that the caller set directly on ctx for compatibility. Retries of the same
// request (schema-mismatch / rate-limit) reuse the key, which is exactly what
// idempotent replay needs; do NOT reuse one key across different payloads or
// collections: the server would answer the second insert with the first one's
// IDs. Insert enables idempotency when a non-empty key is supplied; without a
// key, every request is a new write. Upsert rejects a configured option key.
func (opt *columnBasedDataOption) WithIdempotencyKey(idempotencyKey string) *columnBasedDataOption {
	opt.idempotencyKey = idempotencyKey
	return opt
}

// IdempotencyKey exposes the configured key so Client.Insert can scope it onto
// the call context.
func (opt *columnBasedDataOption) IdempotencyKey() string {
	return opt.idempotencyKey
}

// WithArrayAppend declares that the Array field `fieldName` should be merged
// with ARRAY_APPEND semantics during an Upsert. The server implicitly enables
// partial_update when any non-REPLACE op is present, so callers do not need
// to also invoke WithPartialUpdate(true).
func (opt *columnBasedDataOption) WithArrayAppend(fieldName string) *columnBasedDataOption {
	return opt.WithFieldPartialOp(fieldName, schemapb.FieldPartialUpdateOp_ARRAY_APPEND)
}

// WithArrayRemove declares that the Array field `fieldName` should be merged
// with ARRAY_REMOVE semantics during an Upsert. See WithArrayAppend for the
// implicit partial_update promotion.
func (opt *columnBasedDataOption) WithArrayRemove(fieldName string) *columnBasedDataOption {
	return opt.WithFieldPartialOp(fieldName, schemapb.FieldPartialUpdateOp_ARRAY_REMOVE)
}

// WithPathReplace replaces the value selected by a request-wide relative path,
// such as "[1]", "[1][age]", or `["profile"][1]["age"]` for JSON fields.
// A missing final JSON object key is added; intermediate containers must exist.
func (opt *columnBasedDataOption) WithPathReplace(fieldName, path string) *columnBasedDataOption {
	opt.setFieldPartialUpdateOp(&schemapb.FieldPartialUpdateOp{
		FieldName: fieldName,
		Op:        schemapb.FieldPartialUpdateOp_PATH_REPLACE,
		Path:      path,
	})
	return opt
}

// WithFieldPartialOp attaches an explicit FieldPartialUpdateOp to the field
// with name `fieldName`. Intended for advanced callers; typical users should
// prefer the op-specific helpers (WithArrayAppend, WithArrayRemove).
func (opt *columnBasedDataOption) WithFieldPartialOp(fieldName string, op schemapb.FieldPartialUpdateOp_OpType) *columnBasedDataOption {
	opt.setFieldPartialUpdateOp(&schemapb.FieldPartialUpdateOp{FieldName: fieldName, Op: op})
	return opt
}

func (opt *columnBasedDataOption) setFieldPartialUpdateOp(op *schemapb.FieldPartialUpdateOp) {
	if opt.partialOps == nil {
		opt.partialOps = make(map[string]*schemapb.FieldPartialUpdateOp)
	}
	// Builder calls configure the final request; they are not themselves wire
	// operations. Preserve the existing last-write-wins behavior here and let
	// Proxy reject requests that actually contain duplicate field_ops entries.
	fieldName := op.GetFieldName()
	if op.GetOp() == schemapb.FieldPartialUpdateOp_REPLACE {
		delete(opt.partialOps, fieldName)
		return
	}
	opt.partialOps[fieldName] = op
}

// buildFieldOps materializes the recorded FieldPartialUpdateOp directives
// into a proto-ready slice. Only non-REPLACE ops are emitted — REPLACE is
// the on-wire default and emitting it would waste bytes on every upsert.
//
// The returned slice is independent of the input fieldsData; a field
// referenced by an op that was not in fieldsData is still emitted so the
// server can surface a validation error rather than silently drop the
// op. Client-side filtering would hide user typos.
func (opt *columnBasedDataOption) buildFieldOps() []*schemapb.FieldPartialUpdateOp {
	if len(opt.partialOps) == 0 {
		return nil
	}
	out := make([]*schemapb.FieldPartialUpdateOp, 0, len(opt.partialOps))
	for _, op := range opt.partialOps {
		if op.GetOp() == schemapb.FieldPartialUpdateOp_REPLACE {
			continue
		}
		out = append(out, op)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func (opt *columnBasedDataOption) CollectionName() string {
	return opt.collName
}

func (opt *columnBasedDataOption) InsertRequest(coll *entity.Collection) (*milvuspb.InsertRequest, error) {
	if opt.deferredErr != nil {
		return nil, opt.deferredErr
	}
	if opt.writeCondition != nil {
		return nil, unsupportedDMLWriteConditionError("Insert")
	}
	fieldsData, rowNum, err := opt.processInsertColumns(coll.Schema, opt.columns...)
	if err != nil {
		return nil, err
	}
	return &milvuspb.InsertRequest{
		CollectionName:  opt.collName,
		PartitionName:   opt.partitionName,
		Namespace:       opt.namespace,
		RlsPrincipal:    opt.rlsPrincipal,
		SkipRls:         opt.skipRLS,
		FieldsData:      fieldsData,
		NumRows:         uint32(rowNum),
		SchemaTimestamp: coll.UpdateTimestamp,
	}, nil
}

func (opt *columnBasedDataOption) UpsertRequest(coll *entity.Collection) (*milvuspb.UpsertRequest, error) {
	if opt.deferredErr != nil {
		return nil, opt.deferredErr
	}
	if opt.idempotencyKey != "" {
		return nil, unsupportedDMLIdempotencyKeyError("Upsert")
	}
	fieldsData, rowNum, err := opt.processInsertColumns(coll.Schema, opt.columns...)
	if err != nil {
		return nil, err
	}
	// Materialize any WithArrayAppend/WithArrayRemove/WithFieldPartialOp
	// directives into UpsertRequest.field_ops. Auto-promote partial_update
	// when any non-REPLACE op or write_condition is present.
	fieldOps := opt.buildFieldOps()
	writeCondition := opt.buildWriteCondition()
	partialUpdate := opt.partialUpdate
	if len(fieldOps) > 0 || writeCondition != nil {
		partialUpdate = true
	}
	return &milvuspb.UpsertRequest{
		CollectionName:  opt.collName,
		PartitionName:   opt.partitionName,
		Namespace:       opt.namespace,
		RlsPrincipal:    opt.rlsPrincipal,
		SkipRls:         opt.skipRLS,
		FieldsData:      fieldsData,
		NumRows:         uint32(rowNum),
		SchemaTimestamp: coll.UpdateTimestamp,
		PartialUpdate:   partialUpdate,
		FieldOps:        fieldOps,
		WriteCondition:  writeCondition,
	}, nil
}

// NewColumnBasedInsertOption creates an option for column-oriented [Client.Insert]
// and [Client.Upsert] calls on collName. Additional columns and settings can be
// chained with typed helpers such as WithInt64Column, WithVarcharColumn,
// WithFloatVectorColumn, WithColumns, WithPartition, WithPartialUpdate, and
// WithIdempotencyKey.
func NewColumnBasedInsertOption(collName string, columns ...column.Column) *columnBasedDataOption {
	return &columnBasedDataOption{
		columns:  columns,
		collName: collName,
		// leave partition name empty, using default partition
	}
}

type rowBasedDataOption struct {
	*columnBasedDataOption
	rows []any
	// keepAutoIDPk controls Insert conversion. Upsert always retains an AutoID
	// primary key because it is the lookup key.
	keepAutoIDPk bool
}

// NewRowBasedInsertOption creates an option for row-oriented [Client.Insert]
// and [Client.Upsert] calls on collName, where each element in rows is a struct
// (annotated with `milvus:"name:..."` tags) or map representing one entity.
// Chain WithPartition, WithPartialUpdate, or WithIdempotencyKey to customize
// the request.
func NewRowBasedInsertOption(collName string, rows ...any) *rowBasedDataOption {
	return &rowBasedDataOption{
		columnBasedDataOption: &columnBasedDataOption{
			collName: collName,
		},
		rows:         rows,
		keepAutoIDPk: false,
	}
}

func (opt *rowBasedDataOption) WithPartition(partitionName string) *rowBasedDataOption {
	opt.columnBasedDataOption.WithPartition(partitionName)
	return opt
}

// WithNamespace sets the collection namespace on the request.
//
// Deprecated: Collection namespace has been removed and is no longer supported by Milvus.
func (opt *rowBasedDataOption) WithNamespace(namespace string) *rowBasedDataOption {
	opt.columnBasedDataOption.WithNamespace(namespace)
	return opt
}

func (opt *rowBasedDataOption) WithRLSPrincipal(principal string) *rowBasedDataOption {
	opt.columnBasedDataOption.WithRLSPrincipal(principal)
	return opt
}

func (opt *rowBasedDataOption) WithSkipRLS(skip bool) *rowBasedDataOption {
	opt.columnBasedDataOption.WithSkipRLS(skip)
	return opt
}

func (opt *rowBasedDataOption) WithPartialUpdate(partialUpdate bool) *rowBasedDataOption {
	opt.columnBasedDataOption.WithPartialUpdate(partialUpdate)
	return opt
}

func (opt *rowBasedDataOption) WithWriteCondition(condition *WriteCondition) *rowBasedDataOption {
	opt.columnBasedDataOption.WithWriteCondition(condition)
	return opt
}

func (opt *rowBasedDataOption) WithArrayAppend(fieldName string) *rowBasedDataOption {
	opt.columnBasedDataOption.WithArrayAppend(fieldName)
	return opt
}

// WithPathReplace replaces the value selected by a request-wide relative path,
// such as "[1]", "[1][age]", or `["profile"][1]["age"]` for JSON fields.
// Use encoded JSON bytes for scalar, array and JSON null operands.
func (opt *rowBasedDataOption) WithPathReplace(fieldName, path string) *rowBasedDataOption {
	opt.columnBasedDataOption.WithPathReplace(fieldName, path)
	return opt
}

func (opt *rowBasedDataOption) WithArrayRemove(fieldName string) *rowBasedDataOption {
	opt.columnBasedDataOption.WithArrayRemove(fieldName)
	return opt
}

func (opt *rowBasedDataOption) WithFieldPartialOp(fieldName string, op schemapb.FieldPartialUpdateOp_OpType) *rowBasedDataOption {
	opt.columnBasedDataOption.WithFieldPartialOp(fieldName, op)
	return opt
}

func (opt *rowBasedDataOption) InsertRequest(coll *entity.Collection) (*milvuspb.InsertRequest, error) {
	if opt.writeCondition != nil {
		return nil, unsupportedDMLWriteConditionError("Insert")
	}
	columns, err := row.AnyToColumns(opt.rows, opt.keepAutoIDPk, coll.Schema)
	if err != nil {
		return nil, err
	}
	opt.columnBasedDataOption.columns = columns
	fieldsData, rowNum, err := opt.processInsertColumns(coll.Schema, opt.columns...)
	if err != nil {
		return nil, err
	}
	return &milvuspb.InsertRequest{
		CollectionName: opt.collName,
		PartitionName:  opt.partitionName,
		Namespace:      opt.namespace,
		RlsPrincipal:   opt.rlsPrincipal,
		SkipRls:        opt.skipRLS,
		FieldsData:     fieldsData,
		NumRows:        uint32(rowNum),
	}, nil
}

func (opt *rowBasedDataOption) UpsertRequest(coll *entity.Collection) (*milvuspb.UpsertRequest, error) {
	if opt.idempotencyKey != "" {
		return nil, unsupportedDMLIdempotencyKeyError("Upsert")
	}
	if opt.deferredErr != nil {
		return nil, opt.deferredErr
	}
	conversionSchema, err := opt.pathReplaceRowSchema(coll.Schema)
	if err != nil {
		return nil, err
	}
	// An AutoID primary key is a lookup key for Upsert. Unlike Insert, Upsert
	// must always send it so the server can distinguish an update from a
	// generated insert-on-not-found row.
	columns, err := row.AnyToColumns(opt.rows, true, conversionSchema)
	if err != nil {
		return nil, err
	}
	opt.columnBasedDataOption.columns = columns
	fieldsData, rowNum, err := opt.processInsertColumns(coll.Schema, opt.columns...)
	if err != nil {
		return nil, err
	}
	fieldOps := opt.buildFieldOps()
	writeCondition := opt.buildWriteCondition()
	partialUpdate := opt.partialUpdate
	if len(fieldOps) > 0 || writeCondition != nil {
		partialUpdate = true
	}
	return &milvuspb.UpsertRequest{
		CollectionName: opt.collName,
		PartitionName:  opt.partitionName,
		Namespace:      opt.namespace,
		RlsPrincipal:   opt.rlsPrincipal,
		SkipRls:        opt.skipRLS,
		FieldsData:     fieldsData,
		NumRows:        uint32(rowNum),
		PartialUpdate:  partialUpdate,
		FieldOps:       fieldOps,
		WriteCondition: writeCondition,
	}, nil
}

func (opt *rowBasedDataOption) pathReplaceRowSchema(schema *entity.Schema) (*entity.Schema, error) {
	conversionSchema := schema
	for fieldIndex, field := range schema.Fields {
		op := opt.partialOps[field.Name]
		// Unknown fields and non-Struct Array fields stay server-authoritative.
		if op.GetOp() != schemapb.FieldPartialUpdateOp_PATH_REPLACE ||
			field.DataType != entity.FieldTypeArray || field.ElementType != entity.FieldTypeStruct {
			continue
		}
		mask, err := pathReplaceStructFieldMask(opt.rows, field.Name)
		if err != nil {
			return nil, errors.Wrapf(err, "PATH_REPLACE field %q", field.Name)
		}
		structSchema, err := selectPathReplaceStructSchema(field, mask)
		if err != nil {
			return nil, err
		}
		// The operand must match the object selected by the path, not narrow it.
		// Canonical path grammar remains server-authoritative.
		if strings.Count(op.GetPath(), "[") == 1 {
			if len(mask) != len(field.StructSchema.Fields) {
				return nil, errors.Newf("PATH_REPLACE field %q whole element requires all struct children", field.Name)
			}
		} else if len(mask) != 1 || !strings.HasSuffix(op.GetPath(), "["+mask[0]+"]") {
			return nil, errors.Newf("PATH_REPLACE field %q path requires exactly the selected child", field.Name)
		}
		if conversionSchema == schema {
			cloned := *schema
			cloned.Fields = slices.Clone(schema.Fields)
			conversionSchema = &cloned
		}
		clonedField := *field
		clonedField.StructSchema = structSchema
		conversionSchema.Fields[fieldIndex] = &clonedField
	}
	return conversionSchema, nil
}

func selectPathReplaceStructSchema(field *entity.Field, mask []string) (*entity.StructSchema, error) {
	if field.StructSchema == nil {
		return nil, errors.Newf("struct array field %q has no child schema", field.Name)
	}
	selected := make(map[string]struct{}, len(mask))
	for _, name := range mask {
		selected[name] = struct{}{}
	}
	result := entity.NewStructSchema()
	for _, child := range field.StructSchema.Fields {
		if _, ok := selected[child.Name]; ok {
			result.WithField(child)
			delete(selected, child.Name)
		}
	}
	for name := range selected {
		return nil, errors.Newf("struct array field %q has no child %q", field.Name, name)
	}
	return result, nil
}

func pathReplaceStructFieldMask(rows []interface{}, fieldName string) ([]string, error) {
	var expected []string
	for rowIndex, inputRow := range rows {
		fields, err := rowutil.ParseFields(reflect.ValueOf(inputRow))
		if err != nil {
			return nil, err
		}
		field, found := fields[fieldName]
		if !found {
			return nil, errors.Newf("row %d is missing struct array field %q", rowIndex, fieldName)
		}
		value := field.Value
		for value.IsValid() && (value.Kind() == reflect.Interface || value.Kind() == reflect.Ptr) {
			if value.IsNil() {
				return nil, errors.Newf(
					"row %d struct array field %q must not be null for PATH_REPLACE", rowIndex, fieldName)
			}
			value = value.Elem()
		}
		if !value.IsValid() || value.Kind() != reflect.Map || value.Type().Key().Kind() != reflect.String {
			return nil, errors.Newf(
				"row %d struct array field %q must be map[string]any, got %s", rowIndex, fieldName, value.Kind())
		}
		mask := make([]string, 0, value.Len())
		iter := value.MapRange()
		for iter.Next() {
			mask = append(mask, iter.Key().String())
		}
		sort.Strings(mask)
		if len(mask) == 0 {
			return nil, errors.Newf("row %d struct array field %q child mask must not be empty", rowIndex, fieldName)
		}
		if rowIndex == 0 {
			expected = mask
			continue
		}
		if !slices.Equal(expected, mask) {
			return nil, errors.Newf(
				"row %d struct array field %q child mask %v does not match request mask %v",
				rowIndex, fieldName, mask, expected)
		}
	}
	return expected, nil
}

func (opt *rowBasedDataOption) WriteBackPKs(sch *entity.Schema, pks column.Column) error {
	pkField := sch.PKField()
	// not auto id, return
	if pkField == nil || !pkField.AutoID {
		return nil
	}
	if len(opt.rows) != pks.Len() {
		return errors.New("input row count is not equal to result pk length")
	}

	for i, r := range opt.rows {
		// index range checked
		v, _ := pks.Get(i)
		err := row.SetField(r, pkField.Name, v)
		if err != nil {
			return err
		}
	}

	return nil
}

func (opt *rowBasedDataOption) WithKeepAutoIDPk(keepPk bool) *rowBasedDataOption {
	opt.keepAutoIDPk = keepPk
	return opt
}

// WithIdempotencyKey attaches an idempotency key to this insert; see
// (*columnBasedDataOption).WithIdempotencyKey for the exact-one-logical-insert
// contract.
func (opt *rowBasedDataOption) WithIdempotencyKey(idempotencyKey string) *rowBasedDataOption {
	opt.columnBasedDataOption.WithIdempotencyKey(idempotencyKey)
	return opt
}

type DeleteOption interface {
	Request() (*milvuspb.DeleteRequest, error)
}

type deleteOption struct {
	collectionName string
	partitionName  string
	namespace      *string
	rlsPrincipal   string
	skipRLS        bool
	expr           string
	templateParams map[string]any
}

func (opt *deleteOption) Request() (*milvuspb.DeleteRequest, error) {
	req := &milvuspb.DeleteRequest{
		CollectionName: opt.collectionName,
		PartitionName:  opt.partitionName,
		Namespace:      opt.namespace,
		RlsPrincipal:   opt.rlsPrincipal,
		SkipRls:        opt.skipRLS,
		Expr:           opt.expr,
	}
	req.ExprTemplateValues = make(map[string]*schemapb.TemplateValue, len(opt.templateParams))
	for key, value := range opt.templateParams {
		tmplVal, err := any2TmplValue(value)
		if err != nil {
			return req, errors.Wrapf(err, "invalid delete expression template parameter %q", key)
		}
		req.ExprTemplateValues[key] = tmplVal
	}
	return req, nil
}

func (opt *deleteOption) WithExpr(expr string) *deleteOption {
	opt.expr = expr
	return opt
}

// WithTemplateParam binds an expression-template value for delete. Slice and
// blob values are not copied; do not mutate them until Client.Delete returns.
func (opt *deleteOption) WithTemplateParam(key string, val any) *deleteOption {
	if opt.templateParams == nil {
		opt.templateParams = make(map[string]any)
	}
	opt.templateParams[key] = val
	return opt
}

func (opt *deleteOption) WithInt64IDs(fieldName string, ids []int64) *deleteOption {
	opt.expr = fmt.Sprintf("%s in %s", fieldName, strings.Join(strings.Fields(fmt.Sprint(ids)), ","))
	return opt
}

func (opt *deleteOption) WithStringIDs(fieldName string, ids []string) *deleteOption {
	opt.expr = fmt.Sprintf("%s in [%s]", fieldName, strings.Join(lo.Map(ids, func(id string, _ int) string { return fmt.Sprintf("\"%s\"", id) }), ","))
	return opt
}

func (opt *deleteOption) WithPartition(partitionName string) *deleteOption {
	opt.partitionName = partitionName
	return opt
}

// WithNamespace sets the collection namespace on the request.
//
// Deprecated: Collection namespace has been removed and is no longer supported by Milvus.
func (opt *deleteOption) WithNamespace(namespace string) *deleteOption {
	opt.namespace = &namespace
	return opt
}

func (opt *deleteOption) WithRLSPrincipal(principal string) *deleteOption {
	opt.rlsPrincipal = principal
	return opt
}

func (opt *deleteOption) WithSkipRLS(skip bool) *deleteOption {
	opt.skipRLS = skip
	return opt
}

// NewDeleteOption creates an option for [Client.Delete] on collectionName.
// Specify targets by chaining WithInt64IDs, WithStringIDs, or WithExpr
// (optionally with WithTemplateParam, WithPartition, or WithRLSPrincipal).
func NewDeleteOption(collectionName string) *deleteOption {
	return &deleteOption{
		collectionName: collectionName,
		templateParams: make(map[string]any),
	}
}
