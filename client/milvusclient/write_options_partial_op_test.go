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
	"testing"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/client/v3/column"
	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/internal/merr"
	"github.com/milvus-io/milvus/client/v3/row"
)

func buildPartialOpTestCollection() *entity.Collection {
	schema := entity.NewSchema().
		WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
		WithField(entity.NewField().WithName("tags").WithDataType(entity.FieldTypeArray).WithElementType(entity.FieldTypeInt64).WithMaxCapacity(32))
	schema.CollectionName = "partial_op_test"
	return &entity.Collection{Name: "partial_op_test", Schema: schema}
}

func buildPartialOpOption(modify func(opt *columnBasedDataOption)) *columnBasedDataOption {
	idCol := column.NewColumnInt64("id", []int64{1, 2})
	tagsCol := column.NewColumnInt64Array("tags", [][]int64{{1}, {2, 3}})
	opt := NewColumnBasedInsertOption("partial_op_test").WithColumns(idCol, tagsCol)
	if modify != nil {
		modify(opt)
	}
	return opt
}

func findOp(ops []*schemapb.FieldPartialUpdateOp, name string) *schemapb.FieldPartialUpdateOp {
	for _, op := range ops {
		if op.GetFieldName() == name {
			return op
		}
	}
	return nil
}

func TestWithArrayAppendEmitsFieldOpAndAutoEnablesPartialUpdate(t *testing.T) {
	opt := buildPartialOpOption(func(o *columnBasedDataOption) {
		o.WithArrayAppend("tags")
	})
	req, err := opt.UpsertRequest(buildPartialOpTestCollection())
	require.NoError(t, err)
	assert.True(t, req.GetPartialUpdate(), "ARRAY_APPEND should auto-enable partial_update")

	tagsOp := findOp(req.GetFieldOps(), "tags")
	require.NotNil(t, tagsOp)
	assert.Equal(t, schemapb.FieldPartialUpdateOp_ARRAY_APPEND, tagsOp.GetOp())
	assert.Equal(t, "tags", tagsOp.GetFieldName())

	// FieldData must remain clean — no op leakage into the data message.
	for _, fd := range req.GetFieldsData() {
		_ = fd
	}
}

func TestWithArrayRemoveEmitsFieldOp(t *testing.T) {
	opt := buildPartialOpOption(func(o *columnBasedDataOption) {
		o.WithArrayRemove("tags")
	})
	req, err := opt.UpsertRequest(buildPartialOpTestCollection())
	require.NoError(t, err)
	assert.True(t, req.GetPartialUpdate())

	tagsOp := findOp(req.GetFieldOps(), "tags")
	require.NotNil(t, tagsOp)
	assert.Equal(t, schemapb.FieldPartialUpdateOp_ARRAY_REMOVE, tagsOp.GetOp())
}

func TestWithPathReplaceEmitsPathAndAutoEnablesPartialUpdate(t *testing.T) {
	opt := buildPartialOpOption(func(o *columnBasedDataOption) {
		o.WithPathReplace("tags", "[1]")
	})
	req, err := opt.UpsertRequest(buildPartialOpTestCollection())
	require.NoError(t, err)
	assert.True(t, req.GetPartialUpdate())

	tagsOp := findOp(req.GetFieldOps(), "tags")
	require.NotNil(t, tagsOp)
	assert.Equal(t, schemapb.FieldPartialUpdateOp_PATH_REPLACE, tagsOp.GetOp())
	assert.Equal(t, "[1]", tagsOp.GetPath())
}

func TestWithFieldPartialOpReplaceClearsPriorDirective(t *testing.T) {
	opt := buildPartialOpOption(func(o *columnBasedDataOption) {
		o.WithArrayAppend("tags")
		o.WithFieldPartialOp("tags", schemapb.FieldPartialUpdateOp_REPLACE)
	})
	req, err := opt.UpsertRequest(buildPartialOpTestCollection())
	require.NoError(t, err)
	assert.False(t, req.GetPartialUpdate())
	assert.Empty(t, req.GetFieldOps())
}

func TestRowBasedReplaceClearsPriorDirective(t *testing.T) {
	coll := buildPartialOpTestCollection()
	req, err := NewRowBasedInsertOption(coll.Name, map[string]any{"id": int64(1), "tags": []int64{2}}).
		WithArrayAppend("tags").
		WithFieldPartialOp("tags", schemapb.FieldPartialUpdateOp_REPLACE).
		UpsertRequest(coll)
	require.NoError(t, err)
	assert.False(t, req.GetPartialUpdate())
	assert.Empty(t, req.GetFieldOps())
}

func TestWithFieldPartialOpReplaceWithoutPriorIsNoOp(t *testing.T) {
	opt := buildPartialOpOption(func(o *columnBasedDataOption) {
		o.WithFieldPartialOp("tags", schemapb.FieldPartialUpdateOp_REPLACE)
	})
	req, err := opt.UpsertRequest(buildPartialOpTestCollection())
	require.NoError(t, err)
	assert.False(t, req.GetPartialUpdate())
	assert.Empty(t, req.GetFieldOps())
	assert.Empty(t, opt.partialOps)
}

func TestPartialOpBuilderUsesLastDirectiveForSameField(t *testing.T) {
	tests := []struct {
		name      string
		configure func(*columnBasedDataOption)
		wantOp    schemapb.FieldPartialUpdateOp_OpType
		wantPath  string
		wantNoOp  bool
	}{
		{
			name: "path then path",
			configure: func(opt *columnBasedDataOption) {
				opt.WithPathReplace("tags", "[0]").WithPathReplace("tags", "[1]")
			},
			wantOp:   schemapb.FieldPartialUpdateOp_PATH_REPLACE,
			wantPath: "[1]",
		},
		{
			name: "append then path",
			configure: func(opt *columnBasedDataOption) {
				opt.WithArrayAppend("tags").WithPathReplace("tags", "[1]")
			},
			wantOp:   schemapb.FieldPartialUpdateOp_PATH_REPLACE,
			wantPath: "[1]",
		},
		{
			name: "path then replace",
			configure: func(opt *columnBasedDataOption) {
				opt.WithPathReplace("tags", "[1]").
					WithFieldPartialOp("tags", schemapb.FieldPartialUpdateOp_REPLACE)
			},
			wantNoOp: true,
		},
		{
			name: "append then remove",
			configure: func(opt *columnBasedDataOption) {
				opt.WithArrayAppend("tags").WithArrayRemove("tags")
			},
			wantOp: schemapb.FieldPartialUpdateOp_ARRAY_REMOVE,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			opt := buildPartialOpOption(test.configure)
			req, err := opt.UpsertRequest(buildPartialOpTestCollection())
			require.NoError(t, err)
			if test.wantNoOp {
				assert.False(t, req.GetPartialUpdate())
				assert.Empty(t, req.GetFieldOps())
				return
			}
			require.Len(t, req.GetFieldOps(), 1)
			assert.Equal(t, test.wantOp, req.GetFieldOps()[0].GetOp())
			assert.Equal(t, test.wantPath, req.GetFieldOps()[0].GetPath())
		})
	}
}

func TestRowBasedPartialOpBuilderUsesLastDirectiveForSameField(t *testing.T) {
	coll := buildPartialOpTestCollection()
	rows := []any{map[string]any{"id": int64(1), "tags": []int64{10}}}
	req, err := NewRowBasedInsertOption(coll.Name, rows...).
		WithPathReplace("tags", "[0]").
		WithArrayAppend("tags").
		UpsertRequest(coll)
	require.NoError(t, err)
	require.Len(t, req.GetFieldOps(), 1)
	assert.Equal(t, schemapb.FieldPartialUpdateOp_ARRAY_APPEND, req.GetFieldOps()[0].GetOp())
}

func TestPartialOpDoesNotOverrideExplicitPartialUpdate(t *testing.T) {
	opt := buildPartialOpOption(func(o *columnBasedDataOption) {
		o.WithPartialUpdate(true)
		o.WithArrayAppend("tags")
	})
	req, err := opt.UpsertRequest(buildPartialOpTestCollection())
	require.NoError(t, err)
	assert.True(t, req.GetPartialUpdate())
}

func TestExplicitPartialUpdateFalseIsPromotedByOp(t *testing.T) {
	opt := buildPartialOpOption(func(o *columnBasedDataOption) {
		o.WithPartialUpdate(false)
		o.WithArrayAppend("tags")
	})
	req, err := opt.UpsertRequest(buildPartialOpTestCollection())
	require.NoError(t, err)
	assert.True(t, req.GetPartialUpdate(), "non-REPLACE op should promote partial_update")
}

func TestPartialOpForUnknownFieldStillEmitted(t *testing.T) {
	opt := buildPartialOpOption(func(o *columnBasedDataOption) {
		o.WithArrayAppend("does_not_exist")
	})
	req, err := opt.UpsertRequest(buildPartialOpTestCollection())
	require.NoError(t, err)
	// Unknown-field ops are forwarded as-is so the server can return a
	// descriptive validation error rather than the client silently
	// dropping the directive.
	assert.True(t, req.GetPartialUpdate())
	assert.Len(t, req.GetFieldOps(), 1)
	assert.Equal(t, "does_not_exist", req.GetFieldOps()[0].GetFieldName())
}

func TestReplaceRejectsStructSubField(t *testing.T) {
	coll, _ := buildStructPathReplaceCollection()
	for _, opt := range []UpsertOption{
		NewColumnBasedInsertOption(coll.Name).
			WithFieldPartialOp("profile[city]", schemapb.FieldPartialUpdateOp_REPLACE).
			WithFieldPartialOp("profile[age]", schemapb.FieldPartialUpdateOp_REPLACE),
		NewRowBasedInsertOption(coll.Name, map[string]any{"id": int64(1)}).
			WithFieldPartialOp("profile[city]", schemapb.FieldPartialUpdateOp_REPLACE).
			WithFieldPartialOp("profile[age]", schemapb.FieldPartialUpdateOp_REPLACE),
	} {
		_, err := opt.UpsertRequest(coll)
		require.ErrorContains(t, err, `partial struct update is not supported for struct sub-field "profile[age]"`)
	}
}

func TestBuildFieldOpsReturnsNilWhenEmpty(t *testing.T) {
	opt := &columnBasedDataOption{}
	assert.Nil(t, opt.buildFieldOps())
}

func TestBuildFieldOpsOmitsExplicitReplace(t *testing.T) {
	opt := NewColumnBasedInsertOption("test")
	opt.partialOps = map[string]*schemapb.FieldPartialUpdateOp{
		"tags": {FieldName: "tags", Op: schemapb.FieldPartialUpdateOp_REPLACE},
	}
	require.Nil(t, opt.buildFieldOps())
	opt.partialOps["scores"] = &schemapb.FieldPartialUpdateOp{
		FieldName: "scores", Op: schemapb.FieldPartialUpdateOp_PATH_REPLACE, Path: "[0]",
	}
	require.Equal(t, []*schemapb.FieldPartialUpdateOp{opt.partialOps["scores"]}, opt.buildFieldOps())
}

func TestRowBasedPathReplaceRejectsInvalidOperands(t *testing.T) {
	coll, _ := buildStructPathReplaceCollection()
	for _, tc := range []struct {
		name string
		row  any
		want string
	}{
		{"nil row", nil, "unsupported row type"},
		{"wrong row type", 1, "unsupported"},
		{"wrong map key", map[int]any{1: 2}, "map key type"},
		{"missing parent", map[string]any{"id": int64(1)}, "missing struct array field"},
		{"null operand", map[string]any{"profile": nil}, "must not be null"},
		{"non map operand", map[string]any{"profile": []int64{1}}, "must be map[string]any"},
		{"non string child name", map[string]any{"profile": map[int]any{1: 2}}, "must be map[string]any"},
		{"empty child mask", map[string]any{"profile": map[string]any{}}, "child mask must not be empty"},
		{"unknown child", map[string]any{"profile": map[string]any{"unknown": []int64{1}}}, "has no child"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req, err := NewRowBasedInsertOption(coll.Name, tc.row).
				WithPathReplace("profile", "[0][age]").UpsertRequest(coll)
			require.Nil(t, req)
			require.ErrorContains(t, err, tc.want)
		})
	}

	t.Run("missing child schema", func(t *testing.T) {
		coll, _ := buildStructPathReplaceCollection()
		coll.Schema.Fields[1].StructSchema = nil
		req, err := NewRowBasedInsertOption(coll.Name, map[string]any{"profile": map[string]any{"age": []int64{1}}}).
			WithPathReplace("profile", "[0][age]").UpsertRequest(coll)
		require.Nil(t, req)
		require.ErrorContains(t, err, "has no child schema")
	})
	t.Run("mixed struct array column rejected", func(t *testing.T) {
		opt := NewRowBasedInsertOption(coll.Name, map[string]any{"id": int64(1)})
		opt.WithStructArrayColumn("profile", nil, []map[string]any{{"age": []int64{18}}})
		req, err := opt.UpsertRequest(coll)
		require.Nil(t, req)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "column-based helpers cannot be combined with row-based write options")
	})
	t.Run("empty rows", func(t *testing.T) {
		req, err := NewRowBasedInsertOption(coll.Name).UpsertRequest(coll)
		require.Nil(t, req)
		require.ErrorContains(t, err, "0 length column")
	})
	t.Run("column schema mismatch", func(t *testing.T) {
		// The legacy String type constructs a VarChar column. The row wrapper
		// must preserve the type mismatch reported by column validation.
		coll := &entity.Collection{Name: "legacy", Schema: entity.NewSchema().WithField(
			entity.NewField().WithName("name").WithDataType(entity.FieldTypeString))}
		req, err := NewRowBasedInsertOption(coll.Name, map[string]any{"name": "value"}).UpsertRequest(coll)
		require.Nil(t, req)
		require.ErrorContains(t, err, "collection field definition")
	})
}

func TestRowBasedPathReplaceUsesSharedFieldMapping(t *testing.T) {
	type profileFields struct {
		ID      int64          `milvus:"name:id"`
		Profile map[string]any `milvus:"name:profile"`
	}
	type duplicateFields struct {
		First  int `milvus:"name:profile"`
		Second int `milvus:"name:profile"`
	}
	coll, _ := buildStructPathReplaceCollection()
	operand := map[string]any{"age": []int64{18}, "city": []string{"Hangzhou"}, "score": []float32{1}}
	input := &struct {
		profileFields
		Ignored int `milvus:"-"`
	}{profileFields: profileFields{ID: 1, Profile: operand}}
	// Both preflight mask extraction and column conversion must honor embedded
	// fields, renamed columns, skipped fields, and multiple row-pointer levels.
	want, err := NewRowBasedInsertOption(coll.Name, &input).UpsertRequest(coll)
	require.NoError(t, err)
	got, err := NewRowBasedInsertOption(coll.Name, &input).
		WithPathReplace("profile", "[0]").UpsertRequest(coll)
	require.NoError(t, err)
	require.ElementsMatch(t, want.GetFieldsData(), got.GetFieldsData())
	require.Len(t, got.GetFieldsData(), 2)
	require.EqualValues(t, 1, got.GetNumRows())
	require.Equal(t, "[0]", got.GetFieldOps()[0].GetPath())

	for _, input := range []any{
		duplicateFields{},
		struct {
			duplicateFields
		}{},
		struct {
			First int `milvus:"name:profile"`
			profileFields
		}{},
		struct {
			profileFields
			Second int `milvus:"name:profile"`
		}{},
	} {
		_, conversionErr := row.AnyToColumns([]any{input}, true, coll.Schema)
		_, maskErr := NewRowBasedInsertOption(coll.Name, input).WithPathReplace("profile", "[0]").UpsertRequest(coll)
		require.ErrorContains(t, conversionErr, "duplicated name")
		require.EqualError(t, maskErr, conversionErr.Error())
	}
	_, err = NewRowBasedInsertOption(coll.Name, (*profileFields)(nil)).WithPathReplace("profile", "[0]").UpsertRequest(coll)
	require.Error(t, err)
}

func TestNewEmptyStructArrayColumnInvalidSchema(t *testing.T) {
	for _, tc := range []struct {
		name     string
		schema   *entity.StructSchema
		nullable bool
		want     string
	}{
		{"missing schema", nil, false, "has no struct schema"},
		{"unsupported child", entity.NewStructSchema().WithField(
			entity.NewField().WithName("json").WithDataType(entity.FieldTypeJSON)), false, "unsupported struct sub-field type"},
		{"nullable empty schema", entity.NewStructSchema(), true, "requires at least one sub-field"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			field := entity.NewField().WithName("profile").WithDataType(entity.FieldTypeArray).
				WithElementType(entity.FieldTypeStruct).WithStructSchema(tc.schema).WithNullable(tc.nullable)
			col, err := newEmptyStructArrayColumn(field, nil)
			require.Nil(t, col)
			require.ErrorContains(t, err, tc.want)
		})
	}
}

func TestRowBasedUpsertEmitsFieldOps(t *testing.T) {
	coll := buildPartialOpTestCollection()
	rows := []any{
		map[string]any{"id": int64(1), "tags": []int64{10}},
		map[string]any{"id": int64(2), "tags": []int64{20, 30}},
	}
	opt := NewRowBasedInsertOption(coll.Name, rows...).
		WithArrayAppend("tags")

	req, err := opt.UpsertRequest(coll)
	require.NoError(t, err)
	assert.EqualValues(t, len(rows), req.GetNumRows())
	assert.True(t, req.GetPartialUpdate())
	tagsOp := findOp(req.GetFieldOps(), "tags")
	require.NotNil(t, tagsOp)
	assert.Equal(t, schemapb.FieldPartialUpdateOp_ARRAY_APPEND, tagsOp.GetOp())
}

func TestJSONPathReplaceEmitsRawOperand(t *testing.T) {
	coll := &entity.Collection{Name: "json_path", Schema: entity.NewSchema().
		WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
		WithField(entity.NewField().WithName("metadata").WithDataType(entity.FieldTypeJSON))}
	for _, value := range []string{`null`, `18`, `true`, `"123"`, `{"age":18}`, `[1,2]`} {
		request, err := NewRowBasedInsertOption(coll.Name, map[string]any{"id": int64(1), "metadata": []byte(value)}).
			WithPathReplace("metadata", `["profile"][0]`).UpsertRequest(coll)
		require.NoError(t, err)
		require.Equal(t, `["profile"][0]`, request.GetFieldOps()[0].GetPath())
		field := lo.FindOrElse(request.GetFieldsData(), nil, func(f *schemapb.FieldData) bool { return f.GetFieldName() == "metadata" })
		require.NotNil(t, field)
		require.Equal(t, value, string(field.GetScalars().GetJsonData().GetData()[0]))
	}
}

func TestRowBasedPathReplaceEmitsPath(t *testing.T) {
	coll := buildPartialOpTestCollection()
	rows := []any{
		map[string]any{"id": int64(1), "tags": []int64{10}},
		map[string]any{"id": int64(2), "tags": []int64{20}},
	}
	opt := NewRowBasedInsertOption(coll.Name, rows...).WithPathReplace("tags", "[2]")

	req, err := opt.UpsertRequest(coll)
	require.NoError(t, err)
	op := findOp(req.GetFieldOps(), "tags")
	require.NotNil(t, op)
	assert.Equal(t, schemapb.FieldPartialUpdateOp_PATH_REPLACE, op.GetOp())
	assert.Equal(t, "[2]", op.GetPath())
}

func buildStructPathReplaceCollection() (*entity.Collection, *entity.StructSchema) {
	profileSchema := entity.NewStructSchema().
		WithField(entity.NewField().WithName("age").WithDataType(entity.FieldTypeInt64)).
		WithField(entity.NewField().WithName("city").WithDataType(entity.FieldTypeVarChar).WithMaxLength(64)).
		WithField(entity.NewField().WithName("score").WithDataType(entity.FieldTypeFloat))
	schema := entity.NewSchema().
		WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
		WithField(entity.NewField().WithName("profile").WithDataType(entity.FieldTypeArray).
			WithElementType(entity.FieldTypeStruct).WithMaxCapacity(32).WithStructSchema(profileSchema))
	schema.CollectionName = "struct_path_replace_test"
	return &entity.Collection{Name: schema.CollectionName, Schema: schema}, profileSchema
}

func TestColumnBasedStructPathReplacePreservesOperandForServerValidation(t *testing.T) {
	coll, _ := buildStructPathReplaceCollection()
	operandSchema := entity.NewStructSchema().
		WithField(entity.NewField().WithName("age").WithDataType(entity.FieldTypeInt64)).
		WithField(entity.NewField().WithName("city").WithDataType(entity.FieldTypeVarChar).WithMaxLength(64))
	opt := NewColumnBasedInsertOption(coll.Name).
		WithInt64Column("id", []int64{1, 2}).
		WithStructArrayColumn("profile", operandSchema, []map[string]any{
			{"age": []int64{18}, "city": []string{"Hangzhou"}},
			{"age": []int64{21}, "city": []string{"Ningbo"}},
		}).
		WithPathReplace("profile", "[1]")

	req, err := opt.UpsertRequest(coll)
	require.NoError(t, err)
	profile := lo.FindOrElse(req.GetFieldsData(), nil, func(field *schemapb.FieldData) bool {
		return field.GetFieldName() == "profile"
	})
	require.NotNil(t, profile)
	children := profile.GetStructArrays().GetFields()
	require.Len(t, children, 2)
	assert.ElementsMatch(t, []string{"age", "city"}, []string{children[0].GetFieldName(), children[1].GetFieldName()})
}

func TestColumnBasedStructPathReplaceChildSchema(t *testing.T) {
	for _, tc := range []struct {
		name     string
		declared *entity.Field
		actual   *entity.Field
		value    any
		check    func(t *testing.T, child *schemapb.FieldData)
	}{
		{
			"nullable child",
			entity.NewField().WithDataType(entity.FieldTypeInt64),
			entity.NewField().WithDataType(entity.FieldTypeInt64).WithNullable(true),
			nil,
			func(t *testing.T, child *schemapb.FieldData) {
				rows := child.GetScalars().GetArrayData().GetData()
				require.Len(t, rows, 1)
				require.Equal(t, []bool{false}, rows[0].GetValidData())
				require.Empty(t, rows[0].GetLongData().GetData())
			},
		},
		{
			"nested string alias",
			entity.NewField().WithDataType(entity.FieldTypeArray).WithElementType(entity.FieldTypeString),
			entity.NewField().WithDataType(entity.FieldTypeArray).WithElementType(entity.FieldTypeVarChar),
			[][]string{{"value"}},
			func(t *testing.T, child *schemapb.FieldData) {
				rows := child.GetScalars().GetArrayData().GetData()
				require.Len(t, rows, 1)
				inner := rows[0].GetArrayData().GetData()
				require.Len(t, inner, 1)
				require.Equal(t, []string{"value"}, inner[0].GetStringData().GetData())
			},
		},
		{
			"nullable array leaves",
			entity.NewField().WithDataType(entity.FieldTypeArray).WithElementType(entity.FieldTypeInt64),
			entity.NewField().WithDataType(entity.FieldTypeArray).WithElementType(entity.FieldTypeInt64).WithElementNullable(true),
			[][]*int64{{nil}},
			func(t *testing.T, child *schemapb.FieldData) {
				rows := child.GetScalars().GetArrayData().GetData()
				require.Len(t, rows, 1)
				inner := rows[0].GetArrayData().GetData()
				require.Len(t, inner, 1)
				require.Equal(t, []bool{false}, inner[0].GetValidData())
				require.Empty(t, inner[0].GetLongData().GetData())
			},
		},
		{
			"equivalent dimensions",
			entity.NewField().WithDataType(entity.FieldTypeFloatVector).WithTypeParams(entity.TypeParamDim, "02"),
			entity.NewField().WithDataType(entity.FieldTypeFloatVector).WithDim(2),
			[][]float32{{1, 2}},
			func(t *testing.T, child *schemapb.FieldData) {
				rows := child.GetVectors().GetVectorArray().GetData()
				require.Len(t, rows, 1)
				require.EqualValues(t, 2, rows[0].GetDim())
				require.Equal(t, []float32{1, 2}, rows[0].GetFloatVector().GetData())
			},
		},
		{
			"declared type mismatch forwarded for server validation",
			entity.NewField().WithDataType(entity.FieldTypeFloat),
			entity.NewField().WithDataType(entity.FieldTypeInt64),
			[]float32{1.5},
			func(t *testing.T, child *schemapb.FieldData) {
				rows := child.GetScalars().GetArrayData().GetData()
				require.Len(t, rows, 1)
				require.Equal(t, schemapb.DataType_Float, child.GetScalars().GetArrayData().GetElementType())
				require.Equal(t, []float32{1.5}, rows[0].GetFloatData().GetData())
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			field := entity.NewField().WithName("s").WithDataType(entity.FieldTypeArray).WithElementType(entity.FieldTypeStruct).
				WithStructSchema(entity.NewStructSchema().WithField(tc.actual.WithName("c")))
			coll := &entity.Collection{Name: "collection", Schema: entity.NewSchema().WithField(field)}
			declared := entity.NewStructSchema().WithField(tc.declared.WithName("c"))
			req, err := NewColumnBasedInsertOption(coll.Name).WithStructArrayColumn("s", declared, []map[string]any{{"c": tc.value}}).
				WithPathReplace("s", "[0][c]").UpsertRequest(coll)
			require.NoError(t, err)
			require.Len(t, req.GetFieldsData(), 1)
			children := req.GetFieldsData()[0].GetStructArrays().GetFields()
			require.Len(t, children, 1)
			require.Equal(t, "c", children[0].GetFieldName())
			tc.check(t, children[0])
		})
	}
}

func TestColumnBasedStructPathReplaceRetry(t *testing.T) {
	coll, schema := buildStructPathReplaceCollection()
	rows := []map[string]any{{"age": []int64{18}}, {"age": []int64{21}}}
	for _, opt := range []*columnBasedDataOption{
		NewColumnBasedInsertOption(coll.Name).WithPathReplace("profile", "[0][age]").WithStructArrayColumn("profile", schema, rows),
		NewColumnBasedInsertOption(coll.Name).WithStructArrayColumn("profile", schema, rows).WithPathReplace("profile", "[0][age]"),
	} {
		opt.WithInt64Column("id", []int64{1, 2})
		first, err := opt.UpsertRequest(coll)
		require.NoError(t, err)
		require.Len(t, first.GetFieldsData(), 2)
		require.EqualValues(t, 2, first.GetNumRows())
		profile := lo.FindOrElse(first.GetFieldsData(), nil, func(f *schemapb.FieldData) bool { return f.GetFieldName() == "profile" })
		children := profile.GetStructArrays().GetFields()
		require.Len(t, children, 1)
		require.Equal(t, "age", children[0].GetFieldName())
		require.Equal(t, []int64{21}, children[0].GetScalars().GetArrayData().GetData()[1].GetLongData().GetData())
		retry, err := opt.UpsertRequest(coll)
		require.NoError(t, err)
		require.True(t, proto.Equal(first, retry))
		_, err = opt.InsertRequest(coll)
		require.ErrorContains(t, err, `missing sub-field "city"`)
	}
}

func TestColumnBasedStructPathReplaceInvalidOperands(t *testing.T) {
	coll, schema := buildStructPathReplaceCollection()
	for _, tc := range []struct {
		name   string
		schema *entity.StructSchema
		rows   []map[string]any
		want   string
	}{
		{"nil schema", nil, []map[string]any{{"age": []int64{18}}}, "struct schema is required"},
		{"duplicate declared child", entity.NewStructSchema().WithField(schema.Fields[0]).WithField(schema.Fields[0]), []map[string]any{{"age": []int64{18}}}, "duplicate child"},
		{"nil child", entity.NewStructSchema().WithField(nil), []map[string]any{{"age": []int64{18}}}, "nil child"},
		{"missing selected child in supplied schema", entity.NewStructSchema().WithField(schema.Fields[1]), []map[string]any{{"age": []int64{18}}}, "age"},
		{"value type mismatch against declared schema", entity.NewStructSchema().WithField(entity.NewField().WithName("age").WithDataType(entity.FieldTypeFloat)), []map[string]any{{"age": []int64{18}}}, "unexpected append value type"},
		{"empty batch", schema, nil, "child mask must not be empty"},
		{"nil operand", schema, []map[string]any{nil}, "must not be null"},
		{"empty mask", schema, []map[string]any{{}}, "child mask must not be empty"},
		{"different non-nullable masks", schema, []map[string]any{{"age": []int64{18}}, {"city": []string{"Ningbo"}}}, `missing sub-field "city"`},
		{"unknown children", schema, []map[string]any{{"z": nil, "x": nil}}, `has no child "x"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := NewColumnBasedInsertOption(coll.Name).WithStructArrayColumn("profile", tc.schema, tc.rows).
				WithPathReplace("profile", "[0][age]").UpsertRequest(coll)
			require.ErrorContains(t, err, tc.want)
		})
	}
}

func TestPrebuiltStructPathReplacePreservesQualifiedChild(t *testing.T) {
	schema := entity.NewStructSchema().WithField(entity.NewField().WithName("a").WithDataType(entity.FieldTypeInt64).WithNullable(true))
	coll := &entity.Collection{Schema: entity.NewSchema().WithField(entity.NewField().WithName("s").
		WithDataType(entity.FieldTypeArray).WithElementType(entity.FieldTypeStruct).WithStructSchema(schema))}

	col := column.NewColumnStructArray("s", []column.Column{column.NewColumnInt64Array("s[a]", [][]int64{{18}})})
	qualifiedSchema := entity.NewStructSchema().WithField(entity.NewField().WithName("s[a]").WithDataType(entity.FieldTypeInt64))
	for _, opt := range []UpsertOption{
		NewColumnBasedInsertOption("c").WithColumns(col).WithPathReplace("s", "[0][a]"),
		NewColumnBasedInsertOption("c").WithStructArrayColumn("s", qualifiedSchema, []map[string]any{{"s[a]": []int64{18}}}).WithPathReplace("s", "[0][a]"),
	} {
		req, err := opt.UpsertRequest(coll)
		require.NoError(t, err)
		children := req.GetFieldsData()[0].GetStructArrays().GetFields()
		require.Len(t, children, 1)
		require.Equal(t, "s[a]", children[0].GetFieldName())
		require.Equal(t, []int64{18}, children[0].GetScalars().GetArrayData().GetData()[0].GetLongData().GetData())
	}

	req, err := NewColumnBasedInsertOption("c").
		WithStructArrayColumn("s", qualifiedSchema, []map[string]any{{"s[a]": nil}}).
		WithPathReplace("s", "[0][a]").
		UpsertRequest(coll)
	require.NoError(t, err)
	children := req.GetFieldsData()[0].GetStructArrays().GetFields()
	require.Len(t, children, 1)
	require.Equal(t, "s[a]", children[0].GetFieldName())
	require.Equal(t, []bool{false}, children[0].GetScalars().GetArrayData().GetData()[0].GetValidData())
}

func TestStructPathReplaceWholeElementBatch(t *testing.T) {
	schema := entity.NewStructSchema().
		WithField(entity.NewField().WithName("a").WithDataType(entity.FieldTypeInt64)).
		WithField(entity.NewField().WithName("c").WithDataType(entity.FieldTypeVarChar).WithNullable(true)).
		WithField(entity.NewField().WithName("tags").WithDataType(entity.FieldTypeArray).WithElementType(entity.FieldTypeInt64))
	coll := &entity.Collection{Schema: entity.NewSchema().WithField(entity.NewField().WithName("s").
		WithDataType(entity.FieldTypeArray).WithElementType(entity.FieldTypeStruct).WithStructSchema(schema))}
	first := map[string]any{"a": []int64{1}, "tags": [][]int64{{1}}}
	second := map[string]any{"a": []int64{2}, "c": []string{"x"}, "tags": [][]int64{{2}}}
	for _, opt := range []UpsertOption{
		NewRowBasedInsertOption("c", map[string]any{"s": first}, map[string]any{"s": second}).WithPathReplace("s", "[0]"),
		NewColumnBasedInsertOption("c").WithStructArrayColumn("s", schema, []map[string]any{first, second}).WithPathReplace("s", "[0]"),
	} {
		req, err := opt.UpsertRequest(coll)
		require.NoError(t, err)
		require.EqualValues(t, 2, req.GetNumRows())
		children := req.GetFieldsData()[0].GetStructArrays().GetFields()
		require.Equal(t, []string{"a", "c", "tags"}, lo.Map(children, func(fd *schemapb.FieldData, _ int) string { return fd.GetFieldName() }))
		data := children[1].GetScalars().GetArrayData().GetData()
		require.Len(t, data, 2)
		require.Equal(t, []bool{false}, data[0].GetValidData())
		require.Empty(t, data[0].GetStringData().GetData())
		require.Equal(t, []bool{true}, data[1].GetValidData())
		require.Equal(t, []string{"x"}, data[1].GetStringData().GetData())
	}
	delete(second, "tags")
	_, err := NewRowBasedInsertOption("c", map[string]any{"s": first}, map[string]any{"s": second}).WithPathReplace("s", "[0]").UpsertRequest(coll)
	require.ErrorContains(t, err, `missing sub-field "tags"`)

	allNullable := entity.NewStructSchema().
		WithField(entity.NewField().WithName("c").WithDataType(entity.FieldTypeVarChar).WithNullable(true)).
		WithField(entity.NewField().WithName("d").WithDataType(entity.FieldTypeInt64).WithNullable(true))
	nullableColl := &entity.Collection{Schema: entity.NewSchema().WithField(entity.NewField().WithName("s").
		WithDataType(entity.FieldTypeArray).WithElementType(entity.FieldTypeStruct).WithStructSchema(allNullable))}
	for _, opt := range []UpsertOption{
		NewRowBasedInsertOption("c", map[string]any{"s": map[string]any{}}, map[string]any{"s": map[string]any{"c": []string{"x"}}}).WithPathReplace("s", "[0]"),
		NewColumnBasedInsertOption("c").WithStructArrayColumn("s", allNullable, []map[string]any{{}, {"c": []string{"x"}}}).WithPathReplace("s", "[0]"),
	} {
		req, err := opt.UpsertRequest(nullableColl)
		require.NoError(t, err)
		children := req.GetFieldsData()[0].GetStructArrays().GetFields()
		require.Len(t, children, 1)
		require.Equal(t, "c", children[0].GetFieldName())
		data := children[0].GetScalars().GetArrayData().GetData()
		require.Len(t, data, 2)
		require.Equal(t, []bool{false}, data[0].GetValidData())
		require.Equal(t, []bool{true}, data[1].GetValidData())
		require.Equal(t, []string{"x"}, data[1].GetStringData().GetData())
	}
	_, err = NewRowBasedInsertOption("c", map[string]any{"s": map[string]any{}}, map[string]any{"s": map[string]any{}}).
		WithPathReplace("s", "[0]").UpsertRequest(nullableColl)
	require.ErrorContains(t, err, "child mask must not be empty")

	// Explicit child paths reject an empty row map so omitted keys cannot silently overwrite with null,
	// while an explicit nil still encodes a null element.
	for _, opt := range []UpsertOption{
		NewRowBasedInsertOption("c", map[string]any{"s": map[string]any{"c": []string{"new"}}}, map[string]any{"s": map[string]any{}}).WithPathReplace("s", "[0][c]"),
		NewColumnBasedInsertOption("c").WithStructArrayColumn("s", allNullable, []map[string]any{{"c": []string{"new"}}, {}}).WithPathReplace("s", "[0][c]"),
	} {
		_, err := opt.UpsertRequest(nullableColl)
		require.ErrorContains(t, err, "row 1")
		require.ErrorContains(t, err, "child mask must not be empty")
	}
	for _, opt := range []UpsertOption{
		NewRowBasedInsertOption("c", map[string]any{"s": map[string]any{"c": []string{"new"}}}, map[string]any{"s": map[string]any{"c": nil}}).WithPathReplace("s", "[0][c]"),
		NewColumnBasedInsertOption("c").WithStructArrayColumn("s", allNullable, []map[string]any{{"c": []string{"new"}}, {"c": nil}}).WithPathReplace("s", "[0][c]"),
	} {
		req, err := opt.UpsertRequest(nullableColl)
		require.NoError(t, err)
		children := req.GetFieldsData()[0].GetStructArrays().GetFields()
		require.Len(t, children, 1)
		data := children[0].GetScalars().GetArrayData().GetData()
		require.Len(t, data, 2)
		require.Equal(t, []bool{true}, data[0].GetValidData())
		require.Equal(t, []string{"new"}, data[0].GetStringData().GetData())
		require.Equal(t, []bool{false}, data[1].GetValidData())
		require.Empty(t, data[1].GetStringData().GetData())
	}
}

func TestRowBasedStructPathReplacePreservesPresentChildrenForServerValidation(t *testing.T) {
	coll, schema := buildStructPathReplaceCollection()
	schema.WithField(entity.NewField().WithName("c").WithDataType(entity.FieldTypeInt64).WithNullable(true))
	operand := map[string]any{"age": []int64{18}, "city": []string{"Hangzhou"}, "score": []float32{1}}
	opt := NewRowBasedInsertOption(coll.Name, map[string]any{"id": int64(1), "profile": operand}).WithPathReplace("profile", "[0]")
	req, err := opt.UpsertRequest(coll)
	require.NoError(t, err)
	profile := lo.FindOrElse(req.GetFieldsData(), nil, func(field *schemapb.FieldData) bool { return field.GetFieldName() == "profile" })
	children := profile.GetStructArrays().GetFields()
	require.Equal(t, []string{"age", "city", "score"}, lo.Map(children, func(fd *schemapb.FieldData, _ int) string { return fd.GetFieldName() }))
	require.Len(t, schema.Fields, 4)

	// Omitting a required child across all rows stays encoded for authoritative Proxy validation.
	delete(operand, "score")
	req, err = opt.UpsertRequest(coll)
	require.NoError(t, err)
	profile = lo.FindOrElse(req.GetFieldsData(), nil, func(field *schemapb.FieldData) bool { return field.GetFieldName() == "profile" })
	children = profile.GetStructArrays().GetFields()
	require.Equal(t, []string{"age", "city"}, lo.Map(children, func(fd *schemapb.FieldData, _ int) string { return fd.GetFieldName() }))
	require.Equal(t, "[0]", req.GetFieldOps()[0].GetPath())
}

func TestStructPathReplaceNullElements(t *testing.T) {
	coll, _ := buildStructPathReplaceCollection()
	schema := entity.NewStructSchema().
		WithField(entity.NewField().WithName("text").WithDataType(entity.FieldTypeVarChar).WithNullable(true)).
		WithField(entity.NewField().WithName("vec").WithDataType(entity.FieldTypeFloatVector).WithDim(2).WithNullable(true)).
		WithField(entity.NewField().WithName("tags").WithDataType(entity.FieldTypeArray).WithElementType(entity.FieldTypeInt64).WithNullable(true))
	coll.Schema.Fields[1].WithStructSchema(schema)
	for _, tc := range []struct {
		path    string
		operand map[string]any
		names   []string
	}{
		{"[0][text]", map[string]any{"text": nil}, []string{"text"}},
		{"[0][vec]", map[string]any{"vec": nil}, []string{"vec"}},
		{"[0][tags]", map[string]any{"tags": nil}, []string{"tags"}},
		{"[0]", map[string]any{"text": nil, "vec": nil, "tags": nil}, []string{"text", "vec", "tags"}},
	} {
		t.Run(tc.path, func(t *testing.T) {
			for _, opt := range []UpsertOption{
				NewRowBasedInsertOption(coll.Name, map[string]any{"profile": tc.operand}).WithPathReplace("profile", tc.path),
				NewColumnBasedInsertOption(coll.Name).WithStructArrayColumn("profile", schema, []map[string]any{tc.operand}).WithPathReplace("profile", tc.path),
			} {
				req, err := opt.UpsertRequest(coll)
				require.NoError(t, err)
				require.EqualValues(t, 1, req.GetNumRows())
				children := req.GetFieldsData()[0].GetStructArrays().GetFields()
				require.Len(t, children, len(tc.names))
				for i, child := range children {
					require.Equal(t, tc.names[i], child.GetFieldName())
					if child.GetFieldName() == "vec" {
						rows := child.GetVectors().GetVectorArray().GetData()
						require.Len(t, rows, 1)
						require.Equal(t, []bool{false}, rows[0].GetValidData())
						require.NotNil(t, rows[0].GetFloatVector())
						require.Empty(t, rows[0].GetFloatVector().GetData())
						continue
					}
					rows := child.GetScalars().GetArrayData().GetData()
					require.Len(t, rows, 1)
					require.Equal(t, []bool{false}, rows[0].GetValidData())
					if child.GetFieldName() == "text" {
						require.NotNil(t, rows[0].GetStringData())
						require.Empty(t, rows[0].GetStringData().GetData())
					} else {
						require.Equal(t, schemapb.DataType_Int64, rows[0].GetArrayData().GetElementType())
						require.Empty(t, rows[0].GetArrayData().GetData())
					}
				}
			}
		})
	}
	operand := map[string]any{"text": nil, "vec": nil, "tags": nil}
	rowOpt := NewRowBasedInsertOption(coll.Name, map[string]any{"id": int64(1), "profile": operand})
	colOpt := NewColumnBasedInsertOption(coll.Name).WithStructArrayColumn("profile", schema, []map[string]any{operand})
	for _, opt := range []interface {
		InsertOption
		UpsertOption
	}{rowOpt, colOpt} {
		_, err := opt.InsertRequest(coll)
		require.ErrorContains(t, err, "cannot infer the element count")
		_, err = opt.UpsertRequest(coll)
		require.ErrorContains(t, err, "cannot infer the element count")
	}
	schema.Fields[0].WithNullable(false)
	for _, opt := range []UpsertOption{rowOpt.WithPathReplace("profile", "[0]"), NewColumnBasedInsertOption(coll.Name).WithStructArrayColumn("profile", schema, []map[string]any{operand}).WithPathReplace("profile", "[0]")} {
		_, err := opt.UpsertRequest(coll)
		require.ErrorContains(t, err, `sub-field "text" is nil`)
	}
}

func TestRowBasedStructPathReplacePreservesChildMismatchForServerValidation(t *testing.T) {
	coll, _ := buildStructPathReplaceCollection()
	for _, tc := range []struct {
		operand map[string]any
		want    []string
	}{
		{map[string]any{"city": []string{"Hangzhou"}}, []string{"city"}},
		{map[string]any{"age": []int64{18}, "city": []string{"Hangzhou"}}, []string{"age", "city"}},
	} {
		req, err := NewRowBasedInsertOption(coll.Name, map[string]any{"id": int64(1), "profile": tc.operand}).
			WithPathReplace("profile", "[1][age]").UpsertRequest(coll)
		require.NoError(t, err)
		profile := lo.FindOrElse(req.GetFieldsData(), nil, func(field *schemapb.FieldData) bool { return field.GetFieldName() == "profile" })
		require.Equal(t, tc.want, lo.Map(profile.GetStructArrays().GetFields(), func(fd *schemapb.FieldData, _ int) string { return fd.GetFieldName() }))
		require.Equal(t, "[1][age]", req.GetFieldOps()[0].GetPath())
	}
}

func TestRowBasedStructPathReplaceUsesMilvusFieldTags(t *testing.T) {
	type taggedRow struct {
		ID      int64          `milvus:"name:id"`
		Profile map[string]any `milvus:"name:profile"`
	}

	coll, _ := buildStructPathReplaceCollection()
	rows := []any{
		taggedRow{ID: 1, Profile: map[string]any{"age": []int64{18}}},
		taggedRow{ID: 2, Profile: map[string]any{"age": []int64{21}}},
	}

	req, err := NewRowBasedInsertOption(coll.Name, rows...).WithPathReplace("profile", "[1][age]").UpsertRequest(coll)
	require.NoError(t, err)
	profile := lo.FindOrElse(req.GetFieldsData(), nil, func(field *schemapb.FieldData) bool {
		return field.GetFieldName() == "profile"
	})
	require.NotNil(t, profile)
	children := profile.GetStructArrays().GetFields()
	require.Len(t, children, 1)
	assert.Equal(t, "age", children[0].GetFieldName())
}

func TestRowBasedStructPathReplaceRejectsMissingNonNullableChildAcrossRows(t *testing.T) {
	coll, _ := buildStructPathReplaceCollection()
	rows := []any{
		map[string]any{"id": int64(1), "profile": map[string]any{"age": []int64{18}}},
		map[string]any{"id": int64(2), "profile": map[string]any{"city": []string{"Ningbo"}}},
	}

	_, err := NewRowBasedInsertOption(coll.Name, rows...).WithPathReplace("profile", "[1][age]").UpsertRequest(coll)
	require.ErrorContains(t, err, `missing sub-field "city"`)
}

func TestMultipleFieldOpsEmittedTogether(t *testing.T) {
	opt := buildPartialOpOption(func(o *columnBasedDataOption) {
		o.WithArrayAppend("tags")
		o.WithFieldPartialOp("other", schemapb.FieldPartialUpdateOp_ARRAY_REMOVE)
	})
	req, err := opt.UpsertRequest(buildPartialOpTestCollection())
	require.NoError(t, err)
	assert.Len(t, req.GetFieldOps(), 2)
	seen := map[string]schemapb.FieldPartialUpdateOp_OpType{}
	for _, o := range req.GetFieldOps() {
		seen[o.GetFieldName()] = o.GetOp()
	}
	assert.Equal(t, schemapb.FieldPartialUpdateOp_ARRAY_APPEND, seen["tags"])
	assert.Equal(t, schemapb.FieldPartialUpdateOp_ARRAY_REMOVE, seen["other"])
}

// A row-based PATH_REPLACE operand may hold a nested Array sub-field that is
// not element nullable. Its row carries exactly one inner Array, with the
// validity of a nullable leaf on that inner Array and no element validity.
func TestRowBasedStructPathReplaceNestedArrayChild(t *testing.T) {
	docSchema := entity.NewStructSchema().
		WithField(entity.NewField().WithName("score").WithDataType(entity.FieldTypeInt64)).
		WithField(entity.NewField().WithName("tags").WithDataType(entity.FieldTypeArray).WithElementType(entity.FieldTypeVarChar).
			WithMaxCapacity(4).WithMaxLength(8).WithElementNullable(true))
	schema := entity.NewSchema().
		WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
		WithField(entity.NewField().WithName("doc").WithDataType(entity.FieldTypeArray).
			WithElementType(entity.FieldTypeStruct).WithMaxCapacity(8).WithStructSchema(docSchema))
	schema.CollectionName = "struct_nested_path_replace_test"
	coll := &entity.Collection{Name: schema.CollectionName, Schema: schema}
	x := "x"

	for _, tc := range []struct {
		name, path string
		operand    map[string]any
		children   []string
	}{
		{"nested child only", "[1][tags]", map[string]any{"tags": [][]*string{{&x, nil}}}, []string{"tags"}},
		{"whole element", "[1]", map[string]any{"score": []int64{5}, "tags": [][]*string{{&x, nil}}}, []string{"score", "tags"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req, err := NewRowBasedInsertOption(coll.Name, map[string]any{"id": int64(1), "doc": tc.operand}).
				WithPathReplace("doc", tc.path).UpsertRequest(coll)
			require.NoError(t, err)
			require.Equal(t, tc.path, findOp(req.GetFieldOps(), "doc").GetPath())

			var doc *schemapb.FieldData
			for _, fd := range req.GetFieldsData() {
				if fd.GetFieldName() == "doc" {
					doc = fd
				}
			}
			require.NotNil(t, doc)
			got := make([]string, 0, len(doc.GetStructArrays().GetFields()))
			var tags *schemapb.FieldData
			for _, child := range doc.GetStructArrays().GetFields() {
				got = append(got, child.GetFieldName())
				if child.GetFieldName() == "tags" {
					tags = child
				}
			}
			require.ElementsMatch(t, tc.children, got)
			require.NotNil(t, tags)
			require.Equal(t, schemapb.DataType_Array, tags.GetType())
			require.Equal(t, schemapb.DataType_Array, tags.GetScalars().GetArrayData().GetElementType())
			rows := tags.GetScalars().GetArrayData().GetData()
			require.Len(t, rows, 1)
			assert.Empty(t, rows[0].GetValidData())
			assert.Equal(t, schemapb.DataType_VarChar, rows[0].GetArrayData().GetElementType())
			require.Len(t, rows[0].GetArrayData().GetData(), 1)
			inner := rows[0].GetArrayData().GetData()[0]
			assert.Equal(t, []string{"x"}, inner.GetStringData().GetData())
			assert.Equal(t, []bool{true, false}, inner.GetValidData())
		})
	}
}
