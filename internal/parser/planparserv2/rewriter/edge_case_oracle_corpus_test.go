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

package rewriter_test

import (
	"embed"
	"encoding/json"
	"fmt"
	"io/fs"
	"math"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/client/v3/membership/sbbf"
	parser "github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/rewriter"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

//go:embed testdata/rewriter_edge_cases/*.json
var ecDatasetFS embed.FS

// ---------------------------------------------------------------------------
// Dataset schema and grouped JSON loader
// ---------------------------------------------------------------------------

type ecDatasetMetadata struct {
	Group             string `json:"group"`
	ExpectedCaseCount int    `json:"expected_case_count"`
	Description       string `json:"description"`
}

type ecDatasetFile struct {
	Metadata ecDatasetMetadata `json:"metadata"`
	Cases    []ecCase          `json:"cases"`
}

type ecDataset struct {
	Cases []ecCase `json:"cases"`
}

type ecCase struct {
	ID               string         `json:"id"`
	Category         string         `json:"category"`
	Expr             string         `json:"expr"`
	NegatedProbe     bool           `json:"negated_probe"`
	TemplateValues   map[string]any `json:"template_values"`
	SchemaNotes      string         `json:"schema_notes"`
	CriticalDataRows []string       `json:"critical_data_rows"`
	ExpectedKind     string         `json:"expected_kind"`
	Notes            string         `json:"notes"`
}

func ecLoadDataset(t testing.TB) ecDataset {
	t.Helper()
	entries, err := fs.ReadDir(ecDatasetFS, "testdata/rewriter_edge_cases")
	require.NoError(t, err)

	var ds ecDataset
	fileCount := 0
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		fileCount++
		raw, err := fs.ReadFile(ecDatasetFS, "testdata/rewriter_edge_cases/"+entry.Name())
		require.NoError(t, err, "file=%s", entry.Name())
		var part ecDatasetFile
		require.NoError(t, json.Unmarshal(raw, &part), "file=%s", entry.Name())
		require.NotEmpty(t, part.Metadata.Group, "file=%s", entry.Name())
		require.NotEmpty(t, part.Cases, "file=%s", entry.Name())
		require.Equal(t, part.Metadata.ExpectedCaseCount, len(part.Cases), "file=%s", entry.Name())
		ds.Cases = append(ds.Cases, part.Cases...)
	}
	require.Equal(t, 5, fileCount, "expected 5 grouped JSON dataset files")
	require.NotEmpty(t, ds.Cases)
	return ds
}

// ---------------------------------------------------------------------------
// Schema IDs and torture schema builder
// ---------------------------------------------------------------------------

const (
	ecFieldPK              int64 = 100
	ecFieldKey             int64 = 101
	ecFieldBool            int64 = 102
	ecFieldNullableBool    int64 = 103
	ecFieldInt8            int64 = 104
	ecFieldNullableInt8    int64 = 105
	ecFieldInt16           int64 = 106
	ecFieldInt32           int64 = 107
	ecFieldInt64           int64 = 108
	ecFieldNullableInt64   int64 = 109
	ecFieldFloat32         int64 = 110
	ecFieldNullableFloat32 int64 = 111
	ecFieldDouble          int64 = 112
	ecFieldNullableDouble  int64 = 113
	ecFieldVarChar         int64 = 114
	ecFieldString          int64 = 115
	ecFieldNullableVarChar int64 = 116
	ecFieldJSON            int64 = 117
	ecFieldNullableJSON    int64 = 118
	ecFieldGeometry        int64 = 119
	ecFieldTimestamptz     int64 = 120
	ecFieldArrayInt        int64 = 121
	ecFieldNullableArrInt  int64 = 122
	ecFieldArrayFloat32    int64 = 123
	ecFieldArrayBool       int64 = 124
	ecFieldArrayNested     int64 = 125
	ecFieldTenant          int64 = 126
	ecFieldPrice           int64 = 127
	ecFieldRating          int64 = 128
	ecFieldFloatVec        int64 = 129
	ecFieldDynamicMeta     int64 = 130

	ecStructArrID       int64 = 200
	ecStructSubInt      int64 = 201
	ecStructSubFloat    int64 = 202
	ecStructSubStr      int64 = 203
	ecStructSubNullInt  int64 = 204
	ecStructSubArrField int64 = 205
)

func ecBuildSchemaHelper(t testing.TB) *typeutil.SchemaHelper {
	t.Helper()
	nestedInner := &schemapb.TypeSchema{
		Kind: &schemapb.TypeSchema_ArrayElement{
			ArrayElement: &schemapb.TypeSchema{
				Kind: &schemapb.TypeSchema_LeafType{LeafType: schemapb.DataType_Int64},
			},
		},
	}
	nestedFieldType := &schemapb.TypeSchema{
		Kind: &schemapb.TypeSchema_ArrayElement{ArrayElement: nestedInner},
	}

	matchParams := []*commonpb.KeyValuePair{
		{Key: "max_length", Value: "256"},
		{Key: "enable_match", Value: "True"},
		{Key: "enable_analyzer", Value: "True"},
	}

	fields := []*schemapb.FieldSchema{
		{FieldID: ecFieldPK, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: ecFieldKey, Name: "key_field", DataType: schemapb.DataType_Int64, IsPartitionKey: true},
		{FieldID: ecFieldBool, Name: "BoolField", DataType: schemapb.DataType_Bool},
		{FieldID: ecFieldNullableBool, Name: "NullableBoolField", DataType: schemapb.DataType_Bool, Nullable: true},
		{FieldID: ecFieldInt8, Name: "Int8Field", DataType: schemapb.DataType_Int8},
		{FieldID: ecFieldNullableInt8, Name: "NullableInt8Field", DataType: schemapb.DataType_Int8, Nullable: true},
		{FieldID: ecFieldInt16, Name: "Int16Field", DataType: schemapb.DataType_Int16},
		{FieldID: ecFieldInt32, Name: "Int32Field", DataType: schemapb.DataType_Int32},
		{FieldID: ecFieldInt64, Name: "Int64Field", DataType: schemapb.DataType_Int64},
		{FieldID: ecFieldNullableInt64, Name: "NullableInt64Field", DataType: schemapb.DataType_Int64, Nullable: true},
		{FieldID: ecFieldFloat32, Name: "Float32Field", DataType: schemapb.DataType_Float},
		{FieldID: ecFieldNullableFloat32, Name: "NullableFloat32Field", DataType: schemapb.DataType_Float, Nullable: true},
		{FieldID: ecFieldDouble, Name: "DoubleField", DataType: schemapb.DataType_Double},
		{FieldID: ecFieldNullableDouble, Name: "NullableDoubleField", DataType: schemapb.DataType_Double, Nullable: true},
		{FieldID: ecFieldVarChar, Name: "VarCharField", DataType: schemapb.DataType_VarChar, TypeParams: matchParams},
		{FieldID: ecFieldString, Name: "StringField", DataType: schemapb.DataType_VarChar, TypeParams: matchParams},
		{FieldID: ecFieldNullableVarChar, Name: "NullableVarCharField", DataType: schemapb.DataType_VarChar, Nullable: true, TypeParams: []*commonpb.KeyValuePair{{Key: "max_length", Value: "256"}}},
		{FieldID: ecFieldJSON, Name: "JSONField", DataType: schemapb.DataType_JSON},
		{FieldID: ecFieldNullableJSON, Name: "NullableJSONField", DataType: schemapb.DataType_JSON, Nullable: true},
		{FieldID: ecFieldGeometry, Name: "GeometryField", DataType: schemapb.DataType_Geometry},
		{FieldID: ecFieldTimestamptz, Name: "TimestamptzField", DataType: schemapb.DataType_Timestamptz},
		{FieldID: ecFieldArrayInt, Name: "ArrayInt", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, TypeParams: []*commonpb.KeyValuePair{{Key: "max_capacity", Value: "16"}}},
		{FieldID: ecFieldNullableArrInt, Name: "NullableArrayInt", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, Nullable: true, TypeParams: []*commonpb.KeyValuePair{{Key: "max_capacity", Value: "16"}}},
		{FieldID: ecFieldArrayFloat32, Name: "ArrayFloat32", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Float, TypeParams: []*commonpb.KeyValuePair{{Key: "max_capacity", Value: "16"}}},
		{FieldID: ecFieldArrayBool, Name: "ArrayBool", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Bool, TypeParams: []*commonpb.KeyValuePair{{Key: "max_capacity", Value: "16"}}},
		{FieldID: ecFieldArrayNested, Name: "ArrayNested", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Array, TypeSchema: nestedFieldType},
		{FieldID: ecFieldTenant, Name: "tenant", DataType: schemapb.DataType_Int64},
		{FieldID: ecFieldPrice, Name: "price", DataType: schemapb.DataType_Int64},
		{FieldID: ecFieldRating, Name: "rating", DataType: schemapb.DataType_Int64},
		{FieldID: ecFieldFloatVec, Name: "FloatVectorField", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "4"}}},
		{FieldID: ecFieldDynamicMeta, Name: "$meta", DataType: schemapb.DataType_JSON, IsDynamic: true},
	}

	structArr := &schemapb.StructArrayFieldSchema{
		FieldID: ecStructArrID,
		Name:    "struct_arr",
		Fields: []*schemapb.FieldSchema{
			{FieldID: ecStructSubInt, Name: "struct_arr[sub_int]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64},
			{FieldID: ecStructSubFloat, Name: "struct_arr[sub_float]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Float},
			{FieldID: ecStructSubStr, Name: "struct_arr[sub_str]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{{Key: "max_length", Value: "64"}}},
			{FieldID: ecStructSubNullInt, Name: "struct_arr[sub_null_int]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, Nullable: true},
			{FieldID: ecStructSubArrField, Name: "struct_arr[sub_arr]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Array, TypeSchema: nestedFieldType},
		},
	}

	schema := &schemapb.CollectionSchema{
		Name:               "rewriter_edge_case_oracle",
		Fields:             fields,
		StructArrayFields:  []*schemapb.StructArrayFieldSchema{structArr},
		EnableDynamicField: true,
	}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	return helper
}

// ---------------------------------------------------------------------------
// Public-API parsing & rewriting helpers (decoupled from internal Config)
// ---------------------------------------------------------------------------

func ecParsePlan(
	t testing.TB,
	helper *typeutil.SchemaHelper,
	exprStr string,
	tpl map[string]*schemapb.TemplateValue,
	optimize bool,
	disallowApprox bool,
) (plan *planpb.PlanNode, rawExpr *planpb.Expr, err error) {
	t.Helper()
	pt := paramtable.Get()
	pt.Save(pt.CommonCfg.EnabledOptimizeExpr.Key, strconv.FormatBool(optimize))
	defer pt.Reset(pt.CommonCfg.EnabledOptimizeExpr.Key)

	args := &parser.ParserVisitorArgs{}
	if disallowApprox {
		rv := reflect.ValueOf(args).Elem().FieldByName("DisallowApproximateMembership")
		if rv.IsValid() && rv.CanSet() && rv.Kind() == reflect.Bool {
			rv.SetBool(true)
		}
	}
	plan, err = parser.CreateRetrievePlanArgs(helper, exprStr, tpl, args)
	if err != nil {
		return nil, nil, err
	}
	rawExpr, err = parser.ParseExprTemplate(helper, exprStr, nil)
	if err != nil {
		return nil, nil, err
	}
	if len(tpl) > 0 {
		valueMap, uErr := parser.UnmarshalExpressionValues(tpl)
		if uErr != nil {
			return nil, nil, uErr
		}
		if fErr := parser.FillExpressionValue(rawExpr, valueMap); fErr != nil {
			return nil, nil, fErr
		}
	}
	return plan, rawExpr, nil
}

func ecRewriteExpr(t testing.TB, e *planpb.Expr, optimize bool) *planpb.Expr {
	t.Helper()
	pt := paramtable.Get()
	pt.Save(pt.CommonCfg.EnabledOptimizeExpr.Key, strconv.FormatBool(optimize))
	defer pt.Reset(pt.CommonCfg.EnabledOptimizeExpr.Key)
	return rewriter.RewriteExpr(proto.Clone(e).(*planpb.Expr))
}

func ecBuildTemplateValues(t testing.TB, raw map[string]any) map[string]*schemapb.TemplateValue {
	t.Helper()
	if len(raw) == 0 {
		return nil
	}
	out := make(map[string]*schemapb.TemplateValue, len(raw))
	for k, v := range raw {
		out[k] = ecConvertTemplateValue(t, v)
	}
	return out
}

func ecConvertTemplateValue(t testing.TB, v any) *schemapb.TemplateValue {
	t.Helper()
	switch x := v.(type) {
	case string:
		if x == "NaN" {
			return &schemapb.TemplateValue{Val: &schemapb.TemplateValue_FloatVal{FloatVal: math.NaN()}}
		}
		if x == "<valid_MBF1_bytes>" {
			b, err := sbbf.NewBuilder(4, 0.01)
			require.NoError(t, err)
			b.AddInt64(10)
			return &schemapb.TemplateValue{Val: &schemapb.TemplateValue_BytesVal{BytesVal: b.Marshal()}}
		}
		return &schemapb.TemplateValue{Val: &schemapb.TemplateValue_StringVal{StringVal: x}}
	case float64:
		if math.Trunc(x) == x && x >= math.MinInt64 && x <= math.MaxInt64 {
			return &schemapb.TemplateValue{Val: &schemapb.TemplateValue_Int64Val{Int64Val: int64(x)}}
		}
		return &schemapb.TemplateValue{Val: &schemapb.TemplateValue_FloatVal{FloatVal: x}}
	case bool:
		return &schemapb.TemplateValue{Val: &schemapb.TemplateValue_BoolVal{BoolVal: x}}
	case []any:
		return &schemapb.TemplateValue{
			Val: &schemapb.TemplateValue_ArrayVal{
				ArrayVal: ecConvertTemplateArray(t, x),
			},
		}
	default:
		t.Fatalf("unsupported template value %T (%v)", v, v)
		return nil
	}
}

func ecConvertTemplateArray(t testing.TB, arr []any) *schemapb.TemplateArrayValue {
	t.Helper()
	if len(arr) == 0 {
		return &schemapb.TemplateArrayValue{
			Data: &schemapb.TemplateArrayValue_LongData{LongData: &schemapb.LongArray{}},
		}
	}
	if _, isNested := arr[0].([]any); isNested {
		children := make([]*schemapb.TemplateArrayValue, 0, len(arr))
		for _, elem := range arr {
			children = append(children, ecConvertTemplateArray(t, elem.([]any)))
		}
		return &schemapb.TemplateArrayValue{
			Data: &schemapb.TemplateArrayValue_ArrayData{
				ArrayData: &schemapb.TemplateArrayValueArray{Data: children},
			},
		}
	}
	doubles := make([]float64, 0, len(arr))
	for _, elem := range arr {
		switch e := elem.(type) {
		case float64:
			doubles = append(doubles, e)
		case string:
			if e == "NaN" {
				doubles = append(doubles, math.NaN())
			} else {
				t.Fatalf("unexpected string element %q in numeric template array", e)
			}
		default:
			t.Fatalf("unexpected element type %T in template array", elem)
		}
	}
	return &schemapb.TemplateArrayValue{
		Data: &schemapb.TemplateArrayValue_DoubleData{
			DoubleData: &schemapb.DoubleArray{Data: doubles},
		},
	}
}

type ecPoint struct {
	x, y float64
}

type ecJSONKind uint8

const (
	ecJMissing ecJSONKind = iota
	ecJNull
	ecJBool
	ecJInt64
	ecJFloat64
	ecJString
	ecJArray
	ecJObject
)

type ecJSONVal struct {
	kind ecJSONKind
	b    bool
	i    int64
	f    float64
	s    string
	arr  []ecJSONVal
	obj  map[string]ecJSONVal
}

func ecJMissingVal() ecJSONVal                      { return ecJSONVal{kind: ecJMissing} }
func ecJNullVal() ecJSONVal                         { return ecJSONVal{kind: ecJNull} }
func ecJBoolVal(b bool) ecJSONVal                   { return ecJSONVal{kind: ecJBool, b: b} }
func ecJInt64Val(i int64) ecJSONVal                 { return ecJSONVal{kind: ecJInt64, i: i} }
func ecJFloat64Val(f float64) ecJSONVal             { return ecJSONVal{kind: ecJFloat64, f: f} }
func ecJStringVal(s string) ecJSONVal               { return ecJSONVal{kind: ecJString, s: s} }
func ecJArrayVal(a ...ecJSONVal) ecJSONVal          { return ecJSONVal{kind: ecJArray, arr: a} }
func ecJObjectVal(m map[string]ecJSONVal) ecJSONVal { return ecJSONVal{kind: ecJObject, obj: m} }

func (j ecJSONVal) resolve(path []string) ecJSONVal {
	cur := j
	for _, seg := range path {
		if cur.kind != ecJObject {
			return ecJMissingVal()
		}
		nxt, ok := cur.obj[seg]
		if !ok {
			return ecJMissingVal()
		}
		cur = nxt
	}
	return cur
}

type ecArrayVal struct {
	isNull   bool
	elemType schemapb.DataType
	elems    []any
}

type ecStructArrayVal struct {
	isNull bool
	// Each element maps struct subfield FieldID -> scalar or ecArrayVal.
	elems []map[int64]any
}

type ecRow struct {
	name      string
	textMode  string // "default", "comma_delim", "lang_id", "synonym_nyc"
	fields    map[int64]any
	structArr ecStructArrayVal
	elemCtx   map[int64]any
}

func (r ecRow) withElem(elem map[int64]any) ecRow {
	cp := r
	cp.elemCtx = elem
	return cp
}

// ---------------------------------------------------------------------------
// Torture row corpus covering every boundary across all 16 categories
// ---------------------------------------------------------------------------

func ecBaseRow(name string) ecRow {
	return ecRow{
		name:     name,
		textMode: "default",
		fields: map[int64]any{
			ecFieldPK:              int64(1),
			ecFieldKey:             int64(10),
			ecFieldBool:            true,
			ecFieldNullableBool:    true,
			ecFieldInt8:            int64(0),
			ecFieldNullableInt8:    int64(0),
			ecFieldInt16:           int64(0),
			ecFieldInt32:           int64(0),
			ecFieldInt64:           int64(1),
			ecFieldNullableInt64:   int64(1),
			ecFieldFloat32:         float32(1.0),
			ecFieldNullableFloat32: float32(1.0),
			ecFieldDouble:          float64(1.0),
			ecFieldNullableDouble:  float64(1.0),
			ecFieldVarChar:         "a",
			ecFieldString:          "X",
			ecFieldNullableVarChar: "a",
			ecFieldJSON:            ecJObjectVal(map[string]ecJSONVal{}),
			ecFieldNullableJSON:    ecJObjectVal(map[string]ecJSONVal{}),
			ecFieldGeometry:        ecPoint{x: 1, y: 1},
			ecFieldTimestamptz:     int64(1000),
			ecFieldArrayInt:        ecArrayVal{elemType: schemapb.DataType_Int64, elems: []any{int64(1), int64(2)}},
			ecFieldNullableArrInt:  ecArrayVal{elemType: schemapb.DataType_Int64, elems: []any{int64(1), int64(2)}},
			ecFieldArrayFloat32:    ecArrayVal{elemType: schemapb.DataType_Float, elems: []any{float32(0.1)}},
			ecFieldArrayBool:       ecArrayVal{elemType: schemapb.DataType_Bool, elems: []any{true}},
			ecFieldArrayNested: ecArrayVal{
				elemType: schemapb.DataType_Array,
				elems: []any{
					ecArrayVal{elemType: schemapb.DataType_Int64, elems: []any{int64(1), int64(2)}},
				},
			},
			ecFieldTenant: int64(7),
			ecFieldPrice:  int64(150),
			ecFieldRating: int64(5),
		},
		structArr: ecStructArrayVal{
			elems: []map[int64]any{
				{
					ecStructSubInt:      int64(3),
					ecStructSubFloat:    float32(0.1),
					ecStructSubStr:      "a",
					ecStructSubNullInt:  int64(3),
					ecStructSubArrField: ecArrayVal{elemType: schemapb.DataType_Int64, elems: []any{}},
				},
			},
		},
	}
}

func ecBuildTortureRows() []ecRow {
	rows := make([]ecRow, 0, 96)
	add := func(name string, fn func(*ecRow)) {
		r := ecBaseRow(name)
		fn(&r)
		rows = append(rows, r)
	}

	// 1. All-NULL row for every nullable field + empty arrays + empty JSON + NULL struct_arr
	add("all_null_and_empty", func(r *ecRow) {
		r.fields[ecFieldNullableBool] = nil
		r.fields[ecFieldNullableInt8] = nil
		r.fields[ecFieldNullableInt64] = nil
		r.fields[ecFieldNullableFloat32] = nil
		r.fields[ecFieldNullableDouble] = nil
		r.fields[ecFieldNullableVarChar] = nil
		r.fields[ecFieldNullableJSON] = nil
		r.fields[ecFieldArrayInt] = ecArrayVal{elemType: schemapb.DataType_Int64, elems: nil}
		r.fields[ecFieldNullableArrInt] = ecArrayVal{isNull: true, elemType: schemapb.DataType_Int64}
		r.fields[ecFieldArrayFloat32] = ecArrayVal{elemType: schemapb.DataType_Float, elems: nil}
		r.fields[ecFieldArrayBool] = ecArrayVal{elemType: schemapb.DataType_Bool, elems: nil}
		r.fields[ecFieldArrayNested] = ecArrayVal{elemType: schemapb.DataType_Array, elems: nil}
		r.structArr = ecStructArrayVal{isNull: true}
	})

	// 2. Integer extremes, narrow Int8 boundaries, and common-factor / tuple combinations
	intVals := []int64{
		math.MinInt64, math.MinInt64 + 1, -128, -1, 0, 1, 2, 3, 4, 5, 7, 8, 9, 10, 11,
		20, 30, 50, 99, 100, 126, 127, 150, math.MaxInt64 - 2, math.MaxInt64 - 1, math.MaxInt64,
	}
	for _, iv := range intVals {
		iv := iv
		add(fmt.Sprintf("int_%d", iv), func(r *ecRow) {
			r.fields[ecFieldInt64] = iv
			r.fields[ecFieldNullableInt64] = iv
			if iv >= -128 && iv <= 127 {
				r.fields[ecFieldInt8] = iv
				r.fields[ecFieldNullableInt8] = iv
			}
			r.fields[ecFieldBool] = (iv%2 == 0)
			r.fields[ecFieldNullableBool] = (iv%2 == 0)
			r.fields[ecFieldArrayInt] = ecArrayVal{elemType: schemapb.DataType_Int64, elems: []any{iv}}
			r.fields[ecFieldNullableArrInt] = ecArrayVal{elemType: schemapb.DataType_Int64, elems: []any{iv}}
			r.fields[ecFieldArrayBool] = ecArrayVal{elemType: schemapb.DataType_Bool, elems: []any{iv%2 == 0}}
		})
	}

	// 3. Multi-column NULL / non-NULL combinations (C01, C15, C16-03)
	type pairCase struct {
		name string
		ni   any
		nv   any
		t    int64
		p    int64
		rt   int64
	}
	for _, pc := range []pairCase{
		{"pair_1_null", int64(1), nil, 7, 50, 5},
		{"pair_3_null", int64(3), nil, 7, 50, 1},
		{"pair_7_null", int64(7), nil, 8, 150, 5},
		{"pair_8_null", int64(8), nil, 8, 150, 1},
		{"pair_null_a", nil, "a", 7, 150, 1},
		{"pair_null_c", nil, "c", 1, 50, 5},
		{"pair_1_a", int64(1), "a", 8, 50, 1},
		{"pair_1_b", int64(1), "b", 1, 50, 1},
		{"pair_2_b", int64(2), "b", 2, 100, 4},
		{"pair_3_c", int64(3), "c", 7, 200, 4},
	} {
		pc := pc
		add(pc.name, func(r *ecRow) {
			r.fields[ecFieldNullableInt64] = pc.ni
			r.fields[ecFieldNullableVarChar] = pc.nv
			if s, ok := pc.nv.(string); ok {
				r.fields[ecFieldVarChar] = s
			}
			r.fields[ecFieldTenant] = pc.t
			r.fields[ecFieldPrice] = pc.p
			r.fields[ecFieldRating] = pc.rt
		})
	}

	// 4. Float32 narrowing, negative zero, infinities, and legacy stored NaN
	f32Vals := []struct {
		name string
		val  float32
		dval float64
	}{
		{"f32_neg_zero", float32(math.Copysign(0, -1)), math.Copysign(0, -1)},
		{"f32_pos_zero", float32(0.0), 0.0},
		{"f32_neg_one", float32(-1.0), -1.0},
		{"f32_0_1", float32(0.1), 0.1},
		{"f32_0_15", float32(0.15), 0.15},
		{"f32_0_2", float32(0.2), 0.2},
		{"f32_0_3", float32(0.3), 0.3},
		{"f32_1_0", float32(1.0), 1.0},
		{"f32_1_000000005", float32(1.0), 1.000000005},
		{"f32_1_0000001", float32(1.0000001), 1.0000001},
		{"f32_1_5", float32(1.5), 1.5},
		{"f32_2_0", float32(2.0), 2.0},
		{"f32_3_0", float32(3.0), 3.0},
		{"f32_3_5", float32(3.5), 3.5},
		{"f32_5_0", float32(5.0), 5.0},
		{"f32_7_0", float32(7.0), 7.0},
		{"f32_100", float32(100.0), 100.0},
		{"f32_16777216", float32(16777216.0), 16777216.0},
		{"f32_16777218", float32(16777218.0), 16777218.0},
		{"f32_1e300", float32(1e30), 1e300},
		{"f32_pos_inf", float32(math.Inf(1)), math.Inf(1)},
		{"f32_neg_inf", float32(math.Inf(-1)), math.Inf(-1)},
		{"f32_nan", float32(math.NaN()), math.NaN()},
	}
	for _, fv := range f32Vals {
		fv := fv
		add(fv.name, func(r *ecRow) {
			r.fields[ecFieldFloat32] = fv.val
			r.fields[ecFieldNullableFloat32] = fv.val
			r.fields[ecFieldDouble] = fv.dval
			r.fields[ecFieldNullableDouble] = fv.dval
			r.fields[ecFieldArrayFloat32] = ecArrayVal{elemType: schemapb.DataType_Float, elems: []any{fv.val}}
			r.structArr = ecStructArrayVal{
				elems: []map[int64]any{
					{ecStructSubInt: int64(1), ecStructSubFloat: fv.val, ecStructSubStr: "a"},
				},
			}
		})
	}

	// 5. JSON precision (>= 2^53, INT64_MIN/MAX, 1e300, BIGINT 1e20), dynamic typing & root JSON
	jsonDocs := []struct {
		name string
		doc  ecJSONVal
	}{
		{"json_empty_obj", ecJObjectVal(map[string]ecJSONVal{})},
		{"json_a_2p53_m1", ecJObjectVal(map[string]ecJSONVal{"a": ecJInt64Val(9007199254740991)})},
		{"json_a_2p53", ecJObjectVal(map[string]ecJSONVal{"a": ecJInt64Val(9007199254740992)})},
		{"json_a_2p53_p1", ecJObjectVal(map[string]ecJSONVal{"a": ecJInt64Val(9007199254740993)})},
		{"json_a_1_5", ecJObjectVal(map[string]ecJSONVal{"a": ecJFloat64Val(1.5)})},
		{"json_a_3", ecJObjectVal(map[string]ecJSONVal{"a": ecJInt64Val(3)})},
		{"json_a_str", ecJObjectVal(map[string]ecJSONVal{"a": ecJStringVal("str")})},
		{"json_a_1e300", ecJObjectVal(map[string]ecJSONVal{"a": ecJFloat64Val(1e300)})},
		{"json_a_neg_1e300", ecJObjectVal(map[string]ecJSONVal{"a": ecJFloat64Val(-1e300)})},
		{"json_a_2p63", ecJObjectVal(map[string]ecJSONVal{"a": ecJFloat64Val(9223372036854775808.0)})},
		{"json_a_min_i64", ecJObjectVal(map[string]ecJSONVal{"a": ecJInt64Val(math.MinInt64)})},
		{"json_a_max_i64", ecJObjectVal(map[string]ecJSONVal{"a": ecJInt64Val(math.MaxInt64)})},
		{"json_a_pos_bigint", ecJObjectVal(map[string]ecJSONVal{"a": ecJFloat64Val(1e20)})},
		{"json_a_neg_bigint", ecJObjectVal(map[string]ecJSONVal{"a": ecJFloat64Val(-1e20)})},
		{"json_v_int1", ecJObjectVal(map[string]ecJSONVal{"v": ecJInt64Val(1), "age": ecJInt64Val(1), "k": ecJInt64Val(7), "items": ecJArrayVal(ecJInt64Val(1))})},
		{"json_v_1_5", ecJObjectVal(map[string]ecJSONVal{"v": ecJFloat64Val(1.5), "age": ecJInt64Val(9), "k": ecJStringVal("7"), "items": ecJArrayVal(ecJInt64Val(2))})},
		{"json_v_int2", ecJObjectVal(map[string]ecJSONVal{"v": ecJInt64Val(2), "age": ecJInt64Val(75), "items": ecJArrayVal(ecJInt64Val(1), ecJInt64Val(2))})},
		{"json_v_int3", ecJObjectVal(map[string]ecJSONVal{"v": ecJInt64Val(3), "age": ecJStringVal("str"), "items": ecJInt64Val(1)})},
		{"json_v_int5", ecJObjectVal(map[string]ecJSONVal{"v": ecJInt64Val(5)})},
		{"json_v_str1", ecJObjectVal(map[string]ecJSONVal{"v": ecJStringVal("1")})},
		{"json_v_str2", ecJObjectVal(map[string]ecJSONVal{"v": ecJStringVal("2")})},
		{"json_v_str3", ecJObjectVal(map[string]ecJSONVal{"v": ecJStringVal("3")})},
		{"json_v_str4", ecJObjectVal(map[string]ecJSONVal{"v": ecJStringVal("4")})},
		{"json_v_str5", ecJObjectVal(map[string]ecJSONVal{"v": ecJStringVal("5")})},
		{"json_v_bool", ecJObjectVal(map[string]ecJSONVal{"v": ecJBoolVal(true)})},
		{"json_v_null", ecJObjectVal(map[string]ecJSONVal{"v": ecJNullVal()})},
		{"json_arr_12", ecJObjectVal(map[string]ecJSONVal{"arr": ecJArrayVal(ecJInt64Val(1), ecJInt64Val(2)), "array": ecJArrayVal()})},
		{"json_arr_34", ecJObjectVal(map[string]ecJSONVal{"arr": ecJArrayVal(ecJInt64Val(3), ecJInt64Val(4)), "array": ecJArrayVal(ecJInt64Val(1))})},
		{"json_arr_5", ecJObjectVal(map[string]ecJSONVal{"arr": ecJArrayVal(ecJInt64Val(5))})},
		{"json_arr_empty", ecJObjectVal(map[string]ecJSONVal{"arr": ecJArrayVal()})},
		{"json_n_str_nan", ecJObjectVal(map[string]ecJSONVal{"n": ecJStringVal("NaN")})},
		{"json_n_float1", ecJObjectVal(map[string]ecJSONVal{"n": ecJFloat64Val(1.0)})},
		{"json_root_int1", ecJInt64Val(1)},
		{"json_root_int75", ecJInt64Val(75)},
		{"json_root_str", ecJStringVal("str")},
	}
	for _, jd := range jsonDocs {
		jd := jd
		add(jd.name, func(r *ecRow) {
			r.fields[ecFieldJSON] = jd.doc
			r.fields[ecFieldNullableJSON] = jd.doc
		})
	}

	// 6. Array multi-element, ElementNullable, and StructArray multi-element rows
	add("arrays_multi_1234", func(r *ecRow) {
		r.fields[ecFieldArrayInt] = ecArrayVal{elemType: schemapb.DataType_Int64, elems: []any{int64(1), int64(2), int64(3), int64(4)}}
		r.fields[ecFieldNullableArrInt] = ecArrayVal{elemType: schemapb.DataType_Int64, elems: []any{int64(1), int64(2), int64(3)}}
		r.structArr = ecStructArrayVal{
			elems: []map[int64]any{
				{ecStructSubInt: int64(30), ecStructSubFloat: float32(0.1), ecStructSubStr: "c", ecStructSubArrField: ecArrayVal{elemType: schemapb.DataType_Int64, elems: []any{}}},
				{ecStructSubInt: int64(10), ecStructSubFloat: float32(0.15), ecStructSubStr: "a", ecStructSubArrField: ecArrayVal{elemType: schemapb.DataType_Int64, elems: []any{int64(1)}}},
			},
		}
	})
	add("arrays_elem_nullable_1_nil", func(r *ecRow) {
		r.fields[ecFieldArrayInt] = ecArrayVal{elemType: schemapb.DataType_Int64, elems: []any{int64(1), nil}}
		r.fields[ecFieldNullableArrInt] = ecArrayVal{elemType: schemapb.DataType_Int64, elems: []any{int64(1), nil}}
		r.structArr = ecStructArrayVal{
			elems: []map[int64]any{
				{ecStructSubInt: int64(4), ecStructSubFloat: float32(0.2), ecStructSubStr: "a"},
				{ecStructSubInt: int64(5), ecStructSubFloat: float32(0.3), ecStructSubStr: "b"},
			},
		}
	})
	add("arrays_empty_struct_empty", func(r *ecRow) {
		r.fields[ecFieldArrayInt] = ecArrayVal{elemType: schemapb.DataType_Int64, elems: []any{}}
		r.fields[ecFieldNullableArrInt] = ecArrayVal{elemType: schemapb.DataType_Int64, elems: []any{}}
		r.structArr = ecStructArrayVal{elems: []map[int64]any{}}
	})
	add("nested_array_first_empty_struct_nonempty", func(r *ecRow) {
		r.fields[ecFieldArrayNested] = ecArrayVal{
			elemType: schemapb.DataType_Array,
			elems: []any{
				ecArrayVal{elemType: schemapb.DataType_Int64, elems: []any{}},
				ecArrayVal{elemType: schemapb.DataType_Int64, elems: []any{int64(1)}},
			},
		}
		r.structArr = ecStructArrayVal{
			elems: []map[int64]any{
				{
					ecStructSubInt:      int64(8),
					ecStructSubFloat:    float32(0.25),
					ecStructSubStr:      "b",
					ecStructSubArrField: ecArrayVal{elemType: schemapb.DataType_Int64, elems: []any{int64(1), int64(2)}},
				},
			},
		}
	})
	add("nested_array_first_null_elem", func(r *ecRow) {
		r.fields[ecFieldArrayNested] = ecArrayVal{
			elemType: schemapb.DataType_Array,
			elems: []any{
				ecArrayVal{isNull: true, elemType: schemapb.DataType_Int64},
			},
		}
	})

	// 7. TEXT_MATCH analyzer torture rows (C05-01..C05-06)
	add("text_comma_delim", func(r *ecRow) {
		r.textMode = "comma_delim"
		r.fields[ecFieldVarChar] = "foo,baz"
		r.fields[ecFieldString] = "D"
	})
	add("text_lang_id_en", func(r *ecRow) {
		r.textMode = "lang_id"
		r.fields[ecFieldVarChar] = "run"
	})
	add("text_lang_id_ja", func(r *ecRow) {
		r.textMode = "lang_id"
		r.fields[ecFieldVarChar] = "東京"
	})
	add("text_synonym_nyc", func(r *ecRow) {
		r.textMode = "synonym_nyc"
		r.fields[ecFieldVarChar] = "nyc"
	})
	add("text_default_b", func(r *ecRow) {
		r.textMode = "default"
		r.fields[ecFieldVarChar] = "b"
		r.fields[ecFieldString] = "X"
	})
	add("text_default_B_D", func(r *ecRow) {
		r.textMode = "default"
		r.fields[ecFieldVarChar] = "B"
		r.fields[ecFieldString] = "D"
	})

	return rows
}
