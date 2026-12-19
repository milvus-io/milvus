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
	_ "embed"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"unicode"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/client/v3/membership/sbbf"
	parser "github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/rewriter"
	"github.com/milvus-io/milvus/internal/util/exprutil"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

//go:embed testdata/rewriter_edge_cases.json
var ecDatasetRaw []byte

// ---------------------------------------------------------------------------
// Dataset schema
// ---------------------------------------------------------------------------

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
	var ds ecDataset
	require.NoError(t, json.Unmarshal(ecDatasetRaw, &ds))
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

// ---------------------------------------------------------------------------
// Scheme A: Complete 3VL Reference Evaluator (segcore-aligned physical semantics)
// ---------------------------------------------------------------------------

type ecTri int8

const (
	ecTriFalse ecTri = iota
	ecTriTrue
	ecTriUnknown
)

func (v ecTri) String() string {
	return [...]string{"FALSE", "TRUE", "UNKNOWN"}[v]
}

func ecTriAnd(a, b ecTri) ecTri {
	if a == ecTriFalse || b == ecTriFalse {
		return ecTriFalse
	}
	if a == ecTriTrue && b == ecTriTrue {
		return ecTriTrue
	}
	return ecTriUnknown
}

func ecTriOr(a, b ecTri) ecTri {
	if a == ecTriTrue || b == ecTriTrue {
		return ecTriTrue
	}
	if a == ecTriFalse && b == ecTriFalse {
		return ecTriFalse
	}
	return ecTriUnknown
}

func ecTriNot(a ecTri) ecTri {
	switch a {
	case ecTriTrue:
		return ecTriFalse
	case ecTriFalse:
		return ecTriTrue
	default:
		return ecTriUnknown
	}
}

func ecBoolTri(b bool) ecTri {
	if b {
		return ecTriTrue
	}
	return ecTriFalse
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

type ecTopResult struct {
	doc      ecTri
	elemHits []bool
	hasElem  bool
}

func ecEqualTopResult(a, b ecTopResult) bool {
	if a.doc != b.doc || a.hasElem != b.hasElem {
		return false
	}
	if !a.hasElem {
		return true
	}
	if len(a.elemHits) != len(b.elemHits) {
		return false
	}
	for i := range a.elemHits {
		if a.elemHits[i] != b.elemHits[i] {
			return false
		}
	}
	return true
}

func ecEvalTopLevel(t testing.TB, e *planpb.Expr, row ecRow) ecTopResult {
	t.Helper()
	if ef := e.GetElementFilterExpr(); ef != nil {
		doc := ecTriTrue
		if ef.GetPredicate() != nil {
			doc = ecEvalExpr(t, ef.GetPredicate(), row)
		}
		var hits []bool
		if doc == ecTriTrue && !row.structArr.isNull {
			hits = make([]bool, len(row.structArr.elems))
			for i, elem := range row.structArr.elems {
				hits[i] = ecEvalExpr(t, ef.GetElementExpr(), row.withElem(elem)) == ecTriTrue
			}
		}
		return ecTopResult{doc: doc, elemHits: hits, hasElem: true}
	}
	return ecTopResult{doc: ecEvalExpr(t, e, row)}
}

func ecEvalExpr(t testing.TB, e *planpb.Expr, row ecRow) ecTri {
	t.Helper()
	if e == nil {
		return ecTriTrue
	}
	switch real := e.GetExpr().(type) {
	case *planpb.Expr_AlwaysTrueExpr:
		return ecTriTrue
	case *planpb.Expr_ValueExpr:
		if b, ok := real.ValueExpr.GetValue().GetVal().(*planpb.GenericValue_BoolVal); ok {
			return ecBoolTri(b.BoolVal)
		}
		t.Fatalf("ecEvalExpr: non-bool ValueExpr %v", real.ValueExpr)
	case *planpb.Expr_UnaryExpr:
		if real.UnaryExpr.GetOp() != planpb.UnaryExpr_Not {
			t.Fatalf("ecEvalExpr: unsupported unary op %v", real.UnaryExpr.GetOp())
		}
		return ecTriNot(ecEvalExpr(t, real.UnaryExpr.GetChild(), row))
	case *planpb.Expr_BinaryExpr:
		l := ecEvalExpr(t, real.BinaryExpr.GetLeft(), row)
		switch real.BinaryExpr.GetOp() {
		case planpb.BinaryExpr_LogicalAnd:
			if l == ecTriFalse {
				return ecTriFalse
			}
			return ecTriAnd(l, ecEvalExpr(t, real.BinaryExpr.GetRight(), row))
		case planpb.BinaryExpr_LogicalOr:
			if l == ecTriTrue {
				return ecTriTrue
			}
			return ecTriOr(l, ecEvalExpr(t, real.BinaryExpr.GetRight(), row))
		default:
			t.Fatalf("ecEvalExpr: unsupported binary op %v", real.BinaryExpr.GetOp())
		}
	case *planpb.Expr_NullExpr:
		return ecEvalNullExpr(t, real.NullExpr, row)
	case *planpb.Expr_UnaryRangeExpr:
		return ecEvalUnaryRange(t, real.UnaryRangeExpr, row)
	case *planpb.Expr_BinaryRangeExpr:
		return ecEvalBinaryRange(t, real.BinaryRangeExpr, row)
	case *planpb.Expr_TermExpr:
		return ecEvalTermExpr(t, real.TermExpr, row)
	case *planpb.Expr_BinaryArithOpEvalRangeExpr:
		return ecEvalBinaryArithRange(t, real.BinaryArithOpEvalRangeExpr, row)
	case *planpb.Expr_JsonContainsExpr:
		return ecEvalJSONContains(t, real.JsonContainsExpr, row)
	case *planpb.Expr_MatchExpr:
		return ecEvalMatchExpr(t, real.MatchExpr, row)
	case *planpb.Expr_GisfunctionFilterExpr:
		return ecEvalGISExpr(t, real.GisfunctionFilterExpr, row)
	case *planpb.Expr_RandomSampleExpr:
		if real.RandomSampleExpr.GetPredicate() == nil {
			return ecTriTrue
		}
		return ecEvalExpr(t, real.RandomSampleExpr.GetPredicate(), row)
	case *planpb.Expr_ElementFilterExpr:
		// Should never appear below root, but handle defensively for raw trees.
		return ecEvalTopLevel(t, e, row).doc
	case *planpb.Expr_BloomFilterExpr:
		// Deterministic evaluation of MBF1 bloom filter.
		bfe := real.BloomFilterExpr
		val, ok := ecResolveNonJSON(t, bfe.GetColumnInfo(), row)
		if !ok || val == nil {
			return ecTriUnknown
		}
		filter, err := sbbf.Parse(bfe.GetFilterBlob())
		require.NoError(t, err)
		if i, ok := val.(int64); ok {
			return ecBoolTri(filter.TestInt64(i))
		}
		return ecTriFalse
	default:
		t.Fatalf("ecEvalExpr: unsupported expr node %T", e.GetExpr())
	}
	return ecTriUnknown
}

// ecEvalReordered mimics segcore's ReorderConjunctExpr (leaf predicates before
// nested logical subtrees) to confirm 3VL evaluation order independence.
func ecEvalReordered(t testing.TB, e *planpb.Expr, row ecRow) ecTri {
	t.Helper()
	if e == nil {
		return ecTriTrue
	}
	be := e.GetBinaryExpr()
	if be == nil {
		if ue := e.GetUnaryExpr(); ue != nil && ue.GetOp() == planpb.UnaryExpr_Not {
			return ecTriNot(ecEvalReordered(t, ue.GetChild(), row))
		}
		return ecEvalExpr(t, e, row)
	}
	var leaves, nested []*planpb.Expr
	var collect func(*planpb.Expr)
	collect = func(cur *planpb.Expr) {
		if cb := cur.GetBinaryExpr(); cb != nil && cb.GetOp() == be.GetOp() {
			collect(cb.GetLeft())
			collect(cb.GetRight())
			return
		}
		if cur.GetBinaryExpr() != nil || cur.GetUnaryExpr() != nil {
			nested = append(nested, cur)
		} else {
			leaves = append(leaves, cur)
		}
	}
	collect(e)
	isAnd := be.GetOp() == planpb.BinaryExpr_LogicalAnd
	acc := ecTriTrue
	if !isAnd {
		acc = ecTriFalse
	}
	for _, x := range append(leaves, nested...) {
		v := ecEvalReordered(t, x, row)
		if isAnd {
			acc = ecTriAnd(acc, v)
			if acc == ecTriFalse {
				return ecTriFalse
			}
		} else {
			acc = ecTriOr(acc, v)
			if acc == ecTriTrue {
				return ecTriTrue
			}
		}
	}
	return acc
}

func ecEvalNullExpr(t testing.TB, ne *planpb.NullExpr, row ecRow) ecTri {
	t.Helper()
	col := ne.GetColumnInfo()
	isNull := false
	if col.GetDataType() == schemapb.DataType_JSON {
		raw, ok := row.fields[col.GetFieldId()]
		if !ok || raw == nil {
			isNull = true
		} else {
			jv := raw.(ecJSONVal).resolve(col.GetNestedPath())
			isNull = (jv.kind == ecJMissing || jv.kind == ecJNull)
		}
	} else {
		val, ok := ecResolveNonJSON(t, col, row)
		isNull = (!ok || val == nil)
	}
	if ne.GetOp() == planpb.NullExpr_IsNull {
		return ecBoolTri(isNull)
	}
	return ecBoolTri(!isNull)
}

func ecResolveStructSubfieldArray(col *planpb.ColumnInfo, row ecRow) ecArrayVal {
	if row.structArr.isNull {
		return ecArrayVal{isNull: true, elemType: col.GetElementType()}
	}
	elems := make([]any, 0, len(row.structArr.elems))
	for _, elem := range row.structArr.elems {
		elems = append(elems, elem[col.GetFieldId()])
	}
	return ecArrayVal{elemType: col.GetElementType(), elems: elems}
}

func ecIsStructSubfieldID(fid int64) bool {
	return fid >= ecStructSubInt && fid <= ecStructSubArrField
}

// ecResolveNonJSON resolves a non-JSON column reference (scalar, whole array,
// array subscript, struct subscript, or element-level struct subfield).
// Returns (val, true) when present and non-null, or (nil, false) for NULL / out-of-bounds.
func ecResolveNonJSON(t testing.TB, col *planpb.ColumnInfo, row ecRow) (any, bool) {
	t.Helper()
	if col.GetIsElementLevel() {
		if row.elemCtx == nil {
			return nil, false
		}
		v, ok := row.elemCtx[col.GetFieldId()]
		if !ok || v == nil {
			return nil, false
		}
		if av, isArr := v.(ecArrayVal); isArr && av.isNull {
			return nil, false
		}
		return v, true
	}

	if col.GetDataType() == schemapb.DataType_Array {
		var av ecArrayVal
		if ecIsStructSubfieldID(col.GetFieldId()) {
			av = ecResolveStructSubfieldArray(col, row)
		} else {
			raw, ok := row.fields[col.GetFieldId()]
			if !ok || raw == nil {
				return nil, false
			}
			av = raw.(ecArrayVal)
		}
		if av.isNull {
			return nil, false
		}
		if len(col.GetNestedPath()) > 0 {
			idx, err := strconv.Atoi(col.GetNestedPath()[0])
			require.NoError(t, err)
			if idx < 0 || idx >= len(av.elems) {
				return nil, false
			}
			elem := av.elems[idx]
			if elem == nil {
				return nil, false
			}
			if subArr, isArr := elem.(ecArrayVal); isArr && subArr.isNull {
				return nil, false
			}
			return elem, true
		}
		return av, true
	}

	raw, ok := row.fields[col.GetFieldId()]
	if !ok || raw == nil {
		return nil, false
	}
	return raw, true
}

func ecEffectiveScalarType(col *planpb.ColumnInfo) schemapb.DataType {
	if col == nil {
		return schemapb.DataType_None
	}
	dt := col.GetDataType()
	if dt == schemapb.DataType_Array && (len(col.GetNestedPath()) > 0 || col.GetIsElementLevel()) {
		if col.GetElementType() != schemapb.DataType_None {
			return col.GetElementType()
		}
	}
	return dt
}

func ecApplyCmpOp(op planpb.OpType, cmp int) ecTri {
	switch op {
	case planpb.OpType_Equal:
		return ecBoolTri(cmp == 0)
	case planpb.OpType_NotEqual:
		return ecBoolTri(cmp != 0)
	case planpb.OpType_LessThan:
		return ecBoolTri(cmp < 0)
	case planpb.OpType_LessEqual:
		return ecBoolTri(cmp <= 0)
	case planpb.OpType_GreaterThan:
		return ecBoolTri(cmp > 0)
	case planpb.OpType_GreaterEqual:
		return ecBoolTri(cmp >= 0)
	default:
		panic(fmt.Sprintf("unsupported comparison op %v", op))
	}
}

func ecCmpInt64(a, b int64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	default:
		return 0
	}
}

// ecCmpInt64Float64 performs exact lossless cross-type comparison between an
// int64 and a finite/infinite float64 (matching segcore's fixed JSON numeric
// comparison without casting >= 2^53 int64s to double or overflowing int64(double)).
func ecCmpInt64Float64(i int64, f float64) (cmp int, isNaN bool) {
	if math.IsNaN(f) {
		return 0, true
	}
	if math.IsInf(f, 1) {
		return -1, false
	}
	if math.IsInf(f, -1) {
		return 1, false
	}
	bi := new(big.Float).SetPrec(128).SetInt64(i)
	bf := new(big.Float).SetPrec(128).SetFloat64(f)
	return bi.Cmp(bf), false
}

func ecEvalFloat32Op(op planpb.OpType, a, b float32) ecTri {
	if math.IsNaN(float64(a)) || math.IsNaN(float64(b)) {
		return ecBoolTri(op == planpb.OpType_NotEqual)
	}
	switch {
	case a < b:
		return ecApplyCmpOp(op, -1)
	case a > b:
		return ecApplyCmpOp(op, 1)
	default:
		return ecApplyCmpOp(op, 0)
	}
}

func ecEvalFloat64Op(op planpb.OpType, a, b float64) ecTri {
	if math.IsNaN(a) || math.IsNaN(b) {
		return ecBoolTri(op == planpb.OpType_NotEqual)
	}
	switch {
	case a < b:
		return ecApplyCmpOp(op, -1)
	case a > b:
		return ecApplyCmpOp(op, 1)
	default:
		return ecApplyCmpOp(op, 0)
	}
}

func ecLiteralAsFloat32(lit *planpb.GenericValue) (float32, bool) {
	switch lv := lit.GetVal().(type) {
	case *planpb.GenericValue_FloatVal:
		return float32(lv.FloatVal), true
	case *planpb.GenericValue_Int64Val:
		return float32(lv.Int64Val), true
	default:
		return 0, false
	}
}

func ecLiteralAsFloat64(lit *planpb.GenericValue) (float64, bool) {
	switch lv := lit.GetVal().(type) {
	case *planpb.GenericValue_FloatVal:
		return lv.FloatVal, true
	case *planpb.GenericValue_Int64Val:
		return float64(lv.Int64Val), true
	default:
		return 0, false
	}
}

func ecArrayEqualsGeneric(av ecArrayVal, litArr *planpb.Array) bool {
	if len(av.elems) != len(litArr.GetArray()) {
		return false
	}
	for i, elem := range av.elems {
		if elem == nil {
			return false
		}
		lv := litArr.GetArray()[i]
		switch av.elemType {
		case schemapb.DataType_Float:
			rf, ok := elem.(float32)
			if !ok {
				return false
			}
			lf, ok := ecLiteralAsFloat32(lv)
			if !ok {
				return false
			}
			if ecEvalFloat32Op(planpb.OpType_Equal, rf, lf) != ecTriTrue {
				return false
			}
		case schemapb.DataType_Double:
			rf, ok := elem.(float64)
			if !ok {
				return false
			}
			lf, ok := ecLiteralAsFloat64(lv)
			if !ok {
				return false
			}
			if ecEvalFloat64Op(planpb.OpType_Equal, rf, lf) != ecTriTrue {
				return false
			}
		case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32, schemapb.DataType_Int64:
			ri, ok := elem.(int64)
			if !ok {
				return false
			}
			if li, ok := lv.GetVal().(*planpb.GenericValue_Int64Val); ok {
				if ri != li.Int64Val {
					return false
				}
			} else if lf, ok := lv.GetVal().(*planpb.GenericValue_FloatVal); ok {
				c, isNaN := ecCmpInt64Float64(ri, lf.FloatVal)
				if isNaN || c != 0 {
					return false
				}
			} else {
				return false
			}
		case schemapb.DataType_Bool:
			rb, ok := elem.(bool)
			if !ok {
				return false
			}
			lb, ok := lv.GetVal().(*planpb.GenericValue_BoolVal)
			if !ok || rb != lb.BoolVal {
				return false
			}
		case schemapb.DataType_VarChar, schemapb.DataType_String:
			rs, ok := elem.(string)
			if !ok {
				return false
			}
			ls, ok := lv.GetVal().(*planpb.GenericValue_StringVal)
			if !ok || rs != ls.StringVal {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func ecCompareNonJSON(t testing.TB, col *planpb.ColumnInfo, op planpb.OpType, val any, lit *planpb.GenericValue) ecTri {
	t.Helper()
	if val == nil || lit == nil || lit.GetVal() == nil {
		return ecTriUnknown
	}
	if av, isArr := val.(ecArrayVal); isArr {
		litArr := lit.GetArrayVal()
		if litArr == nil {
			return ecTriUnknown
		}
		eq := ecArrayEqualsGeneric(av, litArr)
		if op == planpb.OpType_Equal {
			return ecBoolTri(eq)
		}
		if op == planpb.OpType_NotEqual {
			return ecBoolTri(!eq)
		}
		t.Fatalf("unsupported whole-array op %v", op)
	}

	effType := ecEffectiveScalarType(col)
	switch effType {
	case schemapb.DataType_Float:
		rf := val.(float32)
		lf, ok := ecLiteralAsFloat32(lit)
		if !ok {
			return ecTriUnknown
		}
		return ecEvalFloat32Op(op, rf, lf)
	case schemapb.DataType_Double:
		rf := val.(float64)
		lf, ok := ecLiteralAsFloat64(lit)
		if !ok {
			return ecTriUnknown
		}
		return ecEvalFloat64Op(op, rf, lf)
	case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32, schemapb.DataType_Int64, schemapb.DataType_Timestamptz:
		ri := val.(int64)
		switch lv := lit.GetVal().(type) {
		case *planpb.GenericValue_Int64Val:
			return ecApplyCmpOp(op, ecCmpInt64(ri, lv.Int64Val))
		case *planpb.GenericValue_FloatVal:
			c, isNaN := ecCmpInt64Float64(ri, lv.FloatVal)
			if isNaN {
				return ecBoolTri(op == planpb.OpType_NotEqual)
			}
			return ecApplyCmpOp(op, c)
		default:
			return ecTriUnknown
		}
	case schemapb.DataType_Bool:
		rb := val.(bool)
		lb, ok := lit.GetVal().(*planpb.GenericValue_BoolVal)
		if !ok {
			return ecTriUnknown
		}
		cmp := 0
		if rb != lb.BoolVal {
			if !rb {
				cmp = -1
			} else {
				cmp = 1
			}
		}
		return ecApplyCmpOp(op, cmp)
	case schemapb.DataType_VarChar, schemapb.DataType_String:
		rs := val.(string)
		ls, ok := lit.GetVal().(*planpb.GenericValue_StringVal)
		if !ok {
			return ecTriUnknown
		}
		if op == planpb.OpType_PrefixMatch {
			return ecBoolTri(strings.HasPrefix(rs, ls.StringVal))
		}
		return ecApplyCmpOp(op, strings.Compare(rs, ls.StringVal))
	default:
		t.Fatalf("ecCompareNonJSON: unsupported effective type %v", effType)
		return ecTriUnknown
	}
}

func ecJSONArrayEqualsGeneric(ja []ecJSONVal, litArr *planpb.Array) bool {
	if len(ja) != len(litArr.GetArray()) {
		return false
	}
	for i, elem := range ja {
		lv := litArr.GetArray()[i]
		if ecCompareJSONVal(planpb.OpType_Equal, elem, lv) != ecTriTrue {
			return false
		}
	}
	return true
}

func ecCompareJSONVal(op planpb.OpType, jv ecJSONVal, lit *planpb.GenericValue) ecTri {
	if jv.kind == ecJMissing || jv.kind == ecJNull || lit == nil || lit.GetVal() == nil {
		return ecTriUnknown
	}
	switch lv := lit.GetVal().(type) {
	case *planpb.GenericValue_BoolVal:
		if jv.kind != ecJBool {
			return ecTriUnknown
		}
		cmp := 0
		if jv.b != lv.BoolVal {
			if !jv.b {
				cmp = -1
			} else {
				cmp = 1
			}
		}
		return ecApplyCmpOp(op, cmp)
	case *planpb.GenericValue_StringVal:
		if jv.kind != ecJString {
			return ecTriUnknown
		}
		if op == planpb.OpType_PrefixMatch {
			return ecBoolTri(strings.HasPrefix(jv.s, lv.StringVal))
		}
		return ecApplyCmpOp(op, strings.Compare(jv.s, lv.StringVal))
	case *planpb.GenericValue_Int64Val:
		switch jv.kind {
		case ecJInt64:
			return ecApplyCmpOp(op, ecCmpInt64(jv.i, lv.Int64Val))
		case ecJFloat64:
			c, isNaN := ecCmpInt64Float64(lv.Int64Val, jv.f)
			if isNaN {
				return ecBoolTri(op == planpb.OpType_NotEqual)
			}
			// ecCmpInt64Float64 compared (lit, jv), negate to get (jv, lit).
			return ecApplyCmpOp(op, -c)
		default:
			return ecTriUnknown
		}
	case *planpb.GenericValue_FloatVal:
		switch jv.kind {
		case ecJInt64:
			c, isNaN := ecCmpInt64Float64(jv.i, lv.FloatVal)
			if isNaN {
				return ecBoolTri(op == planpb.OpType_NotEqual)
			}
			return ecApplyCmpOp(op, c)
		case ecJFloat64:
			return ecEvalFloat64Op(op, jv.f, lv.FloatVal)
		default:
			return ecTriUnknown
		}
	case *planpb.GenericValue_ArrayVal:
		if jv.kind != ecJArray {
			return ecTriUnknown
		}
		eq := ecJSONArrayEqualsGeneric(jv.arr, lv.ArrayVal)
		if op == planpb.OpType_Equal {
			return ecBoolTri(eq)
		}
		if op == planpb.OpType_NotEqual {
			return ecBoolTri(!eq)
		}
		return ecTriUnknown
	default:
		return ecTriUnknown
	}
}

func ecResolveJSON(col *planpb.ColumnInfo, row ecRow) (ecJSONVal, bool) {
	raw, ok := row.fields[col.GetFieldId()]
	if !ok || raw == nil {
		return ecJMissingVal(), false
	}
	return raw.(ecJSONVal).resolve(col.GetNestedPath()), true
}

// ecTokenize simulates multiple Milvus analyzer profiles so TEXT_MATCH OR
// concatenation bugs (char_group delimiters, language_identifier, multi-word
// synonyms, NUL truncation) produce deterministic truth-table divergence.
func ecTokenize(text, mode string) []string {
	switch mode {
	case "comma_delim":
		raw := strings.Split(text, ",")
		out := make([]string, 0, len(raw))
		for _, tok := range raw {
			if tok != "" {
				out = append(out, tok)
			}
		}
		return out
	case "lang_id":
		hasNonASCII := false
		for _, r := range text {
			if r > unicode.MaxASCII {
				hasNonASCII = true
				break
			}
		}
		parts := strings.Fields(text)
		out := make([]string, 0, len(parts))
		for _, p := range parts {
			if !hasNonASCII && p == "running" {
				out = append(out, "run")
			} else {
				out = append(out, p)
			}
		}
		return out
	case "synonym_nyc":
		parts := strings.Fields(text)
		out := make([]string, 0, len(parts))
		for i := 0; i < len(parts); i++ {
			if i+1 < len(parts) && parts[i] == "new" && parts[i+1] == "york" {
				out = append(out, "nyc")
				i++
				continue
			}
			out = append(out, parts[i])
		}
		return out
	default:
		return strings.FieldsFunc(text, func(r rune) bool {
			return unicode.IsSpace(r) || r == ','
		})
	}
}

func ecEvalTextMatch(doc, query, mode string, extraValues []*planpb.GenericValue) ecTri {
	// C FFI c_str() stops at the first NUL byte.
	if idx := strings.IndexByte(query, 0); idx >= 0 {
		query = query[:idx]
	}
	docTokens := map[string]struct{}{}
	for _, tok := range ecTokenize(doc, mode) {
		docTokens[tok] = struct{}{}
	}
	qTokens := ecTokenize(query, mode)
	if len(qTokens) == 0 {
		return ecTriFalse
	}
	minShouldMatch := 1
	if len(extraValues) > 0 && extraValues[0] != nil {
		if m := int(extraValues[0].GetInt64Val()); m > 0 {
			minShouldMatch = m
		}
	}
	matched := 0
	seen := map[string]struct{}{}
	for _, qt := range qTokens {
		if _, dup := seen[qt]; dup {
			continue
		}
		seen[qt] = struct{}{}
		if _, ok := docTokens[qt]; ok {
			matched++
		}
	}
	return ecBoolTri(matched >= minShouldMatch)
}

func ecEvalUnaryRange(t testing.TB, u *planpb.UnaryRangeExpr, row ecRow) ecTri {
	t.Helper()
	col := u.GetColumnInfo()
	if u.GetOp() == planpb.OpType_TextMatch || u.GetOp() == planpb.OpType_Match {
		val, ok := ecResolveNonJSON(t, col, row)
		if !ok || val == nil {
			return ecTriUnknown
		}
		return ecEvalTextMatch(val.(string), u.GetValue().GetStringVal(), row.textMode, u.GetExtraValues())
	}
	if col.GetDataType() == schemapb.DataType_JSON {
		jv, ok := ecResolveJSON(col, row)
		if !ok {
			return ecTriUnknown
		}
		return ecCompareJSONVal(u.GetOp(), jv, u.GetValue())
	}
	val, ok := ecResolveNonJSON(t, col, row)
	if !ok {
		return ecTriUnknown
	}
	return ecCompareNonJSON(t, col, u.GetOp(), val, u.GetValue())
}

func ecEvalBinaryRange(t testing.TB, b *planpb.BinaryRangeExpr, row ecRow) ecTri {
	t.Helper()
	loOp := planpb.OpType_GreaterThan
	if b.GetLowerInclusive() {
		loOp = planpb.OpType_GreaterEqual
	}
	hiOp := planpb.OpType_LessThan
	if b.GetUpperInclusive() {
		hiOp = planpb.OpType_LessEqual
	}
	col := b.GetColumnInfo()
	if col.GetDataType() == schemapb.DataType_JSON {
		jv, ok := ecResolveJSON(col, row)
		if !ok {
			return ecTriUnknown
		}
		return ecTriAnd(
			ecCompareJSONVal(loOp, jv, b.GetLowerValue()),
			ecCompareJSONVal(hiOp, jv, b.GetUpperValue()),
		)
	}
	val, ok := ecResolveNonJSON(t, col, row)
	if !ok {
		return ecTriUnknown
	}
	return ecTriAnd(
		ecCompareNonJSON(t, col, loOp, val, b.GetLowerValue()),
		ecCompareNonJSON(t, col, hiOp, val, b.GetUpperValue()),
	)
}

func ecEvalTermExpr(t testing.TB, te *planpb.TermExpr, row ecRow) ecTri {
	t.Helper()
	col := te.GetColumnInfo()
	if te.GetIsInField() {
		// Reverse containment: values[0] IN array_or_json_field.
		if len(te.GetValues()) == 0 {
			return ecTriFalse
		}
		needle := te.GetValues()[0]
		if col.GetDataType() == schemapb.DataType_JSON {
			jv, ok := ecResolveJSON(col, row)
			if !ok || jv.kind != ecJArray {
				return ecTriUnknown
			}
			for _, elem := range jv.arr {
				if ecCompareJSONVal(planpb.OpType_Equal, elem, needle) == ecTriTrue {
					return ecTriTrue
				}
			}
			return ecTriFalse
		}
		raw, ok := ecResolveNonJSON(t, col, row)
		if !ok {
			return ecTriUnknown
		}
		av := raw.(ecArrayVal)
		elemCol := &planpb.ColumnInfo{FieldId: col.GetFieldId(), DataType: av.elemType}
		for _, elem := range av.elems {
			if elem == nil {
				continue
			}
			if ecCompareNonJSON(t, elemCol, planpb.OpType_Equal, elem, needle) == ecTriTrue {
				return ecTriTrue
			}
		}
		return ecTriFalse
	}

	if col.GetDataType() == schemapb.DataType_JSON {
		// Matches segcore TermExpr.cpp:786-790: empty values list short-circuits
		// to (res=false, valid_res=true) before checking missing JSON path.
		if len(te.GetValues()) == 0 {
			return ecTriFalse
		}
		jv, ok := ecResolveJSON(col, row)
		if !ok || jv.kind == ecJMissing || jv.kind == ecJNull {
			return ecTriUnknown
		}
		acc := ecTriFalse
		for _, lit := range te.GetValues() {
			if lit == nil || lit.GetVal() == nil {
				continue
			}
			acc = ecTriOr(acc, ecCompareJSONVal(planpb.OpType_Equal, jv, lit))
			if acc == ecTriTrue {
				return ecTriTrue
			}
		}
		return acc
	}

	val, ok := ecResolveNonJSON(t, col, row)
	if !ok {
		return ecTriUnknown
	}
	if len(te.GetValues()) == 0 {
		return ecTriFalse
	}
	for _, lit := range te.GetValues() {
		if lit == nil || lit.GetVal() == nil {
			continue
		}
		if ecCompareNonJSON(t, col, planpb.OpType_Equal, val, lit) == ecTriTrue {
			return ecTriTrue
		}
	}
	return ecTriFalse
}

func ecEvalBinaryArithRange(t testing.TB, ba *planpb.BinaryArithOpEvalRangeExpr, row ecRow) ecTri {
	t.Helper()
	col := ba.GetColumnInfo()
	if ba.GetArithOp() == planpb.ArithOpType_ArrayLength {
		val, ok := ecResolveNonJSON(t, col, row)
		if !ok {
			return ecTriUnknown
		}
		av := val.(ecArrayVal)
		lenCol := &planpb.ColumnInfo{DataType: schemapb.DataType_Int64}
		return ecCompareNonJSON(t, lenCol, ba.GetOp(), int64(len(av.elems)), ba.GetValue())
	}

	val, ok := ecResolveNonJSON(t, col, row)
	if !ok {
		return ecTriUnknown
	}
	effType := ecEffectiveScalarType(col)
	switch effType {
	case schemapb.DataType_Float:
		lhs := val.(float32)
		rhs, ok := ecLiteralAsFloat32(ba.GetRightOperand())
		if !ok {
			return ecTriUnknown
		}
		var res float32
		switch ba.GetArithOp() {
		case planpb.ArithOpType_Add:
			res = lhs + rhs
		case planpb.ArithOpType_Sub:
			res = lhs - rhs
		case planpb.ArithOpType_Mul:
			res = lhs * rhs
		case planpb.ArithOpType_Div:
			res = lhs / rhs
		default:
			t.Fatalf("unsupported float32 arith op %v", ba.GetArithOp())
		}
		target, ok := ecLiteralAsFloat32(ba.GetValue())
		if !ok {
			return ecTriUnknown
		}
		return ecEvalFloat32Op(ba.GetOp(), res, target)
	case schemapb.DataType_Double:
		lhs := val.(float64)
		rhs, ok := ecLiteralAsFloat64(ba.GetRightOperand())
		if !ok {
			return ecTriUnknown
		}
		var res float64
		switch ba.GetArithOp() {
		case planpb.ArithOpType_Add:
			res = lhs + rhs
		case planpb.ArithOpType_Sub:
			res = lhs - rhs
		case planpb.ArithOpType_Mul:
			res = lhs * rhs
		case planpb.ArithOpType_Div:
			res = lhs / rhs
		default:
			t.Fatalf("unsupported float64 arith op %v", ba.GetArithOp())
		}
		target, ok := ecLiteralAsFloat64(ba.GetValue())
		if !ok {
			return ecTriUnknown
		}
		return ecEvalFloat64Op(ba.GetOp(), res, target)
	case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32, schemapb.DataType_Int64:
		lhs := val.(int64)
		rhs := ba.GetRightOperand().GetInt64Val()
		var res int64
		switch ba.GetArithOp() {
		case planpb.ArithOpType_Add:
			res = lhs + rhs
		case planpb.ArithOpType_Sub:
			res = lhs - rhs
		case planpb.ArithOpType_Mul:
			res = lhs * rhs
		case planpb.ArithOpType_Div:
			if rhs == 0 {
				return ecTriFalse
			}
			res = lhs / rhs
		case planpb.ArithOpType_Mod:
			if rhs == 0 {
				return ecTriFalse
			}
			res = lhs % rhs
		default:
			t.Fatalf("unsupported int64 arith op %v", ba.GetArithOp())
		}
		return ecCompareNonJSON(t, &planpb.ColumnInfo{DataType: schemapb.DataType_Int64}, ba.GetOp(), res, ba.GetValue())
	default:
		t.Fatalf("ecEvalBinaryArithRange: unsupported type %v", effType)
		return ecTriUnknown
	}
}

func ecEvalJSONContains(t testing.TB, jc *planpb.JSONContainsExpr, row ecRow) ecTri {
	t.Helper()
	col := jc.GetColumnInfo()
	var containsOne func(lit *planpb.GenericValue) bool
	if col.GetDataType() == schemapb.DataType_JSON {
		jv, ok := ecResolveJSON(col, row)
		if !ok || jv.kind == ecJMissing || jv.kind == ecJNull {
			return ecTriUnknown
		}
		if jv.kind != ecJArray {
			return ecTriFalse
		}
		containsOne = func(lit *planpb.GenericValue) bool {
			for _, elem := range jv.arr {
				if ecCompareJSONVal(planpb.OpType_Equal, elem, lit) == ecTriTrue {
					return true
				}
			}
			return false
		}
	} else {
		val, ok := ecResolveNonJSON(t, col, row)
		if !ok {
			return ecTriUnknown
		}
		av := val.(ecArrayVal)
		elemCol := &planpb.ColumnInfo{FieldId: col.GetFieldId(), DataType: av.elemType}
		containsOne = func(lit *planpb.GenericValue) bool {
			for _, elem := range av.elems {
				if elem == nil {
					continue
				}
				if ecCompareNonJSON(t, elemCol, planpb.OpType_Equal, elem, lit) == ecTriTrue {
					return true
				}
			}
			return false
		}
	}

	switch jc.GetOp() {
	case planpb.JSONContainsExpr_Contains:
		if len(jc.GetElements()) == 0 {
			return ecTriFalse
		}
		return ecBoolTri(containsOne(jc.GetElements()[0]))
	case planpb.JSONContainsExpr_ContainsAny:
		for _, elem := range jc.GetElements() {
			if containsOne(elem) {
				return ecTriTrue
			}
		}
		return ecTriFalse
	case planpb.JSONContainsExpr_ContainsAll:
		for _, elem := range jc.GetElements() {
			if !containsOne(elem) {
				return ecTriFalse
			}
		}
		return ecTriTrue
	default:
		t.Fatalf("unsupported JSONContainsExpr op %v", jc.GetOp())
		return ecTriUnknown
	}
}

func ecEvalMatchExpr(t testing.TB, m *planpb.MatchExpr, row ecRow) ecTri {
	t.Helper()
	if row.structArr.isNull {
		return ecTriUnknown
	}
	hits := 0
	for _, elem := range row.structArr.elems {
		if ecEvalExpr(t, m.GetPredicate(), row.withElem(elem)) == ecTriTrue {
			hits++
		}
	}
	switch m.GetMatchType() {
	case planpb.MatchType_MatchAny:
		return ecBoolTri(hits > 0)
	case planpb.MatchType_MatchAll:
		return ecBoolTri(hits == len(row.structArr.elems))
	case planpb.MatchType_MatchLeast:
		return ecBoolTri(int64(hits) >= m.GetCount())
	case planpb.MatchType_MatchMost:
		return ecBoolTri(int64(hits) <= m.GetCount())
	case planpb.MatchType_MatchExact:
		return ecBoolTri(int64(hits) == m.GetCount())
	default:
		t.Fatalf("unsupported MatchType %v", m.GetMatchType())
		return ecTriUnknown
	}
}

func ecEvalGISExpr(t testing.TB, g *planpb.GISFunctionFilterExpr, row ecRow) ecTri {
	t.Helper()
	val, ok := ecResolveNonJSON(t, g.GetColumnInfo(), row)
	if !ok {
		return ecTriUnknown
	}
	pt := val.(ecPoint)
	wkt := strings.TrimSpace(g.GetWktString())
	wkt = strings.TrimPrefix(wkt, "POINT(")
	wkt = strings.TrimSuffix(wkt, ")")
	coords := strings.Fields(wkt)
	require.Len(t, coords, 2)
	x0, err := strconv.ParseFloat(coords[0], 64)
	require.NoError(t, err)
	y0, err := strconv.ParseFloat(coords[1], 64)
	require.NoError(t, err)
	dist := math.Hypot(pt.x-x0, pt.y-y0)
	if math.IsNaN(g.GetDistance()) {
		return ecTriFalse
	}
	return ecBoolTri(dist <= g.GetDistance())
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
			ecFieldTenant:          int64(7),
			ecFieldPrice:           int64(150),
			ecFieldRating:          int64(5),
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

// ---------------------------------------------------------------------------
// Scheme C: Universal Structural Invariant Scanner & Metamorphic Helpers
// ---------------------------------------------------------------------------

type ecInvariantOpts struct {
	allowRawNaN        bool
	rawHasJSONContains bool
}

func ecHasRawJSONContains(e *planpb.Expr) bool {
	found := false
	ecWalkExpr(e, func(cur *planpb.Expr, _ bool, _ bool) {
		if jc := cur.GetJsonContainsExpr(); jc != nil &&
			jc.GetColumnInfo().GetDataType() == schemapb.DataType_JSON &&
			jc.GetOp() == planpb.JSONContainsExpr_Contains {
			found = true
		}
	})
	return found
}

func ecWalkExpr(e *planpb.Expr, visit func(node *planpb.Expr, isRoot bool, inCallArg bool)) {
	var walk func(cur *planpb.Expr, isRoot bool, inCallArg bool)
	walk = func(cur *planpb.Expr, isRoot bool, inCallArg bool) {
		if cur == nil {
			return
		}
		visit(cur, isRoot, inCallArg)
		switch real := cur.GetExpr().(type) {
		case *planpb.Expr_BinaryExpr:
			walk(real.BinaryExpr.GetLeft(), false, false)
			walk(real.BinaryExpr.GetRight(), false, false)
		case *planpb.Expr_UnaryExpr:
			walk(real.UnaryExpr.GetChild(), false, false)
		case *planpb.Expr_BinaryArithExpr:
			walk(real.BinaryArithExpr.GetLeft(), false, false)
			walk(real.BinaryArithExpr.GetRight(), false, false)
		case *planpb.Expr_CallExpr:
			for _, p := range real.CallExpr.GetFunctionParameters() {
				walk(p, false, true)
			}
		case *planpb.Expr_RandomSampleExpr:
			walk(real.RandomSampleExpr.GetPredicate(), false, false)
		case *planpb.Expr_MatchExpr:
			walk(real.MatchExpr.GetPredicate(), false, false)
		case *planpb.Expr_ElementFilterExpr:
			walk(real.ElementFilterExpr.GetPredicate(), false, false)
			walk(real.ElementFilterExpr.GetElementExpr(), false, false)
		}
	}
	walk(e, true, false)
}

func ecCheckGenericValuesSorted(t testing.TB, te *planpb.TermExpr, context string) {
	t.Helper()
	vals := te.GetValues()
	if len(vals) <= 1 {
		return
	}
	// Collect non-nil scalar values; homogeneous lists must be non-decreasing.
	nonNil := make([]*planpb.GenericValue, 0, len(vals))
	for _, v := range vals {
		if v != nil && v.GetVal() != nil {
			nonNil = append(nonNil, v)
		}
	}
	if len(nonNil) <= 1 {
		return
	}
	for i := 1; i < len(nonNil); i++ {
		prev, cur := nonNil[i-1], nonNil[i]
		switch p := prev.GetVal().(type) {
		case *planpb.GenericValue_BoolVal:
			if c, ok := cur.GetVal().(*planpb.GenericValue_BoolVal); ok {
				require.False(t, p.BoolVal && !c.BoolVal, "%s: unsorted bool TermExpr: %v", context, vals)
			}
		case *planpb.GenericValue_Int64Val:
			if c, ok := cur.GetVal().(*planpb.GenericValue_Int64Val); ok {
				require.LessOrEqual(t, p.Int64Val, c.Int64Val, "%s: unsorted int64 TermExpr: %v", context, vals)
			}
		case *planpb.GenericValue_FloatVal:
			if c, ok := cur.GetVal().(*planpb.GenericValue_FloatVal); ok {
				// NaN sorts last; finite values must be non-decreasing.
				if !math.IsNaN(c.FloatVal) {
					require.False(t, math.IsNaN(p.FloatVal), "%s: NaN before finite value in TermExpr: %v", context, vals)
					require.LessOrEqual(t, p.FloatVal, c.FloatVal, "%s: unsorted float TermExpr: %v", context, vals)
				}
			}
		case *planpb.GenericValue_StringVal:
			if c, ok := cur.GetVal().(*planpb.GenericValue_StringVal); ok {
				require.LessOrEqual(t, p.StringVal, c.StringVal, "%s: unsorted string TermExpr: %v", context, vals)
			}
		}
	}
}

func ecAssertNoNaNGenericValue(t testing.TB, gv *planpb.GenericValue, context string) {
	t.Helper()
	if gv == nil {
		return
	}
	switch v := gv.GetVal().(type) {
	case *planpb.GenericValue_FloatVal:
		require.False(t, math.IsNaN(v.FloatVal), "%s: unexpected NaN GenericValue", context)
	case *planpb.GenericValue_ArrayVal:
		for _, elem := range v.ArrayVal.GetArray() {
			ecAssertNoNaNGenericValue(t, elem, context)
		}
	}
}

// ecAssertExecInvariants checks AST-shape-independent execution invariants that
// ANY correct Milvus rewriter implementation must guarantee.
func ecAssertExecInvariants(t testing.TB, e *planpb.Expr, opts ecInvariantOpts, context string) {
	t.Helper()
	ecWalkExpr(e, func(cur *planpb.Expr, isRoot bool, inCallArg bool) {
		// 1. No residual ValueExpr(bool) outside CallExpr.FunctionParameters.
		if ve := cur.GetValueExpr(); ve != nil && !inCallArg {
			if _, isBool := ve.GetValue().GetVal().(*planpb.GenericValue_BoolVal); isBool {
				t.Fatalf("%s: residual ValueExpr(bool) outside CallExpr: %v", context, cur)
			}
		}
		// 2. TermExpr with !IsInField must have sorted values (including inside Match/ElementFilter).
		if te := cur.GetTermExpr(); te != nil && !te.GetIsInField() {
			ecCheckGenericValuesSorted(t, te, context)
			if !opts.allowRawNaN {
				for _, v := range te.GetValues() {
					ecAssertNoNaNGenericValue(t, v, context)
				}
			}
		}
		// 3. ElementFilterExpr and RandomSampleExpr may only appear at the root.
		if !isRoot && cur.GetElementFilterExpr() != nil {
			t.Fatalf("%s: nested ElementFilterExpr below root: %v", context, e)
		}
		if !isRoot && cur.GetRandomSampleExpr() != nil {
			t.Fatalf("%s: nested RandomSampleExpr below root: %v", context, e)
		}
		// 4. Whole-column ARRAY == [] / != [] must be lowered to array_length.
		if ue := cur.GetUnaryRangeExpr(); ue != nil {
			col := ue.GetColumnInfo()
			if col != nil &&
				col.GetDataType() == schemapb.DataType_Array &&
				len(col.GetNestedPath()) == 0 &&
				!col.GetIsElementLevel() &&
				(ue.GetOp() == planpb.OpType_Equal || ue.GetOp() == planpb.OpType_NotEqual) {
				if arr := ue.GetValue().GetArrayVal(); arr != nil && len(arr.GetArray()) == 0 {
					t.Fatalf("%s: unnormalized whole-array empty comparison: %v", context, ue)
				}
			}
			if !opts.allowRawNaN {
				ecAssertNoNaNGenericValue(t, ue.GetValue(), context)
			}
		}
		// 5. No NaN in ranges, sample factors, or GIS distances.
		if !opts.allowRawNaN {
			if br := cur.GetBinaryRangeExpr(); br != nil {
				ecAssertNoNaNGenericValue(t, br.GetLowerValue(), context)
				ecAssertNoNaNGenericValue(t, br.GetUpperValue(), context)
			}
			if ba := cur.GetBinaryArithOpEvalRangeExpr(); ba != nil {
				ecAssertNoNaNGenericValue(t, ba.GetRightOperand(), context)
				ecAssertNoNaNGenericValue(t, ba.GetValue(), context)
			}
			if rs := cur.GetRandomSampleExpr(); rs != nil {
				require.False(t, math.IsNaN(float64(rs.GetSampleFactor())), "%s: NaN SampleFactor", context)
			}
			if gis := cur.GetGisfunctionFilterExpr(); gis != nil {
				require.False(t, math.IsNaN(gis.GetDistance()), "%s: NaN GIS Distance", context)
			}
		}
		// 6. JSON json_contains must not be rewritten into ContainsAny/ContainsAll.
		if opts.rawHasJSONContains {
			if jc := cur.GetJsonContainsExpr(); jc != nil &&
				jc.GetColumnInfo().GetDataType() == schemapb.DataType_JSON {
				require.Equal(t, planpb.JSONContainsExpr_Contains, jc.GetOp(),
					"%s: JSON json_contains was illegally rewritten to %v", context, jc.GetOp())
			}
		}
	})
}

func ecSwapAndOr(e *planpb.Expr) *planpb.Expr {
	if e == nil {
		return nil
	}
	cp := proto.Clone(e).(*planpb.Expr)
	switch real := cp.GetExpr().(type) {
	case *planpb.Expr_BinaryExpr:
		left := ecSwapAndOr(real.BinaryExpr.GetLeft())
		right := ecSwapAndOr(real.BinaryExpr.GetRight())
		if real.BinaryExpr.GetOp() == planpb.BinaryExpr_LogicalAnd ||
			real.BinaryExpr.GetOp() == planpb.BinaryExpr_LogicalOr {
			real.BinaryExpr.Left = right
			real.BinaryExpr.Right = left
		} else {
			real.BinaryExpr.Left = left
			real.BinaryExpr.Right = right
		}
	case *planpb.Expr_UnaryExpr:
		real.UnaryExpr.Child = ecSwapAndOr(real.UnaryExpr.GetChild())
	case *planpb.Expr_MatchExpr:
		real.MatchExpr.Predicate = ecSwapAndOr(real.MatchExpr.GetPredicate())
	case *planpb.Expr_ElementFilterExpr:
		real.ElementFilterExpr.Predicate = ecSwapAndOr(real.ElementFilterExpr.GetPredicate())
		real.ElementFilterExpr.ElementExpr = ecSwapAndOr(real.ElementFilterExpr.GetElementExpr())
	case *planpb.Expr_RandomSampleExpr:
		real.RandomSampleExpr.Predicate = ecSwapAndOr(real.RandomSampleExpr.GetPredicate())
	}
	return cp
}

func ecAssertSameEval(t testing.TB, baseline, candidate *planpb.Expr, rows []ecRow, label string) {
	t.Helper()
	for _, row := range rows {
		want := ecEvalTopLevel(t, baseline, row)
		got := ecEvalTopLevel(t, candidate, row)
		if !ecEqualTopResult(want, got) {
			t.Fatalf("%s mismatch on row %q: want=%+v got=%+v\nbaseline:  %v\ncandidate: %v",
				label, row.name, want, got, baseline, candidate)
		}
		if !got.hasElem {
			reordered := ecEvalReordered(t, candidate, row)
			if reordered != got.doc {
				t.Fatalf("%s reordered eval mismatch on row %q: direct=%v reordered=%v\ncandidate: %v",
					label, row.name, got.doc, reordered, candidate)
			}
		}
	}
}

// ---------------------------------------------------------------------------
// Direct AST builders for [AST] edge cases
// ---------------------------------------------------------------------------

func ecInt64Val(v int64) *planpb.GenericValue {
	return &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: v}}
}

func ecFloatVal(v float64) *planpb.GenericValue {
	return &planpb.GenericValue{Val: &planpb.GenericValue_FloatVal{FloatVal: v}}
}

func ecBoolVal(v bool) *planpb.GenericValue {
	return &planpb.GenericValue{Val: &planpb.GenericValue_BoolVal{BoolVal: v}}
}

func ecStrVal(v string) *planpb.GenericValue {
	return &planpb.GenericValue{Val: &planpb.GenericValue_StringVal{StringVal: v}}
}

func ecUnaryEq(col *planpb.ColumnInfo, val *planpb.GenericValue) *planpb.Expr {
	return &planpb.Expr{
		Expr: &planpb.Expr_UnaryRangeExpr{
			UnaryRangeExpr: &planpb.UnaryRangeExpr{
				ColumnInfo: col,
				Op:         planpb.OpType_Equal,
				Value:      val,
			},
		},
	}
}

func ecUnaryNe(col *planpb.ColumnInfo, val *planpb.GenericValue) *planpb.Expr {
	return &planpb.Expr{
		Expr: &planpb.Expr_UnaryRangeExpr{
			UnaryRangeExpr: &planpb.UnaryRangeExpr{
				ColumnInfo: col,
				Op:         planpb.OpType_NotEqual,
				Value:      val,
			},
		},
	}
}

func ecAnd(l, r *planpb.Expr) *planpb.Expr {
	return &planpb.Expr{
		Expr: &planpb.Expr_BinaryExpr{
			BinaryExpr: &planpb.BinaryExpr{Op: planpb.BinaryExpr_LogicalAnd, Left: l, Right: r},
		},
	}
}

func ecOr(l, r *planpb.Expr) *planpb.Expr {
	return &planpb.Expr{
		Expr: &planpb.Expr_BinaryExpr{
			BinaryExpr: &planpb.BinaryExpr{Op: planpb.BinaryExpr_LogicalOr, Left: l, Right: r},
		},
	}
}

func ecNot(child *planpb.Expr) *planpb.Expr {
	return &planpb.Expr{
		Expr: &planpb.Expr_UnaryExpr{
			UnaryExpr: &planpb.UnaryExpr{Op: planpb.UnaryExpr_Not, Child: child},
		},
	}
}

func ecTerm(col *planpb.ColumnInfo, isInField bool, vals ...*planpb.GenericValue) *planpb.Expr {
	return &planpb.Expr{
		Expr: &planpb.Expr_TermExpr{
			TermExpr: &planpb.TermExpr{
				ColumnInfo: col,
				Values:     vals,
				IsInField:  isInField,
			},
		},
	}
}

func ecRunDirectASTCase(t *testing.T, tc ecCase, helper *typeutil.SchemaHelper, rows []ecRow) {
	t.Helper()
	colFloat := &planpb.ColumnInfo{FieldId: ecFieldFloat32, DataType: schemapb.DataType_Float}
	colInt := &planpb.ColumnInfo{FieldId: ecFieldInt64, DataType: schemapb.DataType_Int64}
	colBool := &planpb.ColumnInfo{FieldId: ecFieldBool, DataType: schemapb.DataType_Bool}
	colVarChar := &planpb.ColumnInfo{FieldId: ecFieldVarChar, DataType: schemapb.DataType_VarChar}
	colArrInt := &planpb.ColumnInfo{FieldId: ecFieldArrayInt, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64}
	colTenant := &planpb.ColumnInfo{FieldId: ecFieldTenant, DataType: schemapb.DataType_Int64}
	colPrice := &planpb.ColumnInfo{FieldId: ecFieldPrice, DataType: schemapb.DataType_Int64}

	switch tc.ID {
	case "C04-17":
		in := &planpb.Expr{
			Expr: &planpb.Expr_CallExpr{
				CallExpr: &planpb.CallExpr{
					FunctionName: "fn",
					FunctionParameters: []*planpb.Expr{
						{Expr: &planpb.Expr_ValueExpr{ValueExpr: &planpb.ValueExpr{Value: ecBoolVal(true)}}},
					},
				},
			},
		}
		for _, opt := range []bool{false, true} {
			out := ecRewriteExpr(t, in, opt)
			ce := out.GetCallExpr()
			require.NotNil(t, ce, "opt=%v", opt)
			require.Len(t, ce.GetFunctionParameters(), 1)
			ve := ce.GetFunctionParameters()[0].GetValueExpr()
			require.NotNil(t, ve, "opt=%v: CallExpr bool parameter must stay ValueExpr(bool)", opt)
			require.True(t, ve.GetValue().GetBoolVal())
			ecAssertExecInvariants(t, out, ecInvariantOpts{}, fmt.Sprintf("%s(opt=%v)", tc.ID, opt))
		}
	case "C08-28":
		in := ecOr(ecUnaryEq(colFloat, ecFloatVal(1.0)), ecUnaryEq(colFloat, ecFloatVal(math.NaN())))
		ecVerifyASTEquiv(t, tc.ID, in, rows, true)
	case "C08-29":
		in := ecOr(ecOr(ecUnaryEq(colFloat, ecFloatVal(1.0)), ecUnaryEq(colFloat, ecFloatVal(2.0))), ecUnaryEq(colFloat, ecFloatVal(math.NaN())))
		ecVerifyASTEquiv(t, tc.ID, in, rows, true)
	case "C08-30":
		in := ecAnd(ecUnaryNe(colFloat, ecFloatVal(1.0)), ecUnaryNe(colFloat, ecFloatVal(math.NaN())))
		ecVerifyASTEquiv(t, tc.ID, in, rows, true)
	case "C08-31":
		in := ecTerm(colFloat, false, ecFloatVal(1.0), ecFloatVal(math.NaN()))
		ecVerifyASTEquiv(t, tc.ID, in, rows, true)
	case "C08-32":
		in := ecTerm(colFloat, false, ecFloatVal(math.NaN()), ecFloatVal(math.NaN()))
		ecVerifyASTEquiv(t, tc.ID, in, rows, true)
	case "C08-33":
		in := ecNot(ecTerm(colFloat, false, ecFloatVal(math.NaN()), ecFloatVal(math.NaN())))
		ecVerifyASTEquiv(t, tc.ID, in, rows, true)
	case "C10-01":
		in := ecTerm(colArrInt, true, ecInt64Val(42))
		for _, opt := range []bool{false, true} {
			out := ecRewriteExpr(t, in, opt)
			te := out.GetTermExpr()
			require.NotNil(t, te, "opt=%v: IsInField=true single-value must NOT rewrite to UnaryRangeExpr", opt)
			require.True(t, te.GetIsInField())
			ecAssertSameEval(t, in, out, rows, fmt.Sprintf("%s(opt=%v)", tc.ID, opt))
		}
	case "C10-02":
		in := ecNot(ecTerm(colArrInt, true, ecInt64Val(42)))
		for _, opt := range []bool{false, true} {
			out := ecRewriteExpr(t, in, opt)
			ue := out.GetUnaryExpr()
			require.NotNil(t, ue, "opt=%v: NOT(TermExpr{IsInField:true}) must NOT rewrite to !=", opt)
			require.NotNil(t, ue.GetChild().GetTermExpr())
			require.True(t, ue.GetChild().GetTermExpr().GetIsInField())
			ecAssertSameEval(t, in, out, rows, fmt.Sprintf("%s(opt=%v)", tc.ID, opt))
		}
	case "C10-03":
		in := ecAnd(ecTerm(colArrInt, true, ecInt64Val(1)), ecTerm(colArrInt, true, ecInt64Val(2)))
		for _, opt := range []bool{false, true} {
			out := ecRewriteExpr(t, in, opt)
			require.False(t, rewriter.IsAlwaysFalseExpr(out), "opt=%v: IsInField=true AND must NOT intersect to AlwaysFalse", opt)
			ecAssertSameEval(t, in, out, rows, fmt.Sprintf("%s(opt=%v)", tc.ID, opt))
		}
	case "C10-04":
		in := ecTerm(colInt, false, ecInt64Val(0), nil, ecInt64Val(0), ecInt64Val(5))
		ecVerifyASTEquiv(t, tc.ID, in, rows, false)
	case "C10-05":
		in := ecTerm(colBool, false, nil, ecBoolVal(false), ecBoolVal(true))
		ecVerifyASTEquiv(t, tc.ID, in, rows, false)
	case "C10-06":
		in := ecTerm(colVarChar, false, nil, ecStrVal(""), ecStrVal("a"))
		ecVerifyASTEquiv(t, tc.ID, in, rows, false)
	case "C12-09":
		in := &planpb.Expr{
			Expr: &planpb.Expr_UnaryRangeExpr{
				UnaryRangeExpr: &planpb.UnaryRangeExpr{
					ColumnInfo: &planpb.ColumnInfo{
						FieldId:     ecFieldArrayNested,
						DataType:    schemapb.DataType_Array,
						ElementType: schemapb.DataType_Int64,
						NestedPath:  []string{"0"},
					},
					Op:    planpb.OpType_Equal,
					Value: &planpb.GenericValue{Val: &planpb.GenericValue_ArrayVal{ArrayVal: &planpb.Array{}}},
				},
			},
		}
		for _, opt := range []bool{false, true} {
			out := ecRewriteExpr(t, in, opt)
			require.NotNil(t, out.GetUnaryRangeExpr(), "opt=%v: subscripted array == [] must NOT rewrite to array_length", opt)
			require.Nil(t, out.GetBinaryArithOpEvalRangeExpr())
		}
	case "C12-10":
		in := &planpb.Expr{
			Expr: &planpb.Expr_MatchExpr{
				MatchExpr: &planpb.MatchExpr{
					StructName: "struct_arr",
					MatchType:  planpb.MatchType_MatchAny,
					Predicate: &planpb.Expr{
						Expr: &planpb.Expr_UnaryRangeExpr{
							UnaryRangeExpr: &planpb.UnaryRangeExpr{
								ColumnInfo: &planpb.ColumnInfo{
									FieldId:        ecStructSubArrField,
									DataType:       schemapb.DataType_Array,
									ElementType:    schemapb.DataType_Int64,
									IsElementLevel: true,
								},
								Op:    planpb.OpType_Equal,
								Value: &planpb.GenericValue{Val: &planpb.GenericValue_ArrayVal{ArrayVal: &planpb.Array{}}},
							},
						},
					},
				},
			},
		}
		for _, opt := range []bool{false, true} {
			out := ecRewriteExpr(t, in, opt)
			m := out.GetMatchExpr()
			require.NotNil(t, m, "opt=%v", opt)
			require.NotNil(t, m.GetPredicate().GetUnaryRangeExpr(), "opt=%v: element-level array == [] must NOT rewrite to array_length", opt)
			require.Nil(t, m.GetPredicate().GetBinaryArithOpEvalRangeExpr())
		}
	case "C15-10":
		// Verify parser/rewriter keeps random_sample out of illegal OR factoring.
		in := ecOr(
			&planpb.Expr{Expr: &planpb.Expr_RandomSampleExpr{RandomSampleExpr: &planpb.RandomSampleExpr{
				SampleFactor: 0.1,
				Predicate:    ecUnaryEq(colTenant, ecInt64Val(7)),
			}}},
			ecAnd(ecUnaryEq(colTenant, ecInt64Val(7)), &planpb.Expr{
				Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
					ColumnInfo: colPrice, Op: planpb.OpType_GreaterThan, Value: ecInt64Val(100),
				}},
			}),
		)
		out := ecRewriteExpr(t, in, true)
		ecAssertSameEval(t, in, out, rows, tc.ID)
	case "C15-11":
		// Parsing `(tenant == 7 && element_filter(...)) || (tenant == 7 && price > 100)`
		// must be rejected because element_filter cannot live inside OR.
		_, _, err := ecParsePlan(t, helper, tc.Expr, nil, true, false)
		require.Error(t, err, "%s: element_filter inside OR must be rejected", tc.ID)
	case "C15-13":
		in := ecOr(
			ecAnd(ecTerm(colArrInt, true, ecInt64Val(1)), ecUnaryEq(colTenant, ecInt64Val(7))),
			ecAnd(ecTerm(colArrInt, true, ecInt64Val(1)), &planpb.Expr{
				Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
					ColumnInfo: colPrice, Op: planpb.OpType_GreaterThan, Value: ecInt64Val(100),
				}},
			}),
		)
		ecVerifyASTEquiv(t, tc.ID, in, rows, false)
	default:
		t.Fatalf("unhandled ast_invariant case %s", tc.ID)
	}
}

func ecVerifyASTEquiv(t *testing.T, id string, in *planpb.Expr, rows []ecRow, allowRawNaN bool) {
	t.Helper()
	for _, opt := range []bool{false, true} {
		out := ecRewriteExpr(t, in, opt)
		ecAssertSameEval(t, in, out, rows, fmt.Sprintf("%s(opt=%v)", id, opt))
		ecAssertExecInvariants(t, out, ecInvariantOpts{allowRawNaN: allowRawNaN}, fmt.Sprintf("%s(opt=%v)", id, opt))
		if opt {
			again := ecRewriteExpr(t, out, true)
			ecAssertSameEval(t, out, again, rows, fmt.Sprintf("%s(idempotent)", id))
		}
	}
}

// ---------------------------------------------------------------------------
// Main test entry point
// ---------------------------------------------------------------------------

func TestRewriterEdgeCaseOracle(t *testing.T) {
	ds := ecLoadDataset(t)
	helper := ecBuildSchemaHelper(t)
	rows := ecBuildTortureRows()

	// Partition cases cleanly into pure-rewriter suites vs cross-component suites
	// so `go test ... -run TestRewriterEdgeCaseOracle/Rewriter` runs cleanly even
	// on branches that have not yet rebased onto #56797 (NaN parser rejection) or
	// #56798 (exprutil/delete guards).
	var (
		okEquivCases         []ecCase
		astInvariantCases    []ecCase
		precedenceCases      []ecCase
		foldingGuardCases    []ecCase
		parserNaNCases       []ecCase
		crossCompProxyCases  []ecCase
		classifiedCaseCounts = map[string]int{}
	)

	pureFoldingProxyIDs := map[string]bool{
		"C09-04": true,
		"C09-05": true,
		"C09-06": true,
		"C09-07": true,
		"C09-08": true,
		"C09-15": true,
		"C09-16": true,
	}

	for _, tc := range ds.Cases {
		classifiedCaseCounts[tc.ID]++
		switch tc.ExpectedKind {
		case "ok_equiv":
			okEquivCases = append(okEquivCases, tc)
		case "ast_invariant":
			astInvariantCases = append(astInvariantCases, tc)
		case "parse_error":
			if tc.Category == "ieee754_nan_and_inf" {
				parserNaNCases = append(parserNaNCases, tc)
			} else {
				precedenceCases = append(precedenceCases, tc)
			}
		case "proxy_guard", "proxy_guard_error":
			if pureFoldingProxyIDs[tc.ID] {
				foldingGuardCases = append(foldingGuardCases, tc)
			} else {
				crossCompProxyCases = append(crossCompProxyCases, tc)
			}
		default:
			t.Fatalf("unknown expected_kind %q for case %s", tc.ExpectedKind, tc.ID)
		}
	}

	t.Run("DatasetCoverage", func(t *testing.T) {
		total := len(okEquivCases) + len(astInvariantCases) + len(precedenceCases) +
			len(foldingGuardCases) + len(parserNaNCases) + len(crossCompProxyCases)
		require.Equal(t, len(ds.Cases), total, "every case in rewriter_edge_cases.json must be classified")
		require.Equal(t, len(ds.Cases), len(classifiedCaseCounts), "duplicate case ID detected")
	})

	t.Run("Rewriter", func(t *testing.T) {
		t.Run("DifferentialEquivalence_And_Invariants", func(t *testing.T) {
			for _, tc := range okEquivCases {
				tc := tc
				t.Run(tc.ID+"_"+tc.Category, func(t *testing.T) {
					tpl := ecBuildTemplateValues(t, tc.TemplateValues)

					planNoOpt, rawNoOpt, err := ecParsePlan(t, helper, tc.Expr, tpl, false, false)
					require.NoError(t, err, "expr=%s", tc.Expr)
					exprNoOpt, err := exprutil.ParseExprFromPlan(planNoOpt)
					require.NoError(t, err)

					planOpt, rawOpt, err := ecParsePlan(t, helper, tc.Expr, tpl, true, false)
					require.NoError(t, err, "expr=%s", tc.Expr)
					exprOpt, err := exprutil.ParseExprFromPlan(planOpt)
					require.NoError(t, err)

					require.NotNil(t, rawNoOpt)
					require.NotNil(t, rawOpt)

					invOpts := ecInvariantOpts{rawHasJSONContains: ecHasRawJSONContains(rawOpt)}

					// 1. 3VL equivalence: raw == noopt == opt (+ reordered evaluation).
					ecAssertSameEval(t, rawNoOpt, exprNoOpt, rows, tc.ID+"[raw vs noopt]")
					ecAssertSameEval(t, rawOpt, exprOpt, rows, tc.ID+"[raw vs opt]")

					// 2. Execution-layer structural invariants on BOTH noopt and opt.
					ecAssertExecInvariants(t, exprNoOpt, invOpts, tc.ID+"[noopt]")
					ecAssertExecInvariants(t, exprOpt, invOpts, tc.ID+"[opt]")

					// 3. Idempotence: Rewrite(Rewrite(e)) == Rewrite(e) in 3VL semantics.
					exprOptAgain := ecRewriteExpr(t, exprOpt, true)
					ecAssertSameEval(t, exprOpt, exprOptAgain, rows, tc.ID+"[idempotent]")
					ecAssertExecInvariants(t, exprOptAgain, invOpts, tc.ID+"[idempotent]")

					// 4. Commutativity: swapping AND/OR operands before rewrite preserves 3VL semantics.
					swappedRaw := ecSwapAndOr(rawOpt)
					swappedOpt := ecRewriteExpr(t, swappedRaw, true)
					ecAssertSameEval(t, rawOpt, swappedOpt, rows, tc.ID+"[commuted]")
					ecAssertExecInvariants(t, swappedOpt, invOpts, tc.ID+"[commuted]")

					// 5. Negated 3VL probe: not (<expr>) must match ecTriNot(raw) across all rows.
					if tc.NegatedProbe {
						negStr := fmt.Sprintf("not (%s)", tc.Expr)
						negPlanNoOpt, negRaw, err := ecParsePlan(t, helper, negStr, tpl, false, false)
						require.NoError(t, err, "negated=%s", negStr)
						negExprNoOpt, err := exprutil.ParseExprFromPlan(negPlanNoOpt)
						require.NoError(t, err)

						negPlanOpt, _, err := ecParsePlan(t, helper, negStr, tpl, true, false)
						require.NoError(t, err, "negated=%s", negStr)
						negExprOpt, err := exprutil.ParseExprFromPlan(negPlanOpt)
						require.NoError(t, err)

						negInvOpts := ecInvariantOpts{rawHasJSONContains: ecHasRawJSONContains(negRaw)}
						ecAssertSameEval(t, negRaw, negExprNoOpt, rows, tc.ID+"[not raw vs noopt]")
						ecAssertSameEval(t, negRaw, negExprOpt, rows, tc.ID+"[not raw vs opt]")
						ecAssertExecInvariants(t, negExprNoOpt, negInvOpts, tc.ID+"[not noopt]")
						ecAssertExecInvariants(t, negExprOpt, negInvOpts, tc.ID+"[not opt]")

						for _, row := range rows {
							wantNeg := ecTriNot(ecEvalExpr(t, rawOpt, row))
							gotNeg := ecEvalExpr(t, negExprOpt, row)
							if wantNeg != gotNeg {
								t.Fatalf("%s[not oracle] mismatch on row %q: ecTriNot(raw)=%v negOpt=%v\nraw: %v\nnegOpt: %v",
									tc.ID, row.name, wantNeg, gotNeg, rawOpt, negExprOpt)
							}
						}
					}
				})
			}
		})

		t.Run("DirectAST_Invariants", func(t *testing.T) {
			for _, tc := range astInvariantCases {
				tc := tc
				t.Run(tc.ID+"_"+tc.Category, func(t *testing.T) {
					ecRunDirectASTCase(t, tc, helper, rows)
				})
			}
		})

		t.Run("PrecedenceAndFoldingContracts", func(t *testing.T) {
			for _, tc := range precedenceCases {
				tc := tc
				t.Run(tc.ID+"_precedence", func(t *testing.T) {
					for _, opt := range []bool{false, true} {
						_, _, err := ecParsePlan(t, helper, tc.Expr, nil, opt, false)
						require.Error(t, err, "%s(opt=%v): expected parse error for %s", tc.ID, opt, tc.Expr)
					}
				})
			}

			for _, tc := range foldingGuardCases {
				tc := tc
				t.Run(tc.ID+"_folding", func(t *testing.T) {
					tpl := ecBuildTemplateValues(t, tc.TemplateValues)
					planOpt, _, err := ecParsePlan(t, helper, tc.Expr, tpl, true, false)
					require.NoError(t, err, tc.Expr)
					exprOpt, err := exprutil.ParseExprFromPlan(planOpt)
					require.NoError(t, err)
					ecAssertExecInvariants(t, exprOpt, ecInvariantOpts{}, tc.ID)

					switch tc.ID {
					case "C09-04", "C09-05":
						require.True(t, rewriter.IsAlwaysFalseExpr(exprOpt), "%s must fold to root AlwaysFalse: %v", tc.ID, exprOpt)
					case "C09-06", "C09-15", "C09-16":
						require.True(t, parser.IsAlwaysTruePlan(planOpt), "%s must fold to AlwaysTruePlan so Delete/unlimited Query guard triggers: %v", tc.ID, exprOpt)
					case "C09-07", "C09-08":
						require.NoError(t, exprutil.ValidatePartitionKeyIsolation(exprOpt), "%s dead OR branch should leave valid key_field == 20: %v", tc.ID, exprOpt)
						keys := exprutil.ParseKeys(exprOpt, exprutil.PartitionKey)
						require.Len(t, keys, 1)
						require.Equal(t, int64(20), keys[0].GetInt64Val())
					default:
						t.Fatalf("unhandled folding guard case %s", tc.ID)
					}
				})
			}
		})
	})

	t.Run("CrossComponent", func(t *testing.T) {
		t.Run("ParserNaNRejection", func(t *testing.T) {
			for _, tc := range parserNaNCases {
				tc := tc
				t.Run(tc.ID, func(t *testing.T) {
					tpl := ecBuildTemplateValues(t, tc.TemplateValues)
					for _, opt := range []bool{false, true} {
						_, _, err := ecParsePlan(t, helper, tc.Expr, tpl, opt, false)
						require.Error(t, err, "%s(opt=%v): NaN expression must be rejected: %s", tc.ID, opt, tc.Expr)
					}
				})
			}
		})

		t.Run("PartitionKeyAndDeleteGuards", func(t *testing.T) {
			for _, tc := range crossCompProxyCases {
				tc := tc
				t.Run(tc.ID, func(t *testing.T) {
					tpl := ecBuildTemplateValues(t, tc.TemplateValues)
					switch tc.ID {
					case "C09-01", "C09-02", "C09-03":
						planOpt, _, err := ecParsePlan(t, helper, tc.Expr, tpl, true, false)
						require.NoError(t, err)
						exprOpt, err := exprutil.ParseExprFromPlan(planOpt)
						require.NoError(t, err)
						require.True(t, rewriter.IsAlwaysFalseExpr(exprOpt))
						require.NoError(t, exprutil.ValidatePartitionKeyIsolation(exprOpt))
					case "C09-09":
						planOpt, _, err := ecParsePlan(t, helper, tc.Expr, tpl, true, false)
						require.NoError(t, err)
						exprOpt, err := exprutil.ParseExprFromPlan(planOpt)
						require.NoError(t, err)
						require.NoError(t, exprutil.ValidatePartitionKeyIsolation(exprOpt))
					case "C09-10", "C09-11":
						planOpt, _, err := ecParsePlan(t, helper, tc.Expr, tpl, true, false)
						require.NoError(t, err)
						exprOpt, err := exprutil.ParseExprFromPlan(planOpt)
						require.NoError(t, err)
						require.True(t, rewriter.IsAlwaysFalseExpr(exprOpt))
						require.NoError(t, exprutil.ValidatePartitionKeyIsolation(exprOpt))

						planNoOpt, _, err := ecParsePlan(t, helper, tc.Expr, tpl, false, false)
						require.NoError(t, err)
						exprNoOpt, err := exprutil.ParseExprFromPlan(planNoOpt)
						require.NoError(t, err)
						require.Error(t, exprutil.ValidatePartitionKeyIsolation(exprNoOpt))
					case "C09-12", "C09-13":
						for _, opt := range []bool{false, true} {
							plan, _, err := ecParsePlan(t, helper, tc.Expr, tpl, opt, false)
							require.NoError(t, err, "opt=%v", opt)
							expr, err := exprutil.ParseExprFromPlan(plan)
							require.NoError(t, err)
							require.NoError(t, exprutil.ValidatePartitionKeyIsolation(expr), "opt=%v", opt)
							keys := exprutil.ParseKeys(expr, exprutil.PartitionKey)
							require.NotEmpty(t, keys, "opt=%v", opt)
							require.Equal(t, int64(10), keys[0].GetInt64Val(), "opt=%v", opt)
						}
					case "C09-14":
						for _, opt := range []bool{false, true} {
							plan, _, err := ecParsePlan(t, helper, tc.Expr, tpl, opt, false)
							require.NoError(t, err, "opt=%v", opt)
							expr, err := exprutil.ParseExprFromPlan(plan)
							require.NoError(t, err)
							require.Error(t, exprutil.ValidatePartitionKeyIsolation(expr), "opt=%v", opt)
						}
					case "C09-17", "C09-18":
						// Delete must reject approximate MBF1 bloom filter before constant folding erases it.
						_, _, err := ecParsePlan(t, helper, tc.Expr, tpl, true, true)
						require.Error(t, err, "%s: delete path must reject approximate bloom filter before folding", tc.ID)
					default:
						t.Fatalf("unhandled cross-component proxy guard case %s", tc.ID)
					}
				})
			}
		})
	})
}
