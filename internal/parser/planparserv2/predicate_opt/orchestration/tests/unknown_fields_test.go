package tests

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type unknownFixture struct {
	source  *planpb.Expr
	numeric bool
	// Complete retained subtrees; typed reconstruction may omit unknown fields.
	retained []string
}

func unknownFieldFixtures() map[string]unknownFixture {
	column := func(id int64) *planpb.ColumnInfo {
		return &planpb.ColumnInfo{FieldId: id, DataType: schemapb.DataType_Int64}
	}
	integer := func(n int64) *planpb.GenericValue {
		return &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: n}}
	}
	literal := func(n int64) *planpb.Expr {
		return &planpb.Expr{Expr: &planpb.Expr_ValueExpr{ValueExpr: &planpb.ValueExpr{Value: integer(n)}}}
	}
	lower := func(n int64) *planpb.Expr {
		return &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{ColumnInfo: column(100), Op: planpb.OpType_GreaterThan, Value: integer(n)}}}
	}
	yes := func() *planpb.Expr {
		return &planpb.Expr{Expr: &planpb.Expr_AlwaysTrueExpr{AlwaysTrueExpr: &planpb.AlwaysTrueExpr{}}}
	}
	vectorNull := func() *planpb.Expr {
		return &planpb.Expr{Expr: &planpb.Expr_NullExpr{NullExpr: &planpb.NullExpr{
			ColumnInfo: &planpb.ColumnInfo{FieldId: 108, DataType: schemapb.DataType_FloatVector, ElementType: schemapb.DataType_FloatVector, IsElementLevel: true, Nullable: true},
			Op:         planpb.NullExpr_IsNull,
		}}}
	}
	fixtures := map[string]unknownFixture{
		"term_expr":                       {source: &planpb.Expr{Expr: &planpb.Expr_TermExpr{TermExpr: &planpb.TermExpr{ColumnInfo: column(100), Values: []*planpb.GenericValue{integer(1), integer(3)}}}}},
		"unary_expr":                      {source: &planpb.Expr{Expr: &planpb.Expr_UnaryExpr{UnaryExpr: &planpb.UnaryExpr{Op: planpb.UnaryExpr_Not, Child: lower(7)}}}},
		"binary_expr":                     {source: &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{Op: planpb.BinaryExpr_LogicalAnd, Left: lower(7), Right: lower(10)}}}},
		"compare_expr":                    {source: &planpb.Expr{Expr: &planpb.Expr_CompareExpr{CompareExpr: &planpb.CompareExpr{LeftColumnInfo: column(100), RightColumnInfo: column(101), Op: planpb.OpType_LessThan}}}},
		"unary_range_expr":                {source: lower(7)},
		"binary_range_expr":               {source: &planpb.Expr{Expr: &planpb.Expr_BinaryRangeExpr{BinaryRangeExpr: &planpb.BinaryRangeExpr{ColumnInfo: column(100), LowerValue: integer(1), UpperValue: integer(9), LowerInclusive: true, UpperInclusive: true}}}},
		"binary_arith_op_eval_range_expr": {source: &planpb.Expr{Expr: &planpb.Expr_BinaryArithOpEvalRangeExpr{BinaryArithOpEvalRangeExpr: &planpb.BinaryArithOpEvalRangeExpr{ColumnInfo: column(100), ArithOp: planpb.ArithOpType_Add, RightOperand: integer(1), Op: planpb.OpType_Equal, Value: integer(7)}}}},
		"binary_arith_expr":               {source: &planpb.Expr{Expr: &planpb.Expr_BinaryArithExpr{BinaryArithExpr: &planpb.BinaryArithExpr{Left: literal(1), Right: literal(2), Op: planpb.ArithOpType_Add}}}, numeric: true},
		"value_expr":                      {source: &planpb.Expr{Expr: &planpb.Expr_ValueExpr{ValueExpr: &planpb.ValueExpr{Value: &planpb.GenericValue{Val: &planpb.GenericValue_BoolVal{BoolVal: true}}}}}},
		"column_expr":                     {source: &planpb.Expr{Expr: &planpb.Expr_ColumnExpr{ColumnExpr: &planpb.ColumnExpr{Info: &planpb.ColumnInfo{FieldId: 102, DataType: schemapb.DataType_Bool}}}}},
		"always_true_expr":                {source: yes()},
		"null_expr":                       {source: &planpb.Expr{Expr: &planpb.Expr_NullExpr{NullExpr: &planpb.NullExpr{ColumnInfo: column(100), Op: planpb.NullExpr_IsNull}}}},
		"exists_expr":                     {source: &planpb.Expr{Expr: &planpb.Expr_ExistsExpr{ExistsExpr: &planpb.ExistsExpr{Info: &planpb.ColumnInfo{FieldId: 103, DataType: schemapb.DataType_JSON, NestedPath: []string{"a"}}}}}, retained: []string{"exists_expr"}},
		"json_contains_expr":              {source: &planpb.Expr{Expr: &planpb.Expr_JsonContainsExpr{JsonContainsExpr: &planpb.JSONContainsExpr{ColumnInfo: &planpb.ColumnInfo{FieldId: 103, DataType: schemapb.DataType_JSON}, Op: planpb.JSONContainsExpr_Contains, Elements: []*planpb.GenericValue{{Val: &planpb.GenericValue_ArrayVal{ArrayVal: &planpb.Array{Array: []*planpb.GenericValue{integer(2)}, SameType: true, ElementType: schemapb.DataType_Int64}}}}}}}, retained: []string{"json_contains_expr"}},
		"call_expr":                       {source: &planpb.Expr{Expr: &planpb.Expr_CallExpr{CallExpr: &planpb.CallExpr{FunctionName: "opaque_predicate", FunctionParameters: []*planpb.Expr{literal(7)}}}}, retained: []string{"call_expr"}},
		"random_sample_expr":              {source: &planpb.Expr{Expr: &planpb.Expr_RandomSampleExpr{RandomSampleExpr: &planpb.RandomSampleExpr{SampleFactor: 0.25, Predicate: lower(7)}}}, retained: []string{"random_sample_expr"}},
		"gisfunction_filter_expr":         {source: &planpb.Expr{Expr: &planpb.Expr_GisfunctionFilterExpr{GisfunctionFilterExpr: &planpb.GISFunctionFilterExpr{ColumnInfo: &planpb.ColumnInfo{FieldId: 104, DataType: schemapb.DataType_Geometry}, Op: planpb.GISFunctionFilterExpr_DWithin, WktString: "POINT (1 2)", Distance: 3}}}, retained: []string{"gisfunction_filter_expr"}},
		"timestamptz_arith_compare_expr":  {source: &planpb.Expr{Expr: &planpb.Expr_TimestamptzArithCompareExpr{TimestamptzArithCompareExpr: &planpb.TimestamptzArithCompareExpr{TimestamptzColumn: &planpb.ColumnInfo{FieldId: 105, DataType: schemapb.DataType_Timestamptz}, ArithOp: planpb.ArithOpType_Add, Interval: &planpb.Interval{Days: 1}, CompareOp: planpb.OpType_LessThan, CompareValue: integer(100)}}}, retained: []string{"timestamptz_arith_compare_expr"}},
		"element_filter_expr":             {source: &planpb.Expr{Expr: &planpb.Expr_ElementFilterExpr{ElementFilterExpr: &planpb.ElementFilterExpr{StructName: "items", ElementExpr: vectorNull(), Predicate: &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{Op: planpb.BinaryExpr_LogicalAnd, Left: lower(7), Right: lower(10)}}}}}}, retained: []string{"element_filter_expr.element_expr"}},
		"match_expr":                      {source: &planpb.Expr{Expr: &planpb.Expr_MatchExpr{MatchExpr: &planpb.MatchExpr{StructName: "items", Predicate: vectorNull(), MatchType: planpb.MatchType_MatchAny}}}, retained: []string{"match_expr"}},
		"bloom_filter_expr":               {source: &planpb.Expr{Expr: &planpb.Expr_BloomFilterExpr{BloomFilterExpr: &planpb.BloomFilterExpr{ColumnInfo: column(100), FilterBlob: []byte("opaque fixture")}}}, retained: []string{"bloom_filter_expr"}},
		"roaring_filter_expr":             {source: &planpb.Expr{Expr: &planpb.Expr_RoaringFilterExpr{RoaringFilterExpr: &planpb.RoaringFilterExpr{ColumnInfo: column(100), BitmapBlob: []byte("opaque fixture")}}}, retained: []string{"roaring_filter_expr"}},
		"value_set_expr":                  {source: &planpb.Expr{Expr: &planpb.Expr_ValueSetExpr{ValueSetExpr: &planpb.ValueSetExpr{ColumnInfo: column(100), ValueBlob: []byte("opaque fixture")}}}, retained: []string{"value_set_expr"}},
	}
	return fixtures
}

// Walk populated messages by field path, including envelopes, repeated values,
// Array elements and Interval. Empty optional fields are not fabricated.
func walkUnknownMessages(message protoreflect.Message, path string, visit func(string, protoreflect.Message)) {
	visit(path, message)
	message.Range(func(field protoreflect.FieldDescriptor, value protoreflect.Value) bool {
		if field.Kind() != protoreflect.MessageKind {
			return true
		}
		next := string(field.Name())
		if path != "" {
			next = path + "." + next
		}
		if field.IsList() {
			for i := 0; i < value.List().Len(); i++ {
				walkUnknownMessages(value.List().Get(i).Message(), fmt.Sprintf("%s[%d]", next, i), visit)
			}
		} else {
			walkUnknownMessages(value.Message(), next, visit)
		}
		return true
	})
}

// Every current Expr arm is independently exercised at its envelope, payload and
// populated nested messages. Injection survives a wire roundtrip before Optimize.
func TestUnknownFieldsAllVariants(t *testing.T) {
	helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "age", DataType: schemapb.DataType_Int64},
		{FieldID: 101, Name: "other", DataType: schemapb.DataType_Int64},
		{FieldID: 102, Name: "flag", DataType: schemapb.DataType_Bool},
		{FieldID: 106, Name: "numbers", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64},
	}, StructArrayFields: []*schemapb.StructArrayFieldSchema{{FieldID: 107, Name: "items", Fields: []*schemapb.FieldSchema{
		{
			FieldID: 108, Name: "items[vec]", DataType: schemapb.DataType_ArrayOfVector, ElementType: schemapb.DataType_FloatVector, ElementNullable: true,
			TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "4"}},
		},
		{FieldID: 109, Name: "items[value]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, ElementNullable: true},
	}}}})
	require.NoError(t, err)
	fixtures := unknownFieldFixtures()
	fields := (&planpb.Expr{}).ProtoReflect().Descriptor().Oneofs().ByName("expr").Fields()
	require.Len(t, fixtures, fields.Len())
	for i := 0; i < fields.Len(); i++ {
		require.Contains(t, fixtures, string(fields.Get(i).Name()))
	}
	// Typed null tests rebuild the body; only the vector controls require opaque retention.
	for _, name := range []string{"match_expr", "element_filter_expr"} {
		source := proto.Clone(fixtures[name].source).(*planpb.Expr)
		body := source.GetMatchExpr().GetPredicate()
		if filter := source.GetElementFilterExpr(); filter != nil {
			body = filter.ElementExpr
		}
		body.GetNullExpr().ColumnInfo = &planpb.ColumnInfo{FieldId: 109, DataType: schemapb.DataType_Int64, ElementType: schemapb.DataType_Int64, IsElementLevel: true, Nullable: true}
		fixtures["typed_"+name] = unknownFixture{source: source}
	}
	// Include the opaque text branch of the otherwise typed UnaryRangeExpr.
	text := &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{ColumnInfo: &planpb.ColumnInfo{FieldId: 200, DataType: schemapb.DataType_VarChar}, Op: planpb.OpType_PhraseMatch, Value: &planpb.GenericValue{Val: &planpb.GenericValue_StringVal{StringVal: "a b"}}, ExtraValues: []*planpb.GenericValue{{Val: &planpb.GenericValue_Int64Val{Int64Val: 2}}}}}}
	fixtures["opaque_text"] = unknownFixture{source: text, retained: []string{"unary_range_expr"}}
	// Exercise conditional opaque arithmetic as well as ordinary typed paths.
	arrayLength := proto.Clone(fixtures["binary_arith_op_eval_range_expr"].source).(*planpb.Expr)
	arrayLength.GetBinaryArithOpEvalRangeExpr().ArithOp = planpb.ArithOpType_ArrayLength
	arrayLength.GetBinaryArithOpEvalRangeExpr().ColumnInfo = &planpb.ColumnInfo{FieldId: 106, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64}
	arrayLength.GetBinaryArithOpEvalRangeExpr().RightOperand = nil
	fixtures["array_length"] = unknownFixture{source: arrayLength, retained: []string{"binary_arith_op_eval_range_expr.value"}}
	bitwise := proto.Clone(fixtures["binary_arith_op_eval_range_expr"].source).(*planpb.Expr)
	bitwise.GetBinaryArithOpEvalRangeExpr().ArithOp = planpb.ArithOpType_BitAnd
	fixtures["bitwise_comparison"] = unknownFixture{source: bitwise, retained: []string{"binary_arith_op_eval_range_expr.value"}}
	callOpaque := proto.Clone(fixtures["call_expr"].source).(*planpb.Expr)
	callOpaque.GetCallExpr().FunctionParameters = []*planpb.Expr{proto.Clone(fixtures["json_contains_expr"].source).(*planpb.Expr)}
	fixtures["call_opaque_argument"] = unknownFixture{source: callOpaque, retained: []string{"call_expr.function_parameters[0].json_contains_expr"}}
	for name, fixture := range fixtures {
		t.Run(name, func(t *testing.T) {
			predicate := func(source *planpb.Expr) *planpb.Expr {
				if fixture.numeric {
					return &planpb.Expr{Expr: &planpb.Expr_CallExpr{CallExpr: &planpb.CallExpr{FunctionName: "numeric_predicate", FunctionParameters: []*planpb.Expr{source}}}}
				}
				return source
			}
			_, err := orchestration.Optimize(predicate(fixture.source), helper, func(*planpb.Expr) error { return nil })
			require.NoError(t, err, "baseline must be admitted before metadata injection")
			var paths []string
			walkUnknownMessages(fixture.source.ProtoReflect(), "", func(path string, _ protoreflect.Message) { paths = append(paths, path) })
			for _, path := range paths {
				t.Run("at="+path, func(t *testing.T) {
					source := proto.Clone(fixture.source).(*planpb.Expr)
					marker := protowire.AppendVarint(protowire.AppendTag(nil, 100, protowire.VarintType), 73)
					var annotated proto.Message
					walkUnknownMessages(source.ProtoReflect(), "", func(p string, m protoreflect.Message) {
						if p == path {
							require.Nil(t, m.Descriptor().Fields().ByNumber(100))
							m.SetUnknown(marker)
							annotated = proto.Clone(m.Interface())
						}
					})
					wire, err := proto.Marshal(source)
					require.NoError(t, err)
					decoded := &planpb.Expr{}
					require.NoError(t, proto.Unmarshal(wire, decoded))
					source = predicate(decoded)
					retained := false
					for _, prefix := range fixture.retained {
						if path == prefix || strings.HasPrefix(path, prefix+".") {
							retained = true
						}
					}
					if name == "call_opaque_argument" && path == "call_expr" {
						retained = true
					}
					for _, nested := range []bool{false, true} {
						input := source
						if nested {
							input = &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{Op: planpb.BinaryExpr_LogicalAnd, Left: source, Right: &planpb.Expr{Expr: &planpb.Expr_AlwaysTrueExpr{AlwaysTrueExpr: &planpb.AlwaysTrueExpr{}}}}}}
						}
						before := proto.Clone(input)
						validated := false
						candidate, err := orchestration.Optimize(input, helper, func(*planpb.Expr) error { validated = true; return nil })
						require.NoError(t, err)
						require.True(t, validated)
						// Compare recognized output against the same pipeline without
						// unknown bytes. Do not require reconstructed messages to copy them.
						control, err := orchestration.Optimize(withoutUnknownFields(input), helper, func(*planpb.Expr) error { return nil })
						require.NoError(t, err)
						require.True(t, proto.Equal(withoutUnknownFields(control), withoutUnknownFields(candidate)))
						if retained {
							count := 0
							walkUnknownMessages(candidate.ProtoReflect(), "", func(_ string, m protoreflect.Message) {
								if len(m.GetUnknown()) != 0 {
									count++
									require.Equal(t, marker, []byte(m.GetUnknown()))
									require.True(t, proto.Equal(annotated, m.Interface()))
								}
							})
							require.Equal(t, 1, count, "opaque payload retains its unknown bytes")
						}
						if name == "element_filter_expr" && !nested {
							filter := candidate.GetElementFilterExpr()
							require.Same(t, source.GetElementFilterExpr().ElementExpr, filter.ElementExpr)
							require.True(t, proto.Equal(withoutUnknownFields(filter.Predicate), withoutUnknownFields(source.GetElementFilterExpr().Predicate.GetBinaryExpr().Right)), "document bounds should simplify to age > 10")
						}

						require.True(t, proto.Equal(before, input))
					}
				})
			}
		})
	}
}

// A future oneof arm can populate only unknown bytes in an older decoder.
// No recognized operation exists to optimize. This is an unsupported-variant
// refusal, independent of unknown-field metadata on recognized expressions.
func TestUnknownExprVariantRefusal(t *testing.T) {
	helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{})
	require.NoError(t, err)
	wire := protowire.AppendBytes(protowire.AppendTag(nil, 100, protowire.BytesType), []byte{8, 1})
	source := &planpb.Expr{}
	require.NoError(t, proto.Unmarshal(wire, source))
	require.Nil(t, source.Expr)
	before := proto.Clone(source)
	validate := func(*planpb.Expr) error { t.Fatal("unknown variant reached validation"); return nil }
	candidate, err := orchestration.Optimize(source, helper, validate)
	require.Nil(t, candidate)
	require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
	require.Contains(t, err.Error(), "predicate translation: type inference")
	require.Contains(t, err.Error(), "unsupported expression")
	require.Same(t, source, orchestration.Apply(source, helper, validate))
	require.True(t, proto.Equal(before, source))
}

func withoutUnknownFields(source *planpb.Expr) *planpb.Expr {
	copy := proto.Clone(source).(*planpb.Expr)
	walkUnknownMessages(copy.ProtoReflect(), "", func(_ string, m protoreflect.Message) { m.SetUnknown(nil) })
	return copy
}

// Schema metadata is also ignored when deriving recognized field types.
func TestUnknownSchemaFieldsIgnored(t *testing.T) {
	for _, array := range []bool{false, true} {
		field := &schemapb.FieldSchema{FieldID: 100, Name: "field", DataType: schemapb.DataType_Int64}
		source := unknownFieldFixtures()["unary_range_expr"].source
		if array {
			field.DataType = schemapb.DataType_Array
			field.ElementType = schemapb.DataType_Int64
			source = &planpb.Expr{Expr: &planpb.Expr_BinaryArithOpEvalRangeExpr{BinaryArithOpEvalRangeExpr: &planpb.BinaryArithOpEvalRangeExpr{ColumnInfo: &planpb.ColumnInfo{FieldId: 100, DataType: field.DataType, ElementType: field.ElementType}, ArithOp: planpb.ArithOpType_ArrayLength, Op: planpb.OpType_GreaterThan, Value: &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: 1}}}}}
		}
		field.ProtoReflect().SetUnknown(protowire.AppendVarint(protowire.AppendTag(nil, 100, protowire.VarintType), 73))
		before := proto.Clone(field)
		helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{field}})
		require.NoError(t, err)
		validated := false
		candidate, err := orchestration.Optimize(source, helper, func(*planpb.Expr) error { validated = true; return nil })
		require.NoError(t, err)
		require.NotNil(t, candidate)
		require.True(t, validated)
		require.True(t, proto.Equal(before, field))
	}
}
