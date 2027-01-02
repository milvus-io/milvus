package translation

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/runtime"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	functioncontext "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Uses authoritative field lookup and the public inference-first import path.
func referenceTranslator(t *testing.T, fields ...*schemapb.FieldSchema) *Translator {
	t.Helper()
	schema, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: fields})
	require.NoError(t, err)
	return NewTranslator(schema, functioncontext.NewFunctionContext(functioncontext.NewFunctionCatalog(nil), nil))
}

// Preserve scalar widths, nullability, varchar bounds and owned native metadata.
func TestTranslateReference(t *testing.T) {
	for _, kind := range []schemapb.DataType{
		schemapb.DataType_Bool, schemapb.DataType_Int8,
		schemapb.DataType_Int16, schemapb.DataType_Int32, schemapb.DataType_Int64, schemapb.DataType_Timestamptz,
		schemapb.DataType_Float, schemapb.DataType_Double, schemapb.DataType_VarChar, schemapb.DataType_String,
	} {
		t.Run(kind.String(), func(t *testing.T) {
			field := &schemapb.FieldSchema{FieldID: 100, Name: "field", DataType: kind, Nullable: true}
			var expected *semantics.Type
			switch kind {
			case schemapb.DataType_VarChar:
				field.TypeParams = []*commonpb.KeyValuePair{{Key: "max_length", Value: "+32"}}
				bound := uint64(32)
				expected = semantics.NewVarCharType(&bound, true)
			case schemapb.DataType_String:
				expected = semantics.NewVarCharType(nil, true)
			default:
				expected = semantics.NewScalarType(kind, true)
			}
			translator := referenceTranslator(t, field)
			column := &planpb.ColumnInfo{FieldId: 100, DataType: kind, Nullable: true}
			source := &planpb.Expr{Expr: &planpb.Expr_ColumnExpr{ColumnExpr: &planpb.ColumnExpr{Info: column}}}
			for _, context := range []*semantics.Type{nil, expected, expected.WithNullability(false)} {
				result, err := translator.FromExpr(source, context)
				require.NoError(t, err)
				require.True(t, result.Type().Equal(expected))
				reference := result.(*expressions.ReferenceExpression)
				require.Equal(t, field.Name, reference.DisplayName())
				exported, err := reference.ToExpr()
				require.NoError(t, err)
				require.True(t, proto.Equal(source, exported))
			}
			if assertions.Enabled {
				var incompatible *semantics.Type
				switch kind {
				case schemapb.DataType_Int64:
					incompatible = semantics.Int32Type
				case schemapb.DataType_VarChar:
					bound := uint64(64)
					incompatible = semantics.NewVarCharType(&bound, true)
				default:
					incompatible = semantics.Int64Type
				}
				require.Panics(t, func() { _, _ = translator.FromExpr(source, incompatible) })
			}
			result, err := translator.FromExpr(source, nil)
			require.NoError(t, err)
			column.FieldId = 999
			require.Equal(t, int64(100), result.(*expressions.ReferenceExpression).FieldID())
		})
	}
}

// Assert trusted source contracts in debug builds while retaining capability refusals in both modes.
func TestTranslateReferenceFailures(t *testing.T) {
	translator := referenceTranslator(t, &schemapb.FieldSchema{FieldID: 100, Name: "age", DataType: schemapb.DataType_Int64})
	for _, test := range []struct {
		name  string
		edit  func(*planpb.Expr)
		cause error
	}{
		{"nil arm", func(e *planpb.Expr) { e.Expr = (*planpb.Expr_ColumnExpr)(nil) }, merr.ErrServiceInternal},
		{"nil payload", func(e *planpb.Expr) { e.Expr = &planpb.Expr_ColumnExpr{} }, merr.ErrServiceInternal},
		{"nil column", func(e *planpb.Expr) { e.GetColumnExpr().Info = nil }, merr.ErrServiceInternal},
		{"missing field", func(e *planpb.Expr) { e.GetColumnExpr().Info.FieldId = 999 }, merr.ErrServiceInternal},
		{"wrong kind", func(e *planpb.Expr) { e.GetColumnExpr().Info.DataType = schemapb.DataType_Int8 }, merr.ErrServiceInternal},
		{"wrong nullable", func(e *planpb.Expr) { e.GetColumnExpr().Info.Nullable = true }, merr.ErrServiceInternal},
		{"wrong flag", func(e *planpb.Expr) { e.GetColumnExpr().Info.IsPrimaryKey = true }, merr.ErrServiceInternal},
		{"path", func(e *planpb.Expr) { e.GetColumnExpr().Info.NestedPath = []string{"x"} }, merr.ErrServiceUnimplemented},
		{"element", func(e *planpb.Expr) { e.GetColumnExpr().Info.IsElementLevel = true }, merr.ErrServiceUnimplemented},
	} {
		t.Run(test.name, func(t *testing.T) {
			source := &planpb.Expr{Expr: &planpb.Expr_ColumnExpr{ColumnExpr: &planpb.ColumnExpr{Info: &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64}}}}
			test.edit(source)
			if test.cause == merr.ErrServiceInternal {
				if assertions.Enabled {
					require.Panics(t, func() { _, _ = translator.FromExpr(source, nil) })
				}
				return
			}
			result, err := translator.FromExpr(source, nil)
			require.Nil(t, result)
			require.ErrorIs(t, err, test.cause)
		})
	}
}

// A missing VARCHAR bound is unbounded; a present bound must be positive.
func TestReferenceBounds(t *testing.T) {
	field := &schemapb.FieldSchema{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar}
	translator := referenceTranslator(t, field)
	result, err := translator.translateReference(&planpb.ColumnInfo{FieldId: 100, DataType: field.DataType}, nil, translatorContext{})
	require.NoError(t, err)
	require.True(t, semantics.NewVarCharType(nil, false).Equal(result.Type()))
	if !assertions.Enabled {
		return
	}
	for _, bound := range []string{"", "0", "-1", "invalid"} {
		field := &schemapb.FieldSchema{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar}
		field.TypeParams = []*commonpb.KeyValuePair{{Key: "max_length", Value: bound}}
		translator := referenceTranslator(t, field)
		require.Panics(t, func() {
			_, _ = translator.translateReference(&planpb.ColumnInfo{FieldId: 100, DataType: field.DataType}, nil, translatorContext{})
		})
	}
}

// Schema lookup includes flattened children; only top-level scalar fields are admitted.
func TestReferenceScope(t *testing.T) {
	child := &schemapb.FieldSchema{FieldID: 101, Name: "items[value]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64}
	schema, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{StructArrayFields: []*schemapb.StructArrayFieldSchema{{Name: "items", Fields: []*schemapb.FieldSchema{child}}}})
	require.NoError(t, err)
	translator := NewTranslator(schema, functioncontext.NewFunctionContext(functioncontext.NewFunctionCatalog(nil), nil))
	column := &planpb.ColumnInfo{FieldId: child.FieldID, DataType: child.DataType, ElementType: child.ElementType}
	result, err := translator.translateReference(column, nil, translatorContext{})
	require.Nil(t, result)
	require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
	for _, path := range [][]string{nil, {"0"}} {
		column.NestedPath = path
		for _, tr := range []*Translator{translator, referenceTranslator(t, child)} {
			result, err = tr.translateReference(column, nil, translatorContext{})
			require.Nil(t, result)
			require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
		}
	}
}

func elementTranslator(t *testing.T, kind schemapb.DataType) *Translator {
	t.Helper()
	field := &schemapb.FieldSchema{
		FieldID: 101, Name: "items[value]", DataType: schemapb.DataType_Array, ElementType: kind,
		TypeParams: []*commonpb.KeyValuePair{{Key: "max_length", Value: "16"}},
	}
	schema, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{StructArrayFields: []*schemapb.StructArrayFieldSchema{{Name: "items", Fields: []*schemapb.FieldSchema{field}}}})
	require.NoError(t, err)
	tr := NewTranslator(schema, runtime.SharedFunctionContext())
	return tr
}

func TestElementReferenceScalarRoundTrip(t *testing.T) {
	for _, kind := range []schemapb.DataType{schemapb.DataType_Bool, schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32, schemapb.DataType_Int64, schemapb.DataType_Float, schemapb.DataType_Double, schemapb.DataType_VarChar, schemapb.DataType_String, schemapb.DataType_Timestamptz} {
		t.Run(kind.String(), func(t *testing.T) {
			scope := translatorContext{fieldScopeId: new(expressions.FieldScopeId)}
			tr := elementTranslator(t, kind)
			value := &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: 1}}
			switch kind {
			case schemapb.DataType_Bool:
				value.Val = &planpb.GenericValue_BoolVal{BoolVal: true}
			case schemapb.DataType_Float, schemapb.DataType_Double:
				value.Val = &planpb.GenericValue_FloatVal{FloatVal: 1.5}
			case schemapb.DataType_VarChar, schemapb.DataType_String:
				value.Val = &planpb.GenericValue_StringVal{StringVal: "abc"}
			}
			for _, nativeKind := range []schemapb.DataType{kind, schemapb.DataType_Array} {
				for _, nullable := range []bool{false, true} {
					column := &planpb.ColumnInfo{FieldId: 101, DataType: nativeKind, ElementType: kind, IsElementLevel: true, Nullable: nullable}
					column.ProtoReflect().SetUnknown([]byte{0xa0, 0x06, 0x01})
					for _, source := range []*planpb.Expr{
						{Expr: &planpb.Expr_ColumnExpr{ColumnExpr: &planpb.ColumnExpr{Info: column}}},
						{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{ColumnInfo: column, Op: planpb.OpType_Equal, Value: value}}},
						{Expr: &planpb.Expr_TermExpr{TermExpr: &planpb.TermExpr{ColumnInfo: column, Values: []*planpb.GenericValue{value}}}},
					} {
						snapshot := proto.Clone(source)
						result, err := tr.fromExpr(source, nil, scope)
						require.NoError(t, err)
						ref, ok := result.(*expressions.ReferenceExpression)
						if !ok {
							ref = result.ChildAt(0).(*expressions.ReferenceExpression)
						}
						require.Same(t, scope.fieldScopeId, ref.FieldScopeId())
						require.Equal(t, nullable, ref.Type().Nullable())
						expectedKind := kind
						if kind == schemapb.DataType_String {
							expectedKind = schemapb.DataType_VarChar
						}
						require.Equal(t, expectedKind, ref.Type().Kind())
						if kind == schemapb.DataType_VarChar {
							bound, found := ref.Type().MaxBytes()
							require.True(t, found)
							require.Equal(t, uint64(16), bound)
						}
						exported, err := result.ToExpr()
						require.NoError(t, err)
						require.True(t, proto.Equal(snapshot, exported))
						require.True(t, proto.Equal(snapshot, source))
					}
				}
			}
		})
	}
}

func TestElementReferenceRangeAndAdmission(t *testing.T) {
	scope := translatorContext{fieldScopeId: new(expressions.FieldScopeId)}
	tr := elementTranslator(t, schemapb.DataType_Int8)
	column := &planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_Int8, ElementType: schemapb.DataType_Int8, IsElementLevel: true, Nullable: true}
	integer := func(n int64) *planpb.GenericValue {
		return &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: n}}
	}
	source := &planpb.Expr{Expr: &planpb.Expr_BinaryRangeExpr{BinaryRangeExpr: &planpb.BinaryRangeExpr{ColumnInfo: column, LowerValue: integer(1), UpperValue: integer(10), LowerInclusive: true}}}
	snapshot := proto.Clone(source)
	result, err := tr.fromExpr(source, nil, scope)
	require.NoError(t, err)
	require.Equal(t, expressions.LogicalKind, result.Kind())
	require.Same(t, result.ChildAt(0).ChildAt(0), result.ChildAt(1).ChildAt(0))
	exported, err := result.ToExpr()
	require.NoError(t, err)
	for i, bound := range []*planpb.Expr{exported.GetBinaryExpr().Left, exported.GetBinaryExpr().Right} {
		require.True(t, proto.Equal(column, bound.GetUnaryRangeExpr().ColumnInfo))
		require.Equal(t, []planpb.OpType{planpb.OpType_GreaterEqual, planpb.OpType_LessThan}[i], bound.GetUnaryRangeExpr().Op)
		require.Equal(t, []int64{1, 10}[i], bound.GetUnaryRangeExpr().Value.GetInt64Val())
	}
	require.True(t, proto.Equal(snapshot, source))
	source.GetBinaryRangeExpr().LowerValue = integer(-200)
	result, err = tr.fromExpr(source, nil, scope)
	require.NoError(t, err)
	require.Equal(t, expressions.OpaqueKind, result.Kind())
	null := &planpb.Expr{Expr: &planpb.Expr_NullExpr{NullExpr: &planpb.NullExpr{ColumnInfo: column, Op: planpb.NullExpr_IsNull}}}
	_, err = tr.fromExpr(null, nil, translatorContext{})
	require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
	result, err = tr.fromExpr(null, nil, scope)
	require.NoError(t, err)
	require.Equal(t, expressions.SpecialFormKind, result.Kind())
	exported, err = result.ToExpr()
	require.NoError(t, err)
	require.True(t, proto.Equal(null, exported))
	for _, wrapper := range []*planpb.Expr{
		{Expr: &planpb.Expr_MatchExpr{MatchExpr: &planpb.MatchExpr{StructName: "items", Predicate: snapshot.(*planpb.Expr)}}},
		{Expr: &planpb.Expr_ElementFilterExpr{ElementFilterExpr: &planpb.ElementFilterExpr{StructName: "items", ElementExpr: snapshot.(*planpb.Expr)}}},
	} {
		plain := NewTranslator(tr.schema, tr.functions)
		result, err = plain.FromExpr(wrapper, nil)
		require.NoError(t, err)
		if result.Kind() == expressions.ElementFilterKind {
			require.Equal(t, expressions.LogicalKind, result.ChildAt(0).Kind())
		} else {
			require.Equal(t, expressions.MatchKind, result.Kind())
		}
		exported, err = result.ToExpr()
		require.NoError(t, err)
		if wrapper.GetElementFilterExpr() != nil {
			require.Equal(t, wrapper.GetElementFilterExpr().StructName, exported.GetElementFilterExpr().StructName)
			require.NotNil(t, exported.GetElementFilterExpr().ElementExpr.GetBinaryExpr())
		} else {
			require.Equal(t, wrapper.GetMatchExpr().StructName, exported.GetMatchExpr().StructName)
			require.NotNil(t, exported.GetMatchExpr().Predicate.GetBinaryExpr())
		}
	}
}

func TestFloatElementNarrowing(t *testing.T) {
	tr := elementTranslator(t, schemapb.DataType_Float)
	column := &planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_Float, ElementType: schemapb.DataType_Float, IsElementLevel: true}
	value := &planpb.GenericValue{Val: &planpb.GenericValue_FloatVal{FloatVal: 0.1}}
	for _, body := range []*planpb.Expr{
		{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{ColumnInfo: column, Op: planpb.OpType_Equal, Value: value}}},
		{Expr: &planpb.Expr_TermExpr{TermExpr: &planpb.TermExpr{ColumnInfo: column, Values: []*planpb.GenericValue{value}}}},
	} {
		for _, source := range []*planpb.Expr{
			{Expr: &planpb.Expr_MatchExpr{MatchExpr: &planpb.MatchExpr{StructName: "items", Predicate: body}}},
			{Expr: &planpb.Expr_ElementFilterExpr{ElementFilterExpr: &planpb.ElementFilterExpr{StructName: "items", ElementExpr: body}}},
		} {
			before := proto.Clone(source)
			result, err := tr.FromExpr(source, nil)
			require.NoError(t, err)
			exported, err := result.ToExpr()
			require.NoError(t, err)
			want := proto.CloneOf(source)
			predicate := want.GetMatchExpr().GetPredicate()
			if predicate == nil {
				predicate = want.GetElementFilterExpr().GetElementExpr()
			}
			if term := predicate.GetTermExpr(); term != nil {
				term.Values[0].Val = &planpb.GenericValue_FloatVal{FloatVal: float64(float32(0.1))}
			} else {
				predicate.GetUnaryRangeExpr().Value.Val = &planpb.GenericValue_FloatVal{FloatVal: float64(float32(0.1))}
			}
			require.True(t, proto.Equal(want, exported), "expected %v, got %v", want, exported)
			require.True(t, proto.Equal(before, source))
		}
	}
}

func TestElementReferenceRefusals(t *testing.T) {
	for _, test := range []struct {
		kind  schemapb.DataType
		value *planpb.GenericValue
	}{
		{schemapb.DataType_Int8, &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: 200}}},
		{schemapb.DataType_VarChar, &planpb.GenericValue{Val: &planpb.GenericValue_StringVal{StringVal: "longer than sixteen bytes"}}},
	} {
		t.Run(test.kind.String(), func(t *testing.T) {
			scope := translatorContext{fieldScopeId: new(expressions.FieldScopeId)}
			tr := elementTranslator(t, test.kind)
			column := &planpb.ColumnInfo{FieldId: 101, DataType: test.kind, ElementType: test.kind, IsElementLevel: true}
			for _, source := range []*planpb.Expr{
				{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{ColumnInfo: column, Op: planpb.OpType_Equal, Value: test.value}}},
				{Expr: &planpb.Expr_TermExpr{TermExpr: &planpb.TermExpr{ColumnInfo: column, Values: []*planpb.GenericValue{test.value}}}},
			} {
				snapshot := proto.Clone(source)
				_, err := tr.fromExpr(source, nil, scope)
				require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
				require.True(t, proto.Equal(snapshot, source))
			}
		})
	}
	scope := translatorContext{fieldScopeId: new(expressions.FieldScopeId)}
	tr := elementTranslator(t, schemapb.DataType_Int64)
	column := &planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_Int64, ElementType: schemapb.DataType_Int64, IsElementLevel: true}
	comparison := &planpb.Expr{Expr: &planpb.Expr_CompareExpr{CompareExpr: &planpb.CompareExpr{LeftColumnInfo: column, RightColumnInfo: column, Op: planpb.OpType_Equal}}}
	_, err := tr.fromExpr(comparison, nil, scope)
	require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
	column.NestedPath = []string{"0"}
	_, err = tr.translateReference(column, nil, scope)
	require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
	for _, kind := range []schemapb.DataType{schemapb.DataType_JSON, schemapb.DataType_Array, schemapb.DataType_FloatVector} {
		tr = elementTranslator(t, kind)
		column = &planpb.ColumnInfo{FieldId: 101, DataType: kind, ElementType: kind, IsElementLevel: true}
		_, err = tr.translateReference(column, nil, scope)
		require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
	}
}

func elementNullTranslator(t *testing.T) *Translator {
	t.Helper()
	leaf := &schemapb.TypeSchema{Kind: &schemapb.TypeSchema_LeafType{LeafType: schemapb.DataType_Int64}}
	array := &schemapb.TypeSchema{Kind: &schemapb.TypeSchema_ArrayElement{ArrayElement: leaf}, Nullable: true}
	schema, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "age", DataType: schemapb.DataType_Int64, Nullable: true}},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{{FieldID: 104, Name: "items", Fields: []*schemapb.FieldSchema{
			{FieldID: 101, Name: "items[value]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, ElementNullable: true},
			{
				FieldID: 102, Name: "items[vec]", DataType: schemapb.DataType_ArrayOfVector, ElementType: schemapb.DataType_FloatVector, ElementNullable: true,
				TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "4"}},
			},
			{
				FieldID: 103, Name: "items[nested]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Array, ElementNullable: true,
				TypeSchema: &schemapb.TypeSchema{Kind: &schemapb.TypeSchema_ArrayElement{ArrayElement: array}},
			},
		}}},
	})
	require.NoError(t, err)
	return NewTranslator(schema, runtime.SharedFunctionContext())
}

func elementNull(id int64, kind schemapb.DataType, op planpb.NullExpr_NullOp) *planpb.Expr {
	return &planpb.Expr{Expr: &planpb.Expr_NullExpr{NullExpr: &planpb.NullExpr{
		ColumnInfo: &planpb.ColumnInfo{FieldId: id, DataType: kind, ElementType: kind, IsElementLevel: true, Nullable: true}, Op: op,
	}}}
}
