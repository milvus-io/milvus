package translation

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

func textMatchFixture(t *testing.T, kind schemapb.DataType, nullable bool) (*Translator, *planpb.Expr) {
	t.Helper()
	field := &schemapb.FieldSchema{FieldID: 100, Name: "doc", DataType: kind, Nullable: nullable}
	if kind == schemapb.DataType_VarChar {
		field.TypeParams = []*commonpb.KeyValuePair{{Key: "max_length", Value: "32"}}
	}
	translator := referenceTranslator(t, field)
	return translator, &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
		ColumnInfo: &planpb.ColumnInfo{FieldId: 100, DataType: kind, Nullable: nullable},
		Op:         planpb.OpType_TextMatch,
		Value:      &planpb.GenericValue{Val: &planpb.GenericValue_StringVal{StringVal: "A C"}},
	}}}
}

// Admitted TextMatch becomes a typed leaf; unsupported operators and shapes remain opaque.
func TestTranslateTextMatch(t *testing.T) {
	for _, kind := range []schemapb.DataType{schemapb.DataType_VarChar, schemapb.DataType_String} {
		for _, nullable := range []bool{false, true} {
			t.Run(kind.String()+"/nullable="+boolString(nullable), func(t *testing.T) {
				translator, source := textMatchFixture(t, kind, nullable)
				before := proto.Clone(source)
				result, err := translator.FromExpr(source, nil)
				require.NoError(t, err)
				node := result.(*expressions.TextMatchExpression)
				require.Equal(t, expressions.TextMatchKind, node.Kind())
				require.Same(t, semantics.BoolTypeNullable, node.Type())
				require.Equal(t, planpb.OpType_TextMatch, node.Op())
				require.Equal(t, "A C", node.Literal())
				require.Equal(t, int64(100), node.Reference().FieldID())
				require.Empty(t, node.ExtraValues())
				exported, err := node.ToExpr()
				require.NoError(t, err)
				require.True(t, proto.Equal(source, exported))
				require.True(t, proto.Equal(before, source))
			})
		}
	}
	for _, op := range []planpb.OpType{planpb.OpType_PhraseMatch, planpb.OpType_TextMatchFuzzy} {
		t.Run(op.String(), func(t *testing.T) {
			translator, source := textMatchFixture(t, schemapb.DataType_VarChar, false)
			source.GetUnaryRangeExpr().Op = op
			result, err := translator.FromExpr(source, nil)
			require.NoError(t, err)
			require.Equal(t, expressions.OpaqueKind, result.Kind())
			exported, err := result.ToExpr()
			require.NoError(t, err)
			require.Same(t, source, exported)
		})
	}
}

// Execution options are retained verbatim on the typed leaf.
func TestTranslateTextMatchOptions(t *testing.T) {
	translator, source := textMatchFixture(t, schemapb.DataType_VarChar, false)
	options := []*planpb.GenericValue{{Val: &planpb.GenericValue_Int64Val{Int64Val: 1}}}
	source.GetUnaryRangeExpr().ExtraValues = options
	result, err := translator.FromExpr(source, nil)
	require.NoError(t, err)
	node := result.(*expressions.TextMatchExpression)
	require.Len(t, node.ExtraValues(), 1)
	require.True(t, proto.Equal(options[0], node.ExtraValues()[0]))
	exported, err := node.ToExpr()
	require.NoError(t, err)
	require.True(t, proto.Equal(source, exported))
}

// Unsupported columns, templates and unknown fields stay opaque; malformed payloads assert.
func TestTranslateTextMatchRefusals(t *testing.T) {
	base := func(mutate func(*Translator, *planpb.Expr)) (*Translator, *planpb.Expr) {
		translator, source := textMatchFixture(t, schemapb.DataType_VarChar, false)
		mutate(translator, source)
		return translator, source
	}
	for name, mutate := range map[string]func(*Translator, *planpb.Expr){
		"int column": func(_ *Translator, e *planpb.Expr) {
			e.GetUnaryRangeExpr().ColumnInfo.DataType = schemapb.DataType_Int64
		},
		"json path": func(_ *Translator, e *planpb.Expr) {
			e.GetUnaryRangeExpr().ColumnInfo.NestedPath = []string{"0"}
		},
		"element level": func(_ *Translator, e *planpb.Expr) {
			e.GetUnaryRangeExpr().ColumnInfo.IsElementLevel = true
		},
		"template variable": func(_ *Translator, e *planpb.Expr) {
			e.GetUnaryRangeExpr().TemplateVariableName = "bound"
		},
		"template predicate": func(_ *Translator, e *planpb.Expr) {
			e.IsTemplate = true
		},
		"unknown option": func(_ *Translator, e *planpb.Expr) {
			e.GetUnaryRangeExpr().ExtraValues = []*planpb.GenericValue{{Val: &planpb.GenericValue_Int64Val{Int64Val: 1}}}
			e.GetUnaryRangeExpr().ExtraValues[0].ProtoReflect().SetUnknown([]byte{0xa0, 0x06, 1})
		},
		"unknown node": func(_ *Translator, e *planpb.Expr) {
			e.GetUnaryRangeExpr().ProtoReflect().SetUnknown([]byte{0xa0, 0x06, 1})
		},
		"unknown source": func(_ *Translator, e *planpb.Expr) {
			e.ProtoReflect().SetUnknown([]byte{0xa0, 0x06, 1})
		},
	} {
		t.Run(name, func(t *testing.T) {
			translator, source := base(mutate)
			before := proto.Clone(source)
			result, err := translator.FromExpr(source, nil)
			require.NoError(t, err)
			require.Equal(t, expressions.OpaqueKind, result.Kind())
			exported, err := result.ToExpr()
			require.NoError(t, err)
			require.Same(t, source, exported)
			require.True(t, proto.Equal(before, source))
		})
	}
}

// Malformed native payloads violate translator preconditions and assert rather than fall back.
func TestTranslateTextMatchAssertions(t *testing.T) {
	if !assertions.Enabled {
		t.Skip("assertions disabled")
	}
	for name, mutate := range map[string]func(*planpb.Expr){
		"missing column": func(e *planpb.Expr) {
			e.GetUnaryRangeExpr().ColumnInfo = nil
		},
		"missing value": func(e *planpb.Expr) {
			e.GetUnaryRangeExpr().Value = nil
		},
		"non-string value": func(e *planpb.Expr) {
			e.GetUnaryRangeExpr().Value = &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: 1}}
		},
	} {
		t.Run(name, func(t *testing.T) {
			translator, source := textMatchFixture(t, schemapb.DataType_VarChar, false)
			mutate(source)
			require.Panics(t, func() { _, _ = translator.FromExpr(source, nil) })
		})
	}
}

func boolString(value bool) string {
	if value {
		return "true"
	}
	return "false"
}
