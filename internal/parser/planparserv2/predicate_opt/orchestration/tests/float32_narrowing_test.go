package tests

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	parser "github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Field literals are narrowed only in the candidate, never in the fallback.
func TestPipelineFloat32Narrowing(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	for _, item := range []*paramtable.ParamItem{&params.ProxyCfg.EnablePredicateOptimization, &params.CommonCfg.EnabledOptimizeExpr} {
		old := item.SwapTempValue("false")
		t.Cleanup(func() { item.SwapTempValue(old) })
	}
	helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "f", DataType: schemapb.DataType_Float, Nullable: true},
	}})
	require.NoError(t, err)
	for _, query := range []string{
		`f in [1.0, 1.00000001]`,
		`f not in [1.0, 1.00000001]`,
		`f == 0.1`,
		`f != 0.1`,
		`f < 0.1`,
		`f <= 0.1`,
		`f > 0.1`,
		`f >= 0.1`,
		`f in [0.1, 1.00000001, 1.00000002]`,
		`f == 1.00000001 and f == 1.00000002`,
		`f == 1.00000001 or f == 1.00000002`,
		`f == 1.00000001 and f != 1.00000002`,
		`f in [1.0, 1.00000001] and f != 1.0`,
		`f in [1.00000001, 2.00000001] or f != 1.0`,
		`f == 1e-50`,
		`f == 1e40`,
		`(f == 0.1 and pk > 0) or (f == 0.1 and pk < 8)`,
	} {
		t.Run(query, func(t *testing.T) {
			source, err := parser.ParseExpr(helper, query, nil)
			require.NoError(t, err)
			before := proto.Clone(source)
			validations := 0
			validate := func(*planpb.Expr) error { validations++; return nil }
			candidate, err := orchestration.Optimize(source, helper, validate)
			require.NoError(t, err)
			require.NotNil(t, candidate)
			require.Equal(t, 1, validations)
			require.False(t, proto.Equal(before, candidate))
			rejected := orchestration.Apply(source, helper, func(*planpb.Expr) error {
				validations++
				return merr.ErrServiceInternal
			})
			require.Equal(t, 2, validations)
			require.Same(t, source, rejected)
			require.True(t, proto.Equal(before, source))
		})
	}
}

// The upper bound rounds to the next FLOAT above 1, not to 1 itself.
// Only the non-nullable FLOAT interval can become a Boolean constant.
func TestFloat32AdjacentBounds(t *testing.T) {
	helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 101, Name: "f", DataType: schemapb.DataType_Float},
		{FieldID: 102, Name: "n", DataType: schemapb.DataType_Float, Nullable: true},
		{FieldID: 103, Name: "d", DataType: schemapb.DataType_Double},
	}})
	require.NoError(t, err)
	for _, tc := range []struct{ query, want string }{
		{"1.0 < f < 1.00000012", "false"},
		{"1.0 < n < 1.00000012", "n > 1.0 && n < 1.0000001192092896"},
		{"1.0 < d < 1.00000012", "d > 1.0 && d < 1.00000012"},
	} {
		t.Run(tc.query, func(t *testing.T) {
			source, err := parser.ParseExprTemplate(helper, tc.query, nil)
			require.NoError(t, err)
			want, err := parser.ParseExprTemplate(helper, tc.want, nil)
			require.NoError(t, err)
			got, err := orchestration.Optimize(source, helper, func(*planpb.Expr) error { return nil })
			require.NoError(t, err)
			require.True(t, proto.Equal(want, got), "want %v, got %v", want, got)
		})
	}
}

func TestFloat32TermNormalization(t *testing.T) {
	helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 101, Name: "f", DataType: schemapb.DataType_Float, Nullable: true},
		{FieldID: 102, Name: "d", DataType: schemapb.DataType_Double},
		{FieldID: 103, Name: "a", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Float},
	}})
	require.NoError(t, err)
	for _, tc := range []struct{ query, want string }{
		{"f in [1.0, 1.00000001]", "f == 1.0"},
		{"f not in [1.0, 1.00000001]", "f != 1.0"},
		{"f in [1.0, 1.00000001, 2.0]", "f in [1.0, 2.0]"},
	} {
		t.Run("bound "+tc.query, func(t *testing.T) {
			source, err := parser.ParseExprTemplate(helper, tc.query, nil)
			require.NoError(t, err)
			source = proto.CloneOf(source)
			term := source
			if not := source.GetUnaryExpr(); not != nil {
				term = not.GetChild()
			}
			term.GetTermExpr().TemplateVariableName = "values"
			term.IsTemplate = true
			source.IsTemplate = true
			before := proto.Clone(source)
			got, err := orchestration.Optimize(source, helper, func(*planpb.Expr) error { return nil })
			require.NoError(t, err)
			want, err := parser.ParseExprTemplate(helper, tc.want, nil)
			require.NoError(t, err)
			gotPlain := proto.Clone(got).(*planpb.Expr)
			clearTemplateMetadata(gotPlain.ProtoReflect())
			require.True(t, proto.Equal(want, gotPlain), "want %v, got %v", want, got)
			require.True(t, proto.Equal(before, source))
		})
	}
	for _, tc := range []struct{ query, want string }{
		{"f in [1.0, 1.00000001]", "f == 1.0"},
		{"f not in [1.0, 1.00000001]", "f != 1.0"},
		{"f in [2.0, 1.0, 1.00000001, 2.00000001]", "f in [1.0, 2.0]"},
		{"f not in [1.0, 1.00000001, 2.0]", "f not in [1.0, 2.0]"},
		{"f in [-1e-50, 1e-50]", "f == 0.0"},
		{"d in [1.0, 1.00000001]", "d in [1.0, 1.00000001]"},
		{"a[0] in [1.0, 1.00000001] && a[0] != 1.0", "a[0] == 1.0 && a[0] != 1.0"},
		{"a[0] not in [1.0, 1.00000001]", "a[0] not in [1.0]"},
		{"a[0] in [1.00000001, 2.0]", "a[0] in [1.0, 2.0]"},
		{"a[0] not in [1.00000001, 1.00000002]", "a[0] not in [1.0]"},
	} {
		t.Run(tc.query, func(t *testing.T) {
			source, err := parser.ParseExprTemplate(helper, tc.query, nil)
			require.NoError(t, err)
			want, err := parser.ParseExprTemplate(helper, tc.want, nil)
			require.NoError(t, err)
			before := proto.Clone(source)
			got, err := orchestration.Optimize(source, helper, func(*planpb.Expr) error { return nil })
			require.NoError(t, err)
			require.True(t, proto.Equal(want, got), "want %v, got %v", want, got)
			require.True(t, proto.Equal(before, source))
		})
	}
}
