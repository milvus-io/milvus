package translation

import (
	"fmt"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

// Flags are exercised independently using matching schema descriptors. Arrays
// participate in column resolution but are not admitted as scalar references.
func TestColumnMetadataFields(t *testing.T) {
	for _, name := range []string{"plain", "primary", "auto_id", "partition", "clustering", "nullable", "array"} {
		t.Run(name, func(t *testing.T) {
			field := &schemapb.FieldSchema{FieldID: 123, Name: "field", DataType: schemapb.DataType_Int64}
			switch name {
			case "primary":
				field.IsPrimaryKey = true
			case "auto_id":
				field.IsPrimaryKey, field.AutoID = true, true
			case "partition":
				field.IsPartitionKey = true
			case "clustering":
				field.IsClusteringKey = true
			case "nullable":
				field.Nullable = true
			case "array":
				field.DataType, field.ElementType = schemapb.DataType_Array, schemapb.DataType_Int16
			}
			col := &planpb.ColumnInfo{FieldId: field.FieldID, DataType: field.DataType, IsPrimaryKey: field.IsPrimaryKey, IsAutoID: field.AutoID, IsPartitionKey: field.IsPartitionKey, IsClusteringKey: field.IsClusteringKey, Nullable: field.Nullable, ElementType: field.ElementType}
			before := proto.Clone(col)
			tr := referenceTranslator(t, field)
			resolved, err := tr.resolveColumn(col)
			require.NoError(t, err)
			require.Same(t, field, resolved)
			if name != "array" {
				ref, err := tr.translateReference(col, nil, translatorContext{})
				require.NoError(t, err)
				exported, err := ref.ToExpr()
				require.NoError(t, err)
				require.True(t, proto.Equal(before, exported.GetColumnExpr().Info))
				require.NotSame(t, col, exported.GetColumnExpr().Info)
			}
			require.True(t, proto.Equal(before, col))
			if assertions.Enabled {
				for _, edit := range []func(*planpb.ColumnInfo){
					func(c *planpb.ColumnInfo) { c.FieldId++ },
					func(c *planpb.ColumnInfo) { c.DataType = schemapb.DataType_Bool },
					func(c *planpb.ColumnInfo) { c.IsPrimaryKey = !c.IsPrimaryKey },
					func(c *planpb.ColumnInfo) { c.IsAutoID = !c.IsAutoID },
					func(c *planpb.ColumnInfo) { c.IsPartitionKey = !c.IsPartitionKey },
					func(c *planpb.ColumnInfo) { c.IsClusteringKey = !c.IsClusteringKey },
					func(c *planpb.ColumnInfo) { c.Nullable = !c.Nullable },
					func(c *planpb.ColumnInfo) { c.ElementType = schemapb.DataType_Double },
				} {
					mismatch := proto.Clone(col).(*planpb.ColumnInfo)
					edit(mismatch)
					require.Panics(t, func() { _, _ = tr.resolveColumn(mismatch) })
				}
			}
		})
	}
}

// Compare wire encodings rather than numeric equality: signed zero and the
// int64 values beyond exact float64 precision must survive scalar export.
func TestNestedScalarBoundaries(t *testing.T) {
	values := []*semantics.Value{
		semantics.NewBool(semantics.BoolType, false), semantics.NewBool(semantics.BoolType, true),
		semantics.NewVarChar(semantics.NewVarCharType(nil, false), ""),
		semantics.NewVarChar(semantics.NewVarCharType(nil, false), "字\x00é"),
	}
	for _, domain := range []struct {
		typ      *semantics.Type
		min, max int64
	}{
		{semantics.Int8Type, math.MinInt8, math.MaxInt8},
		{semantics.Int16Type, math.MinInt16, math.MaxInt16},
		{semantics.Int32Type, math.MinInt32, math.MaxInt32},
		{semantics.Int64Type, math.MinInt64, math.MaxInt64},
	} {
		for _, n := range []int64{domain.min, 0, domain.max} {
			values = append(values, semantics.NewInteger(domain.typ, n))
		}
	}
	values = append(values, semantics.NewInteger(semantics.Int64Type, 1<<53+1))
	for _, f := range []float64{0, math.Copysign(0, -1), math.SmallestNonzeroFloat32, math.MaxFloat32} {
		values = append(values, semantics.NewFloat(semantics.Float32Type, f))
	}
	for _, f := range []float64{0, math.Copysign(0, -1), math.SmallestNonzeroFloat64, math.MaxFloat64, math.Inf(-1), math.Inf(1)} {
		values = append(values, semantics.NewFloat(semantics.Float64Type, f))
	}
	for i, v := range values {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			source := &planpb.Expr{Expr: &planpb.Expr_ValueExpr{ValueExpr: &planpb.ValueExpr{Value: v.GetGenericValue()}}}
			before, err := proto.Marshal(source)
			require.NoError(t, err)
			result, err := referenceTranslator(t).FromExpr(source, v.Type())
			require.NoError(t, err)
			exported, err := result.ToExpr()
			require.NoError(t, err)
			after, err := proto.Marshal(exported)
			require.NoError(t, err)
			if v.Type().Kind() == schemapb.DataType_Bool {
				if v.Bool() {
					require.NotNil(t, exported.GetAlwaysTrueExpr())
				} else {
					require.NotNil(t, exported.GetUnaryExpr())
					require.Equal(t, planpb.UnaryExpr_Not, exported.GetUnaryExpr().Op)
					require.NotNil(t, exported.GetUnaryExpr().Child.GetAlwaysTrueExpr())
				}
			} else {
				require.Equal(t, before, after)
			}
			unchanged, err := proto.Marshal(source)
			require.NoError(t, err)
			require.Equal(t, before, unchanged)
		})
	}
}
