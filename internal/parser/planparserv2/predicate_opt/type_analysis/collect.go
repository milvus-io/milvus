package type_analysis

import (
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Gathers JSON-path contexts and known types in postorder from a trusted, acyclic native tree.
// Each invocation replaces prior state; failures discard partial collection.
func (t *TypeInference) Collect(source *planpb.Expr) error {
	t.constraints = make(map[*planpb.ColumnInfo][]TypeConstraint)
	t.knownTypes = make(map[*planpb.Expr]*semantics.Type)
	t.resolvedTypes = make(map[*planpb.ColumnInfo][]resolvedType)
	if source == nil {
		return merr.WrapErrServiceInternalMsg("type analysis: missing input expression")
	}
	if err := t.visit(source); err != nil {
		clear(t.constraints)
		clear(t.knownTypes)
		clear(t.resolvedTypes)
		return err
	}
	return nil
}

// Visits children before recording inline and direct child column operands.
func (t *TypeInference) visit(source *planpb.Expr) error {
	if source == nil {
		return nil // Optional native children, including array_length's right operand.
	}
	var children []*planpb.Expr
	var columns []*planpb.ColumnInfo
	switch source.GetExpr().(type) {
	case *planpb.Expr_TermExpr:
		columns = []*planpb.ColumnInfo{source.GetTermExpr().GetColumnInfo()}
	case *planpb.Expr_UnaryExpr:
		children = []*planpb.Expr{source.GetUnaryExpr().GetChild()}
	case *planpb.Expr_BinaryExpr:
		node := source.GetBinaryExpr()
		children = []*planpb.Expr{node.GetLeft(), node.GetRight()}
	case *planpb.Expr_CompareExpr:
		node := source.GetCompareExpr()
		columns = []*planpb.ColumnInfo{node.GetLeftColumnInfo(), node.GetRightColumnInfo()}
	case *planpb.Expr_UnaryRangeExpr:
		columns = []*planpb.ColumnInfo{source.GetUnaryRangeExpr().GetColumnInfo()}
	case *planpb.Expr_BinaryRangeExpr:
		columns = []*planpb.ColumnInfo{source.GetBinaryRangeExpr().GetColumnInfo()}
	case *planpb.Expr_BinaryArithOpEvalRangeExpr:
		columns = []*planpb.ColumnInfo{source.GetBinaryArithOpEvalRangeExpr().GetColumnInfo()}
	case *planpb.Expr_BinaryArithExpr:
		node := source.GetBinaryArithExpr()
		children = []*planpb.Expr{node.GetLeft(), node.GetRight()}
	case *planpb.Expr_ValueExpr, *planpb.Expr_AlwaysTrueExpr:
		// Leaves without column operands.
	case *planpb.Expr_ColumnExpr:
		t.addConstraint(source.GetColumnExpr().GetInfo(), nil)
	case *planpb.Expr_ExistsExpr:
		columns = []*planpb.ColumnInfo{source.GetExistsExpr().GetInfo()}
	case *planpb.Expr_JsonContainsExpr:
		columns = []*planpb.ColumnInfo{source.GetJsonContainsExpr().GetColumnInfo()}
	case *planpb.Expr_CallExpr:
		children = source.GetCallExpr().GetFunctionParameters()
	case *planpb.Expr_NullExpr:
		columns = []*planpb.ColumnInfo{source.GetNullExpr().GetColumnInfo()}
	case *planpb.Expr_RandomSampleExpr:
		children = []*planpb.Expr{source.GetRandomSampleExpr().GetPredicate()}
	case *planpb.Expr_GisfunctionFilterExpr:
		columns = []*planpb.ColumnInfo{source.GetGisfunctionFilterExpr().GetColumnInfo()}
	case *planpb.Expr_TimestamptzArithCompareExpr:
		columns = []*planpb.ColumnInfo{source.GetTimestamptzArithCompareExpr().GetTimestamptzColumn()}
	case *planpb.Expr_ElementFilterExpr:
		node := source.GetElementFilterExpr()
		children = []*planpb.Expr{node.GetElementExpr(), node.GetPredicate()}
	case *planpb.Expr_MatchExpr:
		children = []*planpb.Expr{source.GetMatchExpr().GetPredicate()}
	case *planpb.Expr_BloomFilterExpr:
		columns = []*planpb.ColumnInfo{source.GetBloomFilterExpr().GetColumnInfo()}
	case *planpb.Expr_RoaringFilterExpr:
		columns = []*planpb.ColumnInfo{source.GetRoaringFilterExpr().GetColumnInfo()}
	case *planpb.Expr_ValueSetExpr:
		columns = []*planpb.ColumnInfo{source.GetValueSetExpr().GetColumnInfo()}
	default:
		return merr.Wrapf(merr.ErrServiceUnimplemented, "type analysis: unsupported expression %T", source.GetExpr())
	}
	for _, child := range children {
		if err := t.visit(child); err != nil {
			return err
		}
	}
	if typ := t.knownType(source); typ != nil {
		t.knownTypes[source] = typ
	}
	for _, child := range children {
		if column := child.GetColumnExpr(); column != nil {
			t.addConstraint(column.GetInfo(), source)
		}
	}
	for _, column := range columns {
		t.addConstraint(column, source)
	}
	return nil
}

// Retains native pointers for JSON paths without merging structurally equal columns.
func (t *TypeInference) addConstraint(column *planpb.ColumnInfo, context *planpb.Expr) {
	if column == nil || column.GetDataType() != schemapb.DataType_JSON || len(column.GetNestedPath()) == 0 {
		return
	}
	if _, exists := t.constraints[column]; !exists {
		t.constraints[column] = nil
	}
	if context != nil {
		t.constraints[column] = append(t.constraints[column], TypeConstraint{Context: context})
	}
}
