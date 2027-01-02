package expressions

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	functionutils "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

// Verify fixed arities, conservative typing, slice ownership and native operator/operand order.
func TestLogicalExpression(t *testing.T) {
	left := NewLiteralExpression(semantics.NewBool(semantics.BoolType, true))
	right := NewLiteralExpression(semantics.NewBool(semantics.BoolTypeNullable, false))
	for _, operator := range []LogicalOperator{And, Or, Not} {
		t.Run(operator.String(), func(t *testing.T) {
			args := []Expression{left, right}
			if operator == Not {
				args = []Expression{right}
			}
			expression := NewLogicalExpression(operator, args)
			require.Equal(t, operator, expression.Operator())
			require.Equal(t, LogicalKind, expression.Kind())
			require.Same(t, semantics.BoolTypeNullable, expression.Type())
			require.Equal(t, len(args), expression.ChildCount())
			firstChild := expression.ChildAt(0)
			args[0] = right
			expression.Children()[0] = left
			require.Same(t, firstChild, expression.ChildAt(0))
			same, err := expression.WithChildren(expression.Children())
			require.NoError(t, err)
			require.Same(t, expression, same)
			native, err := expression.ToExpr()
			require.NoError(t, err)
			if operator == Not {
				require.Equal(t, planpb.UnaryExpr_Not, native.GetUnaryExpr().Op)
				require.Equal(t, planpb.UnaryExpr_Not, native.GetUnaryExpr().Child.GetUnaryExpr().Op)
				require.NotNil(t, native.GetUnaryExpr().Child.GetUnaryExpr().Child.GetAlwaysTrueExpr())
			} else {
				expected := planpb.BinaryExpr_LogicalAnd
				if operator == Or {
					expected = planpb.BinaryExpr_LogicalOr
				}
				require.Equal(t, expected, native.GetBinaryExpr().Op)
				require.NotNil(t, native.GetBinaryExpr().Left.GetAlwaysTrueExpr())
				require.Equal(t, planpb.UnaryExpr_Not, native.GetBinaryExpr().Right.GetUnaryExpr().Op)
				require.NotNil(t, native.GetBinaryExpr().Right.GetUnaryExpr().Child.GetAlwaysTrueExpr())
			}
			original := proto.Clone(native)
			native.Reset()
			again, err := expression.ToExpr()
			require.NoError(t, err)
			require.True(t, proto.Equal(original, again))
			require.Contains(t, expression.String(), operator.String())
		})
	}
}

// Verify semantic identity, exact result-Type preservation and refusal of invalid rewrite operands.
func TestLogicalRebuilding(t *testing.T) {
	a := NewLiteralExpression(semantics.NewBool(semantics.BoolType, true))
	b := NewLiteralExpression(semantics.NewBool(semantics.BoolType, false))
	nullable := NewLiteralExpression(semantics.NewBool(semantics.BoolTypeNullable, true))
	integer := NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 1))
	expression := NewLogicalExpression(And, []Expression{a, b})
	require.Same(t, semantics.BoolType, expression.Type())
	same := NewLogicalExpression(And, []Expression{a, b})
	require.True(t, expression.Equal(same))
	swapped, err := expression.WithChildren([]Expression{b, a})
	require.NoError(t, err)
	require.False(t, expression.Equal(swapped))
	require.False(t, expression.EquivalentConservatively(swapped))
	otherOperator := NewLogicalExpression(Or, []Expression{a, b})
	require.False(t, expression.Equal(otherOperator))
	for _, children := range [][]Expression{{a}, {a, integer}, {a, nullable}} {
		_, err := expression.WithChildren(children)
		var failure *ExpressionError
		require.ErrorAs(t, err, &failure)
		require.Equal(t, IncompatibleChildren, failure.Category())
	}
	// Reusing the caller's scratch slice must not change the rebuilt predicate.
	scratch := []Expression{b, a}
	changed, err := same.WithChildren(scratch)
	require.NoError(t, err)
	scratch[0] = a
	require.Same(t, b, changed.ChildAt(0))
	exported, err := changed.ToExpr()
	require.NoError(t, err)
	require.Equal(t, planpb.UnaryExpr_Not, exported.GetBinaryExpr().Left.GetUnaryExpr().Op)
	require.NotNil(t, exported.GetBinaryExpr().Left.GetUnaryExpr().Child.GetAlwaysTrueExpr())
	original, err := same.ToExpr()
	require.NoError(t, err)
	require.NotNil(t, original.GetBinaryExpr().Left.GetAlwaysTrueExpr())
}

// Verify unsupported child lowering remains a typed refusal rather than a partial native tree.
func TestLogicalExportRefusal(t *testing.T) {
	ctx := context.NewFunctionContext(callTestCatalog(), nil)
	handle, err := ctx.ComparisonFunction(functionutils.Equal, semantics.Int64Type, semantics.Int64Type)
	require.NoError(t, err)
	literal := NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 1))
	call, err := NewCallExpression(ctx, handle, []Expression{literal, literal})
	require.NoError(t, err)
	expression := NewLogicalExpression(Not, []Expression{call})
	native, err := expression.ToExpr()
	require.Nil(t, native)
	var failure *ExpressionError
	require.ErrorAs(t, err, &failure)
	require.Equal(t, UnsupportedExpression, failure.Category())
}

// NOT(IS_NULL) over a plain column re-encodes as the native IS NOT NULL carrier.
func TestLogicalExportNotIsNull(t *testing.T) {
	column := &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64, Nullable: true}
	reference := NewReferenceExpression(column, semantics.Int64Type.WithNullability(true), "age")
	isNull := NewSpecialFormExpression(IsNull, []Expression{reference})
	expression := NewLogicalExpression(Not, []Expression{isNull})
	exported, err := expression.ToExpr()
	require.NoError(t, err)
	null := exported.GetNullExpr()
	require.NotNil(t, null)
	require.Equal(t, planpb.NullExpr_IsNotNull, null.Op)
	require.True(t, proto.Equal(column, null.ColumnInfo))
	// Only scoped elements gain the reverse encoding in this cutover.
	double, err := NewLogicalExpression(Not, []Expression{expression}).ToExpr()
	require.NoError(t, err)
	require.Equal(t, planpb.UnaryExpr_Not, double.GetUnaryExpr().GetOp())
	require.True(t, proto.Equal(exported, double.GetUnaryExpr().GetChild()))
	// A matching element type alone is insufficient without a binder.
	for _, scoped := range []*planpb.ColumnInfo{
		{FieldId: 100, DataType: schemapb.DataType_Int64, NestedPath: []string{"x"}},
		{FieldId: 100, DataType: schemapb.DataType_Array, IsElementLevel: true},
		{FieldId: 100, DataType: schemapb.DataType_Int64, ElementType: schemapb.DataType_Int64, IsElementLevel: true},
	} {
		scopedRef := NewReferenceExpression(scoped, semantics.Int64Type, "scoped")
		scopedNull := NewSpecialFormExpression(IsNull, []Expression{scopedRef})
		_, err := NewLogicalExpression(Not, []Expression{scopedNull}).ToExpr()
		var failure *ExpressionError
		require.ErrorAs(t, err, &failure)
		require.Equal(t, UnsupportedExpression, failure.Category())
	}
}

func TestScopedNullExport(t *testing.T) {
	for _, kind := range []schemapb.DataType{schemapb.DataType_Int64, schemapb.DataType_Array} {
		t.Run(kind.String(), func(t *testing.T) {
			column := &planpb.ColumnInfo{FieldId: 101, DataType: kind, ElementType: schemapb.DataType_Int64, IsElementLevel: true, Nullable: true}
			column.ProtoReflect().SetUnknown([]byte{0xa0, 0x06, 0x01})
			ref := NewScopedReferenceExpression(column, semantics.Int64TypeNullable, "items[price]", new(FieldScopeId))
			isNull := NewSpecialFormExpression(IsNull, []Expression{ref})
			notNull := NewLogicalExpression(Not, []Expression{isNull})
			for _, tc := range []struct {
				expr Expression
				op   planpb.NullExpr_NullOp
			}{
				{isNull, planpb.NullExpr_IsNull},
				{notNull, planpb.NullExpr_IsNotNull},
				{NewLogicalExpression(Not, []Expression{notNull}), planpb.NullExpr_IsNull},
			} {
				want := &planpb.Expr{Expr: &planpb.Expr_NullExpr{NullExpr: &planpb.NullExpr{ColumnInfo: column, Op: tc.op}}}
				got, err := tc.expr.ToExpr()
				require.NoError(t, err)
				require.True(t, proto.Equal(want, got), "want %v, got %v", want, got)
				got.GetNullExpr().ColumnInfo.FieldId = 999
				again, err := tc.expr.ToExpr()
				require.NoError(t, err)
				require.True(t, proto.Equal(want, again))
			}
		})
	}
}

func TestOpaqueNullExportKeepsNot(t *testing.T) {
	column := &planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_Int64, ElementType: schemapb.DataType_Int64, IsElementLevel: true}
	source := &planpb.Expr{Expr: &planpb.Expr_NullExpr{NullExpr: &planpb.NullExpr{ColumnInfo: column, Op: planpb.NullExpr_IsNull}}}
	before := proto.Clone(source)
	opaque := NewOpaqueExpression(source, semantics.BoolType, "opaque")
	got, err := NewLogicalExpression(Not, []Expression{opaque}).ToExpr()
	require.NoError(t, err)
	require.Equal(t, planpb.UnaryExpr_Not, got.GetUnaryExpr().GetOp())
	require.Same(t, source, got.GetUnaryExpr().GetChild())
	require.True(t, proto.Equal(before, source))
}

func TestScopedNullExportRefusals(t *testing.T) {
	for _, column := range []*planpb.ColumnInfo{
		{FieldId: 101, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, IsElementLevel: true, NestedPath: []string{"0"}},
		{FieldId: 101, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Bool, IsElementLevel: true},
	} {
		ref := NewScopedReferenceExpression(column, semantics.Int64Type, "items[price]", new(FieldScopeId))
		test := NewSpecialFormExpression(IsNull, []Expression{ref})
		got, err := NewLogicalExpression(Not, []Expression{test}).ToExpr()
		require.Nil(t, got)
		var failure *ExpressionError
		require.ErrorAs(t, err, &failure)
		require.Equal(t, UnsupportedExpression, failure.Category())
	}
}

// N-ary rebuilding retains all operands and exports an ordered binary native tree.
func TestLogicalFlatOperands(t *testing.T) {
	a := NewLiteralExpression(semantics.NewBool(semantics.BoolType, true))
	b := NewLiteralExpression(semantics.NewBool(semantics.BoolTypeNullable, false))
	for _, operator := range []LogicalOperator{And, Or} {
		node := NewLogicalExpression(operator, []Expression{a, b})
		flat, err := node.WithChildren([]Expression{a, b, a, b, a})
		require.NoError(t, err)
		require.Equal(t, 5, flat.ChildCount())
		require.True(t, node.Type().Equal(flat.Type()))
		unchanged, err := flat.WithChildren(flat.Children())
		require.NoError(t, err)
		require.Same(t, flat, unchanged)
		native, err := flat.ToExpr()
		require.NoError(t, err)
		var leaves []*planpb.Expr
		var visit func(*planpb.Expr)
		visit = func(n *planpb.Expr) {
			if binary := n.GetBinaryExpr(); binary != nil {
				if operator == And {
					require.Equal(t, planpb.BinaryExpr_LogicalAnd, binary.Op)
				} else {
					require.Equal(t, planpb.BinaryExpr_LogicalOr, binary.Op)
				}
				visit(binary.Left)
				visit(binary.Right)
			} else {
				leaves = append(leaves, n)
			}
		}
		visit(native)
		require.Len(t, leaves, 5)
		for i, child := range flat.Children() {
			expected, err := child.ToExpr()
			require.NoError(t, err)
			require.True(t, proto.Equal(expected, leaves[i]))
		}
		native.Reset()
		again, err := flat.ToExpr()
		require.NoError(t, err)
		require.NotNil(t, again.GetBinaryExpr())
	}
}

// Invalid operator, arity and operand inputs are constructor precondition failures.
func TestLogicalConstructionAssertions(t *testing.T) {
	if !assertions.Enabled {
		t.Skip("debug assertions only")
	}
	boolean := NewLiteralExpression(semantics.NewBool(semantics.BoolType, true))
	integer := NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 1))
	for _, test := range []struct {
		op       LogicalOperator
		children []Expression
	}{
		{0, []Expression{boolean, boolean}},
		{And, nil},
		{Or, []Expression{boolean}},
		{Not, nil},
		{Not, []Expression{boolean, boolean}},
		{And, []Expression{boolean, nil}},
		{Not, []Expression{integer}},
	} {
		require.Panics(t, func() { NewLogicalExpression(test.op, test.children) })
	}
}

// Preserve order, grouping and duplicate counts while ignoring bound literal provenance.
func TestLogicalOrderedEquivalence(t *testing.T) {
	ref := func(id int64) Expression {
		return NewReferenceExpression(&planpb.ColumnInfo{FieldId: id, DataType: schemapb.DataType_Bool}, semantics.BoolType, "")
	}
	a, b, c := ref(1), ref(2), ref(3)
	for _, op := range []LogicalOperator{And, Or} {
		t.Run(op.String(), func(t *testing.T) {
			node := func(children ...Expression) Expression { return NewLogicalExpression(op, children) }
			left, right := node(a, b, a), node(ref(1), ref(2), ref(1))
			require.True(t, left.Equal(right))
			require.True(t, left.EquivalentConservatively(right))
			require.True(t, right.EquivalentConservatively(left))
			require.False(t, left.EquivalentConservatively(node(b, a, a)))
			require.False(t, left.EquivalentConservatively(node(a, b)))
			require.False(t, node(a, b).EquivalentConservatively(left))
			require.False(t, node(a, a).EquivalentConservatively(node(a, b)))
			require.False(t, node(a, b).EquivalentConservatively(node(a, a)))
			require.False(t, node(a, b).EquivalentConservatively(node(a, c)))
			require.False(t, node(a, node(b, c)).EquivalentConservatively(node(a, b, c)))
			require.False(t, node(a, a).EquivalentConservatively(a))
			require.True(t, NewLogicalExpression(Not, []Expression{left}).EquivalentConservatively(NewLogicalExpression(Not, []Expression{right})))
			require.False(t, node(a, node(b, c)).EquivalentConservatively(node(node(a, b), c)))

			bound := func(name string) Expression {
				value := NewTemplateLiteralExpression(semantics.NewBool(semantics.BoolTypeNullable, true), name)
				return NewLogicalExpression(Not, []Expression{node(a, value)})
			}
			x, y, z := bound("x"), bound("y"), bound("z")
			require.False(t, x.Equal(y))
			require.True(t, x.EquivalentConservatively(y))
			require.True(t, y.EquivalentConservatively(x))
			require.True(t, y.EquivalentConservatively(z))
			require.True(t, x.EquivalentConservatively(z))
		})
	}
}

// Count leaf visits across both trees without instrumenting production code.
type countedLogicalLeaf struct {
	*LiteralExpression
	visits *int
}

func (leaf *countedLogicalLeaf) EquivalentConservatively(other Expression) bool {
	(*leaf.visits)++
	right, ok := other.(*countedLogicalLeaf)
	return ok && leaf.LiteralExpression.EquivalentConservatively(right.LiteralExpression)
}

// Independently allocated chains must not revisit a nested pair in reverse.
func TestLogicalEquivalenceLinearWork(t *testing.T) {
	for _, op := range []LogicalOperator{And, Or} {
		t.Run(op.String(), func(t *testing.T) {
			visits := 0
			leaf := func(value bool) Expression {
				return &countedLogicalLeaf{NewLiteralExpression(semantics.NewBool(semantics.BoolType, value)), &visits}
			}
			chain := func(depth int, reversed, last bool) Expression {
				tree := leaf(last)
				for i := 0; i < depth; i++ {
					left, right := leaf(true), tree
					if reversed {
						left, right = right, left
					}
					tree = NewLogicalExpression(op, []Expression{left, right})
				}
				return tree
			}
			for _, depth := range []int{4, 8, 16} {
				left := chain(depth, false, false)
				visits = 0
				require.True(t, left.EquivalentConservatively(chain(depth, false, false)))
				require.Equal(t, depth+1, visits)
				visits = 0
				require.False(t, left.EquivalentConservatively(chain(depth, true, false)))
				require.LessOrEqual(t, visits, depth+1)
				visits = 0
				require.False(t, left.EquivalentConservatively(chain(depth, false, true)))
				require.Equal(t, depth+1, visits)
			}
		})
	}
}
