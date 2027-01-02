package expressions

import (
	"fmt"
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Holds an already-resolved column or supported path with complete typing.
// Construction is required; the zero value is invalid.
type ReferenceExpression struct {
	fieldScopeId *FieldScopeId
	// Owned frozen column representation and complete result Type.
	typ     *semantics.Type
	carrier *planpb.Expr
	path    []PathComponent
	// Diagnostic label, excluded from structural identity.
	displayName string
}

var _ Expression = (*ReferenceExpression)(nil)

// Copies trusted column metadata and shares its immutable contextual type.
// Callers establish path typing and missing-value semantics.
func NewReferenceExpression(column *planpb.ColumnInfo, typ *semantics.Type, displayName string) *ReferenceExpression {
	return newReferenceExpression(column, typ, displayName, referencePath(column))
}

// Binds an element-level field to the enclosing wrapper's immutable identity.
func NewScopedReferenceExpression(column *planpb.ColumnInfo, typ *semantics.Type, displayName string, scope *FieldScopeId) *ReferenceExpression {
	assertions.True(column != nil && column.IsElementLevel && scope != nil, "expected an element-level column and field scope")
	reference := NewReferenceExpression(column, typ, displayName)
	reference.fieldScopeId = scope
	return reference
}

// Returns the enclosing binding identity; nil denotes an unbound reference.
func (e *ReferenceExpression) FieldScopeId() *FieldScopeId { return e.fieldScopeId }

// Retains a trusted native array descriptor with an already-parsed constant index.
func NewIndexedReferenceExpression(column *planpb.ColumnInfo, typ *semantics.Type, displayName string, index int64) *ReferenceExpression {
	assertions.True(column != nil && column.DataType == schemapb.DataType_Array && !column.IsElementLevel && len(column.NestedPath) == 1, "expected a fixed-index array descriptor")
	if assertions.Enabled {
		assertions.True(slices.Equal(referencePath(column), []PathComponent{NewIndexComponent(index)}), "expected index consistent with native path")
	}
	return newReferenceExpression(column, typ, displayName, []PathComponent{NewIndexComponent(index)})
}

func newReferenceExpression(column *planpb.ColumnInfo, typ *semantics.Type, displayName string, path []PathComponent) *ReferenceExpression {
	assertions.True(column != nil && typ != nil, "expected a resolved column and constructed Type")
	if assertions.Enabled && len(column.NestedPath) == 0 && !column.IsElementLevel {
		_, bounded := typ.MaxBytes()
		legacyString := column.DataType == schemapb.DataType_String && typ.Kind() == schemapb.DataType_VarChar && !bounded
		assertions.True((column.DataType == typ.Kind() || legacyString) && column.Nullable == typ.Nullable(), "column and result Type must agree")
		if element, ok := typ.Element(); ok {
			_, bounded := element.MaxBytes()
			legacyElement := column.ElementType == schemapb.DataType_String && element.Kind() == schemapb.DataType_VarChar && !bounded
			assertions.True(column.ElementType == element.Kind() || legacyElement, "column element Type must agree")
		}
	}
	carrier := &planpb.Expr{Expr: &planpb.Expr_ColumnExpr{ColumnExpr: &planpb.ColumnExpr{Info: proto.Clone(column).(*planpb.ColumnInfo)}}}
	return &ReferenceExpression{typ: typ, carrier: carrier, path: path, displayName: displayName}
}

// Identifies a scalar element reference with an explicit binder and no nested access.
func (e *ReferenceExpression) isScopedScalarElement() bool {
	column := e.carrier.GetColumnExpr().Info
	kind := e.typ.Kind()
	if kind == schemapb.DataType_VarChar && column.ElementType == schemapb.DataType_String {
		kind = schemapb.DataType_String
	}
	return column.IsElementLevel && e.fieldScopeId != nil && len(column.NestedPath) == 0 &&
		column.ElementType == kind && (column.DataType == kind || column.DataType == schemapb.DataType_Array)
}

// Recognizes scalar fixed-index accesses whose missing elements are represented as NULL.
func (e *ReferenceExpression) isIndexedArrayElement() bool {
	column := e.carrier.GetColumnExpr().Info
	return column.DataType == schemapb.DataType_Array && !column.IsElementLevel &&
		len(e.path) == 1 && e.path[0].Kind() == IndexComponent && e.typ.Nullable() &&
		(e.typ.Kind() == column.ElementType || column.ElementType == schemapb.DataType_String && e.typ.Kind() == schemapb.DataType_VarChar)
}

// Returns the native field ID; scope and path complete its identity.
func (e *ReferenceExpression) FieldID() int64 { return e.carrier.GetColumnExpr().Info.FieldId }

// Returns an independent copy of the native path components.
func (e *ReferenceExpression) NestedPath() []string {
	return append([]string(nil), e.carrier.GetColumnExpr().Info.NestedPath...)
}

func (e *ReferenceExpression) PathLength() int { return len(e.path) }

// Returns a path component by value.
func (e *ReferenceExpression) PathComponentAt(index int) PathComponent { return e.path[index] }

// Returns an owned descriptor, including native flags and unknown fields.
func (e *ReferenceExpression) ColumnInfo() *planpb.ColumnInfo {
	return proto.Clone(e.carrier.GetColumnExpr().Info).(*planpb.ColumnInfo)
}

// Returns the diagnostic label, which may be empty.
func (e *ReferenceExpression) DisplayName() string { return e.displayName }

// Returns the resolved effective type.
func (e *ReferenceExpression) Type() *semantics.Type { return e.typ }

// Identifies a resolved value source.
func (e *ReferenceExpression) Kind() ExpressionKind { return ReferenceKind }

// Returns no operands; path components are not expressions.
func (e *ReferenceExpression) Children() []Expression { return nil }

// Returns zero because a reference is a leaf.
func (e *ReferenceExpression) ChildCount() int { return 0 }

// Rejects child access in debug builds.
func (e *ReferenceExpression) ChildAt(index int) Expression {
	assertions.True(false, "reference has no expression children")
	return nil
}

// Reuses the receiver for an empty operand list and refuses nonempty replacements.
func (e *ReferenceExpression) WithChildren(children []Expression) (Expression, error) {
	if len(children) != 0 {
		return nil, &ExpressionError{category: IncompatibleChildren, cause: merr.Wrap(merr.ErrServiceUnimplemented, "predicate_opt: reference accepts no expression children")}
	}
	return e, nil
}

// Compares scope, type, field, path and element-level identity, ignoring other metadata.
func (e *ReferenceExpression) Equal(other Expression) bool {
	reference, ok := other.(*ReferenceExpression)
	if !ok || e.fieldScopeId != reference.fieldScopeId || !e.Type().Equal(reference.Type()) {
		return false
	}
	left, right := e.carrier.GetColumnExpr().Info, reference.carrier.GetColumnExpr().Info
	return left.FieldId == right.FieldId && left.IsElementLevel == right.IsElementLevel && slices.Equal(e.path, reference.path)
}

// Returns diagnostic text, not serialization or an identity key.
func (e *ReferenceExpression) String() string {
	return fmt.Sprintf("reference(field=%d, path=%q, type=%s, name=%q)", e.FieldID(), e.NestedPath(), e.Type(), e.displayName)
}

// Returns the carried native expression; callers must not mutate it.
func (e *ReferenceExpression) GetExpr() *planpb.Expr { return e.carrier }

// Returns the retained native column expression for terminal export.
func (e *ReferenceExpression) ToExpr() (*planpb.Expr, error) {
	return e.GetExpr(), nil
}

// Marks a package-owned expression variant.
func (*ReferenceExpression) isExpression() {}
