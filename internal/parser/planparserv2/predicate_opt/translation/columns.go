package translation

import (
	"slices"
	"strconv"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Dispatches by scope and path while preserving each reference's native metadata.
func (t *Translator) translateReference(column *planpb.ColumnInfo, expectedType *semantics.Type, context translatorContext) (expressions.Expression, error) {
	assertions.True(column != nil, "expected a column descriptor")
	if column.IsElementLevel {
		return t.translateElementReference(column, expectedType, context)
	}
	assertions.True(context.fieldScopeId == nil, "expected document references outside element scope")
	field, err := t.resolveColumn(column)
	if err != nil {
		return nil, err
	}
	switch {
	case len(column.NestedPath) == 0:
		return translateScalarReference(column, field, expectedType)
	case field.DataType == schemapb.DataType_Array:
		return translateArrayReference(column, field, expectedType, context)
	default:
		return t.translateJSONReference(column, field, context)
	}
}

// Resolves trusted plain-column metadata independently of scalar Type construction.
func (t *Translator) resolveColumn(column *planpb.ColumnInfo) (*schemapb.FieldSchema, error) {
	assertions.True(column != nil, "expected a column descriptor")
	if column.IsElementLevel || (len(column.NestedPath) != 0 && column.DataType != schemapb.DataType_JSON && column.DataType != schemapb.DataType_Array) {
		return nil, merr.Wrap(merr.ErrServiceUnimplemented, "predicate translation: unsupported column path or scope")
	}
	field, err := t.schema.GetFieldFromID(column.FieldId)
	assertions.True(err == nil, "expected a column belonging to the schema")
	if !slices.Contains(t.schema.TopLevelFields(), field) || typeutil.IsStructSubField(field.Name) {
		return nil, merr.Wrap(merr.ErrServiceUnimplemented, "predicate translation: struct-array subfield")
	}
	if assertions.Enabled {
		assertions.True(column.DataType == field.DataType && column.Nullable == field.Nullable &&
			column.ElementType == field.ElementType && column.IsPrimaryKey == field.IsPrimaryKey &&
			column.IsAutoID == field.AutoID && column.IsPartitionKey == field.IsPartitionKey &&
			column.IsClusteringKey == field.IsClusteringKey, "expected column metadata consistent with schema")
	}
	return field, nil
}

// Constructs a scalar reference using its schema domain and parameters.
func translateScalarReference(column *planpb.ColumnInfo, field *schemapb.FieldSchema, expectedType *semantics.Type) (expressions.Expression, error) {
	typ, err := referenceType(field, expectedType)
	if err != nil {
		return nil, err
	}
	return expressions.NewReferenceExpression(column, typ, field.Name), nil
}

// Uses the effective type inferred for this path in its consuming context.
func (t *Translator) translateJSONReference(column *planpb.ColumnInfo, field *schemapb.FieldSchema, context translatorContext) (expressions.Expression, error) {
	typ, found := t.inference.ResolvedType(column, context.expr)
	if !found {
		return nil, merr.Wrap(merr.ErrServiceUnimplemented, "predicate translation: unresolved JSON path context")
	}
	return expressions.NewReferenceExpression(column, typ, field.Name), nil
}

// Resolves scalar subfields without changing the parser's native descriptor form.
func (t *Translator) translateElementReference(column *planpb.ColumnInfo, expectedType *semantics.Type, context translatorContext) (expressions.Expression, error) {
	if context.fieldScopeId == nil {
		return nil, merr.Wrap(merr.ErrServiceUnimplemented, "predicate translation: element reference without field scope")
	}
	if len(column.NestedPath) != 0 {
		return nil, merr.Wrap(merr.ErrServiceUnimplemented, "predicate translation: nested element path")
	}
	if context.expr != nil {
		switch context.expr.Expr.(type) {
		case *planpb.Expr_NullExpr:
			// Vector sub-fields use ArrayOfVector, not scalar array storage.
			if typeutil.IsVectorType(column.ElementType) {
				return nil, merr.Wrap(merr.ErrServiceUnimplemented, "predicate translation: vector element null test")
			}
		case *planpb.Expr_UnaryRangeExpr, *planpb.Expr_BinaryRangeExpr, *planpb.Expr_TermExpr:
		default:
			return nil, merr.Wrap(merr.ErrServiceUnimplemented, "predicate translation: unsupported element context")
		}
	}
	field, err := t.schema.GetFieldFromID(column.FieldId)
	assertions.True(err == nil, "expected an element field belonging to the schema")
	assertions.True(typeutil.IsStructSubField(field.Name) && field.DataType == schemapb.DataType_Array &&
		column.ElementType == field.ElementType && (column.DataType == field.ElementType || column.DataType == schemapb.DataType_Array),
		"expected parser-resolved element metadata")
	element := &schemapb.FieldSchema{
		DataType: field.ElementType, Nullable: column.Nullable,
		TypeParams: field.TypeParams, IndexParams: field.IndexParams, TypeSchema: field.TypeSchema,
	}
	typ, err := referenceType(element, expectedType)
	if err != nil {
		return nil, err
	}
	return expressions.NewScopedReferenceExpression(column, typ, field.Name, context.fieldScopeId), nil
}

// Admits scalar constant-index predicates while preserving native storage metadata.
func translateArrayReference(column *planpb.ColumnInfo, field *schemapb.FieldSchema, expectedType *semantics.Type, context translatorContext) (expressions.Expression, error) {
	if context.expr != nil {
		switch context.expr.Expr.(type) {
		case *planpb.Expr_UnaryRangeExpr, *planpb.Expr_BinaryRangeExpr, *planpb.Expr_TermExpr:
		default:
			return nil, merr.Wrap(merr.ErrServiceUnimplemented, "predicate translation: unsupported indexed array context")
		}
	}
	if len(column.NestedPath) != 1 {
		return nil, merr.Wrap(merr.ErrServiceUnimplemented, "predicate translation: array access requires one index")
	}
	index, err := strconv.ParseInt(column.NestedPath[0], 10, 64)
	assertions.True(err == nil && index >= 0, "expected a parsed nonnegative int64 array index")
	// Missing indexes are nullable even when the array row and its elements are not.
	element := &schemapb.FieldSchema{
		DataType: field.ElementType, Nullable: true,
		TypeParams: field.TypeParams, IndexParams: field.IndexParams, TypeSchema: field.TypeSchema,
	}
	typ, err := referenceType(element, expectedType)
	if err != nil {
		return nil, err
	}
	return expressions.NewIndexedReferenceExpression(column, typ, field.Name, index), nil
}

// Resolves complete scalar typing and contextual constraints before reference construction.
func referenceType(field *schemapb.FieldSchema, expectedType *semantics.Type) (*semantics.Type, error) {
	if field.TypeSchema != nil {
		return nil, merr.Wrap(merr.ErrServiceUnimplemented, "predicate translation: unsupported field schema extension")
	}
	var typ *semantics.Type
	switch field.DataType {
	case schemapb.DataType_Bool, schemapb.DataType_Int8, schemapb.DataType_Int16,
		schemapb.DataType_Int32, schemapb.DataType_Int64, schemapb.DataType_Timestamptz, schemapb.DataType_Float, schemapb.DataType_Double:
		// Reuse the shared predefined descriptors; the hot comparison path
		// constructs a reference type per comparison.
		typ = semantics.PredefinedScalarType(field.DataType, field.Nullable)
	case schemapb.DataType_String:
		// Legacy String has the unbounded text domain. The reference retains
		// its native String descriptor for export.
		typ = semantics.NewVarCharType(nil, field.Nullable)
	case schemapb.DataType_VarChar:
		// Preserve parameter precedence without appending into borrowed schema storage.
		params := typeutil.NewKvPairs(slices.Concat(field.IndexParams, field.TypeParams))
		bound, err := params.Get("max_length")
		if err != nil {
			// An absent max_length describes a genuinely unbounded VARCHAR;
			// do not collapse it to a zero-byte bound.
			typ = semantics.NewVarCharType(nil, field.Nullable)
		} else {
			maxLength, err := strconv.ParseInt(bound, 10, 64)
			assertions.True(err == nil && maxLength > 0, "expected a positive varchar schema bound")
			maxBytes := uint64(maxLength)
			typ = semantics.NewVarCharType(&maxBytes, field.Nullable)
		}
	default:
		return nil, merr.Wrapf(merr.ErrServiceUnimplemented, "predicate translation: unsupported reference domain %s", field.DataType)
	}
	if assertions.Enabled {
		assertions.True(expectedType == nil || typ.EqualIgnoringOuterNullability(expectedType), "expected contextual Type consistent with schema")
	}
	return typ, nil
}
