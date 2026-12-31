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

package orderby

import (
	"fmt"
	"strings"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// OrderByField defines a single sort key for ORDER BY operations.
// This is the shared type used across proxy, delegator, and querynode levels.
type OrderByField struct {
	FieldID    int64
	FieldName  string
	Ascending  bool // true = ASC (default), false = DESC
	NullsFirst bool // true = NULLS FIRST, false = NULLS LAST
	DataType   schemapb.DataType
	// SourceColumn is set for a path inside a JSON field. FieldID is then the
	// reserved ID of the hidden column that holds the sort keys encoded by
	// segcore, and DataType is VarChar: the encoding is built so that comparing
	// the keys as strings gives the order of the JSON values.
	SourceColumn *planpb.ColumnInfo
}

// PathResolver resolves an ORDER BY item that is not the name of a schema field
// to a JSON field and a non-empty path in it. It returns nil if the item cannot
// be a path, so that the caller reports an unknown field.
type PathResolver func(name string) (*planpb.ColumnInfo, error)

// String returns a human-readable representation
func (f *OrderByField) String() string {
	dir := "ASC"
	if !f.Ascending {
		dir = "DESC"
	}
	nulls := "NULLS LAST"
	if f.NullsFirst {
		nulls = "NULLS FIRST"
	}
	return fmt.Sprintf("%s %s %s", f.FieldName, dir, nulls)
}

// orderByFieldBuilder is used internally to track which options were set
type orderByFieldBuilder struct {
	field                   *OrderByField
	nullsFirstSetExplicitly bool
}

// OrderByFieldOption is a functional option for creating OrderByField
type OrderByFieldOption func(*orderByFieldBuilder)

// WithAscending sets the ascending flag
func WithAscending(ascending bool) OrderByFieldOption {
	return func(b *orderByFieldBuilder) {
		b.field.Ascending = ascending
	}
}

// WithNullsFirst sets the nulls_first flag explicitly
func WithNullsFirst(nullsFirst bool) OrderByFieldOption {
	return func(b *orderByFieldBuilder) {
		b.field.NullsFirst = nullsFirst
		b.nullsFirstSetExplicitly = true
	}
}

// NewOrderByField creates a new OrderByField with the given options.
// Default: Ascending=true, NullsFirst follows PostgreSQL convention (ASC->NULLS LAST, DESC->NULLS FIRST)
func NewOrderByField(fieldID int64, fieldName string, dataType schemapb.DataType, opts ...OrderByFieldOption) *OrderByField {
	builder := &orderByFieldBuilder{
		field: &OrderByField{
			FieldID:   fieldID,
			FieldName: fieldName,
			DataType:  dataType,
			Ascending: true, // default ASC
		},
		nullsFirstSetExplicitly: false,
	}

	// Apply options
	for _, opt := range opts {
		opt(builder)
	}

	// Apply PostgreSQL convention for null handling if not explicitly set
	// Default: ASC -> NULLS LAST (false), DESC -> NULLS FIRST (true)
	if !builder.nullsFirstSetExplicitly {
		builder.field.NullsFirst = !builder.field.Ascending
	}

	return builder.field
}

// IndexUnquoted returns the position of the first byte of value that is in chars
// and outside quotes, or -1. Keys of a JSON path are quoted and can contain any
// separator, as in meta["a,b:c"]. A backslash escapes the next byte, also in raw
// strings, which matches the string tokens of the expression grammar.
func IndexUnquoted(value, chars string) (int, error) {
	var quote byte
	for i := 0; i < len(value); i++ {
		c := value[i]
		switch {
		case quote != 0 && c == '\\':
			i++
		case quote != 0:
			if c == quote {
				quote = 0
			}
		case c == '"' || c == '\'':
			quote = c
		case strings.IndexByte(chars, c) >= 0:
			return i, nil
		}
	}
	if quote != 0 {
		return -1, merr.WrapErrParameterInvalidMsg("unclosed quote in ORDER BY item '%s'", value)
	}
	return -1, nil
}

// splitOptions splits "field:direction:nulls_option" at colons outside quotes.
func splitOptions(spec string) ([]string, error) {
	var parts []string
	for {
		i, err := IndexUnquoted(spec, ":")
		if err != nil {
			return nil, err
		}
		if i < 0 {
			return append(parts, spec), nil
		}
		parts = append(parts, spec[:i])
		spec = spec[i+1:]
	}
}

// ParseOrderByFields parses ORDER BY specification from string slice.
// Format: ["field1:asc", "field2:desc:nulls_first"] or ["field1", "field2:desc"]
// Default direction is ASC if not specified.
// Default null handling follows PostgreSQL: ASC -> NULLS LAST, DESC -> NULLS FIRST
func ParseOrderByFields(orderByStrs []string, schema *schemapb.CollectionSchema, resultFields ...string) ([]*OrderByField, error) {
	return parseOrderByFields(orderByStrs, schema, nil, resultFields)
}

// ParseOrderByFieldsWithPaths also accepts paths inside JSON fields, which
// resolve looks up. A schema field always wins over a dynamic key of that name.
func ParseOrderByFieldsWithPaths(orderByStrs []string, schema *schemapb.CollectionSchema, resolve PathResolver) ([]*OrderByField, error) {
	return parseOrderByFields(orderByStrs, schema, resolve, nil)
}

func parseOrderByFields(orderByStrs []string, schema *schemapb.CollectionSchema, resolve PathResolver, resultFields []string) ([]*OrderByField, error) {
	if len(orderByStrs) == 0 {
		return nil, nil
	}

	fieldNameToSchema := make(map[string]*schemapb.FieldSchema, len(schema.Fields))
	for _, field := range schema.Fields {
		fieldNameToSchema[field.Name] = field
	}
	results := typeutil.NewSet(resultFields...)

	result := make([]*OrderByField, 0, len(orderByStrs))

	for _, orderByStr := range orderByStrs {
		orderByStr = strings.TrimSpace(orderByStr)
		if orderByStr == "" {
			continue
		}

		// Parse "field:direction:nulls_option" format
		parts, err := splitOptions(orderByStr)
		if err != nil {
			return nil, err
		}
		fieldName := strings.TrimSpace(parts[0])
		if len(parts) > 3 {
			return nil, merr.WrapErrParameterInvalidMsg("too many ORDER BY options for field '%s'", fieldName)
		}

		ascending := true
		if len(parts) > 1 {
			dir := strings.ToLower(strings.TrimSpace(parts[1]))
			switch dir {
			case "desc", "descending":
				ascending = false
			case "asc", "ascending", "":
				ascending = true
			default:
				return nil, merr.WrapErrParameterInvalidMsg("invalid order direction '%s' for field '%s', must be 'asc' or 'desc'", dir, fieldName)
			}
		}

		// Default null handling follows PostgreSQL convention
		nullsFirst := !ascending // ASC -> NULLS LAST (false), DESC -> NULLS FIRST (true)

		// Parse explicit null ordering if provided
		if len(parts) > 2 {
			nullOpt := strings.ToLower(strings.TrimSpace(parts[2]))
			switch nullOpt {
			case "nulls_first":
				nullsFirst = true
			case "nulls_last":
				nullsFirst = false
			default:
				return nil, merr.WrapErrParameterInvalidMsg("invalid null ordering '%s', must be 'nulls_first' or 'nulls_last'", nullOpt)
			}
		}

		// The Proxy validates aggregate expressions with the projection and
		// obtains their comparison types from the finalized columns.
		if results.Contain(fieldName) {
			result = append(result, &OrderByField{FieldID: -1, FieldName: fieldName, Ascending: ascending, NullsFirst: nullsFirst})
			continue
		}

		// Validate field exists in schema. Anything else can only be a path into
		// a JSON field, including a key of the dynamic field ($meta).
		fieldSchema, found := fieldNameToSchema[fieldName]
		if !found {
			var source *planpb.ColumnInfo
			if resolve != nil && fieldName != "" {
				if source, err = resolve(fieldName); err != nil {
					return nil, err
				}
			}
			if source == nil {
				return nil, merr.WrapErrParameterInvalidMsg("order_by field '%s' does not exist in collection schema", fieldName)
			}
			result = append(result, &OrderByField{
				// One column per item, because two items can sort by different
				// paths of the same field.
				FieldID:      common.OrderByPathFieldIDBase - int64(len(result)),
				FieldName:    fieldName,
				Ascending:    ascending,
				NullsFirst:   nullsFirst,
				DataType:     schemapb.DataType_VarChar,
				SourceColumn: source,
			})
			continue
		}

		// Validate field type is sortable
		if resolve != nil && fieldSchema.DataType == schemapb.DataType_JSON {
			return nil, merr.WrapErrParameterInvalidMsg("order_by field '%s' has type JSON which is not sortable, sort by a path in it, such as %s[\"key\"]",
				fieldName, fieldName)
		}
		if !IsSortableType(fieldSchema.DataType) {
			return nil, merr.WrapErrParameterInvalidMsg("order_by field '%s' has type %s which is not sortable",
				fieldName, fieldSchema.DataType.String())
		}

		result = append(result, &OrderByField{
			FieldID:    fieldSchema.FieldID,
			FieldName:  fieldName,
			Ascending:  ascending,
			NullsFirst: nullsFirst,
			DataType:   fieldSchema.DataType,
		})
	}

	return result, nil
}

// ConvertFromPlanOrderByFields converts planpb.OrderByField to orderby.OrderByField
// using schema to look up FieldName and DataType (which planpb doesn't carry).
func ConvertFromPlanOrderByFields(planFields []*planpb.OrderByField, schema *schemapb.CollectionSchema) ([]*OrderByField, error) {
	if len(planFields) == 0 {
		return nil, nil
	}

	fieldIDToSchema := make(map[int64]*schemapb.FieldSchema, len(schema.Fields))
	for _, field := range schema.Fields {
		fieldIDToSchema[field.FieldID] = field
	}

	result := make([]*OrderByField, len(planFields))
	for i, pf := range planFields {
		source := pf.GetJsonPath()
		schemaFieldID := pf.GetFieldId()
		if source != nil {
			schemaFieldID = source.GetFieldId()
		}
		fs, ok := fieldIDToSchema[schemaFieldID]
		if !ok {
			return nil, merr.WrapErrParameterInvalidMsg("ORDER BY field with ID %d not found in schema", schemaFieldID)
		}
		if source != nil {
			// The proxy builds this message, so a violation is not a user error.
			if pf.GetFieldId() > common.OrderByPathFieldIDBase || fs.GetDataType() != schemapb.DataType_JSON || len(source.GetNestedPath()) == 0 {
				return nil, merr.WrapErrServiceInternalMsg("invalid ORDER BY path key: column %d, path of %d keys in field %s of type %s",
					pf.GetFieldId(), len(source.GetNestedPath()), fs.GetName(), fs.GetDataType().String())
			}
			result[i] = &OrderByField{
				FieldID:      pf.GetFieldId(),
				FieldName:    pathName(fs.GetName(), source.GetNestedPath()),
				Ascending:    pf.GetAscending(),
				NullsFirst:   pf.GetNullsFirst(),
				DataType:     schemapb.DataType_VarChar,
				SourceColumn: source,
			}
			continue
		}
		result[i] = &OrderByField{
			FieldID:    pf.GetFieldId(),
			FieldName:  fs.GetName(),
			Ascending:  pf.GetAscending(),
			NullsFirst: pf.GetNullsFirst(),
			DataType:   fs.GetDataType(),
		}
	}
	return result, nil
}

// pathName renders a JSON path for messages, such as meta["a"]["b"].
func pathName(field string, path []string) string {
	var name strings.Builder
	name.WriteString(field)
	for _, key := range path {
		fmt.Fprintf(&name, "[%q]", key)
	}
	return name.String()
}

// AppendGroupByTieBreakers gives every group a distinct position in the sort
// order. All reduction levels must use the same order before applying topK;
// otherwise a tied group can lose partial aggregate values from one source.
func AppendGroupByTieBreakers(orderByFields []*OrderByField, groupByFieldIDs []int64, schema *schemapb.CollectionSchema) ([]*OrderByField, error) {
	if len(orderByFields) == 0 || len(groupByFieldIDs) == 0 {
		return orderByFields, nil
	}

	completed := append([]*OrderByField(nil), orderByFields...)
	seen := typeutil.NewSet[int64]()
	for _, field := range orderByFields {
		seen.Insert(field.FieldID)
	}
	for _, id := range groupByFieldIDs {
		if seen.Contain(id) {
			continue
		}
		field := typeutil.GetFieldByID(schema, id)
		if field == nil {
			return nil, merr.WrapErrServiceInternalMsg("GROUP BY field with ID %d not found in schema", id)
		}
		completed = append(completed, NewOrderByField(id, field.GetName(), field.GetDataType()))
		seen.Insert(id)
	}
	return completed, nil
}

// IsSortableType checks if a data type can be used in ORDER BY
func IsSortableType(dt schemapb.DataType) bool {
	switch dt {
	case schemapb.DataType_Bool,
		schemapb.DataType_Int8,
		schemapb.DataType_Int16,
		schemapb.DataType_Int32,
		schemapb.DataType_Int64,
		schemapb.DataType_Float,
		schemapb.DataType_Double,
		schemapb.DataType_String,
		schemapb.DataType_VarChar:
		return true
	default:
		return false
	}
}
