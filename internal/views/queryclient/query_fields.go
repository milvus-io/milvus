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

package queryclient

import (
	"strings"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/util/reduce/orderby"
	"github.com/milvus-io/milvus/internal/util/schemautil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// TranslateOutputFields expands wildcards, struct children and dynamic paths.
// Search and Query must agree on which raw fields a projection may expose.
func TranslateOutputFields(outputFields []string, schema *schemautil.SchemaInfo, removePkField bool) ([]string, []string, []string, []agg.AggregateBase, bool, error) {
	var primaryFieldName string
	allFieldNameMap := make(map[string]*schemapb.FieldSchema)
	resultFieldNameMap := make(map[string]bool)
	resultFieldNames := make([]string, 0)
	userOutputFieldsMap := make(map[string]bool)
	userOutputFields := make([]string, 0)
	userDynamicFieldsMap := make(map[string]bool)
	userDynamicFields := make([]string, 0)
	useAllDynamicFields := false
	aggregates := make([]agg.AggregateBase, 0)
	for _, field := range schema.Fields {
		if field.IsPrimaryKey {
			primaryFieldName = field.Name
		}
		allFieldNameMap[field.Name] = field
	}

	// User may specify a struct array field or some specific fields in the struct array field
	for _, subStruct := range schema.StructArrayFields {
		for _, field := range subStruct.Fields {
			allFieldNameMap[field.Name] = field
		}
	}

	structArrayNameToFields := make(map[string][]*schemapb.FieldSchema)
	for _, subStruct := range schema.StructArrayFields {
		structArrayNameToFields[subStruct.Name] = subStruct.Fields
	}

	userRequestedPkFieldExplicitly := false

	for _, outputFieldName := range outputFields {
		outputFieldName = strings.TrimSpace(outputFieldName)
		if outputFieldName == primaryFieldName {
			userRequestedPkFieldExplicitly = true
		}
		if outputFieldName == "*" {
			userRequestedPkFieldExplicitly = true
			for fieldName, field := range allFieldNameMap {
				if schema.CanRetrieveRawFieldData(field) {
					resultFieldNameMap[fieldName] = true
					userOutputFieldsMap[fieldName] = true
				}
			}
			useAllDynamicFields = true
		} else {
			percentile, err := planparserv2.ParsePercentileExpression(outputFieldName)
			if err != nil {
				return nil, nil, nil, nil, false, err
			}
			if percentile != nil {
				field, ok := allFieldNameMap[percentile.Field]
				if !ok {
					return nil, nil, nil, nil, false, merr.WrapErrParameterInvalidMsg("percentile field %s does not exist", percentile.Field)
				}
				direct := false
				for _, schemaField := range schema.Fields {
					if schemaField.GetFieldID() == field.GetFieldID() {
						direct = true
						break
					}
				}
				if !direct {
					return nil, nil, nil, nil, false, merr.WrapErrParameterInvalidMsg("percentile requires a direct schema field")
				}
				function, err := agg.NewPercentileAggregate(percentile.Name, field.GetFieldID(), outputFieldName, field.GetDataType(), percentile.Percentile)
				if err != nil {
					return nil, nil, nil, nil, false, err
				}
				function.Buckets = percentile.Buckets
				aggregates = append(aggregates, function)
				userOutputFieldsMap[outputFieldName] = true
				continue
			}
			if isAgg, aggregateName, aggFieldName := agg.MatchAggregationExpression(outputFieldName); isAgg {
				if userOutputFieldsMap[outputFieldName] {
					// A repeated expression reuses the aggregates planned for its first occurrence.
					continue
				}
				if aggField, ok := allFieldNameMap[aggFieldName]; ok {
					aggFuncs, aggErr := agg.NewAggregate(aggregateName, aggField.GetFieldID(), outputFieldName, aggField.GetDataType())
					if aggErr != nil {
						return nil, nil, nil, nil, false, aggErr
					}
					aggregates = append(aggregates, aggFuncs...)
				} else if aggFieldName == "*" {
					// only count(*) is allowed
					if aggregateName != "count" {
						return nil, nil, nil, nil, false, merr.WrapErrParameterInvalidMsg("%s(*) is not supported, only count(*) is allowed", aggregateName)
					}
					if err := agg.ValidateAggFieldType(aggregateName, schemapb.DataType_None); err != nil {
						return nil, nil, nil, nil, false, err
					}
					aggFuncs, aggErr := agg.NewAggregate(aggregateName, 0, outputFieldName, schemapb.DataType_None)
					if aggErr != nil {
						return nil, nil, nil, nil, false, aggErr
					}
					aggregates = append(aggregates, aggFuncs...)
				} else {
					return nil, nil, nil, nil, false, merr.WrapErrParameterInvalidMsg("target field %s for aggregation:%s does not exist", aggFieldName, aggregateName)
				}
				userOutputFieldsMap[outputFieldName] = true
				continue
			}

			if structArrayField, ok := structArrayNameToFields[outputFieldName]; ok {
				for _, field := range structArrayField {
					if schema.CanRetrieveRawFieldData(field) {
						resultFieldNameMap[field.Name] = true
						userOutputFieldsMap[field.Name] = true
					}
				}
				continue
			}
			if field, ok := allFieldNameMap[outputFieldName]; ok {
				if !schema.CanRetrieveRawFieldData(field) {
					return nil, nil, nil, nil, false, merr.WrapErrParameterInvalidMsg("not allowed to retrieve raw data of field %s", outputFieldName)
				}
				resultFieldNameMap[outputFieldName] = true
				userOutputFieldsMap[outputFieldName] = true
			} else {
				if schema.EnableDynamicField {
					dynamicNestedPath := outputFieldName
					err := planparserv2.ParseIdentifier(schema.SchemaHelper, outputFieldName, func(expr *planpb.Expr) error {
						columnInfo := expr.GetColumnExpr().GetInfo()
						// there must be no error here
						dynamicField, _ := schema.SchemaHelper.GetDynamicField()
						// only $meta["xxx"] is allowed for now
						if dynamicField.GetFieldID() != columnInfo.GetFieldId() {
							return merr.WrapErrParameterInvalidMsg("not support getting subkeys of json field yet")
						}
						nestedPaths := columnInfo.GetNestedPath()
						// $meta["A"]["B"] not allowed for now
						if len(nestedPaths) != 1 {
							return merr.WrapErrParameterInvalidMsg("not support getting multiple level of dynamic field for now")
						}
						// $meta["dyn_field"], output field name could be:
						// 1. "dyn_field", outputFieldName == nestedPath
						// 2. `$meta["dyn_field"]` explicit form
						if nestedPaths[0] != outputFieldName {
							// use "dyn_field" as userDynamicFieldsMap when outputField = `$meta["dyn_field"]`
							dynamicNestedPath = nestedPaths[0]
						}
						return nil
					})
					if err != nil {
						return nil, nil, nil, nil, false, merr.WrapErrParameterInvalidMsg("parse output field name failed: %s", outputFieldName)
					}
					resultFieldNameMap[common.MetaFieldName] = true
					userOutputFieldsMap[outputFieldName] = true
					userDynamicFieldsMap[dynamicNestedPath] = true
				} else {
					return nil, nil, nil, nil, false, merr.WrapErrParameterInvalidMsg("field %s not exist", outputFieldName)
				}
			}
		}
	}

	if removePkField {
		delete(resultFieldNameMap, primaryFieldName)
		delete(userOutputFieldsMap, primaryFieldName)
	}

	for fieldName := range resultFieldNameMap {
		resultFieldNames = append(resultFieldNames, fieldName)
	}
	for fieldName := range userOutputFieldsMap {
		userOutputFields = append(userOutputFields, fieldName)
	}
	if !useAllDynamicFields {
		for fieldName := range userDynamicFieldsMap {
			userDynamicFields = append(userDynamicFields, fieldName)
		}
	}

	return resultFieldNames, userOutputFields, userDynamicFields, aggregates, userRequestedPkFieldExplicitly, nil
}

func ValidateTextStorageV3Enabled(schema *schemapb.CollectionSchema) error {
	return typeutil.ValidateTextRequiresStorageV3(schema, paramtable.Get().CommonCfg.UseLoonFFI.GetAsBool())
}

// ValidateNoBlobField rejects requests on a collection with a BLOB field.
// Storage and segcore cannot write or load BLOB yet (#53859), so writes,
// loads, searches, queries and deletes fail here instead of further down.
func ValidateNoBlobField(schema *schemapb.CollectionSchema) error {
	if typeutil.HasBlobField(schema) {
		return merr.WrapErrParameterInvalidMsg("collection %s has a BLOB field; BLOB is experimental and collections with it cannot be written, loaded, searched, queried or deleted from yet", schema.GetName())
	}
	return nil
}

func ValidateMaxQueryResultWindow(offset int64, limit int64, largeTopKEnabled bool) error {
	if offset < 0 {
		return merr.WrapErrParameterInvalidMsg("%s [%d] is invalid, should be gte than 0", "offset", offset)
	}
	if limit <= 0 {
		return merr.WrapErrParameterInvalidMsg("%s [%d] is invalid, should be greater than 0", "limit", limit)
	}

	depth := offset + limit
	maxQueryResultWindow := paramtable.Get().QuotaConfig.MaxQueryResultWindow.GetAsInt64()
	if largeTopKEnabled {
		maxQueryResultWindow = paramtable.Get().QuotaConfig.LargeMaxQueryResultWindow.GetAsInt64()
	}
	if depth <= 0 || depth > maxQueryResultWindow {
		return merr.WrapErrParameterInvalidMsg("(offset+limit) should be in range [1, %d], but got %d", maxQueryResultWindow, depth)
	}
	return nil
}

func isSupportedGroupByFieldType(dt schemapb.DataType) bool {
	switch dt {
	case schemapb.DataType_Int8,
		schemapb.DataType_Int16,
		schemapb.DataType_Int32,
		schemapb.DataType_Int64,
		schemapb.DataType_VarChar,
		schemapb.DataType_Timestamptz:
		return true
	default:
		return false
	}
}

func validateGroupByFieldSchema(field *schemapb.FieldSchema) error {
	if field == nil {
		return merr.WrapErrParameterInvalidMsg("group by field schema is nil")
	}
	if !isSupportedGroupByFieldType(field.GetDataType()) {
		return merr.WrapErrParameterInvalidMsg(
			"group by field %s has unsupported data type %s", field.GetName(), field.GetDataType().String(),
		)
	}
	return nil
}

func translateGroupByFieldIds(groupByFieldNames []string, schema *schemapb.CollectionSchema) ([]int64, error) {
	if len(groupByFieldNames) == 0 {
		return nil, nil
	}

	fieldNameToSchema := make(map[string]*schemapb.FieldSchema, len(schema.Fields))
	for _, field := range schema.Fields {
		fieldNameToSchema[field.Name] = field
	}

	groupByFieldIds := make([]int64, 0, len(groupByFieldNames))
	for _, groupByField := range groupByFieldNames {
		groupByField = strings.TrimSpace(groupByField)
		fieldSchema, found := fieldNameToSchema[groupByField]
		if !found {
			return nil, merr.WrapErrParameterInvalidMsg("field %s not exist", groupByField)
		}
		if err := validateGroupByFieldSchema(fieldSchema); err != nil {
			return nil, err
		}
		groupByFieldIds = append(groupByFieldIds, fieldSchema.GetFieldID())
	}
	return groupByFieldIds, nil
}

// validateOrderByFieldsWithGroupBy validates that ORDER BY fields are compatible with GROUP BY.
// When GROUP BY is used, ORDER BY can only reference columns in the GROUP BY clause.
// ORDER BY on aggregate expressions (e.g., count(*)) is not yet supported and is
// explicitly rejected. This restriction may be lifted in a future release.
func validateOrderByFieldsWithGroupBy(
	orderByFieldSpecs []OrderByField,
	groupByFields []string,
	aggregates []agg.AggregateBase,
) error {
	if len(orderByFieldSpecs) == 0 {
		return nil
	}

	// If no GROUP BY and no aggregates, any field is valid for ORDER BY
	hasGroupBy := len(groupByFields) > 0 || len(aggregates) > 0
	if !hasGroupBy {
		return nil
	}

	// Build set of valid ORDER BY targets (GROUP BY columns only)
	validTargets := make(map[string]bool)

	// Add GROUP BY fields as valid targets
	for _, field := range groupByFields {
		validTargets[strings.ToLower(strings.TrimSpace(field))] = true
	}

	// Validate each ORDER BY field
	for _, spec := range orderByFieldSpecs {
		fieldName := strings.ToLower(strings.TrimSpace(spec.Name))

		// Reject aggregate expressions — not yet supported
		if isAgg, _, _ := agg.MatchAggregationExpression(fieldName); isAgg {
			return merr.WrapErrParameterInvalidMsg(
				"ORDER BY on aggregate expression '%s' is not yet supported",
				fieldName,
			)
		}

		if !validTargets[fieldName] {
			return merr.WrapErrParameterInvalidMsg(
				"ORDER BY field '%s' is not valid: when using GROUP BY or aggregates, "+
					"ORDER BY can only reference GROUP BY columns. "+
					"Valid targets are: %v",
				fieldName, groupByFields,
			)
		}
	}

	return nil
}

// TranslateOrderByFields converts ORDER BY field specifications to planpb.OrderByField messages.
// Delegates parsing to orderby.BindFieldSpecs to ensure consistent behavior
// (direction validation, nullsFirst defaults) between C++ segcore and Go proxy pipeline.
func TranslateOrderByFields(orderByFieldSpecs []OrderByField, groupByFieldIDs []int64, schema *schemapb.CollectionSchema) ([]*planpb.OrderByField, error) {
	parsed, err := orderby.BindFieldSpecs(orderByFieldSpecs, schema)
	if err != nil {
		return nil, err
	}
	parsed, err = orderby.AppendGroupByTieBreakers(parsed, groupByFieldIDs, schema)
	if err != nil {
		return nil, err
	}
	if len(parsed) == 0 {
		return nil, nil
	}

	result := make([]*planpb.OrderByField, len(parsed))
	for i, f := range parsed {
		result[i] = &planpb.OrderByField{
			FieldId:    f.FieldID,
			Ascending:  f.Ascending,
			NullsFirst: f.NullsFirst,
		}
	}
	return result, nil
}

// TranslateToOutputFieldIDs translates output fields name to output fields id.
// If no output fields specified, return only pk field
func TranslateToOutputFieldIDs(outputFields []string, schema *schemapb.CollectionSchema) ([]int64, error) {
	outputFieldIDs := make([]int64, 0, len(outputFields)+1)
	if len(outputFields) == 0 {
		for _, field := range schema.Fields {
			if field.IsPrimaryKey {
				outputFieldIDs = append(outputFieldIDs, field.FieldID)
			}
		}
	} else {
		var pkFieldID int64
		for _, field := range schema.Fields {
			if field.IsPrimaryKey {
				pkFieldID = field.FieldID
			}
		}
		for _, reqField := range outputFields {
			var fieldFound bool
			for _, field := range schema.Fields {
				if reqField == field.Name {
					outputFieldIDs = append(outputFieldIDs, field.FieldID)
					fieldFound = true
					break
				}
			}

			if !fieldFound {
			structFieldLoop:
				for _, structField := range schema.StructArrayFields {
					for _, field := range structField.Fields {
						if reqField == field.Name {
							outputFieldIDs = append(outputFieldIDs, field.FieldID)
							fieldFound = true
							break structFieldLoop
						}
					}
				}
			}

			if !fieldFound {
				return nil, merr.WrapErrParameterInvalidMsg("field %s not exist", reqField)
			}
		}

		// pk field needs to be in output field list
		var pkFound bool
		for _, outputField := range outputFieldIDs {
			if outputField == pkFieldID {
				pkFound = true
				break
			}
		}

		if !pkFound {
			outputFieldIDs = append(outputFieldIDs, pkFieldID)
		}
	}
	return outputFieldIDs, nil
}

func FilterSystemFields(outputFieldIDs []int64) []int64 {
	filtered := make([]int64, 0, len(outputFieldIDs))
	for _, outputFieldID := range outputFieldIDs {
		if !common.IsSystemField(outputFieldID) {
			filtered = append(filtered, outputFieldID)
		}
	}
	return filtered
}
