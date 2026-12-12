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

package ddl

import (
	"context"
	"strings"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/types"
	typeutil2 "github.com/milvus-io/milvus/internal/util/typeutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func isSubscriptFieldExpr(fieldName string) bool {
	if len(fieldName) < 3 || !strings.HasSuffix(fieldName, "]") || !strings.Contains(fieldName, "[") {
		return false
	}
	c := fieldName[0]
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' || c == '$'
}

func resolveTargetField(helper *typeutil.SchemaHelper, collectionName, fieldName string) (*schemapb.FieldSchema, string, error) {
	if field, err := helper.GetUserFieldFromName(fieldName); err == nil {
		return field, "", nil
	}
	// Only invoke the expression parser for subscript paths matching Plan.g4's
	// JSONIdentifier/Struct*Identifier shape (e.g. meta["a"], dyn["b"], tags[0]).
	// Passing arbitrary strings directly to ParseIdentifier allows expression
	// syntax like "(price)" or "+meta[\"price\"]" to unwrap onto a declared
	// field instead of resolving as a literal dynamic key.
	if isSubscriptFieldExpr(fieldName) {
		var identifierExpr *planpb.Expr
		if err := planparserv2.ParseIdentifier(helper, fieldName, func(expr *planpb.Expr) error {
			identifierExpr = expr
			return nil
		}); err == nil && identifierExpr != nil && identifierExpr.GetColumnExpr() != nil {
			colInfo := identifierExpr.GetColumnExpr().GetInfo()
			if colInfo != nil && !common.IsSystemField(colInfo.GetFieldId()) {
				if field, err := helper.GetFieldFromID(colInfo.GetFieldId()); err == nil {
					nestedPath := typeutil2.EncodeJSONPointer(colInfo.GetNestedPath())
					if nestedPath != "" {
						if !typeutil.IsJSONType(field.GetDataType()) {
							return nil, "", merr.WrapErrParameterInvalidMsg(
								"nested path %s is only supported on JSON fields", fieldName)
						}
						return field, nestedPath, nil
					}
				}
			}
		}
	}
	field, err := helper.GetUserFieldFromNameDefaultJSON(fieldName)
	if err != nil {
		return nil, "", merr.WrapErrParameterInvalidMsg(
			"field %s not found in collection %s", fieldName, collectionName)
	}
	if field.GetIsDynamic() && fieldName != field.GetName() {
		return field, "/" + typeutil2.EscapeJSONPointerToken(fieldName), nil
	}
	return field, "", nil
}

func dynamicIndexFieldName(defaultName string, indexParams []*commonpb.KeyValuePair) string {
	jsonPath, err := funcutil.GetAttrByKeyFromRepeatedKV(common.JSONPathKey, indexParams)
	if err != nil || jsonPath == "" {
		return defaultName
	}
	trimmedPath := strings.TrimPrefix(jsonPath, "/")
	if slashIndex := strings.Index(trimmedPath, "/"); slashIndex != -1 {
		trimmedPath = trimmedPath[:slashIndex]
	}
	return typeutil2.UnescapeJSONPointerToken(trimmedPath)
}

func filterIndexInfosByField(
	infos []*indexpb.IndexInfo,
	targetField *schemapb.FieldSchema,
	targetNestedPath string,
	allowSubPaths bool,
) []*indexpb.IndexInfo {
	fieldID := targetField.GetFieldID()
	isJSON := typeutil.IsJSONType(targetField.GetDataType())
	if !isJSON && targetNestedPath != "" {
		return nil
	}
	filtered := make([]*indexpb.IndexInfo, 0, len(infos))
	for _, info := range infos {
		if info.GetFieldID() != fieldID {
			continue
		}
		if isJSON {
			idxPath, _ := funcutil.GetAttrByKeyFromRepeatedKV(common.JSONPathKey, info.GetIndexParams())
			if allowSubPaths {
				if targetNestedPath != "" && idxPath != targetNestedPath && !strings.HasPrefix(idxPath, targetNestedPath+"/") {
					continue
				}
			} else if idxPath != targetNestedPath {
				continue
			}
		}
		filtered = append(filtered, info)
	}
	return filtered
}

// resolveIndexName returns indexName unchanged when non-empty or when fieldName
// is empty; otherwise it resolves the unique index on fieldName via DescribeIndex.
func resolveIndexName(
	ctx context.Context,
	cache Cache,
	mixCoord types.MixCoordClient,
	dbName string,
	collectionName string,
	collectionID UniqueID,
	indexName string,
	fieldName string,
	emptyIsNoop bool,
) (string, bool, error) {
	if indexName != "" || fieldName == "" {
		return indexName, false, nil
	}

	schema, err := cache.GetCollectionSchema(ctx, dbName, collectionName)
	if err != nil {
		mlog.Error(ctx, "failed to get collection schema", mlog.Err(err))
		return "", false, merr.Wrap(err, "failed to get collection schema")
	}
	targetField, targetNestedPath, err := resolveTargetField(schema.SchemaHelper, collectionName, fieldName)
	if err != nil {
		return "", false, err
	}

	// Use DescribeIndex rather than ListIndexes so logical-only definitions
	// (such as retired JSON flat indexes) are included in name resolution and
	// ambiguity checks, matching DataCoord's DropIndex/GetIndexState/
	// GetIndexBuildProgress semantics.
	resp, err := mixCoord.DescribeIndex(ctx, &indexpb.DescribeIndexRequest{
		CollectionID: collectionID,
	})
	if err = merr.CheckRPCCall(resp, err); err != nil {
		if errors.Is(err, merr.ErrIndexNotFound) {
			if emptyIsNoop {
				return "", true, nil
			}
			return "", false, merr.WrapErrIndexNotFoundForCollection(collectionName)
		}
		return "", false, err
	}

	matched := filterIndexInfosByField(resp.GetIndexInfos(), targetField, targetNestedPath, false)
	switch len(matched) {
	case 0:
		if emptyIsNoop {
			return "", true, nil
		}
		return "", false, merr.WrapErrIndexNotFoundForCollection(collectionName)
	case 1:
		return matched[0].GetIndexName(), false, nil
	default:
		return "", false, merr.WrapErrIndexDuplicate(fieldName)
	}
}
