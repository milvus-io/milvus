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

package dql

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/samber/lo"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	typeutil2 "github.com/milvus-io/milvus/internal/util/typeutil"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/internal/views/queryclient/nodes"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timestamptz"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// strongTS / boundedTS are magic guarantee-timestamp sentinels for the
// Bounded and Strong consistency mappings.
const (
	strongTS  = 0
	boundedTS = 2
)

// isAlpha returns true if the byte is an ASCII letter.
func isAlpha(c uint8) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

// isNumber returns true if the byte is an ASCII digit.
func isNumber(c uint8) bool {
	return c >= '0' && c <= '9'
}

// validateLimit checks that a search/query limit is within the configured range.
func validateLimit(limit int64, largeTopKEnabled bool) error {
	topKLimit := paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64()
	if largeTopKEnabled {
		topKLimit = paramtable.Get().QuotaConfig.LargeTopKLimit.GetAsInt64()
	}
	if limit <= 0 || limit > topKLimit {
		return merr.WrapErrParameterInvalidMsg("it should be in range [1, %d], but got %d", topKLimit, limit)
	}
	return nil
}

// validatePartitionTag validates a partition tag string. It is duplicated here
// because the DDL and DML task groups also need it and each sub-package keeps
// its own copy of small shared helpers (see DEPENDENCIES.md).
func ValidatePartitionTag(partitionTag string, strictCheck bool) error {
	partitionTag = strings.TrimSpace(partitionTag)

	invalidMsg := "Invalid partition name: " + partitionTag + ". "
	if partitionTag == "" {
		msg := invalidMsg + "Partition name should not be empty."
		return merr.WrapErrParameterInvalidMsg("%s", msg)
	}
	if len(partitionTag) > paramtable.Get().ProxyCfg.MaxNameLength.GetAsInt() {
		msg := invalidMsg + "The length of a partition name must be less than " + paramtable.Get().ProxyCfg.MaxNameLength.GetValue() + " characters."
		return merr.WrapErrParameterInvalidMsg("%s", msg)
	}

	if strictCheck {
		firstChar := partitionTag[0]
		if firstChar != '_' && !isAlpha(firstChar) && !isNumber(firstChar) {
			msg := invalidMsg + "The first character of a partition name must be an underscore or letter."
			return merr.WrapErrParameterInvalidMsg("%s", msg)
		}

		tagSize := len(partitionTag)
		for i := 1; i < tagSize; i++ {
			c := partitionTag[i]
			if c != '_' && !isAlpha(c) && !isNumber(c) && c != '-' {
				msg := invalidMsg + "Partition name can only contain numbers, letters and underscores."
				return merr.WrapErrParameterInvalidMsg("%s", msg)
			}
		}
	}

	return nil
}

func validateMaxQueryResultWindow(offset int64, limit int64, largeTopKEnabled bool) error {
	return queryclient.ValidateMaxQueryResultWindow(offset, limit, largeTopKEnabled)
}

func ValidateCollectionNameOrAlias(entity, entityType string) error {
	if entity == "" {
		return merr.WrapErrParameterInvalidMsg("collection %s should not be empty", entityType)
	}

	invalidMsg := fmt.Sprintf("Invalid collection %s: %s.", entityType, entity)
	if len(entity) > paramtable.Get().ProxyCfg.MaxNameLength.GetAsInt() {
		return merr.WrapErrParameterInvalidMsg("%s the length of a collection %s must be less than %s characters", invalidMsg, entityType,
			paramtable.Get().ProxyCfg.MaxNameLength.GetValue())
	}

	firstChar := entity[0]
	if firstChar != '_' && !isAlpha(firstChar) {
		return merr.WrapErrParameterInvalidMsg("%s the first character of a collection %s must be an underscore or letter", invalidMsg, entityType)
	}

	for i := 1; i < len(entity); i++ {
		c := entity[i]
		if c != '_' && !isAlpha(c) && !isNumber(c) {
			return merr.WrapErrParameterInvalidMsg("%s collection %s can only contain numbers, letters and underscores", invalidMsg, entityType)
		}
	}
	return nil
}

func ValidateCollectionName(collName string) error {
	return ValidateCollectionNameOrAlias(collName, "name")
}

// return value.
func translateOutputFields(outputFields []string, schema *schemaInfo, removePkField bool) ([]string, []string, []string, []agg.AggregateBase, bool, error) {

	return queryclient.TranslateOutputFields(outputFields, schema, removePkField)
}

func IsPartitionKeyMode(ctx context.Context, metaCache Cache, dbName string, colName string) (bool, error) {
	colSchema, err := metaCache.GetCollectionSchema(ctx, dbName, colName)
	if err != nil {
		return false, err
	}

	for _, fieldSchema := range colSchema.GetFields() {
		if fieldSchema.IsPartitionKey {
			return true, nil
		}
	}

	return false, nil
}

// filtering and result formatting use the same timezone.
func resolveTimezone(ctx context.Context, params []*commonpb.KeyValuePair, colInfo *collectionInfo) (string, error) {
	timezone, _ := funcutil.TryGetAttrByKeyFromRepeatedKV(common.TimezoneKey, params)
	if timezone != "" {
		if !timestamptz.IsTimezoneValid(timezone) {
			mlog.Info(ctx, "get invalid timezone from request", mlog.String("timezone", timezone))
			return "", merr.WrapErrParameterInvalidMsg("unknown or invalid IANA Time Zone ID: %s", timezone)
		}
		mlog.Debug(ctx, "determine timezone from request", mlog.String("user defined timezone", timezone))
		return timezone, nil
	}
	timezone = GetColTimezone(colInfo)
	mlog.Debug(ctx, "determine timezone from collection", mlog.String("collection timezone", timezone))
	return timezone, nil
}

func ValidateTextStorageV3Enabled(schema *schemapb.CollectionSchema) error {
	return queryclient.ValidateTextStorageV3Enabled(schema)
}

func ValidateNoBlobField(schema *schemapb.CollectionSchema) error {
	return queryclient.ValidateNoBlobField(schema)
}

func AssignPartitionKeys(ctx context.Context, metaCache Cache, dbName string, collName string, schema *schemapb.CollectionSchema, keys []*planpb.GenericValue) ([]string, error) {
	partitionNames, err := metaCache.GetPartitionsIndex(ctx, dbName, collName)
	if err != nil {
		return nil, err
	}

	partitionKeyFieldSchema, err := typeutil.GetPartitionKeyFieldSchema(schema)
	if err != nil {
		return nil, err
	}

	hashedPartitionNames, err := typeutil2.HashKey2Partitions(partitionKeyFieldSchema, keys, partitionNames)
	return hashedPartitionNames, err
}

func GetCurUserFromContext(ctx context.Context) (string, error) {
	return contextutil.GetCurUserFromContext(ctx)
}

type dqlReadRequest interface {
	GetDbName() string
	GetCollectionName() string
	GetConsistencyLevel() commonpb.ConsistencyLevel
	GetUseDefaultConsistency() bool
}

// The WAL selects the Strong snapshot, but TTL cutoffs still use the physical
// time of BeginTs. Use the cluster clock for Strong reads with either TTL mode.
func canSkipTimestampForTTL(ctx context.Context, cache Cache, req dqlReadRequest) bool {
	level := req.GetConsistencyLevel()
	useDefault := req.GetUseDefaultConsistency()
	if !useDefault && level != commonpb.ConsistencyLevel_Strong {
		return true
	}
	if cache == nil {
		return true
	}
	if ctx == nil {
		ctx = context.Background()
	}
	// Fall back to TSO if metadata lookup fails transiently at enqueue time.
	db, collection := req.GetDbName(), req.GetCollectionName()
	info, err := cache.GetCollectionInfo(ctx, db, collection, 0)
	if err != nil || info == nil {
		mlog.Warn(ctx, "dql task get collection info failed, can't skip alloc timestamp",
			mlog.String("collectionName", collection), mlog.Err(err))
		return false
	}
	if useDefault {
		level = info.ConsistencyLevel
	}
	if level != commonpb.ConsistencyLevel_Strong {
		return true
	}
	if info.CollectionTTL != 0 {
		return false
	}
	if info.Schema == nil {
		return true
	}
	props := info.Schema.GetProperties()
	field, _ := funcutil.TryGetAttrByKeyFromRepeatedKV(common.CollectionTTLFieldKey, props)
	return field == "" && metacache.GetCollectionTTL(props) == 0
}

func ParseGuaranteeTsFromConsistency(ts, tMax typeutil.Timestamp, consistency commonpb.ConsistencyLevel) typeutil.Timestamp {
	switch consistency {
	case commonpb.ConsistencyLevel_Strong:
		ts = tMax
	case commonpb.ConsistencyLevel_Bounded:
		ratio := paramtable.Get().CommonCfg.GracefulTime.GetAsDuration(time.Millisecond)
		ts = tsoutil.AddPhysicalDurationOnTs(tMax, -ratio)
	case commonpb.ConsistencyLevel_Eventually:
		ts = 1
	}
	return ts
}

func parseGuaranteeTs(ts, tMax typeutil.Timestamp) typeutil.Timestamp {
	switch ts {
	case strongTS:
		ts = tMax
	case boundedTS:
		ratio := paramtable.Get().CommonCfg.GracefulTime.GetAsDuration(time.Millisecond)
		ts = tsoutil.AddPhysicalDurationOnTs(tMax, -ratio)
	}
	return ts
}

func reconstructStructFieldDataForQuery(results *milvuspb.QueryResults, schema *schemapb.CollectionSchema) {
	fieldsData, outputFields := reconstructStructFieldData(
		results.FieldsData,
		results.OutputFields,
		schema,
	)
	// QueryScan and PostProcess exports have no schema ID. Struct reconstruction
	// may already include them, and aggregates can also have a zero field ID.
	for _, field := range fieldsData {
		if field.GetFieldId() == 0 && !slices.Contains(outputFields, field.GetFieldName()) {
			outputFields = append(outputFields, field.GetFieldName())
		}
	}
	results.FieldsData = fieldsData
	results.OutputFields = outputFields
}

// FormatTimestamptzFields converts internal TIMESTAMPTZ values to query-result strings.
func FormatTimestamptzFields(results []*schemapb.FieldData, colTimezone string) error {
	return nodes.FormatTimeFields(context.TODO(), results, colTimezone, nil)
}

func validateNQLimit(limit int64) error {
	nqLimit := paramtable.Get().QuotaConfig.NQLimit.GetAsInt64()
	if limit <= 0 || limit > nqLimit {
		return merr.WrapErrParameterInvalidMsg("nq (number of search vector per search request) should be in range [1, %d], but got %d", nqLimit, limit)
	}
	return nil
}

func getBM25FunctionOfAnnsField(fieldID int64, functions []*schemapb.FunctionSchema) (*schemapb.FunctionSchema, bool) {
	return lo.Find(functions, func(function *schemapb.FunctionSchema) bool {
		return function.GetType() == schemapb.FunctionType_BM25 && function.OutputFieldIds[0] == fieldID
	})
}

func reconstructStructFieldData(fieldsData []*schemapb.FieldData, outputFields []string, schema *schemapb.CollectionSchema) ([]*schemapb.FieldData, []string) {
	return nodes.ReconstructStructFieldData(context.TODO(), fieldsData, outputFields, schema)
}

// enableMultipleVectorFields indicates whether to enable multiple vector fields.
const enableMultipleVectorFields = true

// defaultMaxSearchRequest is the maximum number of ann search requests in a hybrid search.
const defaultMaxSearchRequest = 1024

func GetColTimezone(colInfo *collectionInfo) string {
	timezone, _ := funcutil.TryGetAttrByKeyFromRepeatedKV(common.TimezoneKey, colInfo.Properties)
	if timezone == "" {
		timezone = common.DefaultTimezone
	}
	return timezone
}
