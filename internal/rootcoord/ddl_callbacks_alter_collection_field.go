package rootcoord

import (
	"context"
	"slices"
	"strconv"

	"google.golang.org/protobuf/types/known/fieldmaskpb"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/util/schemautil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func hasAnalyzerFieldParamMutation(req *milvuspb.AlterCollectionFieldRequest) bool {
	for _, prop := range req.GetProperties() {
		if prop.GetKey() == common.EnableAnalyzerKey || prop.GetKey() == common.AnalyzerParamKey || prop.GetKey() == common.MultiAnalyzerParamKey {
			return true
		}
	}
	for _, key := range req.GetDeleteKeys() {
		if key == common.EnableAnalyzerKey || key == common.AnalyzerParamKey || key == common.MultiAnalyzerParamKey {
			return true
		}
	}
	return false
}

func validateAlterCollectionFieldAnalyzerParams(req *milvuspb.AlterCollectionFieldRequest) error {
	for _, prop := range req.GetProperties() {
		if prop.GetKey() != common.EnableAnalyzerKey {
			continue
		}
		if _, err := strconv.ParseBool(prop.GetValue()); err != nil {
			return merr.WrapErrParameterInvalidMsg("%s should be a boolean, but got %s", prop.GetKey(), prop.GetValue())
		}
	}
	return nil
}

func getAlterCollectionField(schema *schemapb.CollectionSchema, fieldName string) *schemapb.FieldSchema {
	for _, field := range schema.GetFields() {
		if field.GetName() == fieldName {
			return field
		}
	}
	return nil
}

func validateAlterCollectionFieldAnalyzerMutation(schema *schemapb.CollectionSchema, fieldName string) error {
	field := getAlterCollectionField(schema, fieldName)
	if field == nil {
		return merr.WrapErrParameterInvalidMsg("field not found: %s", fieldName)
	}
	if !typeutil.IsStringType(field.GetDataType()) {
		return merr.WrapErrParameterInvalidMsg("can not alter analyzer params for non-string field %s", fieldName)
	}
	if typeutil.IsTextMatchEnabled(field) ||
		typeutil.IsBm25FunctionInputField(schema, field) ||
		typeutil.IsMinHashFunctionInputField(schema, field) {
		return merr.WrapErrParameterInvalidMsg(
			"can not alter analyzer params for field %s after text match is enabled or a BM25/MinHash function depends on it",
			fieldName,
		)
	}
	return nil
}

// applyStructFieldAlter applies an alter_collection_field request whose target
// is a struct field or a struct sub-field. The keys were checked by
// validateStructFieldAlterKeys.
func applyStructFieldAlter(schema *schemapb.CollectionSchema, req *milvuspb.AlterCollectionFieldRequest, props []*commonpb.KeyValuePair, desc *commonpb.KeyValuePair) error {
	name := req.GetFieldName()
	for _, structField := range schema.GetStructArrayFields() {
		if structField.GetName() == name {
			structField.TypeParams = props
			if desc != nil {
				structField.Description = desc.GetValue()
			}
			return nil
		}
		for _, sub := range structField.GetFields() {
			if sub.GetName() == name {
				sub.TypeParams = props
				if desc != nil {
					sub.Description = desc.GetValue()
				}
				return nil
			}
		}
	}
	return merr.WrapErrParameterInvalidMsg("field %s does not exist in collection", name)
}

// validateStructFieldAlterKeys rejects keys outside
// schemautil.StructFieldAlterableKeys when the request targets a struct field
// or a struct sub-field.
func validateStructFieldAlterKeys(schema *schemapb.CollectionSchema, req *milvuspb.AlterCollectionFieldRequest) error {
	target := schemautil.StructAlterTarget(schema, req.GetFieldName())
	if target == "" {
		return nil
	}
	keys := make([]string, 0, len(req.GetProperties())+len(req.GetDeleteKeys()))
	for _, prop := range req.GetProperties() {
		keys = append(keys, prop.GetKey())
	}
	keys = append(keys, req.GetDeleteKeys()...)
	return schemautil.ValidateStructFieldAlterKeys(target, req.GetFieldName(), keys)
}

// buildAlterCollectionFieldSchema returns the schema an
// alter_collection_field request produces for coll. It works on a copy
// from ToCollectionSchemaPB, so coll and any view sharing its fields stay
// unchanged. It returns errIgnoredAlterCollection when nothing changes.
func buildAlterCollectionFieldSchema(coll *model.Collection, req *milvuspb.AlterCollectionFieldRequest) (*schemapb.CollectionSchema, error) {
	oldFieldProperties, err := GetFieldProperties(coll, req.GetFieldName())
	if err != nil {
		return nil, err
	}
	// The struct sub-field origin marker is internal; a property request can
	// neither set nor delete it.
	propertyKeys := make([]string, 0, len(req.GetProperties())+len(req.GetDeleteKeys()))
	for _, prop := range req.GetProperties() {
		propertyKeys = append(propertyKeys, prop.GetKey())
	}
	propertyKeys = append(propertyKeys, req.GetDeleteKeys()...)
	if err := schemautil.RejectInternalFieldTypeParamKeys(req.GetFieldName(), propertyKeys...); err != nil {
		return nil, err
	}
	if slices.Contains(propertyKeys, common.EnableMatchKey) {
		return nil, merr.WrapErrParameterInvalidMsg("%s cannot be altered on field %s", common.EnableMatchKey, req.GetFieldName())
	}
	// Check struct targets before the no-change shortcut below, so a rejected
	// key is reported even when it would not change anything.
	schema := coll.ToCollectionSchemaPB()
	if err := validateStructFieldAlterKeys(schema, req); err != nil {
		return nil, err
	}
	multiAnalyzerMutated := slices.Contains(propertyKeys, common.MultiAnalyzerParamKey)
	if multiAnalyzerMutated {
		if err := validateAlterCollectionFieldAnalyzerMutation(schema, req.GetFieldName()); err != nil {
			return nil, err
		}
		field := getAlterCollectionField(schema, req.GetFieldName())
		if field.GetDataType() != schemapb.DataType_VarChar && field.GetDataType() != schemapb.DataType_Text {
			return nil, merr.WrapErrParameterInvalidMsg("%s is only supported on VARCHAR/TEXT fields, got %s", common.MultiAnalyzerParamKey, req.GetFieldName())
		}
	}
	oldFieldPropertiesMap := common.CloneKeyValuePairs(oldFieldProperties).ToMap()
	var desc *commonpb.KeyValuePair = nil
	enableClusteringKey := false
	for _, prop := range req.GetProperties() {
		// field.description is a special property to change field's description, skip it here, apply it later.
		if prop.GetKey() == common.FieldDescriptionKey {
			desc = prop
			continue
		}
		if prop.GetKey() == common.IsClusteringKey || prop.GetKey() == common.FieldIsClusteringKey {
			alreadySet, err := schemautil.ValidateEnableClusteringKey(schema, req.GetFieldName(), prop.GetValue())
			if err != nil {
				return nil, err
			}
			if !alreadySet {
				enableClusteringKey = true
			}
			continue
		}
		oldFieldPropertiesMap[prop.GetKey()] = prop.GetValue()
	}

	for _, deleteKey := range req.GetDeleteKeys() {
		if deleteKey == common.IsClusteringKey || deleteKey == common.FieldIsClusteringKey {
			return nil, merr.WrapErrParameterInvalidMsg("%s is not allowed to drop in collection field param", deleteKey)
		}
		delete(oldFieldPropertiesMap, deleteKey)
	}

	newFieldProperties := common.NewKeyValuePairs(oldFieldPropertiesMap)
	propertiesChanged := !newFieldProperties.Equal(oldFieldProperties)
	if !propertiesChanged && desc == nil && !enableClusteringKey {
		// if there's no change, return nil directly to promise idempotent.
		return nil, errIgnoredAlterCollection
	}

	if hasAnalyzerFieldParamMutation(req) {
		if err := validateAlterCollectionFieldAnalyzerParams(req); err != nil {
			return nil, err
		}
		if !multiAnalyzerMutated {
			if err := validateAlterCollectionFieldAnalyzerMutation(schema, req.GetFieldName()); err != nil {
				return nil, err
			}
		}
	}

	// build new collection schema.
	schema.Version = coll.SchemaVersion + 1
	var targetField *schemapb.FieldSchema
	for _, field := range schema.Fields {
		if field.Name == req.GetFieldName() {
			targetField = field
			field.TypeParams = newFieldProperties
			if typeutil.IsNestedArrayTypeSchema(field.GetTypeSchema()) {
				if maxCapacity, ok := common.GetStringValue(
					newFieldProperties, common.MaxCapacityKey); ok {
					typeParams := common.KeyValuePairs(
						field.GetTypeSchema().GetTypeParams()).ToMap()
					typeParams[common.MaxCapacityKey] = maxCapacity
					field.TypeSchema.TypeParams = common.NewKeyValuePairs(typeParams)
				}
			}
			if desc != nil {
				field.Description = desc.GetValue()
			}
			if enableClusteringKey {
				field.IsClusteringKey = true
			}
			break
		}
	}
	if targetField == nil {
		if err := applyStructFieldAlter(schema, req, newFieldProperties, desc); err != nil {
			return nil, err
		}
	}
	if err := validateSchemaEvolution(coll, schema); err != nil {
		return nil, err
	}
	if targetField != nil {
		if err := checkNestedArrayTypeSchemaCapacity(targetField); err != nil {
			return nil, err
		}
	}
	return schema, nil
}

func (c *Core) broadcastAlterCollectionV2ForAlterCollectionField(ctx context.Context, req *milvuspb.AlterCollectionFieldRequest) error {
	broadcastAPI, err := c.startBroadcastWithAliasOrCollectionLock(ctx, req.GetDbName(), req.GetCollectionName())
	if err != nil {
		return err
	}
	defer broadcastAPI.Close()

	coll, err := c.meta.GetCollectionByName(ctx, req.GetDbName(), req.GetCollectionName(), typeutil.MaxTimestamp, false)
	if err != nil {
		return err
	}

	schema, err := buildAlterCollectionFieldSchema(coll, req)
	if err != nil {
		return err
	}
	if oldCK := getAlterCollectionField(coll.ToCollectionSchemaPB(), req.GetFieldName()); oldCK != nil && !oldCK.GetIsClusteringKey() {
		if newCK := getAlterCollectionField(schema, req.GetFieldName()); newCK != nil && newCK.GetIsClusteringKey() {
			if validator, ok := c.mixCoord.(interface {
				ValidateEnableClusteringKey(context.Context, int64, int64) error
			}); ok {
				if vErr := validator.ValidateEnableClusteringKey(ctx, coll.CollectionID, newCK.GetFieldID()); vErr != nil {
					return vErr
				}
			}
		}
	}
	cacheExpirations, err := c.getCacheExpireForCollection(ctx, req.GetDbName(), req.GetCollectionName())
	if err != nil {
		return err
	}

	header := &messagespb.AlterCollectionMessageHeader{
		DbId:         coll.DBID,
		CollectionId: coll.CollectionID,
		UpdateMask: &fieldmaskpb.FieldMask{
			Paths: []string{message.FieldMaskCollectionSchema},
		},
		CacheExpirations: cacheExpirations,
	}
	body := &messagespb.AlterCollectionMessageBody{
		Updates: &messagespb.AlterCollectionMessageUpdates{
			Schema: schema,
		},
	}

	var addedFileResourceIds []int64
	if hasAnalyzerFieldParamMutation(req) {
		addedFileResourceIds, err = c.prepareAlterCollectionAnalyzerFileResources(ctx, coll, schema)
		if err != nil {
			return err
		}
	}
	msg := message.NewAlterCollectionMessageBuilderV2().
		WithHeader(header).
		WithBody(body).
		WithBroadcast(coll.VirtualChannelNames, message.OptBuildBroadcastAckSyncUp()).
		MustBuildBroadcast()
	if _, err := broadcastAPI.Broadcast(ctx, msg); err != nil {
		rollbackAlterCollectionAnalyzerFileResourceReservation(ctx, c.meta, coll.CollectionID, addedFileResourceIds, err)
		return err
	}
	return nil
}
