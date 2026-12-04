package schemautil

import (
	"encoding/json"
	"strconv"

	"github.com/samber/lo"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// SchemaInfo is a helper function wraps *schemapb.CollectionSchema
// with extra fields mapping and methods
type SchemaInfo struct {
	*schemapb.CollectionSchema
	HasPartitionKeyField  bool
	PkField               *schemapb.FieldSchema
	multiAnalyzerFieldMap map[int64]int64 // read-only multi-analyzer field id -> dependent field id mapping; nil when unused
	SchemaHelper          *typeutil.SchemaHelper
}

func NewSchemaInfo(schema *schemapb.CollectionSchema) (*SchemaInfo, error) {
	hasPartitionkey := false
	var pkField *schemapb.FieldSchema
	for _, field := range schema.GetFields() {
		if field.GetIsPartitionKey() {
			hasPartitionkey = true
		}
		if field.GetIsPrimaryKey() {
			pkField = field
		}
	}
	// skip load fields logic for now
	// partial load shall be processed as hint after tiered storage feature
	// A malformed Schema (nil, duplicate field name/id, multiple primary keys)
	// only reaches here on a RootCoord bug, so this is defensive; propagate it as
	// a retriable internal error rather than leaving SchemaHelper nil for a later
	// dereference to panic on.
	schemaHelper, err := typeutil.CreateSchemaHelper(schema)
	if err != nil {
		return nil, merr.WrapErrServiceInternalErr(err, "failed to create Schema helper")
	}

	var multiAnalyzerFieldMap map[int64]int64
	if len(schema.GetFunctions()) > 0 {
		for _, field := range typeutil.GetAllFieldSchemas(schema) {
			params, ok := typeutil.CreateFieldSchemaHelper(field).GetMultiAnalyzerParams()
			if !ok || !typeutil.IsBm25FunctionInputField(schema, field) {
				continue
			}
			analyzerFieldID, err := resolveMultiAnalyzerFieldID(schemaHelper, params)
			if err != nil {
				// Preserve lazy error reporting in GetMultiAnalyzerNameFieldID.
				continue
			}
			if multiAnalyzerFieldMap == nil {
				multiAnalyzerFieldMap = make(map[int64]int64)
			}
			multiAnalyzerFieldMap[field.GetFieldID()] = analyzerFieldID
		}
	}

	return &SchemaInfo{
		CollectionSchema:      schema,
		HasPartitionKeyField:  hasPartitionkey,
		PkField:               pkField,
		multiAnalyzerFieldMap: multiAnalyzerFieldMap,
		SchemaHelper:          schemaHelper,
	}, nil
}

func (s *SchemaInfo) MapFieldID(name string) (int64, bool) {
	if s == nil || s.SchemaHelper == nil {
		return 0, false
	}
	if field, err := s.SchemaHelper.GetFieldFromName(name); err == nil {
		return field.GetFieldID(), true
	}
	if structField := s.SchemaHelper.GetStructArrayFieldFromName(name); structField != nil {
		return structField.GetFieldID(), true
	}
	return 0, false
}

func (s *SchemaInfo) IsPartitionKeyCollection() bool {
	return s.HasPartitionKeyField
}

func (s *SchemaInfo) GetPkField() (*schemapb.FieldSchema, error) {
	if s.PkField == nil {
		return nil, merr.WrapErrFieldNotFound("pk field")
	}
	return s.PkField, nil
}

func resolveMultiAnalyzerFieldID(schemaHelper *typeutil.SchemaHelper, params string) (int64, error) {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal([]byte(params), &raw); err != nil {
		return 0, err
	}

	jsonFieldID, ok := raw["by_field"]
	if !ok {
		return 0, merr.WrapErrServiceInternal("multi_analyzer_params missing required 'by_field' key")
	}
	var analyzerFieldName string
	if err := json.Unmarshal(jsonFieldID, &analyzerFieldName); err != nil {
		return 0, err
	}
	analyzerField, err := schemaHelper.GetFieldFromName(analyzerFieldName)
	if err != nil {
		return 0, err
	}
	return analyzerField.GetFieldID(), nil
}

func (s *SchemaInfo) GetMultiAnalyzerNameFieldID(id int64) (int64, error) {
	if analyzerFieldID, ok := s.multiAnalyzerFieldMap[id]; ok {
		return analyzerFieldID, nil
	}

	field, err := s.SchemaHelper.GetFieldFromID(id)
	if err != nil {
		return 0, err
	}

	params, ok := typeutil.CreateFieldSchemaHelper(field).GetMultiAnalyzerParams()
	if !ok || !typeutil.IsBm25FunctionInputField(s.CollectionSchema, field) {
		return 0, nil
	}

	return resolveMultiAnalyzerFieldID(s.SchemaHelper, params)
}

// GetLoadFieldIDs returns field id for load field list.
// If input `loadFields` is empty, use collection Schema definition.
// Otherwise, perform load field list constraint check then return field id.
func (s *SchemaInfo) GetLoadFieldIDs(loadFields []string, skipDynamicField bool) ([]int64, error) {
	if len(loadFields) == 0 {
		// skip check logic since create collection already did the rule check already
		return common.GetCollectionLoadFields(s.CollectionSchema, skipDynamicField), nil
	}

	fieldIDs := typeutil.NewSet[int64]()
	// fieldIDs := make([]int64, 0, len(loadFields))
	fields := make([]*schemapb.FieldSchema, 0, len(loadFields))
	for _, name := range loadFields {
		// todo(SpadeA): check struct field
		if structArrayField := s.SchemaHelper.GetStructArrayFieldFromName(name); structArrayField != nil {
			for _, field := range structArrayField.GetFields() {
				fields = append(fields, field)
				fieldIDs.Insert(field.GetFieldID())
			}
			continue
		}

		fieldSchema, err := s.SchemaHelper.GetFieldFromName(name)
		if err != nil {
			return nil, err
		}

		fields = append(fields, fieldSchema)
		fieldIDs.Insert(fieldSchema.GetFieldID())
	}

	// only append dynamic field when skipFlag == false
	if !skipDynamicField {
		// find dynamic field
		dynamicField := lo.FindOrElse(s.Fields, nil, func(field *schemapb.FieldSchema) bool {
			return field.IsDynamic
		})

		// if dynamic field not nil
		if dynamicField != nil {
			fieldIDs.Insert(dynamicField.GetFieldID())
			fields = append(fields, dynamicField)
		}
	}

	// validate load fields list
	if err := s.validateLoadFields(loadFields, fields); err != nil {
		return nil, err
	}

	return fieldIDs.Collect(), nil
}

func (s *SchemaInfo) validateLoadFields(names []string, fields []*schemapb.FieldSchema) error {
	// ignore error if not found
	partitionKeyField, _ := s.SchemaHelper.GetPartitionKeyField()
	clusteringKeyField, _ := s.SchemaHelper.GetClusteringKeyField()

	var hasPrimaryKey, hasPartitionKey, hasClusteringKey, hasVector bool
	for _, field := range fields {
		if field.GetFieldID() == s.PkField.GetFieldID() {
			hasPrimaryKey = true
		}
		if typeutil.IsVectorType(field.GetDataType()) {
			hasVector = true
		}
		if field.IsPartitionKey {
			hasPartitionKey = true
		}
		if field.IsClusteringKey {
			hasClusteringKey = true
		}
	}

	if !hasPrimaryKey {
		return merr.WrapErrParameterInvalidMsg("load field list %v does not contain primary key field %s", names, s.PkField.GetName())
	}
	if !hasVector && typeutil.HasVectorField(s.CollectionSchema) {
		return merr.WrapErrParameterInvalidMsg("load field list %v does not contain vector field", names)
	}
	if partitionKeyField != nil && !hasPartitionKey {
		return merr.WrapErrParameterInvalidMsg("load field list %v does not contain partition key field %s", names, partitionKeyField.GetName())
	}
	if clusteringKeyField != nil && !hasClusteringKey {
		return merr.WrapErrParameterInvalidMsg("load field list %v does not contain clustering key field %s", names, clusteringKeyField.GetName())
	}
	return nil
}

func (s *SchemaInfo) CanRetrieveRawFieldData(field *schemapb.FieldSchema) bool {
	return s.SchemaHelper.CanRetrieveRawFieldData(field)
}

// ShallowSchema copies the protobuf envelope. Nested nodes remain immutable.
func ShallowSchema(s *schemapb.CollectionSchema) *schemapb.CollectionSchema {
	copy := &schemapb.CollectionSchema{
		Name: s.Name, Description: s.Description, AutoID: s.AutoID,
		Fields: s.Fields, StructArrayFields: s.StructArrayFields, Functions: s.Functions,
		EnableDynamicField: s.EnableDynamicField,
		Properties:         s.Properties, DbName: s.DbName, Version: s.Version,
		FileResourceIds: s.FileResourceIds, ExternalSource: s.ExternalSource, ExternalSpec: s.ExternalSpec,
		DoPhysicalBackfill: s.DoPhysicalBackfill,
	}
	copy.ProtoReflect().SetUnknown(s.ProtoReflect().GetUnknown())
	return copy
}

// MaterializeFieldEvictableSettings copies explicit StructArray and collection
// defaults to fields that inherit them. It leaves node defaults unresolved and
// returns the original schema when every field already has its effective setting.
func MaterializeFieldEvictableSettings(schema *schemapb.CollectionSchema) *schemapb.CollectionSchema {
	if schema == nil {
		return nil
	}

	scalarDefault, hasScalarDefault := common.GetEvictableByKey(common.EvictableScalarFieldKey, schema.GetProperties()...)
	vectorDefault, hasVectorDefault := common.GetEvictableByKey(common.EvictableVectorFieldKey, schema.GetProperties()...)
	if !hasScalarDefault && !hasVectorDefault && len(schema.GetStructArrayFields()) == 0 {
		return schema
	}
	resolve := func(field *schemapb.FieldSchema, inherited bool, hasInherited bool) (bool, bool) {
		if _, explicit := common.IsEvictableEnabled(field.GetTypeParams()...); explicit {
			return false, false
		}
		if hasInherited {
			return inherited, true
		}
		if typeutil.IsVectorType(field.GetDataType()) {
			return vectorDefault, hasVectorDefault
		}
		return scalarDefault, hasScalarDefault
	}
	visit := func(current *schemapb.CollectionSchema, fn func(*schemapb.FieldSchema, bool, bool)) {
		for _, field := range current.GetFields() {
			fn(field, false, false)
		}
		for _, structField := range current.GetStructArrayFields() {
			inherited, hasInherited := common.IsEvictableEnabled(structField.GetTypeParams()...)
			for _, field := range structField.GetFields() {
				fn(field, inherited, hasInherited)
			}
		}
	}

	needsMaterialization := false
	visit(schema, func(field *schemapb.FieldSchema, inherited bool, hasInherited bool) {
		_, shouldAppend := resolve(field, inherited, hasInherited)
		needsMaterialization = needsMaterialization || shouldAppend
	})
	if !needsMaterialization {
		return schema
	}

	materialized := typeutil.Clone(schema)
	visit(materialized, func(field *schemapb.FieldSchema, inherited bool, hasInherited bool) {
		if value, shouldAppend := resolve(field, inherited, hasInherited); shouldAppend {
			field.TypeParams = append(field.TypeParams, &commonpb.KeyValuePair{
				Key:   common.EvictableKey,
				Value: strconv.FormatBool(value),
			})
		}
	})
	return materialized
}
