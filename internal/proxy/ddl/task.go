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
	"fmt"
	"strconv"
	"strings"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/proxy/channelmgr"
	"github.com/milvus-io/milvus/internal/proxy/shardclient"
	"github.com/milvus-io/milvus/internal/proxy/taskmodel"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/internal/util/function/validator"
	"github.com/milvus-io/milvus/internal/util/indexparamcheck"
	"github.com/milvus-io/milvus/internal/util/schemautil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/commonpbutil"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timestamptz"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	InsertTaskName                  = "InsertTask"
	CreateCollectionTaskName        = "CreateCollectionTask"
	DropCollectionTaskName          = "DropCollectionTask"
	TruncateCollectionTaskName      = "TruncateCollectionTask"
	HasCollectionTaskName           = "HasCollectionTask"
	DescribeCollectionTaskName      = "DescribeCollectionTask"
	ShowCollectionTaskName          = "ShowCollectionTask"
	CreatePartitionTaskName         = "CreatePartitionTask"
	DropPartitionTaskName           = "DropPartitionTask"
	HasPartitionTaskName            = "HasPartitionTask"
	ShowPartitionTaskName           = "ShowPartitionTask"
	FlushTaskName                   = "FlushTask"
	FlushAllTaskName                = "FlushAllTask"
	LoadCollectionTaskName          = "LoadCollectionTask"
	ReleaseCollectionTaskName       = "ReleaseCollectionTask"
	LoadPartitionTaskName           = "LoadPartitionsTask"
	ReleasePartitionTaskName        = "ReleasePartitionsTask"
	DeleteTaskName                  = "DeleteTask"
	CreateAliasTaskName             = "CreateAliasTask"
	DropAliasTaskName               = "DropAliasTask"
	AlterAliasTaskName              = "AlterAliasTask"
	DescribeAliasTaskName           = "DescribeAliasTask"
	ListAliasesTaskName             = "ListAliasesTask"
	AlterCollectionTaskName         = "AlterCollectionTask"
	AlterCollectionFieldTaskName    = "AlterCollectionFieldTask"
	AlterCollectionFunctionTaskName = "AlterCollectionFunctionTask"
	UpsertTaskName                  = "UpsertTask"
	CreateResourceGroupTaskName     = "CreateResourceGroupTask"
	UpdateResourceGroupsTaskName    = "UpdateResourceGroupsTask"
	DropResourceGroupTaskName       = "DropResourceGroupTask"
	TransferNodeTaskName            = "TransferNodeTask"
	TransferReplicaTaskName         = "TransferReplicaTask"
	ListResourceGroupsTaskName      = "ListResourceGroupsTask"
	DescribeResourceGroupTaskName   = "DescribeResourceGroupTask"
	RunAnalyzerTaskName             = "RunAnalyzer"
	HighlightTaskName               = "Highlight"

	CreateDatabaseTaskName   = "CreateCollectionTask"
	DropDatabaseTaskName     = "DropDatabaseTaskName"
	ListDatabaseTaskName     = "ListDatabaseTaskName"
	AlterDatabaseTaskName    = "AlterDatabaseTaskName"
	DescribeDatabaseTaskName = "DescribeDatabaseTaskName"

	AddFieldTaskName              = "AddFieldTaskName"
	AddStructFieldTaskName        = "AddStructFieldTaskName"
	AlterCollectionSchemaTaskName = "AlterCollectionSchemaTaskName"
)

func validateTextStorageV3Enabled(schema *schemapb.CollectionSchema) error {
	if err := typeutil.ValidateTextRequiresStorageV3(schema, paramtable.Get().CommonCfg.UseLoonFFI.GetAsBool()); err != nil {
		return merr.WrapErrParameterInvalidMsg("%s", err.Error())
	}
	return nil
}

// validateAddFunctionRequiresStorageV3 rejects adding a function to an existing collection
// unless the compaction infrastructure that backfills its output field into pre-existing
// sealed segments is enabled. The new function-output field is materialized only by
// compaction (bump_schema_version compaction requires a StorageV3 segment):
//   - common.storage.useLoonFFI: StorageV3 mode (bump works only on V3 segments; TEXT needs V3).
//   - dataCoord.compaction.bumpSchemaVersion.enabled: the bumpSchemaVersionPolicy that directly
//     backfills pre-existing V3 segments; it defaults to false, and there is no direct trigger
//     on the add-function DDL, so without it an already-V3 old segment never receives the output.
//   - dataCoord.compaction.storageVersion.enabled: the storageVersionUpgradePolicy that first
//     mix-upgrades a pre-existing V2 segment to V3 so it can be bumped.
//
// Without all three, the DDL would succeed while old rows silently never get the function output.
// New writes always compute the function output at flush, so create_collection with a function is
// unaffected; this guard applies only to add-function on an existing collection. See issue #51167.
func validateAddFunctionRequiresStorageV3() error {
	if !paramtable.Get().CommonCfg.UseLoonFFI.GetAsBool() {
		return merr.WrapErrParameterInvalidMsg("adding a function field requires StorageV3; enable common.storage.useLoonFFI")
	}
	if !paramtable.Get().DataCoordCfg.BumpSchemaVersionCompactionEnabled.GetAsBool() {
		return merr.WrapErrParameterInvalidMsg("adding a function field requires schema-bump compaction to backfill existing segments; enable dataCoord.compaction.bumpSchemaVersion.enabled")
	}
	if !paramtable.Get().DataCoordCfg.StorageVersionCompactionEnabled.GetAsBool() {
		return merr.WrapErrParameterInvalidMsg("adding a function field requires the storage-version upgrade compaction; enable dataCoord.compaction.storageVersion.enabled")
	}
	return nil
}

// validateAddFunctionInputNotText rejects adding a BM25/MinHash function whose input is a
// TEXT field. TEXT columns are stored as binary LOB references, so when the async backfill
// compaction materializes the function output for pre-existing segments it reads the input
// back as *array.Binary and hard-fails in stringInputsFromRecord ("cannot materialize bm25
// from text binary values without lob decoding"); the add-function DDL would return success
// while the backfill silently fails and old rows never get the output. Reject it up front
// (fail-fast). VarChar inputs stay allowed, and create_collection with such a function is
// unaffected -- its output is computed at flush from the raw text. Distinct from the
// storage-version gate (validateAddFunctionRequiresStorageV3): this is a request-content
// input-type constraint, not an environment/config check. See issue #51167.
func validateAddFunctionInputNotText(schema *schemapb.CollectionSchema, function *schemapb.FunctionSchema) error {
	switch function.GetType() {
	case schemapb.FunctionType_BM25, schemapb.FunctionType_MinHash:
	default:
		// Only BM25/MinHash are materialized from string input during backfill.
		return nil
	}
	fieldByName := make(map[string]*schemapb.FieldSchema, len(schema.GetFields()))
	for _, f := range schema.GetFields() {
		fieldByName[f.GetName()] = f
	}
	for _, name := range function.GetInputFieldNames() {
		if f, ok := fieldByName[name]; ok && f.GetDataType() == schemapb.DataType_Text {
			return merr.WrapErrParameterInvalidMsg(
				"adding a %s function with a TEXT input field (%s) is not supported: its output cannot be backfilled into existing segments; use a VARCHAR input field",
				function.GetType().String(), name)
		}
	}
	return nil
}

type CreateCollectionTask struct {
	baseTask
	Condition
	*milvuspb.CreateCollectionRequest
	ctx      context.Context
	mixCoord types.MixCoordClient
	result   *commonpb.Status
	schema   *schemapb.CollectionSchema
}

func (t *CreateCollectionTask) TraceCtx() context.Context {
	return t.ctx
}

func (t *CreateCollectionTask) ID() UniqueID {
	return t.Base.MsgID
}

func (t *CreateCollectionTask) SetID(uid UniqueID) {
	t.Base.MsgID = uid
}

func (t *CreateCollectionTask) Name() string {
	return CreateCollectionTaskName
}

func (t *CreateCollectionTask) Type() commonpb.MsgType {
	return t.Base.MsgType
}

func (t *CreateCollectionTask) BeginTs() Timestamp {
	return t.Base.Timestamp
}

func (t *CreateCollectionTask) EndTs() Timestamp {
	return t.Base.Timestamp
}

func (t *CreateCollectionTask) SetTs(ts Timestamp) {
	t.Base.Timestamp = ts
}

func (t *CreateCollectionTask) OnEnqueue() error {
	if t.Base == nil {
		t.Base = commonpbutil.NewMsgBase()
	}
	t.Base.MsgType = commonpb.MsgType_CreateCollection
	t.Base.SourceID = paramtable.GetNodeID()
	return nil
}

func (t *CreateCollectionTask) validatePartitionKey(ctx context.Context, schema *schemapb.CollectionSchema) error {
	idx := -1
	for i, field := range schema.Fields {
		if field.GetIsPartitionKey() {
			if idx != -1 {
				return merr.WrapErrParameterInvalidMsg("there are more than one partition key, field name = %s, %s", schema.Fields[idx].Name, field.Name)
			}

			if field.GetIsPrimaryKey() {
				return merr.WrapErrParameterInvalidMsg("the partition key field must not be primary field")
			}

			if field.GetNullable() {
				return merr.WrapErrParameterInvalidMsg("partition key field not support nullable")
			}

			// The type of the partition key field can only be int64 and varchar
			if field.DataType != schemapb.DataType_Int64 && field.DataType != schemapb.DataType_VarChar {
				return merr.WrapErrParameterInvalidMsg("the data type of partition key should be Int64 or VarChar")
			}

			if t.GetNumPartitions() < 0 {
				return merr.WrapErrParameterInvalidMsg("the specified partitions should be greater than 0 if partition key is used")
			}

			maxPartitionNum := paramtable.Get().RootCoordCfg.MaxPartitionNum.GetAsInt64()
			if t.GetNumPartitions() > maxPartitionNum {
				return merr.WrapErrParameterInvalidMsg("partition number (%d) exceeds max configuration (%d)",
					t.GetNumPartitions(), maxPartitionNum)
			}

			// set default physical partitions num if enable partition key mode
			if t.GetNumPartitions() == 0 {
				defaultNum := common.DefaultPartitionsWithPartitionKey
				if defaultNum > maxPartitionNum {
					defaultNum = maxPartitionNum
				}
				t.NumPartitions = defaultNum
			}

			idx = i
		}
	}

	// Fields in StructArrayFields should not be partition key
	for _, field := range schema.StructArrayFields {
		for _, subField := range field.Fields {
			if subField.GetIsPartitionKey() {
				return merr.WrapErrCollectionIllegalSchema(t.CollectionName,
					fmt.Sprintf("partition key is not supported for struct field, field name = %s", subField.Name))
			}
		}
	}

	mustPartitionKey := paramtable.Get().ProxyCfg.MustUsePartitionKey.GetAsBool()
	if mustPartitionKey && idx == -1 {
		return merr.WrapErrParameterMissingMsg("partition key must be set when creating the collection" +
			" because the mustUsePartitionKey config is true")
	}

	if idx == -1 {
		if t.GetNumPartitions() != 0 {
			return merr.WrapErrParameterInvalidMsg("num_partitions should only be specified with partition key field enabled")
		}
	} else {
		mlog.Info(ctx, "create collection with partition key mode",
			mlog.String("collectionName", t.CollectionName),
			mlog.Int64("numDefaultPartitions", t.GetNumPartitions()))
	}

	return nil
}

func (t *CreateCollectionTask) validateClusteringKey(ctx context.Context) error {
	idx := -1
	for i, field := range t.schema.Fields {
		if field.GetIsClusteringKey() {
			if !typeutil.IsClusteringKeyType(field.GetDataType()) {
				return merr.WrapErrCollectionIllegalSchema(t.CollectionName,
					fmt.Sprintf("clustering key field %s has unsupported data type %s", field.Name, field.GetDataType().String()))
			}
			if typeutil.IsVectorType(field.GetDataType()) &&
				!paramtable.Get().CommonCfg.EnableVectorClusteringKey.GetAsBool() {
				return merr.WrapErrCollectionVectorClusteringKeyNotAllowed(t.CollectionName)
			}
			if idx != -1 {
				return merr.WrapErrCollectionIllegalSchema(t.CollectionName,
					fmt.Sprintf("there are more than one clustering key, field name = %s, %s", t.schema.Fields[idx].Name, field.Name))
			}
			idx = i
		}
	}

	// Fields in StructArrayFields should not be clustering key
	for _, field := range t.schema.StructArrayFields {
		for _, subField := range field.Fields {
			if subField.GetIsClusteringKey() {
				return merr.WrapErrCollectionIllegalSchema(t.CollectionName,
					fmt.Sprintf("clustering key is not supported for struct field, field name = %s", subField.Name))
			}
		}
	}
	if idx != -1 {
		mlog.Info(ctx, "create collection with clustering key",
			mlog.String("collectionName", t.CollectionName),
			mlog.String("clusteringKeyField", t.schema.Fields[idx].Name))
	}
	return nil
}

func validateCollectionTTL(props []*commonpb.KeyValuePair) (bool, error) {
	for _, pair := range props {
		if pair.Key == common.CollectionTTLConfigKey {
			val, err := strconv.Atoi(pair.Value)
			if err != nil {
				return true, merr.WrapErrParameterInvalidMsg("collection TTL is not a valid positive integer")
			}
			if val < -1 || val > common.MaxTTLSeconds {
				return true, merr.WrapErrParameterInvalidMsg("collection TTL is out of range, expect [-1, 3155760000], got %d", val)
			}
			return true, nil
		}
	}
	return false, nil
}

func validateTTLField(props []*commonpb.KeyValuePair, fields []*schemapb.FieldSchema) (bool, error) {
	for _, pair := range props {
		if pair.Key == common.CollectionTTLFieldKey {
			fieldName := pair.Value
			for _, field := range fields {
				if field.Name == fieldName {
					if field.DataType != schemapb.DataType_Timestamptz {
						return true, merr.WrapErrParameterInvalidMsg("ttl field must be timestamptz, field name = %s", fieldName)
					}
					return true, nil
				}
			}
			return true, merr.WrapErrParameterInvalidMsg("ttl field name %s not found in schema", fieldName)
		}
	}
	return false, nil
}

func (t *CreateCollectionTask) validateTTL() error {
	hasCollectionTTL, err := validateCollectionTTL(t.GetProperties())
	if err != nil {
		return err
	}

	hasTTLField, err := validateTTLField(t.GetProperties(), t.schema.Fields)
	if err != nil {
		return err
	}

	if hasCollectionTTL && hasTTLField {
		return merr.WrapErrParameterInvalidMsg("collection TTL and ttl field cannot be set at the same time")
	}
	return nil
}

func (t *CreateCollectionTask) PreExecute(ctx context.Context) error {
	t.Base.MsgType = commonpb.MsgType_CreateCollection
	t.Base.SourceID = paramtable.GetNodeID()

	t.schema = &schemapb.CollectionSchema{}
	err := proto.Unmarshal(t.Schema, t.schema)
	if err != nil {
		return merr.WrapErrParameterInvalidErr(err, "failed to parse schema for collection %s", t.GetCollectionName())
	}
	t.schema.AutoID = false
	t.schema.DbName = t.GetDbName()
	// With preserve_field_ids the schema may carry the dynamic and namespace
	// fields, only for their source field IDs. They are not user fields.
	preserveFieldIDs := isPreserveFieldIDs(t.GetProperties())
	noRawData, err := typeutil.PrepareNoRawDataCreationProperties(t.schema, t.GetProperties(), preserveFieldIDs)
	if err != nil {
		return err
	}
	if noRawData {
		for _, field := range typeutil.GetAllFieldSchemas(t.schema) {
			if field.GetName() == common.SourceLocationFieldName {
				return merr.WrapErrParameterInvalidMsg("%s is reserved in no-raw-data mode", common.SourceLocationFieldName)
			}
		}
	}

	var preservedSystemFields []*schemapb.FieldSchema
	if preserveFieldIDs {
		preservedSystemFields, err = takePreservedSystemFields(t.schema, t.GetProperties())
		if err != nil {
			return err
		}
	}

	disableCheck, err := common.IsDisableFuncRuntimeCheck(t.GetProperties()...)
	if err != nil {
		return err
	}
	if err := validator.ValidateFunction(t.schema, "", disableCheck); err != nil {
		return err
	}
	if err := validator.NormalizeFunctionOutputFields(t.schema); err != nil {
		return err
	}
	if noRawData {
		// The builtin is unavailable to user functions, including runtime validation.
		t.schema.Fields = append(t.schema.Fields, &schemapb.FieldSchema{
			Name:     common.SourceLocationFieldName,
			DataType: schemapb.DataType_VarChar,
			TypeParams: []*commonpb.KeyValuePair{{
				Key: common.MaxLengthKey, Value: strconv.Itoa(common.SourceLocationMaxLength),
			}},
		})
	}

	isExternalCollection := typeutil.IsExternalCollection(t.schema)
	hasExternalConfig := t.schema.GetExternalSource() != "" || t.schema.GetExternalSpec() != ""
	if hasExternalConfig && !isExternalCollection {
		return merr.WrapErrParameterInvalidMsg(
			"external_source/external_spec require external_field mappings on collection %s",
			t.schema.GetName())
	}
	if err := typeutil.NormalizeAndValidateExternalCollectionSchema(t.schema); err != nil {
		return err
	}
	if t.schema.GetExternalSource() != "" {
		if err := externalspec.ValidateSourceAndSpec(t.schema.GetExternalSource(), t.schema.GetExternalSpec(), paramtable.Get().CommonCfg.CredentialBrokerPolicy()); err != nil {
			return err
		}
	}
	if err := validateTextStorageV3Enabled(t.schema); err != nil {
		return err
	}

	// External collections must be single-shard: the refresh mechanism assigns all
	// segments to VChannelNames[0], so multiple shards would leave segments orphaned.
	if isExternalCollection && t.ShardsNum > 1 {
		return merr.WrapErrParameterInvalidMsg("external collection does not support multiple shards, got ShardsNum=%d", t.ShardsNum)
	}

	if t.ShardsNum > paramtable.Get().ProxyCfg.MaxShardNum.GetAsInt32() {
		return merr.WrapErrParameterInvalidMsg("maximum shards's number should be limited to %d", paramtable.Get().ProxyCfg.MaxShardNum.GetAsInt())
	}

	totalFieldsNum := typeutil.GetTotalFieldsNum(t.schema)
	if totalFieldsNum > paramtable.Get().ProxyCfg.MaxFieldNum.GetAsInt() {
		return merr.WrapErrParameterInvalidMsg("maximum field's number should be limited to %d", paramtable.Get().ProxyCfg.MaxFieldNum.GetAsInt())
	}

	vectorFields := len(typeutil.GetVectorFieldSchemas(t.schema))
	if vectorFields > paramtable.Get().ProxyCfg.MaxVectorFieldNum.GetAsInt() {
		return merr.WrapErrParameterInvalidMsg("maximum vector field's number should be limited to %d", paramtable.Get().ProxyCfg.MaxVectorFieldNum.GetAsInt())
	}

	if vectorFields == 0 {
		return merr.WrapErrParameterInvalidMsg("schema does not contain vector field")
	}

	// validate collection name
	if err := validateCollectionName(t.schema.Name); err != nil {
		return err
	}
	if err := validateCollectionDescription(t.schema.GetDescription()); err != nil {
		return err
	}

	// Reject reserved system field names supplied by the user before any
	// server-side injection runs. __virtual_pk__ is the internal PK name
	// auto-injected for external collections; RowID and Timestamp are
	// segcore-internal columns. Allowing a user field under these names
	// would create a namespace trap for any tooling that assumes they are
	// system-owned (issue #49314). Must run before
	// injectVirtualPKForExternalCollection so the check only sees
	// user-supplied fields.
	if err := validateReservedFieldNames(t.schema); err != nil {
		return err
	}

	// For external collections, inject virtual PK field if no PK exists
	if isExternalCollection {
		if err := injectVirtualPKForExternalCollection(t.schema); err != nil {
			return err
		}
	}

	// validate primary key definition
	if err := validatePrimaryKey(t.schema); err != nil {
		return err
	}

	// validate dynamic field
	if err := validateDynamicField(t.schema); err != nil {
		return err
	}

	// validate auto id definition
	if err := ValidateFieldAutoID(t.schema); err != nil {
		return err
	}

	// validate field type definition
	if err := validateFieldType(t.schema); err != nil {
		return err
	}

	// RootCoord recreates a preserved namespace field as a partition key.
	// Validate that role using the canonicalized stub from takePreservedSystemFields
	// without exposing the hidden field to user-field checks.
	partitionKeySchema := t.schema
	for _, field := range preservedSystemFields {
		if field.GetName() == common.NamespaceFieldName {
			partitionKeySchema = &schemapb.CollectionSchema{
				Fields:            append(append([]*schemapb.FieldSchema{}, t.schema.GetFields()...), field),
				StructArrayFields: t.schema.GetStructArrayFields(),
			}
			break
		}
	}
	if err := t.validatePartitionKey(ctx, partitionKeySchema); err != nil {
		return err
	}

	hasPartitionKey := hasPartitionKeyModeField(partitionKeySchema)
	if _, err := validatePartitionKeyIsolation(ctx, t.CollectionName, hasPartitionKey, t.GetProperties()...); err != nil {
		return err
	}

	// validate query mode
	if err := common.ValidateQueryMode(t.GetProperties()...); err != nil {
		return err
	}

	// validate namespace sharding
	if err := common.ValidateNamespaceShardingEnabled(t.GetProperties()...); err != nil {
		return err
	}

	// Validate timezone
	tz, exist := funcutil.TryGetAttrByKeyFromRepeatedKV(common.TimezoneKey, t.GetProperties())
	if exist && !timestamptz.IsTimezoneValid(tz) {
		return merr.WrapErrParameterInvalidMsg("unknown or invalid IANA Time Zone ID: %s", tz)
	}

	// Validate collection ttl
	_, err = common.GetCollectionTTL(t.GetProperties())
	if err != nil {
		return merr.WrapErrParameterInvalidMsg("collection ttl property value not valid, parse error: %s", err.Error())
	}

	// Validate warmup policy for all warmup keys
	if hasWarmupProp(t.GetProperties()...) {
		for _, prop := range t.GetProperties() {
			if common.IsFieldWarmupKey(prop.GetKey()) {
				return merr.WrapErrParameterInvalidMsg("warmup key '%s' is only allowed at field level, use warmup.scalarField/warmup.scalarIndex/warmup.vectorField/warmup.vectorIndex at collection level", prop.GetKey())
			}
			if common.IsCollectionWarmupKey(prop.GetKey()) {
				if err := common.ValidateWarmupPolicy(prop.GetValue()); err != nil {
					return merr.WrapErrParameterInvalidMsg("invalid warmup value for key %s: %s", prop.GetKey(), err.Error())
				}
			}
		}
	}

	// validate clustering key
	if err := t.validateClusteringKey(ctx); err != nil {
		return err
	}

	for _, field := range t.schema.Fields {
		if err := ValidateField(field, t.schema); err != nil {
			return err
		}
	}

	for _, structArrayField := range t.schema.StructArrayFields {
		for _, field := range structArrayField.GetFields() {
			if err := schemautil.RejectStructSubFieldOriginParams(field); err != nil {
				return err
			}
			if err := schemautil.ValidateStructSubFieldTextMatchMarker(field); err != nil {
				return err
			}
		}
		if err := ValidateStructArrayField(structArrayField, t.schema); err != nil {
			return err
		}
	}
	// Legacy backups restored via preserve_field_ids=true retain only the
	// marker state present in the schema; marked children were validated above.
	if !preserveFieldIDs {
		if err := schemautil.ValidateStructSubFieldsTextMatch(t.schema.GetStructArrayFields()); err != nil {
			return err
		}
	}
	if err := validateNativeListArrayGrowingSourceFlush(t.schema, typeutil.GetAllFieldSchemas(t.schema)...); err != nil {
		return err
	}

	// Transform struct field names to ensure global uniqueness
	// This allows different structs to have fields with the same name
	err = transformStructFieldNames(t.schema)
	if err != nil {
		return merr.WrapErrParameterInvalidMsg("failed to transform struct field names: %v", err)
	}

	// validate whether field names duplicates (after transformation)
	if err := validateDuplicatedFieldName(t.schema); err != nil {
		return err
	}

	if err := validateMultipleVectorFields(t.schema); err != nil {
		return err
	}

	if err := validateLoadFieldsList(t.schema); err != nil {
		return err
	}

	if err := t.validateTTL(); err != nil {
		return err
	}

	t.schema.Fields = append(t.schema.Fields, preservedSystemFields...)
	t.Schema, err = proto.Marshal(t.schema)
	if err != nil {
		return err
	}
	return nil
}

func (t *CreateCollectionTask) Execute(ctx context.Context) error {
	var err error
	t.result, err = t.mixCoord.CreateCollection(ctx, t.CreateCollectionRequest)
	return merr.CheckRPCCall(t.result, err)
}

func (t *CreateCollectionTask) PostExecute(ctx context.Context) error {
	return nil
}

type AddCollectionFieldTask struct {
	baseTask
	Condition
	*milvuspb.AddCollectionFieldRequest
	ctx         context.Context
	mixCoord    types.MixCoordClient
	result      *commonpb.Status
	fieldSchema *schemapb.FieldSchema
	oldSchema   *schemapb.CollectionSchema
}

func (t *AddCollectionFieldTask) TraceCtx() context.Context {
	return t.ctx
}

func (t *AddCollectionFieldTask) ID() UniqueID {
	return t.Base.MsgID
}

func (t *AddCollectionFieldTask) SetID(uid UniqueID) {
	t.Base.MsgID = uid
}

func (t *AddCollectionFieldTask) Name() string {
	return AddFieldTaskName
}

func (t *AddCollectionFieldTask) Type() commonpb.MsgType {
	return t.Base.MsgType
}

func (t *AddCollectionFieldTask) BeginTs() Timestamp {
	return t.Base.Timestamp
}

func (t *AddCollectionFieldTask) EndTs() Timestamp {
	return t.Base.Timestamp
}

func (t *AddCollectionFieldTask) SetTs(ts Timestamp) {
	t.Base.Timestamp = ts
}

func (t *AddCollectionFieldTask) OnEnqueue() error {
	if t.Base == nil {
		t.Base = commonpbutil.NewMsgBase()
	}
	t.Base.MsgType = commonpb.MsgType_AddCollectionField
	t.Base.SourceID = paramtable.GetNodeID()
	return nil
}

func (t *AddCollectionFieldTask) PreExecute(ctx context.Context) error {
	if t.oldSchema == nil {
		return merr.WrapErrParameterInvalidMsg("empty old schema in add field task")
	}

	t.fieldSchema = &schemapb.FieldSchema{}
	if err := proto.Unmarshal(t.GetSchema(), t.fieldSchema); err != nil {
		return merr.WrapErrParameterInvalidErr(err, "failed to parse field schema for collection %s", t.GetCollectionName())
	}
	if err := validateAddFieldRequest(t.oldSchema, t.fieldSchema); err != nil {
		return err
	}
	// User-added fields must be nullable so that old segments without this field can return
	// NULL rather than causing a schema inconsistency at query time.
	if !t.fieldSchema.GetNullable() {
		return merr.WrapErrParameterInvalidMsg("added field must be nullable, please check it, field name = %s", t.fieldSchema.GetName())
	}
	if err := ValidateField(t.fieldSchema, t.oldSchema); err != nil {
		return err
	}
	mlog.Info(context.TODO(), "PreExecute addField task done", mlog.Any("field schema", t.fieldSchema))
	return nil
}

func (t *AddCollectionFieldTask) Execute(ctx context.Context) error {
	var err error
	t.result, err = t.mixCoord.AddCollectionField(ctx, t.AddCollectionFieldRequest)
	return merr.CheckRPCCall(t.result, err)
}

func (t *AddCollectionFieldTask) PostExecute(ctx context.Context) error {
	return nil
}

type AddCollectionStructFieldTask struct {
	baseTask
	Condition
	*milvuspb.AddCollectionStructFieldRequest
	ctx               context.Context
	mixCoord          types.MixCoordClient
	result            *commonpb.Status
	structFieldSchema *schemapb.StructArrayFieldSchema
	oldSchema         *schemapb.CollectionSchema
}

func (t *AddCollectionStructFieldTask) TraceCtx() context.Context {
	return t.ctx
}

func (t *AddCollectionStructFieldTask) ID() UniqueID {
	return t.Base.MsgID
}

func (t *AddCollectionStructFieldTask) SetID(uid UniqueID) {
	t.Base.MsgID = uid
}

func (t *AddCollectionStructFieldTask) Name() string {
	return AddStructFieldTaskName
}

func (t *AddCollectionStructFieldTask) Type() commonpb.MsgType {
	return t.Base.MsgType
}

func (t *AddCollectionStructFieldTask) BeginTs() Timestamp {
	return t.Base.Timestamp
}

func (t *AddCollectionStructFieldTask) EndTs() Timestamp {
	return t.Base.Timestamp
}

func (t *AddCollectionStructFieldTask) SetTs(ts Timestamp) {
	t.Base.Timestamp = ts
}

func (t *AddCollectionStructFieldTask) OnEnqueue() error {
	if t.Base == nil {
		t.Base = commonpbutil.NewMsgBase()
	}
	t.Base.MsgType = commonpb.MsgType_AddCollectionField
	t.Base.SourceID = paramtable.GetNodeID()
	return nil
}

func (t *AddCollectionStructFieldTask) PreExecute(ctx context.Context) error {
	if t.oldSchema == nil {
		return merr.WrapErrParameterInvalidMsg("empty old schema in add struct field task")
	}
	if t.GetStructArrayFieldSchema() == nil {
		return merr.WrapErrParameterInvalidMsg("struct array field schema is nil")
	}

	t.structFieldSchema = proto.Clone(t.GetStructArrayFieldSchema()).(*schemapb.StructArrayFieldSchema)
	if err := validateAddStructFieldRequest(t.oldSchema, t.structFieldSchema); err != nil {
		return err
	}
	if err := validateNativeListArrayGrowingSourceFlush(t.oldSchema, t.structFieldSchema.GetFields()...); err != nil {
		return err
	}
	transformStructArrayFieldSubNames(t.structFieldSchema)
	t.StructArrayFieldSchema = t.structFieldSchema

	mlog.Info(context.TODO(), "PreExecute addStructField task done", mlog.Any("struct field schema", t.structFieldSchema))
	return nil
}

func (t *AddCollectionStructFieldTask) Execute(ctx context.Context) error {
	var err error
	t.result, err = t.mixCoord.AddCollectionStructField(ctx, t.AddCollectionStructFieldRequest)
	return merr.CheckRPCCall(t.result, err)
}

func (t *AddCollectionStructFieldTask) PostExecute(ctx context.Context) error {
	return nil
}

func validateAddStructFieldRequest(schema *schemapb.CollectionSchema, structFieldSchema *schemapb.StructArrayFieldSchema) error {
	if schema == nil {
		return merr.WrapErrParameterInvalidMsg("empty old schema in add struct field task")
	}
	if structFieldSchema == nil {
		return merr.WrapErrParameterInvalidMsg("struct array field schema is nil")
	}
	if !structFieldSchema.GetNullable() {
		return merr.WrapErrParameterInvalidMsg("added struct field must be nullable, please check it, struct field name = %s", structFieldSchema.GetName())
	}
	if err := validateFieldName(structFieldSchema.GetName()); err != nil {
		return err
	}
	if funcutil.SliceContain([]string{common.RowIDFieldName, common.TimeStampFieldName, common.MetaFieldName, common.NamespaceFieldName, common.VirtualPKFieldName}, structFieldSchema.GetName()) {
		return merr.WrapErrParameterInvalidMsg("not support to add system field, field name = %s", structFieldSchema.GetName())
	}
	if typeutil.NewStorageColumnResolver(schema).IsMilvusTable() {
		if structFieldSchema.GetExternalField() == "" {
			return merr.WrapErrParameterInvalidMsg("struct field '%s' in external collection %s must have external_field mapping", structFieldSchema.GetName(), schema.GetName())
		}
	} else if structFieldSchema.GetExternalField() != "" {
		return merr.WrapErrParameterInvalidMsg("external_field is not supported for struct field in non-external collection %s", schema.GetName())
	}
	if err := validateStructArrayField(structFieldSchema, schema); err != nil {
		return err
	}
	if err := validateAddStructSubFieldProperties(structFieldSchema); err != nil {
		return err
	}
	if err := validateAddStructFieldNames(schema, structFieldSchema); err != nil {
		return err
	}

	totalFieldsNum := typeutil.GetTotalFieldsNum(schema) + len(structFieldSchema.GetFields()) + 1
	if totalFieldsNum > paramtable.Get().ProxyCfg.MaxFieldNum.GetAsInt() {
		return merr.WrapErrParameterInvalidMsg("maximum field's number should be limited to %d", paramtable.Get().ProxyCfg.MaxFieldNum.GetAsInt())
	}

	vectorFields := len(typeutil.GetVectorFieldSchemas(schema))
	for _, subField := range structFieldSchema.GetFields() {
		if typeutil.IsVectorType(subField.GetDataType()) {
			vectorFields++
		}
	}
	if vectorFields > paramtable.Get().ProxyCfg.MaxVectorFieldNum.GetAsInt() {
		return merr.WrapErrParameterInvalidMsg("maximum vector field's number should be limited to %d", paramtable.Get().ProxyCfg.MaxVectorFieldNum.GetAsInt())
	}

	return nil
}

func validateAddStructSubFieldProperties(structFieldSchema *schemapb.StructArrayFieldSchema) error {
	for _, subField := range structFieldSchema.GetFields() {
		if err := schemautil.RejectInternalFieldTypeParams(subField); err != nil {
			return err
		}
		if funcutil.SliceContain([]string{common.RowIDFieldName, common.TimeStampFieldName, common.MetaFieldName, common.NamespaceFieldName, common.VirtualPKFieldName}, subField.GetName()) {
			return merr.WrapErrParameterInvalidMsg("not support to add system field, field name = %s", subField.GetName())
		}
		if subField.GetIsPrimaryKey() {
			return merr.WrapErrParameterInvalidMsg("primary key is not supported for struct field, field name = %s", subField.GetName())
		}
		if subField.GetAutoID() {
			return merr.WrapErrParameterInvalidMsg("autoID is not supported for struct field, field name = %s", subField.GetName())
		}
		if subField.GetIsPartitionKey() {
			return merr.WrapErrParameterInvalidMsg("partition key is not supported for struct field, field name = %s", subField.GetName())
		}
		if subField.GetIsClusteringKey() {
			return merr.WrapErrParameterInvalidMsg("clustering key is not supported for struct field, field name = %s", subField.GetName())
		}
		if subField.GetDefaultValue() != nil {
			return merr.WrapErrParameterInvalidMsg("default value is not supported for struct field, field name = %s", subField.GetName())
		}
		if subField.GetIsFunctionOutput() {
			return merr.WrapErrParameterInvalidMsg("function output is not supported for struct field, field name = %s", subField.GetName())
		}
		if subField.GetExternalField() != "" {
			return merr.WrapErrParameterInvalidMsg("add struct field operation does not support external field mapping, field name = %s", subField.GetName())
		}
		if err := schemautil.ValidateStructSubFieldTextMatch(subField); err != nil {
			return err
		}
	}
	return nil
}

func validateAddStructFieldNames(schema *schemapb.CollectionSchema, structFieldSchema *schemapb.StructArrayFieldSchema) error {
	existingNames := typeutil.NewSet[string]()
	for _, field := range schema.GetFields() {
		existingNames.Insert(field.GetName())
	}
	for _, structArrayField := range schema.GetStructArrayFields() {
		existingNames.Insert(structArrayField.GetName())
		for _, subField := range structArrayField.GetFields() {
			if typeutil.IsStructSubField(subField.GetName()) {
				existingNames.Insert(subField.GetName())
			}
			existingNames.Insert(storedStructSubFieldName(structArrayField.GetName(), subField.GetName()))
		}
	}

	if existingNames.Contain(structFieldSchema.GetName()) {
		return merr.WrapErrParameterInvalidMsg("duplicated field name %s", structFieldSchema.GetName())
	}

	newSubFieldNames := make(map[string]struct{})
	for _, subField := range structFieldSchema.GetFields() {
		if _, ok := newSubFieldNames[subField.GetName()]; ok {
			return merr.WrapErrParameterInvalidMsg("duplicated field name %s", subField.GetName())
		}
		newSubFieldNames[subField.GetName()] = struct{}{}

		transformedName := typeutil.ConcatStructFieldName(structFieldSchema.GetName(), subField.GetName())
		if existingNames.Contain(transformedName) {
			return merr.WrapErrParameterInvalidMsg("duplicated field name %s", transformedName)
		}
	}
	return nil
}

func storedStructSubFieldName(structName string, fieldName string) string {
	if typeutil.IsStructSubField(fieldName) {
		return fieldName
	}
	return typeutil.ConcatStructFieldName(structName, fieldName)
}

func transformStructArrayFieldSubNames(structFieldSchema *schemapb.StructArrayFieldSchema) {
	structName := structFieldSchema.GetName()
	for _, field := range structFieldSchema.GetFields() {
		field.Name = typeutil.ConcatStructFieldName(structName, field.GetName())
	}
}

// validateAddFieldRequest validates both the old schema constraints and the new field properties
// for an AddCollectionField request. It is the single source of truth for add-field validation.
func validateAddFieldRequest(schema *schemapb.CollectionSchema, newFieldSchema *schemapb.FieldSchema) error {
	if err := common.ValidateNoRawDataFieldMutation(schema.GetProperties(), newFieldSchema.GetName()); err != nil {
		return err
	}
	// --- old schema constraints ---
	fieldList := typeutil.NewSet[string]()
	for _, field := range schema.GetFields() {
		fieldList.Insert(field.GetName())
	}
	for _, structArrayField := range schema.GetStructArrayFields() {
		fieldList.Insert(structArrayField.GetName())
	}
	if typeutil.GetTotalFieldsNum(schema) >= paramtable.Get().ProxyCfg.MaxFieldNum.GetAsInt() {
		return merr.WrapErrParameterInvalidMsg("The number of fields has reached the maximum value %d", paramtable.Get().ProxyCfg.MaxFieldNum.GetAsInt())
	}
	if fieldList.Contain(newFieldSchema.GetName()) {
		return merr.WrapErrParameterInvalidMsg("duplicated field name %s", newFieldSchema.GetName())
	}

	// --- new field property constraints ---
	if err := typeutil.ValidateFieldTypeSchema(newFieldSchema); err != nil {
		return err
	}
	if _, ok := schemapb.DataType_name[int32(newFieldSchema.GetDataType())]; !ok || newFieldSchema.GetDataType() == schemapb.DataType_None {
		return merr.WrapErrParameterInvalid("valid field", fmt.Sprintf("field data type: %s is not supported", newFieldSchema.GetDataType()))
	}
	isExternalCollection := typeutil.IsExternalCollection(schema)
	if isExternalCollection && newFieldSchema.GetExternalField() == "" {
		return merr.WrapErrParameterInvalidMsg("add field operation on external collection requires external_field mapping, field name = %s", newFieldSchema.GetName())
	}
	if !isExternalCollection && newFieldSchema.GetExternalField() != "" {
		return merr.WrapErrParameterInvalidMsg("add field operation does not support external field mapping, field name = %s", newFieldSchema.GetName())
	}
	if isExternalCollection {
		schemaWithNewField := proto.Clone(schema).(*schemapb.CollectionSchema)
		schemaWithNewField.Fields = append(schemaWithNewField.GetFields(), proto.Clone(newFieldSchema).(*schemapb.FieldSchema))
		if err := typeutil.ValidateExternalCollectionResolvedSchema(schemaWithNewField); err != nil {
			return err
		}
	}
	schemaWithNewField := proto.Clone(schema).(*schemapb.CollectionSchema)
	schemaWithNewField.Fields = append(schemaWithNewField.GetFields(), proto.Clone(newFieldSchema).(*schemapb.FieldSchema))
	if err := validateTextStorageV3Enabled(schemaWithNewField); err != nil {
		return err
	}
	if newFieldSchema.GetDataType() == schemapb.DataType_Text && newFieldSchema.GetDefaultValue() != nil {
		return merr.WrapErrParameterInvalidMsg("default value is not supported when adding TEXT field, field name = %s", newFieldSchema.GetName())
	}
	if funcutil.SliceContain([]string{common.RowIDFieldName, common.TimeStampFieldName, common.MetaFieldName, common.NamespaceFieldName, common.VirtualPKFieldName}, newFieldSchema.GetName()) {
		return merr.WrapErrParameterInvalidMsg("not support to add system field, field name = %s", newFieldSchema.GetName())
	}
	if newFieldSchema.GetIsPrimaryKey() {
		return merr.WrapErrParameterInvalidMsg("not support to add pk field, field name = %s", newFieldSchema.GetName())
	}
	if newFieldSchema.GetAutoID() {
		return merr.WrapErrParameterInvalidMsg("only primary field can speficy AutoID with true, field name = %s", newFieldSchema.GetName())
	}
	if newFieldSchema.GetIsPartitionKey() {
		return merr.WrapErrParameterInvalidMsg("not support to add partition key field, field name  = %s", newFieldSchema.GetName())
	}
	if newFieldSchema.GetIsClusteringKey() {
		if !typeutil.IsClusteringKeyType(newFieldSchema.GetDataType()) {
			return merr.WrapErrParameterInvalidMsg(
				fmt.Sprintf("clustering key field %s has unsupported data type %s",
					newFieldSchema.GetName(), newFieldSchema.GetDataType().String()))
		}
		for _, f := range schema.GetFields() {
			if f.GetIsClusteringKey() {
				return merr.WrapErrParameterInvalidMsg("already has another clustering key field, field name: %s", newFieldSchema.GetName())
			}
		}
	}
	if typeutil.IsVectorType(newFieldSchema.DataType) {
		vectorFields := len(typeutil.GetVectorFieldSchemas(schema))
		if vectorFields >= paramtable.Get().ProxyCfg.MaxVectorFieldNum.GetAsInt() {
			return merr.WrapErrParameterInvalidMsg("maximum vector field's number should be limited to %d", paramtable.Get().ProxyCfg.MaxVectorFieldNum.GetAsInt())
		}
	}

	// NOTE: The nullable requirement for added fields is enforced by callers that deal with
	// user-defined fields (e.g. AddCollectionFieldTask). Function output fields managed by
	// AlterCollectionSchemaTask are explicitly prohibited from being nullable by the function validator,
	// so the check is intentionally left to callers rather than enforced here universally.
	//
	// Dense vector types require a dimension TypeParam. This check applies unconditionally
	// (regardless of nullable) because a vector field without dimension is always invalid.
	// SparseFloatVector is excluded because it does not have a fixed dimension by design.
	if typeutil.IsVectorType(newFieldSchema.DataType) {
		if newFieldSchema.DataType == schemapb.DataType_FloatVector ||
			newFieldSchema.DataType == schemapb.DataType_Float16Vector ||
			newFieldSchema.DataType == schemapb.DataType_BFloat16Vector ||
			newFieldSchema.DataType == schemapb.DataType_BinaryVector ||
			newFieldSchema.DataType == schemapb.DataType_Int8Vector {
			if len(newFieldSchema.TypeParams) == 0 {
				return merr.WrapErrParameterInvalidMsg("vector field must have dimension specified, field name = %s", newFieldSchema.GetName())
			}
		}
	}
	return nil
}

type AlterCollectionSchemaTask struct {
	baseTask
	Condition
	*milvuspb.AlterCollectionSchemaRequest
	*milvuspb.AlterCollectionSchemaResponse
	ctx                  context.Context
	node                 taskmodel.TaskNode
	mixCoord             types.MixCoordClient
	oldSchema            *schemapb.CollectionSchema
	collectionProperties []*commonpb.KeyValuePair

	// checkVecIndexWithDataType is injected by the composition root; it backs
	// the cgo check that must stay in the root package.
	checkVecIndexWithDataType func(name string, dataType, elementType schemapb.DataType) bool
}

func (t *AlterCollectionSchemaTask) TraceCtx() context.Context {
	return t.ctx
}

func (t *AlterCollectionSchemaTask) ID() UniqueID {
	return t.Base.MsgID
}

func (t *AlterCollectionSchemaTask) SetID(uid UniqueID) {
	t.Base.MsgID = uid
}

func (t *AlterCollectionSchemaTask) Name() string {
	return AlterCollectionSchemaTaskName
}

func (t *AlterCollectionSchemaTask) Type() commonpb.MsgType {
	return t.Base.MsgType
}

func (t *AlterCollectionSchemaTask) BeginTs() Timestamp {
	return t.Base.Timestamp
}

func (t *AlterCollectionSchemaTask) EndTs() Timestamp {
	return t.Base.Timestamp
}

func (t *AlterCollectionSchemaTask) SetTs(ts Timestamp) {
	t.Base.Timestamp = ts
}

func (t *AlterCollectionSchemaTask) OnEnqueue() error {
	if t.Base == nil {
		t.Base = commonpbutil.NewMsgBase()
	}
	t.Base.MsgType = commonpb.MsgType_AlterCollectionSchema
	t.Base.SourceID = paramtable.GetNodeID()
	return nil
}

func (t *AlterCollectionSchemaTask) PreExecute(ctx context.Context) error {
	if t.oldSchema == nil {
		return merr.WrapErrParameterInvalidMsg("empty old schema in alter collection schema task")
	}
	if err := typeutil.ValidateNoRawDataNotFrozen(t.oldSchema, "alter collection schema"); err != nil {
		return err
	}

	action := t.GetAction()
	if action == nil {
		return merr.WrapErrParameterInvalidMsg("action is nil in alter schema task")
	}

	switch action.GetOp().(type) {
	case *milvuspb.AlterCollectionSchemaRequest_Action_AddRequest:
		return t.preExecuteAdd(ctx)
	case *milvuspb.AlterCollectionSchemaRequest_Action_DropRequest:
		return t.preExecuteDrop(ctx)
	default:
		return merr.WrapErrParameterInvalidMsg("unknown action type in alter collection schema request")
	}
}

func (t *AlterCollectionSchemaTask) preExecuteAdd(ctx context.Context) error {
	addRequest := t.GetAction().GetAddRequest()
	plan, err := schemautil.ParseAlterSchemaAddRequest(addRequest)
	if err != nil {
		return err
	}

	if plan.HasField() {
		if plan.Kind == schemautil.AlterSchemaAddStructSubField {
			if err := validateAddStructSubFieldRequest(t.oldSchema, plan); err != nil {
				return err
			}
			return validateNativeListArrayGrowingSourceFlush(t.oldSchema, plan.Field)
		}
		if err := validateAddFieldRequest(t.oldSchema, plan.Field); err != nil {
			return err
		}
		if err := ValidateField(plan.Field, t.oldSchema); err != nil {
			return err
		}

		if plan.Kind == schemautil.AlterSchemaAddField {
			if !plan.Field.GetNullable() {
				return merr.WrapErrParameterInvalidMsg(fmt.Sprintf("added field must be nullable, please check it, field name = %s", plan.Field.GetName()))
			}
			return validateNativeListArrayGrowingSourceFlush(t.oldSchema, plan.Field)
		}
	}
	if plan.HasFunction() {
		if err := validateAddFunctionRequiresStorageV3(); err != nil {
			return err
		}
		if err := schemautil.ValidateAlterSchemaAddFunctionPlan(plan); err != nil {
			return err
		}
		if err := schemautil.CheckNoFunctionCascade(t.oldSchema.GetFunctions(), plan.Function); err != nil {
			return err
		}
	}

	// Validate the bound index params against the new field, mirroring the
	// create_index path (index name rules, checker existence, data-type
	// compatibility, train params, dimension filling, AUTOINDEX resolution when
	// index_type is omitted). Validation-only: the request keeps the user's
	// original params so the persisted UserIndexParams match the create_index
	// convention; rootcoord independently derives the normalized IndexParams at
	// prepare.
	if plan.Kind == schemautil.AlterSchemaAddFunctionField {
		if err := validateIndexName(plan.IndexName); err != nil {
			return err
		}
		if err := indexparamcheck.ValidateIndexParamsSize(plan.IndexExtraParams...); err != nil {
			return err
		}
		indexParamsMap, _, err := indexparamcheck.PrepareFunctionOutputIndexParams(
			plan.Function.GetType(), plan.Field, t.collectionProperties, plan.IndexExtraParams)
		if err != nil {
			return err
		}
		if err := checkTrain(ctx, plan.Field, indexParamsMap, t.checkVecIndexWithDataType); err != nil {
			return err
		}
	}

	// Validate function-field type compatibility (e.g., BM25 requires varchar input,
	// SparseFloatVector output). Construct a merged schema with old fields + optional new field
	// + new function, then validate only the new function to avoid re-checking existing
	// functions' runtime providers.
	mergedSchema := proto.Clone(t.oldSchema).(*schemapb.CollectionSchema)
	if plan.HasField() {
		mergedSchema.Fields = append(mergedSchema.Fields, proto.Clone(plan.Field).(*schemapb.FieldSchema))
	}
	mergedSchema.Functions = append(mergedSchema.Functions, plan.Function)
	if err := typeutil.ValidateNoRawDataCollectionSchema(mergedSchema); err != nil {
		return err
	}
	if err := validateAddFunctionInputNotText(mergedSchema, plan.Function); err != nil {
		return err
	}
	if err := validator.ValidateFunction(mergedSchema, plan.Function.GetName(), false); err != nil {
		return err
	}

	return nil
}

func validateAddStructSubFieldRequest(schema *schemapb.CollectionSchema, plan *schemautil.AlterSchemaAddPlan) error {
	structPath, field := plan.StructPath, plan.Field
	var parent *schemapb.StructArrayFieldSchema
	for _, structField := range schema.GetStructArrayFields() {
		if structField.GetName() == structPath {
			parent = structField
			break
		}
	}
	if parent == nil {
		return merr.WrapErrParameterInvalidMsg("struct field %q not found", structPath)
	}

	rawName := plan.SubFieldName()
	if err := validateFieldName(rawName); err != nil {
		return err
	}
	storedName := typeutil.ConcatStructFieldName(structPath, rawName)
	// The new sub-field is stored as s[x], so against other containers (top
	// level fields, structs, and sub-fields of other structs) only that full
	// name can clash: s[id] next to a top-level id and s[s] in struct s are
	// valid, as they are at create collection and when a whole struct is
	// added. The short name clashes only with a sibling in the same struct.
	for _, existing := range schema.GetFields() {
		if existing.GetName() == storedName {
			return merr.WrapErrParameterInvalidMsg("duplicated field name %s", storedName)
		}
	}
	for _, structField := range schema.GetStructArrayFields() {
		if structField.GetName() == storedName {
			return merr.WrapErrParameterInvalidMsg("duplicated field name %s", storedName)
		}
		if structField.GetName() != structPath {
			continue
		}
		for _, existing := range structField.GetFields() {
			if existing.GetName() == rawName || storedStructSubFieldName(structPath, existing.GetName()) == storedName {
				return merr.WrapErrParameterInvalidMsg("duplicated field name %s", rawName)
			}
		}
	}
	if !field.GetElementNullable() {
		return merr.WrapErrParameterInvalidMsg("added sub-field %q of struct field %q must set element_nullable=true", field.GetName(), structPath)
	}
	if err := schemautil.FillAddedStructSubFieldMaxCapacity(parent, field); err != nil {
		return err
	}
	if field.GetIsDynamic() {
		return merr.WrapErrParameterInvalidMsg("cannot add struct sub-field %q with a protected role", field.GetName())
	}
	newField := proto.Clone(field).(*schemapb.FieldSchema)
	newField.Name = rawName
	if typeutil.IsExternalCollection(schema) {
		allowShortName := !typeutil.NewStorageColumnResolver(schema).IsMilvusTable()
		mapping, err := schemautil.NormalizeExternalStructSubFieldMapping(parent, rawName, field.GetExternalField(), allowShortName)
		if err != nil {
			return err
		}
		field.ExternalField = mapping
		newField.ExternalField = ""
	}
	if err := validateAddStructSubFieldProperties(&schemapb.StructArrayFieldSchema{Fields: []*schemapb.FieldSchema{newField}}); err != nil {
		return err
	}
	if typeutil.GetTotalFieldsNum(schema)+1 > paramtable.Get().ProxyCfg.MaxFieldNum.GetAsInt() {
		return merr.WrapErrParameterInvalidMsg("maximum field's number should be limited to %d", paramtable.Get().ProxyCfg.MaxFieldNum.GetAsInt())
	}
	if typeutil.IsVectorType(field.GetDataType()) && len(typeutil.GetVectorFieldSchemas(schema))+1 > paramtable.Get().ProxyCfg.MaxVectorFieldNum.GetAsInt() {
		return merr.WrapErrParameterInvalidMsg("maximum vector field's number should be limited to %d", paramtable.Get().ProxyCfg.MaxVectorFieldNum.GetAsInt())
	}

	mergedParent := proto.Clone(parent).(*schemapb.StructArrayFieldSchema)
	for _, sibling := range mergedParent.GetFields() {
		prefix := structPath + "["
		if name, ok := strings.CutPrefix(sibling.GetName(), prefix); ok {
			if stripped, valid := strings.CutSuffix(name, "]"); valid {
				sibling.Name = stripped
			}
		}
	}
	mergedParent.Fields = append(mergedParent.Fields, newField)
	if err := ValidateStructArrayField(mergedParent, schema); err != nil {
		return err
	}
	field.Nullable = newField.Nullable
	if newField.GetTypeSchema() != nil {
		field.TypeSchema = newField.GetTypeSchema()
	}
	mergedSchema := proto.Clone(schema).(*schemapb.CollectionSchema)
	for i, structField := range mergedSchema.GetStructArrayFields() {
		if structField.GetName() == structPath {
			mergedSchema.StructArrayFields[i].Fields = append(mergedSchema.StructArrayFields[i].Fields, proto.Clone(field).(*schemapb.FieldSchema))
			break
		}
	}
	if err := typeutil.ValidateExternalCollectionResolvedSchema(mergedSchema); err != nil {
		return err
	}
	return validateTextStorageV3Enabled(mergedSchema)
}

func (t *AlterCollectionSchemaTask) preExecuteDrop(ctx context.Context) error {
	dropReq := t.GetAction().GetDropRequest()

	switch id := dropReq.GetIdentifier().(type) {
	case *milvuspb.AlterCollectionSchemaRequest_DropRequest_FunctionName:
		return validateDropFunction(t.oldSchema, id.FunctionName, dropReq.GetDropFunctionOutputFields())

	case *milvuspb.AlterCollectionSchemaRequest_DropRequest_FieldId:
		for _, f := range t.oldSchema.Fields {
			if f.FieldID == id.FieldId {
				return validateDropField(t.oldSchema, f.Name)
			}
		}
		// Struct array fields and sub-fields share the FieldID namespace.
		for _, sf := range t.oldSchema.StructArrayFields {
			if sf.FieldID == id.FieldId {
				return validateDropField(t.oldSchema, sf.Name)
			}
			for _, sub := range sf.Fields {
				if sub.FieldID == id.FieldId {
					return validateDropStructSubField(t.oldSchema, sf, sub)
				}
			}
		}
		return merr.WrapErrParameterInvalidMsg("field not found with id: %d", id.FieldId)

	case *milvuspb.AlterCollectionSchemaRequest_DropRequest_FieldName:
		return validateDropField(t.oldSchema, id.FieldName)

	default:
		return merr.WrapErrParameterMissingMsg("drop request must specify field_name, field_id, or function_name")
	}
}

func (t *AlterCollectionSchemaTask) Execute(ctx context.Context) error {
	var err error
	t.AlterCollectionSchemaResponse, err = t.mixCoord.AlterCollectionSchema(ctx, t.AlterCollectionSchemaRequest)
	return merr.CheckRPCCall(t.GetAlterStatus(), err)
}

func (t *AlterCollectionSchemaTask) PostExecute(ctx context.Context) error {
	return nil
}

// validateDropField validates that a field can be safely dropped from the schema.
func validateDropField(schema *schemapb.CollectionSchema, fieldName string) error {
	if fieldName == "" {
		return merr.WrapErrParameterInvalidMsg("field name is empty")
	}
	if err := common.ValidateNoRawDataFieldMutation(schema.GetProperties(), fieldName); err != nil {
		return err
	}

	// Struct array fields share the name namespace with top-level fields.
	for _, sf := range schema.StructArrayFields {
		if sf.Name == fieldName {
			return validateDropStructArrayField(schema, sf)
		}
		for _, sub := range sf.Fields {
			if storedStructSubFieldName(sf.GetName(), sub.GetName()) == fieldName {
				return validateDropStructSubField(schema, sf, sub)
			}
		}
	}

	// Find the target field in top-level Fields.
	var targetField *schemapb.FieldSchema
	for _, field := range schema.Fields {
		if field.Name == fieldName {
			targetField = field
			break
		}
	}
	if targetField == nil {
		return merr.WrapErrParameterInvalidMsg("field not found: %s", fieldName)
	}

	for _, property := range schema.GetProperties() {
		if property.GetKey() == common.CollectionTTLFieldKey && property.GetValue() == fieldName {
			return merr.WrapErrParameterInvalidMsg("cannot drop field %s because it is referenced by collection property %s, drop the property first", fieldName, common.CollectionTTLFieldKey)
		}
	}

	// Check: cannot drop system fields
	if funcutil.SliceContain([]string{common.RowIDFieldName, common.TimeStampFieldName, common.MetaFieldName, common.NamespaceFieldName}, fieldName) {
		return merr.WrapErrParameterInvalidMsg("cannot drop system field: %s", fieldName)
	}

	// Check: cannot drop primary key field
	if targetField.IsPrimaryKey {
		return merr.WrapErrParameterInvalidMsg("cannot drop primary key field: %s", fieldName)
	}

	// Check: cannot drop partition key field
	if targetField.IsPartitionKey {
		return merr.WrapErrParameterInvalidMsg("cannot drop partition key field: %s", fieldName)
	}

	// Check: cannot drop clustering key field
	if targetField.GetIsClusteringKey() {
		return merr.WrapErrParameterInvalidMsg("cannot drop clustering key field: %s", fieldName)
	}

	// Check: cannot drop dynamic field; use AlterCollection to disable dynamic schema instead.
	if targetField.IsDynamic {
		return merr.WrapErrParameterInvalidMsg("cannot drop dynamic field: %s, use AlterCollection to disable dynamic schema instead", fieldName)
	}

	// Check: cannot drop the last vector field. GetVectorFieldSchemas counts
	// vectors in both top-level Fields and StructArrayField sub-fields.
	if typeutil.IsVectorType(targetField.DataType) {
		if len(typeutil.GetVectorFieldSchemas(schema)) <= 1 {
			return merr.WrapErrParameterInvalidMsg("cannot drop the last vector field: %s", fieldName)
		}
	}

	// Check: field must not be referenced by any function
	for _, fn := range schema.Functions {
		for _, inputName := range fn.InputFieldNames {
			if inputName == fieldName {
				return merr.WrapErrParameterInvalidMsg("field is referenced by function %s as input, drop function first", fn.Name)
			}
		}
		for _, outputName := range fn.OutputFieldNames {
			if outputName == fieldName {
				return merr.WrapErrParameterInvalidMsg("field is referenced by function %s as output, drop function first", fn.Name)
			}
		}
	}

	return nil
}

func validateDropStructSubField(schema *schemapb.CollectionSchema, parent *schemapb.StructArrayFieldSchema, sub *schemapb.FieldSchema) error {
	storedName := storedStructSubFieldName(parent.GetName(), sub.GetName())
	if len(parent.GetFields()) <= 1 {
		return merr.WrapErrParameterInvalidMsg("cannot drop the last sub-field %q of struct field %q, drop the struct field instead", storedName, parent.GetName())
	}
	// The struct must keep an original sub-field; rootcoord enforces the same
	// rule in schema evolution.
	remaining := make([]*schemapb.FieldSchema, 0, len(parent.GetFields())-1)
	for _, field := range parent.GetFields() {
		if field.GetFieldID() != sub.GetFieldID() {
			remaining = append(remaining, field)
		}
	}
	if err := schemautil.CheckStructKeepsOriginalSubField(parent.GetName(), storedName, remaining); err != nil {
		return err
	}
	if sub.GetIsPrimaryKey() || sub.GetAutoID() || sub.GetIsPartitionKey() || sub.GetIsClusteringKey() || sub.GetIsDynamic() || sub.GetIsFunctionOutput() || sub.GetExternalField() != "" {
		return merr.WrapErrParameterInvalidMsg("cannot drop struct sub-field %q with a protected role", sub.GetName())
	}
	if typeutil.IsVectorType(sub.GetDataType()) && len(typeutil.GetVectorFieldSchemas(schema)) <= 1 {
		return merr.WrapErrParameterInvalidMsg("cannot drop the last vector field: %s", storedName)
	}
	for _, fn := range schema.GetFunctions() {
		for _, name := range fn.GetInputFieldNames() {
			if name == storedName {
				return merr.WrapErrParameterInvalidMsg("field is referenced by function %s as input, drop function first", fn.GetName())
			}
		}
		for _, name := range fn.GetOutputFieldNames() {
			if name == storedName {
				return merr.WrapErrParameterInvalidMsg("field is referenced by function %s as output, drop function first", fn.GetName())
			}
		}
	}
	return nil
}

func validateDropStructArrayField(schema *schemapb.CollectionSchema, sf *schemapb.StructArrayFieldSchema) error {
	removedVectors := 0
	for _, sub := range sf.GetFields() {
		if sub.GetIsPrimaryKey() {
			return merr.WrapErrParameterInvalidMsg("cannot drop struct array field %s: sub-field %s is primary key", sf.GetName(), sub.GetName())
		}
		if sub.GetIsPartitionKey() {
			return merr.WrapErrParameterInvalidMsg("cannot drop struct array field %s: sub-field %s is partition key", sf.GetName(), sub.GetName())
		}
		if sub.GetIsClusteringKey() {
			return merr.WrapErrParameterInvalidMsg("cannot drop struct array field %s: sub-field %s is clustering key", sf.GetName(), sub.GetName())
		}
		if sub.GetIsDynamic() {
			return merr.WrapErrParameterInvalidMsg("cannot drop struct array field %s: sub-field %s is dynamic", sf.GetName(), sub.GetName())
		}
		for _, fn := range schema.GetFunctions() {
			for _, inputName := range fn.GetInputFieldNames() {
				if inputName == sub.GetName() {
					return merr.WrapErrParameterInvalidMsg("cannot drop struct array field %s: sub-field %s is referenced by function %s as input", sf.GetName(), sub.GetName(), fn.GetName())
				}
			}
			for _, outputName := range fn.GetOutputFieldNames() {
				if outputName == sub.GetName() {
					return merr.WrapErrParameterInvalidMsg("cannot drop struct array field %s: sub-field %s is referenced by function %s as output", sf.GetName(), sub.GetName(), fn.GetName())
				}
			}
		}
		if typeutil.IsVectorType(sub.GetDataType()) {
			removedVectors++
		}
	}
	if removedVectors >= len(typeutil.GetVectorFieldSchemas(schema)) {
		return merr.WrapErrParameterInvalidMsg(
			"cannot drop struct array field %s: it would leave no vector field in the collection",
			sf.GetName())
	}
	return nil
}

func validateDropFunction(schema *schemapb.CollectionSchema, functionName string, dropOutputFields bool) error {
	if functionName == "" {
		return merr.WrapErrParameterInvalidMsg("function name is empty")
	}

	var targetFunc *schemapb.FunctionSchema
	for _, fn := range schema.Functions {
		if fn.Name == functionName {
			targetFunc = fn
			break
		}
	}
	if targetFunc == nil {
		return merr.WrapErrParameterInvalidMsg("function not found: %s", functionName)
	}

	if !dropOutputFields {
		// A function is coupled to its output field for all types: detaching (removing
		// the function but keeping the field) is never allowed. drop_function always
		// removes the function together with its output field.
		return merr.WrapErrParameterInvalidMsg(
			"detaching a function without dropping its output field is not supported; drop_function always removes the function together with its output field: %s", functionName)
	}

	// Drop is uniform across function types (no backfill); unlike add_function_field
	// it is not type-restricted.
	removedVectors := 0
	for _, name := range targetFunc.OutputFieldNames {
		if f := typeutil.GetFieldByName(schema, name); f != nil && typeutil.IsVectorType(f.DataType) {
			removedVectors++
		}
	}
	if removedVectors >= len(typeutil.GetVectorFieldSchemas(schema)) {
		return merr.WrapErrParameterInvalidMsg(
			"cannot drop function %s: it would leave no vector field in the collection",
			functionName)
	}
	return nil
}

type DropCollectionTask struct {
	baseTask
	Condition
	*milvuspb.DropCollectionRequest
	ctx      context.Context
	mixCoord types.MixCoordClient
	result   *commonpb.Status
	chMgr    channelmgr.ChannelsMgr
}

func (t *DropCollectionTask) TraceCtx() context.Context {
	return t.ctx
}

func (t *DropCollectionTask) ID() UniqueID {
	return t.Base.MsgID
}

func (t *DropCollectionTask) SetID(uid UniqueID) {
	t.Base.MsgID = uid
}

func (t *DropCollectionTask) Name() string {
	return DropCollectionTaskName
}

func (t *DropCollectionTask) Type() commonpb.MsgType {
	return t.Base.MsgType
}

func (t *DropCollectionTask) BeginTs() Timestamp {
	return t.Base.Timestamp
}

func (t *DropCollectionTask) EndTs() Timestamp {
	return t.Base.Timestamp
}

func (t *DropCollectionTask) SetTs(ts Timestamp) {
	t.Base.Timestamp = ts
}

func (t *DropCollectionTask) OnEnqueue() error {
	if t.Base == nil {
		t.Base = commonpbutil.NewMsgBase()
	}
	t.Base.MsgType = commonpb.MsgType_DropCollection
	t.Base.SourceID = paramtable.GetNodeID()
	return nil
}

func (t *DropCollectionTask) PreExecute(ctx context.Context) error {
	// No need to check collection name
	// Validation shall be preformed in `CreateCollection`
	// also permit drop collection one with bad collection name
	_, err := t.GetMetaCache().GetCollectionID(ctx, t.GetDbName(), t.GetCollectionName())
	if err != nil {
		if errors.Is(err, merr.ErrCollectionNotFound) || errors.Is(err, merr.ErrDatabaseNotFound) {
			// make dropping collection idempotent.
			mlog.Warn(ctx, "drop non-existent collection", mlog.String("collection", t.GetCollectionName()), mlog.String("database", t.GetDbName()))
			return nil
		}
		return err
	}

	return nil
}

func (t *DropCollectionTask) Execute(ctx context.Context) error {
	var err error
	t.result, err = t.mixCoord.DropCollection(ctx, t.DropCollectionRequest)
	return merr.CheckRPCCall(t.result, err)
}

func (t *DropCollectionTask) PostExecute(ctx context.Context) error {
	return nil
}

type TruncateCollectionTask struct {
	baseTask
	Condition
	*milvuspb.TruncateCollectionRequest
	ctx      context.Context
	mixCoord types.MixCoordClient
	result   *milvuspb.TruncateCollectionResponse
	chMgr    channelmgr.ChannelsMgr
}

func (t *TruncateCollectionTask) TraceCtx() context.Context {
	return t.ctx
}

func (t *TruncateCollectionTask) ID() UniqueID {
	return t.Base.MsgID
}

func (t *TruncateCollectionTask) SetID(uid UniqueID) {
	t.Base.MsgID = uid
}

func (t *TruncateCollectionTask) Name() string {
	return TruncateCollectionTaskName
}

func (t *TruncateCollectionTask) Type() commonpb.MsgType {
	return t.Base.MsgType
}

func (t *TruncateCollectionTask) BeginTs() Timestamp {
	return t.Base.Timestamp
}

func (t *TruncateCollectionTask) EndTs() Timestamp {
	return t.Base.Timestamp
}

func (t *TruncateCollectionTask) SetTs(ts Timestamp) {
	t.Base.Timestamp = ts
}

func (t *TruncateCollectionTask) OnEnqueue() error {
	if t.Base == nil {
		t.Base = commonpbutil.NewMsgBase()
	}
	t.Base.MsgType = commonpb.MsgType_TruncateCollection
	t.Base.SourceID = paramtable.GetNodeID()
	return nil
}

func (t *TruncateCollectionTask) PreExecute(ctx context.Context) error {
	if err := validateCollectionName(t.CollectionName); err != nil {
		return err
	}
	// Truncate is a destructive op on internal segments. External collections
	// have no internal data to truncate — their authoritative data lives in
	// the user's object store and is materialized by RefreshExternalCollection.
	// Allowing truncate would either no-op silently (misleading) or wipe the
	// generated segment metadata while leaving the external source intact,
	// putting the collection in an inconsistent state from which the next
	// load/search would fail. Reject up front; users who want to reset the
	// view should use RefreshExternalCollection or DropCollection.
	collSchema, err := t.GetMetaCache().GetCollectionSchema(ctx, t.GetDbName(), t.GetCollectionName())
	if err != nil {
		return err
	}
	if typeutil.IsExternalCollection(collSchema.CollectionSchema) {
		return merr.WrapErrParameterInvalidMsg(
			"truncate is not supported on external collections; use RefreshExternalCollection to refresh the data view, or DropCollection to remove it")
	}
	return nil
}

func (t *TruncateCollectionTask) Execute(ctx context.Context) error {
	var err error
	t.result, err = t.mixCoord.TruncateCollection(ctx, t.TruncateCollectionRequest)
	return merr.CheckRPCCall(t.result, err)
}

func (t *TruncateCollectionTask) PostExecute(ctx context.Context) error {
	return nil
}

type HasCollectionTask struct {
	baseTask
	Condition
	*milvuspb.HasCollectionRequest
	ctx      context.Context
	mixCoord types.MixCoordClient
	result   *milvuspb.BoolResponse
}

func (t *HasCollectionTask) TraceCtx() context.Context {
	return t.ctx
}

func (t *HasCollectionTask) ID() UniqueID {
	return t.Base.MsgID
}

func (t *HasCollectionTask) SetID(uid UniqueID) {
	t.Base.MsgID = uid
}

func (t *HasCollectionTask) Name() string {
	return HasCollectionTaskName
}

func (t *HasCollectionTask) Type() commonpb.MsgType {
	return t.Base.MsgType
}

func (t *HasCollectionTask) BeginTs() Timestamp {
	return t.Base.Timestamp
}

func (t *HasCollectionTask) EndTs() Timestamp {
	return t.Base.Timestamp
}

func (t *HasCollectionTask) SetTs(ts Timestamp) {
	t.Base.Timestamp = ts
}

func (t *HasCollectionTask) OnEnqueue() error {
	if t.Base == nil {
		t.Base = commonpbutil.NewMsgBase()
	}
	t.Base.MsgType = commonpb.MsgType_HasCollection
	t.Base.SourceID = paramtable.GetNodeID()
	return nil
}

func (t *HasCollectionTask) PreExecute(ctx context.Context) error {
	if err := validateCollectionName(t.CollectionName); err != nil {
		return err
	}
	return nil
}

func (t *HasCollectionTask) Execute(ctx context.Context) error {
	t.result = &milvuspb.BoolResponse{
		Status: merr.Success(),
	}
	_, err := t.GetMetaCache().GetCollectionID(ctx, t.GetDbName(), t.GetCollectionName())
	// error other than
	if err != nil && !errors.Is(err, merr.ErrCollectionNotFound) {
		t.result.Status = merr.Status(err)
		return err
	}
	// if collection not nil, means error is ErrCollectionNotFound, result is false
	// otherwise, result is true
	t.result.Value = (err == nil)
	return nil
}

func (t *HasCollectionTask) PostExecute(ctx context.Context) error {
	return nil
}

type DescribeCollectionTask struct {
	baseTask
	Condition
	*milvuspb.DescribeCollectionRequest
	ctx              context.Context
	mixCoord         types.MixCoordClient
	result           *milvuspb.DescribeCollectionResponse
	internalMetadata bool
}

func (t *DescribeCollectionTask) TraceCtx() context.Context {
	return t.ctx
}

func (t *DescribeCollectionTask) ID() UniqueID {
	return t.Base.MsgID
}

func (t *DescribeCollectionTask) SetID(uid UniqueID) {
	t.Base.MsgID = uid
}

func (t *DescribeCollectionTask) Name() string {
	return DescribeCollectionTaskName
}

func (t *DescribeCollectionTask) Type() commonpb.MsgType {
	return t.Base.MsgType
}

func (t *DescribeCollectionTask) BeginTs() Timestamp {
	return t.Base.Timestamp
}

func (t *DescribeCollectionTask) EndTs() Timestamp {
	return t.Base.Timestamp
}

func (t *DescribeCollectionTask) SetTs(ts Timestamp) {
	t.Base.Timestamp = ts
}

func (t *DescribeCollectionTask) OnEnqueue() error {
	if t.Base == nil {
		t.Base = commonpbutil.NewMsgBase()
	}
	t.Base.MsgType = commonpb.MsgType_DescribeCollection
	t.Base.SourceID = paramtable.GetNodeID()
	return nil
}

func (t *DescribeCollectionTask) PreExecute(ctx context.Context) error {
	if t.CollectionID != 0 && len(t.CollectionName) == 0 {
		return nil
	}

	return validateCollectionName(t.CollectionName)
}

func (t *DescribeCollectionTask) Execute(ctx context.Context) error {
	var err error
	t.result = &milvuspb.DescribeCollectionResponse{
		Status:               merr.Success(),
		CollectionID:         0,
		VirtualChannelNames:  nil,
		PhysicalChannelNames: nil,
		CollectionName:       t.GetCollectionName(),
		DbName:               t.GetDbName(),
	}

	if t.internalMetadata {
		ctx = describeCollectionMetadataContext(ctx)
	} else {
		ctx = DescribeCollectionRPCContext(ctx)
	}
	result, err := t.mixCoord.DescribeCollection(ctx, t.DescribeCollectionRequest)
	if err != nil {
		return err
	}

	if !merr.Ok(result.GetStatus()) {
		t.result.Status = DescribeCollectionErrorStatus(
			merr.Error(result.GetStatus()), t.GetDbName(), t.GetCollectionName())
		return nil
	}
	if t.internalMetadata && result.GetDbName() == "" {
		return merr.WrapErrServiceUnavailable("collection database is unavailable for visibility check")
	}
	if t.result.CollectionName == "" {
		t.result.CollectionName = result.GetCollectionName()
	}

	t.result.Schema, err = ProjectDescribeCollectionSchema(result.GetSchema(), false)
	if err != nil {
		return err
	}
	t.result.CollectionID = result.CollectionID
	t.result.VirtualChannelNames = result.VirtualChannelNames
	t.result.PhysicalChannelNames = result.PhysicalChannelNames
	t.result.CreatedTimestamp = result.CreatedTimestamp
	t.result.CreatedUtcTimestamp = result.CreatedUtcTimestamp
	t.result.ShardsNum = result.ShardsNum
	t.result.ConsistencyLevel = result.ConsistencyLevel
	t.result.Aliases = result.Aliases
	t.result.Properties = result.Properties
	if result.GetDbName() != "" {
		t.result.DbName = result.GetDbName()
	}
	t.result.DbId = result.GetDbId()
	t.result.NumPartitions = result.NumPartitions
	t.result.UpdateTimestamp = result.UpdateTimestamp
	t.result.UpdateTimestampStr = strconv.FormatUint(result.UpdateTimestamp, 10)

	return nil
}

func (t *DescribeCollectionTask) PostExecute(ctx context.Context) error {
	return nil
}

type ShowCollectionsTask struct {
	baseTask
	Condition
	*milvuspb.ShowCollectionsRequest
	ctx      context.Context
	mixCoord types.MixCoordClient
	result   *milvuspb.ShowCollectionsResponse
}

func (t *ShowCollectionsTask) TraceCtx() context.Context {
	return t.ctx
}

func (t *ShowCollectionsTask) ID() UniqueID {
	return t.Base.MsgID
}

func (t *ShowCollectionsTask) SetID(uid UniqueID) {
	t.Base.MsgID = uid
}

func (t *ShowCollectionsTask) Name() string {
	return ShowCollectionTaskName
}

func (t *ShowCollectionsTask) Type() commonpb.MsgType {
	return t.Base.MsgType
}

func (t *ShowCollectionsTask) BeginTs() Timestamp {
	return t.Base.Timestamp
}

func (t *ShowCollectionsTask) EndTs() Timestamp {
	return t.Base.Timestamp
}

func (t *ShowCollectionsTask) SetTs(ts Timestamp) {
	t.Base.Timestamp = ts
}

func (t *ShowCollectionsTask) OnEnqueue() error {
	t.Base = commonpbutil.NewMsgBase()
	t.Base.MsgType = commonpb.MsgType_ShowCollections
	t.Base.SourceID = paramtable.GetNodeID()
	return nil
}

func (t *ShowCollectionsTask) PreExecute(ctx context.Context) error {
	if t.GetType() == milvuspb.ShowType_InMemory {
		for _, collectionName := range t.CollectionNames {
			if err := validateCollectionName(collectionName); err != nil {
				return err
			}
		}
	}

	return nil
}

func (t *ShowCollectionsTask) Execute(ctx context.Context) error {
	ctx = AppendUserInfoForRPC(ctx)
	request := t.ShowCollectionsRequest
	var requestedIDs []UniqueID
	if t.GetType() == milvuspb.ShowType_InMemory && len(t.CollectionNames) > 0 {
		// Resolve names, which may be aliases, through the shared cache with
		// the cluster identity, so that an absent collection fails the same
		// way however the cache is warmed. Whether the caller may see the
		// collection is decided below, by RootCoord, never by the cache.
		metadataCtx := describeCollectionMetadataContext(ctx)
		// 0 marks a name that resolves to no collection. It is reported below,
		// in request order, exactly like a collection RootCoord does not list,
		// so the first name that cannot be returned is the same whether a
		// name is absent or only hidden from the caller. RootCoord is asked
		// in both cases, so a failed listing fails both the same way.
		requestedIDs = make([]UniqueID, len(t.CollectionNames))
		collectionNames := make([]string, 0, len(t.CollectionNames))
		for offset, collectionName := range t.CollectionNames {
			collectionInfo, err := t.GetMetaCache().GetCollectionInfo(metadataCtx, t.GetDbName(), collectionName, 0)
			if errors.Is(err, merr.ErrCollectionNotFound) {
				// Select the name as given, so that the selection is never
				// empty: an empty one lists every collection. A collection
				// listed under it still matches no requested ID.
				collectionNames = append(collectionNames, collectionName)
				continue
			}
			if err != nil {
				mlog.Debug(ctx, "Failed to get collection id.", mlog.String("collectionName", collectionName),
					mlog.Int64("requestID", t.Base.MsgID), mlog.String("requestType", "showCollections"))
				return err
			}
			requestedIDs[offset] = collectionInfo.CollID
			collectionNames = append(collectionNames, collectionInfo.Schema.GetName())
		}
		// RootCoord selects by collection name, not by alias.
		request = proto.Clone(request).(*milvuspb.ShowCollectionsRequest)
		request.CollectionNames = collectionNames
	}
	respFromRootCoord, err := t.mixCoord.ShowCollections(ctx, request)
	if err = merr.CheckRPCCall(respFromRootCoord, err); err != nil {
		return err
	}

	if t.GetType() == milvuspb.ShowType_InMemory {
		IDs2Names := make(map[UniqueID]string)
		for offset, collectionName := range respFromRootCoord.CollectionNames {
			collectionID := respFromRootCoord.CollectionIds[offset]
			IDs2Names[collectionID] = collectionName
		}
		collectionIDs := make([]UniqueID, 0)
		for offset, collectionName := range t.CollectionNames {
			collectionID := requestedIDs[offset]
			// RootCoord lists only the collections the caller may see. Report
			// any other one exactly as a collection that does not exist.
			if _, ok := IDs2Names[collectionID]; collectionID == 0 || !ok {
				mlog.Debug(ctx, "Collection is not listed for the caller.", mlog.String("collectionName", collectionName),
					mlog.Int64("requestID", t.Base.MsgID), mlog.String("requestType", "showCollections"))
				return collectionNotFoundByName(t.GetDbName(), collectionName)
			}
			collectionIDs = append(collectionIDs, collectionID)
			IDs2Names[collectionID] = collectionName
		}

		resp, err := t.mixCoord.ShowLoadCollections(ctx, &querypb.ShowCollectionsRequest{
			Base: commonpbutil.UpdateMsgBase(
				t.Base,
				commonpbutil.WithMsgType(commonpb.MsgType_ShowCollections),
			),
			// DbID: t.ShowCollectionsRequest.DbName,
			CollectionIDs: collectionIDs,
		})
		if err != nil {
			return err
		}

		if resp == nil {
			return merr.WrapErrServiceInternalMsg("failed to show collections")
		}

		if resp.GetStatus().GetErrorCode() != commonpb.ErrorCode_Success {
			// update collectionID to collection name, and return new error info to sdk
			// while preserving the downstream typed code (rebuild via merr.Error).
			status := resp.GetStatus()
			newErrorReason := status.GetReason()
			for _, collectionID := range collectionIDs {
				newErrorReason = ReplaceID2Name(newErrorReason, collectionID, IDs2Names[collectionID])
			}
			status.Reason = newErrorReason
			return merr.Error(status)
		}

		t.result = &milvuspb.ShowCollectionsResponse{
			Status:                resp.Status,
			CollectionNames:       make([]string, 0, len(resp.CollectionIDs)),
			CollectionIds:         make([]int64, 0, len(resp.CollectionIDs)),
			CreatedTimestamps:     make([]uint64, 0, len(resp.CollectionIDs)),
			CreatedUtcTimestamps:  make([]uint64, 0, len(resp.CollectionIDs)),
			InMemoryPercentages:   make([]int64, 0, len(resp.CollectionIDs)),
			QueryServiceAvailable: make([]bool, 0, len(resp.CollectionIDs)),
			ShardsNum:             make([]int32, 0, len(resp.CollectionIDs)),
		}

		for offset, id := range resp.CollectionIDs {
			collectionName, ok := IDs2Names[id]
			if !ok {
				mlog.Debug(ctx, "Failed to get collection info. This collection may be not released",
					mlog.Int64("collectionID", id),
					mlog.Int64("requestID", t.Base.MsgID), mlog.String("requestType", "showCollections"))
				continue
			}
			collectionInfo, err := t.GetMetaCache().GetCollectionInfo(ctx, t.GetDbName(), collectionName, id)
			if err != nil {
				mlog.Debug(ctx, "Failed to get collection info.", mlog.String("collectionName", collectionName),
					mlog.Int64("requestID", t.Base.MsgID), mlog.String("requestType", "showCollections"))
				return err
			}
			t.result.CollectionIds = append(t.result.CollectionIds, id)
			t.result.CollectionNames = append(t.result.CollectionNames, collectionName)
			t.result.CreatedTimestamps = append(t.result.CreatedTimestamps, collectionInfo.CreatedTimestamp)
			t.result.CreatedUtcTimestamps = append(t.result.CreatedUtcTimestamps, collectionInfo.CreatedUtcTimestamp)
			t.result.InMemoryPercentages = append(t.result.InMemoryPercentages, resp.InMemoryPercentages[offset])
			t.result.QueryServiceAvailable = append(t.result.QueryServiceAvailable, resp.QueryServiceAvailable[offset])
			t.result.ShardsNum = append(t.result.ShardsNum, collectionInfo.ShardsNum)
		}
	} else {
		t.result = respFromRootCoord
	}

	return nil
}

func (t *ShowCollectionsTask) PostExecute(ctx context.Context) error {
	return nil
}

// collectionNotFoundByName is the error the metadata cache returns for a name
// that resolves to no collection: RootCoord's not-found error, marked as an
// input error by the cache.
func collectionNotFoundByName(dbName, collectionName string) error {
	if dbName == "" {
		dbName = util.DefaultDBName
	}
	return merr.WrapErrAsInputErrorWhen(merr.WrapErrCollectionNotFoundWithDB(dbName, collectionName),
		merr.ErrCollectionNotFound)
}

type AlterCollectionTask struct {
	baseTask
	Condition
	*milvuspb.AlterCollectionRequest
	ctx      context.Context
	mixCoord types.MixCoordClient
	result   *commonpb.Status
}

func (t *AlterCollectionTask) TraceCtx() context.Context {
	return t.ctx
}

func (t *AlterCollectionTask) ID() UniqueID {
	return t.Base.MsgID
}

func (t *AlterCollectionTask) SetID(uid UniqueID) {
	t.Base.MsgID = uid
}

func (t *AlterCollectionTask) Name() string {
	return AlterCollectionTaskName
}

func (t *AlterCollectionTask) Type() commonpb.MsgType {
	return t.Base.MsgType
}

func (t *AlterCollectionTask) BeginTs() Timestamp {
	return t.Base.Timestamp
}

func (t *AlterCollectionTask) EndTs() Timestamp {
	return t.Base.Timestamp
}

func (t *AlterCollectionTask) SetTs(ts Timestamp) {
	t.Base.Timestamp = ts
}

func (t *AlterCollectionTask) OnEnqueue() error {
	if t.Base == nil {
		t.Base = commonpbutil.NewMsgBase()
	}
	t.Base.MsgType = commonpb.MsgType_AlterCollection
	t.Base.SourceID = paramtable.GetNodeID()
	return nil
}

func hasMmapProp(props ...*commonpb.KeyValuePair) bool {
	for _, p := range props {
		if p.GetKey() == common.MmapEnabledKey {
			return true
		}
	}
	return false
}

func hasTTLProp(props ...*commonpb.KeyValuePair) bool {
	for _, p := range props {
		if p.GetKey() == common.CollectionTTLConfigKey {
			return true
		}
	}
	return false
}

func hasTTLFieldProp(props ...*commonpb.KeyValuePair) bool {
	for _, p := range props {
		if p.GetKey() == common.CollectionTTLFieldKey {
			return true
		}
	}
	return false
}

func hasWarmupProp(props ...*commonpb.KeyValuePair) bool {
	for _, p := range props {
		if common.IsWarmupKey(p.GetKey()) {
			return true
		}
	}
	return false
}

func hasPropInDeletekeys(keys []string) string {
	for _, key := range keys {
		if key == common.MmapEnabledKey || common.IsWarmupKey(key) {
			return key
		}
	}
	return ""
}

// checkVectorIndexExist checks if the collection has any vector index.
// Returns the vector field name that has an index, or empty string if none.
func checkVectorIndexExist(ctx context.Context, metaCache Cache, dbName, collectionName string, collectionID int64, mixCoord types.MixCoordClient) (string, error) {
	collSchema, err := metaCache.GetCollectionSchema(ctx, dbName, collectionName)
	if err != nil {
		return "", err
	}

	indexResponse, err := mixCoord.DescribeIndex(ctx, &indexpb.DescribeIndexRequest{
		CollectionID: collectionID,
		IndexName:    "",
	})
	if err = merr.CheckRPCCall(indexResponse, err); err != nil && !errors.Is(err, merr.ErrIndexNotFound) {
		return "", merr.Wrap(err, "describe index failed")
	}
	for _, index := range indexResponse.IndexInfos {
		for _, field := range collSchema.Fields {
			if index.FieldID == field.FieldID && typeutil.IsVectorType(field.DataType) {
				return field.GetName(), nil
			}
		}
	}
	return "", nil
}

// detectBoolPropChange detects whether a boolean collection property is being
// changed via Properties or DeleteKeys. parseFn validates and parses the new
// value when the key is found in Properties.
// only one of properties or deleteKeys should be provided
func detectBoolPropChange(
	oldValue bool,
	propKey string,
	properties []*commonpb.KeyValuePair,
	deleteKeys []string,
	parseFn func() (bool, error),
) (newValue bool, changed bool, err error) {
	// this is duplicated with the check in AlterCollectionTask PreExecute
	if len(properties) > 0 && len(deleteKeys) > 0 {
		return false, false, merr.WrapErrParameterInvalidMsg("cannot provide both DeleteKeys and ExtraParams")
	}
	newValue = oldValue
	if _, ok := funcutil.TryGetAttrByKeyFromRepeatedKV(propKey, properties); ok {
		newValue, err = parseFn()
		if err != nil {
			return false, false, err
		}
		changed = oldValue != newValue
	}
	for _, key := range deleteKeys {
		if key == propKey {
			newValue = false
			changed = oldValue != newValue
			break
		}
	}
	return newValue, changed, nil
}

// detectQueryModeChange detects whether the query_mode collection property is
// being changed via Properties or DeleteKeys. Returns the new query mode string
// (empty string means no query mode) and whether it changed.
func detectQueryModeChange(
	oldQueryMode string,
	properties []*commonpb.KeyValuePair,
	deleteKeys []string,
) (newQueryMode string, changed bool, err error) {
	// this is duplicated with the check in AlterCollectionTask PreExecute
	if len(properties) > 0 && len(deleteKeys) > 0 {
		return "", false, merr.WrapErrParameterInvalidMsg("cannot provide both DeleteKeys and ExtraParams")
	}
	newQueryMode = oldQueryMode
	if common.IsQueryModeKeyExists(properties...) {
		if err := common.ValidateQueryMode(properties...); err != nil {
			return "", false, err
		}
		newQueryMode = common.GetQueryMode(properties...)
		changed = oldQueryMode != newQueryMode
	}
	for _, key := range deleteKeys {
		if key == common.QueryModeKey {
			newQueryMode = ""
			changed = oldQueryMode != newQueryMode
			break
		}
	}
	return newQueryMode, changed, nil
}

func validatePartitionKeyIsolation(ctx context.Context, colName string, isPartitionKeyEnabled bool, props ...*commonpb.KeyValuePair) (bool, error) {
	iso, err := common.IsPartitionKeyIsolationKvEnabled(props...)
	if err != nil {
		return false, err
	}

	// partition key isolation is not set, skip
	if !iso {
		return false, nil
	}

	if !isPartitionKeyEnabled {
		return false, merr.WrapErrCollectionIllegalSchema(colName,
			"partition key isolation mode is enabled but no partition key field is set. Please set the partition key first")
	}

	if !paramtable.Get().CommonCfg.EnableMaterializedView.GetAsBool() {
		return false, merr.WrapErrCollectionIllegalSchema(colName,
			"partition key isolation mode is enabled but current Milvus does not support it. Please contact us")
	}

	mlog.Info(ctx, "validated with partition key isolation", mlog.String("collectionName", colName))

	return true, nil
}

func (t *AlterCollectionTask) PreExecute(ctx context.Context) error {
	if len(t.GetProperties()) > 0 && len(t.GetDeleteKeys()) > 0 {
		return merr.WrapErrParameterInvalidMsg("cannot provide both DeleteKeys and ExtraParams")
	}
	if err := common.ValidateNoRawDataModeNotAltered(t.GetProperties(), t.GetDeleteKeys()); err != nil {
		return err
	}
	var collInfo *collectionInfo
	resolveCollectionInfo := func() error {
		if collInfo != nil {
			return nil
		}
		collectionID, err := t.GetMetaCache().GetCollectionID(ctx, t.GetDbName(), t.CollectionName)
		if err != nil {
			return err
		}
		collInfo, err = t.GetMetaCache().GetCollectionInfo(ctx, t.GetDbName(), t.CollectionName, collectionID)
		if err != nil {
			return err
		}
		if collInfo == nil || collInfo.Schema == nil || collInfo.Schema.GetName() == "" {
			return merr.WrapErrServiceInternalMsg("failed to resolve collection metadata for alter collection target %d", collectionID)
		}
		t.CollectionID = collectionID
		return nil
	}
	// External source/spec form an atomic tuple bound to the physical data
	// layout. The only supported way to change them is RefreshExternalCollection,
	// which applies them atomically and re-runs the data load pipeline.
	for _, prop := range t.GetProperties() {
		if prop.GetKey() == common.CollectionExternalSource || prop.GetKey() == common.CollectionExternalSpec {
			return merr.WrapErrParameterInvalidMsg(
				"cannot alter %s via alter_collection_properties; use RefreshExternalCollection instead",
				prop.GetKey())
		}
	}
	for _, key := range t.GetDeleteKeys() {
		if key == common.CollectionExternalSource || key == common.CollectionExternalSpec {
			return merr.WrapErrParameterInvalidMsg(
				"cannot delete %s; external source/spec are immutable post-create except via RefreshExternalCollection",
				key)
		}
	}
	if err := common.ValidateNamespaceShardingEnabledNotAltered(t.GetProperties(), t.GetDeleteKeys()); err != nil {
		return err
	}

	if err := resolveCollectionInfo(); err != nil {
		return err
	}
	collSchema := collInfo.Schema
	if _, _, err := common.ParseNoRawDataFreezeAlter(collSchema.GetProperties(), t.GetProperties(), t.GetDeleteKeys()); err != nil {
		return err
	}
	if typeutil.IsExternalCollectionNoRawDataMode(collSchema.CollectionSchema) {
		if isEnableDynamic, targetValue, err := common.IsEnableDynamicSchema(t.GetProperties()); err == nil && isEnableDynamic && targetValue {
			return merr.WrapErrParameterInvalidMsg("no-raw-data mode does not support dynamic fields")
		}
	}

	if len(t.GetProperties()) > 0 {
		hasMmap := hasMmapProp(t.Properties...)
		hasWarmup := hasWarmupProp(t.Properties...)
		if hasMmap || hasWarmup {
			loaded, err := isCollectionLoaded(ctx, t.mixCoord, t.CollectionID)
			if err != nil {
				return err
			}
			if loaded {
				// keeping the original error msg here for compatibility
				if hasMmap {
					return merr.WrapErrCollectionLoaded(t.CollectionName, "can not alter mmap properties if collection loaded")
				}
				if hasWarmup {
					return merr.WrapErrCollectionLoaded(t.CollectionName, "can not alter warmup properties if collection loaded")
				}
			}
		}

		for _, property := range t.Properties {
			if property.GetKey() != common.CollectionDescription {
				continue
			}
			// Only validate the description when it is actually changed. A
			// pre-existing collection may resend its (possibly oversized)
			// description unchanged while altering other properties (e.g. TTL);
			// re-validating an unchanged value would reject legitimate alters.
			if property.GetValue() == collSchema.GetDescription() {
				continue
			}
			if err := validateCollectionDescription(property.GetValue()); err != nil {
				return err
			}
		}

		enabled, _ := common.IsAllowInsertAutoID(t.Properties...)
		if enabled {
			primaryFieldSchema, err := typeutil.GetPrimaryFieldSchema(collSchema.CollectionSchema)
			if err != nil {
				return err
			}
			if !primaryFieldSchema.AutoID {
				return merr.WrapErrParameterInvalidMsg("the value for %s must be false when autoID is false", common.AllowInsertAutoIDKey)
			}
		}
		// Check the validation of timezone
		userDefinedTimezone, exist := funcutil.TryGetAttrByKeyFromRepeatedKV(common.TimezoneKey, t.Properties)
		if exist && !timestamptz.IsTimezoneValid(userDefinedTimezone) {
			return merr.WrapErrParameterInvalidMsg("unknown or invalid IANA Time Zone ID: %s", userDefinedTimezone)
		}

		hasTTL, err := validateCollectionTTL(t.GetProperties())
		if err != nil {
			return err
		}
		hasTTLField, err := validateTTLField(t.GetProperties(), collSchema.GetFields())
		if err != nil {
			return err
		}
		if hasTTL && hasTTLField {
			return merr.WrapErrParameterInvalidMsg("collection TTL and ttl field cannot be set at the same time")
		}
		if hasTTL && hasTTLFieldProp(collSchema.GetProperties()...) {
			return merr.WrapErrParameterInvalidMsg("ttl field is already exists, cannot be set collection TTL")
		}
		if hasTTLField && hasTTLProp(collSchema.GetProperties()...) {
			return merr.WrapErrParameterInvalidMsg("collection TTL is already set, cannot be set ttl field")
		}

		// Validate warmup policy for all warmup keys
		if hasWarmupProp(t.Properties...) {
			for _, prop := range t.Properties {
				if common.IsFieldWarmupKey(prop.GetKey()) {
					return merr.WrapErrParameterInvalidMsg("warmup key '%s' is only allowed at field level, use warmup.scalarField/warmup.scalarIndex/warmup.vectorField/warmup.vectorIndex at collection level", prop.GetKey())
				}
				if common.IsCollectionWarmupKey(prop.GetKey()) {
					if err := common.ValidateWarmupPolicy(prop.GetValue()); err != nil {
						return merr.WrapErrParameterInvalidMsg("invalid warmup value for key %s: %s", prop.GetKey(), err.Error())
					}
				}
			}
		}
	} else if len(t.GetDeleteKeys()) > 0 {
		key := hasPropInDeletekeys(t.DeleteKeys)
		if key != "" {
			loaded, err := isCollectionLoaded(ctx, t.mixCoord, t.CollectionID)
			if err != nil {
				return err
			}
			if loaded {
				if key == common.MmapEnabledKey {
					return merr.WrapErrCollectionLoaded(t.CollectionName, "can not delete mmap properties if collection loaded")
				}
				return merr.WrapErrCollectionLoaded(t.CollectionName, "can not delete %s properties if collection loaded", key)
			}
		}
	}

	isPartitionKeyMode := collSchema.IsPartitionKeyCollection()
	collBasicInfo := collInfo
	newIsoValue, isoChanged, err := detectBoolPropChange(
		collBasicInfo.PartitionKeyIsolation, common.PartitionKeyIsolationKey,
		t.Properties, t.GetDeleteKeys(),
		func() (bool, error) {
			return validatePartitionKeyIsolation(ctx, t.CollectionName, isPartitionKeyMode, t.Properties...)
		},
	)
	if err != nil {
		return err
	}

	newQueryMode, queryModeChanged, err := detectQueryModeChange(
		collBasicInfo.QueryMode,
		t.Properties, t.GetDeleteKeys(),
	)
	if err != nil {
		return err
	}

	mlog.Info(ctx, "alter collection pre check with partition key isolation/query mode",
		mlog.String("collectionName", t.CollectionName),
		mlog.Bool("isPartitionKeyMode", isPartitionKeyMode),
		mlog.Bool("newIsoValue", newIsoValue),
		mlog.Bool("oldIsoValue", collBasicInfo.PartitionKeyIsolation),
		mlog.String("newQueryMode", newQueryMode),
		mlog.String("oldQueryMode", collBasicInfo.QueryMode))

	// If partition key isolation or query_mode changed, check for existing vector index.
	// Changing these properties requires dropping the vector index first.
	if isoChanged || queryModeChanged {
		if vecField, err := checkVectorIndexExist(ctx, t.GetMetaCache(), t.GetDbName(), t.CollectionName, t.CollectionID, t.mixCoord); err != nil {
			return err
		} else if vecField != "" {
			if isoChanged {
				return merr.WrapErrIndexDuplicate(vecField,
					"can not alter partition key isolation mode if the collection already has a vector index. Please drop the index first")
			}
			if queryModeChanged {
				return merr.WrapErrIndexDuplicate(vecField,
					"can not alter "+common.QueryModeKey+" if the collection already has a vector index. Please drop the index first")
			}
		}
	}
	return nil
}

func (t *AlterCollectionTask) Execute(ctx context.Context) error {
	var err error
	t.result, err = t.mixCoord.AlterCollection(ctx, t.AlterCollectionRequest)
	if err = merr.CheckRPCCall(t.result, err); err != nil {
		return err
	}
	return nil
}

func (t *AlterCollectionTask) PostExecute(ctx context.Context) error {
	return nil
}

type AlterCollectionFieldTask struct {
	baseTask
	Condition
	*milvuspb.AlterCollectionFieldRequest
	ctx      context.Context
	mixCoord types.MixCoordClient
	result   *commonpb.Status
}

func (t *AlterCollectionFieldTask) TraceCtx() context.Context {
	return t.ctx
}

func (t *AlterCollectionFieldTask) ID() UniqueID {
	return t.Base.MsgID
}

func (t *AlterCollectionFieldTask) SetID(uid UniqueID) {
	t.Base.MsgID = uid
}

func (t *AlterCollectionFieldTask) Name() string {
	return AlterCollectionTaskName
}

func (t *AlterCollectionFieldTask) Type() commonpb.MsgType {
	return t.Base.MsgType
}

func (t *AlterCollectionFieldTask) BeginTs() Timestamp {
	return t.Base.Timestamp
}

func (t *AlterCollectionFieldTask) EndTs() Timestamp {
	return t.Base.Timestamp
}

func (t *AlterCollectionFieldTask) SetTs(ts Timestamp) {
	t.Base.Timestamp = ts
}

func (t *AlterCollectionFieldTask) OnEnqueue() error {
	if t.Base == nil {
		t.Base = commonpbutil.NewMsgBase()
	}
	t.Base.MsgType = commonpb.MsgType_AlterCollectionField
	t.Base.SourceID = paramtable.GetNodeID()
	return nil
}

const (
	MmapEnabledKey = "mmap_enabled"
)

var allowedAlterProps = []string{
	common.MaxLengthKey,
	common.MmapEnabledKey,
	common.MaxCapacityKey,
	common.FieldDescriptionKey,
	common.EnableAnalyzerKey,
	common.AnalyzerParamKey,
	common.WarmupKey,
	common.WarmupScalarFieldKey,
	common.WarmupScalarIndexKey,
	common.WarmupVectorFieldKey,
	common.WarmupVectorIndexKey,
}

var allowedDropProps = []string{
	common.MmapEnabledKey,
	common.EnableAnalyzerKey,
	common.AnalyzerParamKey,
	common.WarmupKey,
	common.WarmupScalarFieldKey,
	common.WarmupScalarIndexKey,
	common.WarmupVectorFieldKey,
	common.WarmupVectorIndexKey,
}

func IsKeyAllowAlter(key string) bool {
	for _, allowedKey := range allowedAlterProps {
		if key == allowedKey {
			return true
		}
	}
	return false
}

func IsKeyAllowDrop(key string) bool {
	for _, allowedKey := range allowedDropProps {
		if key == allowedKey {
			return true
		}
	}
	return false
}

func updateKey(key string) string {
	var updatedKey string
	if key == MmapEnabledKey {
		updatedKey = common.MmapEnabledKey
	} else {
		updatedKey = key
	}
	return updatedKey
}

func updatePropertiesKeys(oldProps []*commonpb.KeyValuePair) []*commonpb.KeyValuePair {
	props := make(map[string]string)
	for _, prop := range oldProps {
		updatedKey := updateKey(prop.Key)
		props[updatedKey] = prop.Value
	}

	propKV := make([]*commonpb.KeyValuePair, 0)
	for key, value := range props {
		propKV = append(propKV, &commonpb.KeyValuePair{
			Key:   key,
			Value: value,
		})
	}

	return propKV
}

func isAnalyzerFieldParam(key string) bool {
	return key == common.EnableAnalyzerKey || key == common.AnalyzerParamKey
}

func getAlterCollectionFieldTarget(schema *schemapb.CollectionSchema, fieldName string) *schemapb.FieldSchema {
	for _, field := range schema.GetFields() {
		if field.GetName() == fieldName {
			return field
		}
	}
	return nil
}

func validateAlterAnalyzerFieldParam(collSchema *schemapb.CollectionSchema, fieldName string) error {
	field := getAlterCollectionFieldTarget(collSchema, fieldName)
	if field == nil {
		return merr.WrapErrParameterInvalidMsg("field not found: %s", fieldName)
	}

	if !typeutil.IsStringType(field.GetDataType()) {
		return merr.WrapErrParameterInvalidMsg("can not alter analyzer params for non-string field %s", fieldName)
	}

	if typeutil.IsTextMatchEnabled(field) ||
		typeutil.IsBm25FunctionInputField(collSchema, field) ||
		typeutil.IsMinHashFunctionInputField(collSchema, field) {
		return merr.WrapErrParameterInvalidMsg(
			"can not alter analyzer params for field %s after text match is enabled or a BM25/MinHash function depends on it",
			fieldName,
		)
	}
	return nil
}

func (t *AlterCollectionFieldTask) PreExecute(ctx context.Context) error {
	collSchema, err := t.GetMetaCache().GetCollectionSchema(ctx, t.GetDbName(), t.CollectionName)
	if err != nil {
		return err
	}
	if err := common.ValidateNoRawDataFieldMutation(collSchema.GetProperties(), t.GetFieldName()); err != nil {
		return err
	}

	isCollectionLoadedFn := func() (bool, error) {
		collectionID, err := t.GetMetaCache().GetCollectionID(ctx, t.GetDbName(), t.CollectionName)
		if err != nil {
			return false, err
		}
		loaded, err1 := isCollectionLoaded(ctx, t.mixCoord, collectionID)
		if err1 != nil {
			return false, err1
		}
		return loaded, nil
	}

	t.Properties = updatePropertiesKeys(t.Properties)
	keys := make([]string, 0, len(t.Properties)+len(t.DeleteKeys))
	for _, prop := range t.Properties {
		keys = append(keys, prop.GetKey())
	}
	for _, key := range t.DeleteKeys {
		keys = append(keys, updateKey(key))
	}
	if err := schemautil.RejectInternalFieldTypeParamKeys(t.FieldName, keys...); err != nil {
		return err
	}
	if target := schemautil.StructAlterTarget(collSchema.CollectionSchema, t.FieldName); target != "" {
		if err := schemautil.ValidateStructFieldAlterKeys(target, t.FieldName, keys); err != nil {
			return err
		}
	}
	for _, prop := range t.Properties {
		if !IsKeyAllowAlter(prop.Key) {
			return merr.WrapErrParameterInvalidMsg("%s does not allow update in collection field param", prop.Key)
		}
		// Check the value type based on the key
		switch prop.Key {
		case common.EnableAnalyzerKey, common.AnalyzerParamKey:
			if err := validateAlterAnalyzerFieldParam(collSchema.CollectionSchema, t.FieldName); err != nil {
				return err
			}
			if prop.Key == common.EnableAnalyzerKey {
				if _, err := strconv.ParseBool(prop.Value); err != nil {
					return merr.WrapErrParameterInvalidMsg("%s should be a boolean, but got %s", prop.Key, prop.Value)
				}
			}

		case common.MmapEnabledKey:
			loaded, err := isCollectionLoadedFn()
			if err != nil {
				return err
			}
			if loaded {
				return merr.WrapErrCollectionLoaded(t.CollectionName, "can not alter collection field properties if collection loaded")
			}

		case common.WarmupKey:
			loaded, err := isCollectionLoadedFn()
			if err != nil {
				return err
			}
			if loaded {
				return merr.WrapErrCollectionLoaded(t.CollectionName, "can not alter warmup if collection loaded")
			}
			if err := common.ValidateWarmupPolicy(prop.Value); err != nil {
				return merr.WrapErrParameterInvalidMsg(err.Error())
			}

		case common.MaxLengthKey:
			IsStringType := false
			for _, field := range collSchema.Fields {
				if field.GetName() == t.FieldName && (typeutil.IsStringType(field.DataType) || typeutil.IsArrayContainStringElementType(field.DataType, field.ElementType)) {
					IsStringType = true
					break
				}
			}
			if !IsStringType {
				return merr.WrapErrParameterInvalidMsg("%s can not modify the maxlength for non-string types", t.FieldName)
			}
			value, err := strconv.Atoi(prop.Value)
			if err != nil {
				return merr.WrapErrParameterInvalidErr(err, "the value for %s of field %s must be an integer", prop.Key, t.FieldName)
			}

			defaultMaxVarCharLength := paramtable.Get().ProxyCfg.MaxVarCharLength.GetAsInt64()
			if int64(value) > defaultMaxVarCharLength {
				return merr.WrapErrParameterInvalidMsg("%s exceeds the maximum allowed value %s", prop.Value, strconv.FormatInt(defaultMaxVarCharLength, 10))
			}
		case common.MaxCapacityKey:
			IsArrayType := false
			for _, field := range collSchema.Fields {
				if field.GetName() == t.FieldName && typeutil.IsArrayType(field.DataType) {
					IsArrayType = true
					break
				}
			}
			if !IsArrayType {
				return merr.WrapErrParameterInvalidMsg("%s can not modify the maxcapacity for non-array types", t.FieldName)
			}

			maxCapacityPerRow, err := strconv.ParseInt(prop.Value, 10, 64)
			if err != nil {
				return merr.WrapErrParameterInvalidErr(err, "the value for %s of field %s must be an integer", common.MaxCapacityKey, t.FieldName)
			}
			maxArrayCapacity := paramtable.Get().ProxyCfg.MaxArrayCapacity.GetAsInt64()
			if maxCapacityPerRow > maxArrayCapacity || maxCapacityPerRow <= 0 {
				return merr.WrapErrParameterInvalidMsg("the maximum capacity specified for a Array should be in (0, %d]", maxArrayCapacity)
			}
		}
	}

	deleteKeys := make([]string, 0)
	for _, key := range t.DeleteKeys {
		updatedKey := updateKey(key)
		if !IsKeyAllowDrop(updatedKey) {
			return merr.WrapErrParameterInvalidMsg("%s is not allowed to drop in collection field param", key)
		}
		if isAnalyzerFieldParam(updatedKey) {
			if err := validateAlterAnalyzerFieldParam(collSchema.CollectionSchema, t.FieldName); err != nil {
				return err
			}
		}

		if updatedKey == common.MmapEnabledKey || common.IsFieldWarmupKey(updatedKey) {
			loaded, err := isCollectionLoadedFn()
			if err != nil {
				return err
			}
			if loaded {
				return merr.WrapErrCollectionLoaded(t.CollectionName, "can not drop collection field properties if collection loaded")
			}
		}

		deleteKeys = append(deleteKeys, updatedKey)
	}
	t.DeleteKeys = deleteKeys

	return nil
}

func (t *AlterCollectionFieldTask) Execute(ctx context.Context) error {
	var err error
	t.result, err = t.mixCoord.AlterCollectionField(ctx, t.AlterCollectionFieldRequest)
	if err = merr.CheckRPCCall(t.result, err); err != nil {
		return err
	}
	return nil
}

func (t *AlterCollectionFieldTask) PostExecute(ctx context.Context) error {
	return nil
}

type CreatePartitionTask struct {
	baseTask
	Condition
	*milvuspb.CreatePartitionRequest
	ctx      context.Context
	mixCoord types.MixCoordClient
	result   *commonpb.Status
}

func (t *CreatePartitionTask) TraceCtx() context.Context {
	return t.ctx
}

func (t *CreatePartitionTask) ID() UniqueID {
	return t.Base.MsgID
}

func (t *CreatePartitionTask) SetID(uid UniqueID) {
	t.Base.MsgID = uid
}

func (t *CreatePartitionTask) Name() string {
	return CreatePartitionTaskName
}

func (t *CreatePartitionTask) Type() commonpb.MsgType {
	return t.Base.MsgType
}

func (t *CreatePartitionTask) BeginTs() Timestamp {
	return t.Base.Timestamp
}

func (t *CreatePartitionTask) EndTs() Timestamp {
	return t.Base.Timestamp
}

func (t *CreatePartitionTask) SetTs(ts Timestamp) {
	t.Base.Timestamp = ts
}

func (t *CreatePartitionTask) OnEnqueue() error {
	if t.Base == nil {
		t.Base = commonpbutil.NewMsgBase()
	}
	t.Base.MsgType = commonpb.MsgType_CreatePartition
	t.Base.SourceID = paramtable.GetNodeID()
	return nil
}

func (t *CreatePartitionTask) PreExecute(ctx context.Context) error {
	collName, partitionTag := t.CollectionName, t.PartitionName

	if err := validateCollectionName(collName); err != nil {
		return err
	}

	// Check partition key mode
	collSchema, err := t.GetMetaCache().GetCollectionSchema(ctx, t.GetDbName(), collName)
	if err != nil {
		return err
	}
	if typeutil.HasPartitionKey(collSchema.CollectionSchema) {
		return merr.WrapErrParameterInvalidMsg("disable create partition if partition key mode is used")
	}

	if err := validatePartitionTag(partitionTag, true); err != nil {
		return err
	}

	return nil
}

func (t *CreatePartitionTask) Execute(ctx context.Context) (err error) {
	resp, err := t.mixCoord.CreatePartitionV2(ctx, t.CreatePartitionRequest)
	if err != nil {
		return err
	}
	t.result = resp.Status
	if err := merr.CheckRPCCall(t.result, err); err != nil {
		return err
	}
	collectionID, err := t.GetMetaCache().GetCollectionID(ctx, t.GetDbName(), t.GetCollectionName())
	if err != nil {
		t.result = merr.Status(err)
		return err
	}
	t.result, err = t.mixCoord.SyncNewCreatedPartition(ctx, &querypb.SyncNewCreatedPartitionRequest{
		Base:         commonpbutil.NewMsgBase(commonpbutil.WithMsgType(commonpb.MsgType_CreatePartition)),
		CollectionID: collectionID,
		PartitionID:  resp.PartitionID,
	})
	return merr.CheckRPCCall(t.result, err)
}

func (t *CreatePartitionTask) PostExecute(ctx context.Context) error {
	return nil
}

type DropPartitionTask struct {
	baseTask
	Condition
	*milvuspb.DropPartitionRequest
	ctx      context.Context
	mixCoord types.MixCoordClient
	result   *commonpb.Status
}

func (t *DropPartitionTask) TraceCtx() context.Context {
	return t.ctx
}

func (t *DropPartitionTask) ID() UniqueID {
	return t.Base.MsgID
}

func (t *DropPartitionTask) SetID(uid UniqueID) {
	t.Base.MsgID = uid
}

func (t *DropPartitionTask) Name() string {
	return DropPartitionTaskName
}

func (t *DropPartitionTask) Type() commonpb.MsgType {
	return t.Base.MsgType
}

func (t *DropPartitionTask) BeginTs() Timestamp {
	return t.Base.Timestamp
}

func (t *DropPartitionTask) EndTs() Timestamp {
	return t.Base.Timestamp
}

func (t *DropPartitionTask) SetTs(ts Timestamp) {
	t.Base.Timestamp = ts
}

func (t *DropPartitionTask) OnEnqueue() error {
	if t.Base == nil {
		t.Base = commonpbutil.NewMsgBase()
	}
	t.Base.MsgType = commonpb.MsgType_DropPartition
	t.Base.SourceID = paramtable.GetNodeID()
	return nil
}

func (t *DropPartitionTask) PreExecute(ctx context.Context) error {
	collName, partitionTag := t.CollectionName, t.PartitionName

	if err := validateCollectionName(collName); err != nil {
		return err
	}

	// Check partition key mode
	collSchema, err := t.GetMetaCache().GetCollectionSchema(ctx, t.GetDbName(), collName)
	if err != nil {
		return err
	}
	if typeutil.HasPartitionKey(collSchema.CollectionSchema) {
		return merr.WrapErrParameterInvalidMsg("disable drop partition if partition key mode is used")
	}

	if err := validatePartitionTag(partitionTag, true); err != nil {
		return err
	}

	collID, err := t.GetMetaCache().GetCollectionID(ctx, t.GetDbName(), t.GetCollectionName())
	if err != nil {
		return err
	}
	partID, err := t.GetMetaCache().GetPartitionID(ctx, t.GetDbName(), t.GetCollectionName(), t.GetPartitionName())
	if err != nil {
		if errors.Is(merr.ErrPartitionNotFound, err) || errors.Is(merr.ErrCollectionNotFound, err) || errors.Is(merr.ErrDatabaseNotFound, err) {
			return nil
		}
		return err
	}

	collLoaded, err := isCollectionLoaded(ctx, t.mixCoord, collID)
	if err != nil {
		return err
	}
	if collLoaded {
		loaded, err := isPartitionLoaded(ctx, t.mixCoord, collID, partID)
		if err != nil {
			return err
		}
		if loaded {
			return merr.WrapErrParameterInvalidMsg("partition cannot be dropped, partition is loaded, please release it first")
		}
	}

	return nil
}

func (t *DropPartitionTask) Execute(ctx context.Context) (err error) {
	t.result, err = t.mixCoord.DropPartition(ctx, t.DropPartitionRequest)
	return merr.CheckRPCCall(t.result, err)
}

func (t *DropPartitionTask) PostExecute(ctx context.Context) error {
	return nil
}

type HasPartitionTask struct {
	baseTask
	Condition
	*milvuspb.HasPartitionRequest
	ctx      context.Context
	mixCoord types.MixCoordClient
	result   *milvuspb.BoolResponse
}

func (t *HasPartitionTask) TraceCtx() context.Context {
	return t.ctx
}

func (t *HasPartitionTask) ID() UniqueID {
	return t.Base.MsgID
}

func (t *HasPartitionTask) SetID(uid UniqueID) {
	t.Base.MsgID = uid
}

func (t *HasPartitionTask) Name() string {
	return HasPartitionTaskName
}

func (t *HasPartitionTask) Type() commonpb.MsgType {
	return t.Base.MsgType
}

func (t *HasPartitionTask) BeginTs() Timestamp {
	return t.Base.Timestamp
}

func (t *HasPartitionTask) EndTs() Timestamp {
	return t.Base.Timestamp
}

func (t *HasPartitionTask) SetTs(ts Timestamp) {
	t.Base.Timestamp = ts
}

func (t *HasPartitionTask) OnEnqueue() error {
	if t.Base == nil {
		t.Base = commonpbutil.NewMsgBase()
	}
	t.Base.MsgType = commonpb.MsgType_HasPartition
	t.Base.SourceID = paramtable.GetNodeID()
	return nil
}

func (t *HasPartitionTask) PreExecute(ctx context.Context) error {
	collName, partitionTag := t.CollectionName, t.PartitionName

	if err := validateCollectionName(collName); err != nil {
		return err
	}

	if err := validatePartitionTag(partitionTag, true); err != nil {
		return err
	}
	return nil
}

func (t *HasPartitionTask) Execute(ctx context.Context) (err error) {
	t.result, err = t.mixCoord.HasPartition(ctx, t.HasPartitionRequest)
	return merr.CheckRPCCall(t.result, err)
}

func (t *HasPartitionTask) PostExecute(ctx context.Context) error {
	return nil
}

type ShowPartitionsTask struct {
	baseTask
	Condition
	*milvuspb.ShowPartitionsRequest
	ctx      context.Context
	mixCoord types.MixCoordClient
	result   *milvuspb.ShowPartitionsResponse
}

func (t *ShowPartitionsTask) TraceCtx() context.Context {
	return t.ctx
}

func (t *ShowPartitionsTask) ID() UniqueID {
	return t.Base.MsgID
}

func (t *ShowPartitionsTask) SetID(uid UniqueID) {
	t.Base.MsgID = uid
}

func (t *ShowPartitionsTask) Name() string {
	return ShowPartitionTaskName
}

func (t *ShowPartitionsTask) Type() commonpb.MsgType {
	return t.Base.MsgType
}

func (t *ShowPartitionsTask) BeginTs() Timestamp {
	return t.Base.Timestamp
}

func (t *ShowPartitionsTask) EndTs() Timestamp {
	return t.Base.Timestamp
}

func (t *ShowPartitionsTask) SetTs(ts Timestamp) {
	t.Base.Timestamp = ts
}

func (t *ShowPartitionsTask) OnEnqueue() error {
	if t.Base == nil {
		t.Base = commonpbutil.NewMsgBase()
	}
	t.Base.MsgType = commonpb.MsgType_ShowPartitions
	t.Base.SourceID = paramtable.GetNodeID()
	return nil
}

func (t *ShowPartitionsTask) PreExecute(ctx context.Context) error {
	if err := validateCollectionName(t.CollectionName); err != nil {
		return err
	}

	if t.GetType() == milvuspb.ShowType_InMemory {
		for _, partitionName := range t.PartitionNames {
			if err := validatePartitionTag(partitionName, true); err != nil {
				return err
			}
		}
	}

	return nil
}

func (t *ShowPartitionsTask) Execute(ctx context.Context) error {
	respFromRootCoord, err := t.mixCoord.ShowPartitions(ctx, t.ShowPartitionsRequest)
	if err = merr.CheckRPCCall(respFromRootCoord, err); err != nil {
		return err
	}

	if t.GetType() == milvuspb.ShowType_InMemory {
		collectionName := t.CollectionName
		collectionID, err := t.GetMetaCache().GetCollectionID(ctx, t.GetDbName(), collectionName)
		if err != nil {
			mlog.Debug(ctx, "Failed to get collection id.", mlog.String("collectionName", collectionName),
				mlog.Int64("requestID", t.Base.MsgID), mlog.String("requestType", "showPartitions"))
			return err
		}
		IDs2Names := make(map[UniqueID]string)
		for offset, partitionName := range respFromRootCoord.PartitionNames {
			partitionID := respFromRootCoord.PartitionIDs[offset]
			IDs2Names[partitionID] = partitionName
		}
		partitionIDs := make([]UniqueID, 0)
		for _, partitionName := range t.PartitionNames {
			partitionID, err := t.GetMetaCache().GetPartitionID(ctx, t.GetDbName(), collectionName, partitionName)
			if err != nil {
				mlog.Debug(ctx, "Failed to get partition id.", mlog.String("partitionName", partitionName),
					mlog.Int64("requestID", t.Base.MsgID), mlog.String("requestType", "showPartitions"))
				return err
			}
			partitionIDs = append(partitionIDs, partitionID)
			IDs2Names[partitionID] = partitionName
		}
		resp, err := t.mixCoord.ShowLoadPartitions(ctx, &querypb.ShowPartitionsRequest{
			Base: commonpbutil.UpdateMsgBase(
				t.Base,
				commonpbutil.WithMsgType(commonpb.MsgType_ShowCollections),
			),
			CollectionID: collectionID,
			PartitionIDs: partitionIDs,
		})
		if err = merr.CheckRPCCall(resp, err); err != nil {
			return err
		}

		t.result = &milvuspb.ShowPartitionsResponse{
			Status:               resp.Status,
			PartitionNames:       make([]string, 0, len(resp.PartitionIDs)),
			PartitionIDs:         make([]int64, 0, len(resp.PartitionIDs)),
			CreatedTimestamps:    make([]uint64, 0, len(resp.PartitionIDs)),
			CreatedUtcTimestamps: make([]uint64, 0, len(resp.PartitionIDs)),
			InMemoryPercentages:  make([]int64, 0, len(resp.PartitionIDs)),
		}

		for offset, id := range resp.PartitionIDs {
			partitionName, ok := IDs2Names[id]
			if !ok {
				mlog.Debug(ctx, "Failed to get partition id.", mlog.String("partitionName", partitionName),
					mlog.Int64("requestID", t.Base.MsgID), mlog.String("requestType", "showPartitions"))
				return merr.WrapErrParameterInvalidMsg("failed to show partitions")
			}
			partitionInfo, err := t.GetMetaCache().GetPartitionInfo(ctx, t.GetDbName(), collectionName, partitionName)
			if err != nil {
				mlog.Debug(ctx, "Failed to get partition id.", mlog.String("partitionName", partitionName),
					mlog.Int64("requestID", t.Base.MsgID), mlog.String("requestType", "showPartitions"))
				return err
			}
			t.result.PartitionIDs = append(t.result.PartitionIDs, id)
			t.result.PartitionNames = append(t.result.PartitionNames, partitionName)
			t.result.CreatedTimestamps = append(t.result.CreatedTimestamps, partitionInfo.CreatedTimestamp)
			t.result.CreatedUtcTimestamps = append(t.result.CreatedUtcTimestamps, partitionInfo.CreatedUtcTimestamp)
			t.result.InMemoryPercentages = append(t.result.InMemoryPercentages, resp.InMemoryPercentages[offset])
		}
	} else {
		t.result = respFromRootCoord
	}

	return nil
}

func (t *ShowPartitionsTask) PostExecute(ctx context.Context) error {
	return nil
}

const LoadPriorityName = "load_priority"

type LoadCollectionTask struct {
	baseTask
	Condition
	*milvuspb.LoadCollectionRequest
	ctx      context.Context
	mixCoord types.MixCoordClient
	result   *commonpb.Status

	collectionID UniqueID
}

func (t *LoadCollectionTask) TraceCtx() context.Context {
	return t.ctx
}

func (t *LoadCollectionTask) ID() UniqueID {
	return t.Base.MsgID
}

func (t *LoadCollectionTask) SetID(uid UniqueID) {
	t.Base.MsgID = uid
}

func (t *LoadCollectionTask) Name() string {
	return LoadCollectionTaskName
}

func (t *LoadCollectionTask) Type() commonpb.MsgType {
	return t.Base.MsgType
}

func (t *LoadCollectionTask) BeginTs() Timestamp {
	return t.Base.Timestamp
}

func (t *LoadCollectionTask) EndTs() Timestamp {
	return t.Base.Timestamp
}

func (t *LoadCollectionTask) SetTs(ts Timestamp) {
	t.Base.Timestamp = ts
}

func (t *LoadCollectionTask) OnEnqueue() error {
	if t.Base == nil {
		t.Base = commonpbutil.NewMsgBase()
	}
	t.Base.MsgType = commonpb.MsgType_LoadCollection
	t.Base.SourceID = paramtable.GetNodeID()
	return nil
}

func (t *LoadCollectionTask) PreExecute(ctx context.Context) error {
	mlog.Debug(ctx, "LoadCollectionTask PreExecute",
		mlog.String("role", typeutil.ProxyRole))

	collName := t.CollectionName

	if err := validateCollectionName(collName); err != nil {
		return err
	}

	return nil
}

func (t *LoadCollectionTask) GetLoadPriority() commonpb.LoadPriority {
	loadPriority := commonpb.LoadPriority_HIGH
	loadPriorityStr, ok := t.LoadParams[LoadPriorityName]
	if ok && loadPriorityStr == "low" {
		loadPriority = commonpb.LoadPriority_LOW
	}
	return loadPriority
}

func (t *LoadCollectionTask) Execute(ctx context.Context) (err error) {
	collID, err := t.GetMetaCache().GetCollectionID(ctx, t.GetDbName(), t.CollectionName)

	log := mlog.With(
		mlog.String("role", typeutil.ProxyRole),
		mlog.Int64("collectionID", collID))

	log.Debug(ctx, "LoadCollectionTask Execute")
	if err != nil {
		return err
	}

	t.collectionID = collID
	collSchema, err := t.GetMetaCache().GetCollectionSchema(ctx, t.GetDbName(), t.CollectionName)
	if err != nil {
		return err
	}
	if err := validateTextStorageV3Enabled(collSchema.CollectionSchema); err != nil {
		return err
	}
	// prepare load field list
	loadFields, err := collSchema.GetLoadFieldIDs(t.GetLoadFields(), t.GetSkipLoadDynamicField())
	if err != nil {
		return err
	}

	if err := typeutil.ValidateNoRawDataFrozenForLoad(collSchema.CollectionSchema); err != nil {
		return err
	}
	// check index
	indexResponse, err := t.mixCoord.DescribeIndex(ctx, &indexpb.DescribeIndexRequest{
		CollectionID: collID,
		IndexName:    "",
	})
	if err == nil {
		err = merr.Error(indexResponse.GetStatus())
	}
	if err != nil {
		if errors.Is(err, merr.ErrIndexNotFound) {
			err = merr.WrapErrIndexNotFoundForCollection(t.GetCollectionName())
		}
		return err
	}

	// not support multiple indexes on one field
	fieldIndexIDs := make(map[int64]int64)
	for _, index := range indexResponse.IndexInfos {
		fieldIndexIDs[index.FieldID] = index.IndexID
	}

	loadFieldsSet := typeutil.NewSet(loadFields...)
	unindexedVecFields := make([]string, 0)
	allFields := typeutil.GetAllFieldSchemas(collSchema.CollectionSchema)
	for _, field := range allFields {
		if typeutil.IsVectorType(field.GetDataType()) && loadFieldsSet.Contain(field.GetFieldID()) {
			if _, ok := fieldIndexIDs[field.GetFieldID()]; !ok {
				unindexedVecFields = append(unindexedVecFields, field.GetName())
			}
		}
	}

	if len(unindexedVecFields) != 0 {
		errMsg := fmt.Sprintf("there is no vector index on field: %v, please create index firstly", unindexedVecFields)
		log.Debug(ctx, errMsg)
		return merr.WrapErrParameterInvalidMsg("%s", errMsg)
	}
	request := &querypb.LoadCollectionRequest{
		Base: commonpbutil.UpdateMsgBase(
			t.Base,
			commonpbutil.WithMsgType(commonpb.MsgType_LoadCollection),
		),
		DbID:           0,
		CollectionID:   collID,
		Schema:         collSchema.CollectionSchema,
		ReplicaNumber:  t.ReplicaNumber,
		FieldIndexID:   fieldIndexIDs,
		Refresh:        t.Refresh,
		ResourceGroups: t.ResourceGroups,
		LoadFields:     loadFields,
		Priority:       t.GetLoadPriority(),
	}
	log.Info(ctx, "send LoadCollectionRequest to query coordinator",
		mlog.FieldSchema(request.Schema),
		mlog.Int32("priority", int32(request.GetPriority())))
	t.result, err = t.mixCoord.LoadCollection(ctx, request)
	if err != nil {
		return merr.Wrap(err, "call query coordinator LoadCollection")
	}
	if t.result == nil {
		return merr.CheckRPCCall(t.result, nil)
	}
	return nil
}

func (t *LoadCollectionTask) PostExecute(ctx context.Context) error {
	if t.result != nil && !merr.Ok(t.result) {
		return nil
	}

	collID, err := t.GetMetaCache().GetCollectionID(ctx, t.GetDbName(), t.CollectionName)
	mlog.Debug(ctx, "LoadCollectionTask PostExecute",
		mlog.String("role", typeutil.ProxyRole),
		mlog.Int64("collectionID", collID))
	if err != nil {
		return err
	}
	return nil
}

type ReleaseCollectionTask struct {
	baseTask
	Condition
	*milvuspb.ReleaseCollectionRequest
	ctx      context.Context
	mixCoord types.MixCoordClient
	result   *commonpb.Status

	collectionID UniqueID
}

func (t *ReleaseCollectionTask) TraceCtx() context.Context {
	return t.ctx
}

func (t *ReleaseCollectionTask) ID() UniqueID {
	return t.Base.MsgID
}

func (t *ReleaseCollectionTask) SetID(uid UniqueID) {
	t.Base.MsgID = uid
}

func (t *ReleaseCollectionTask) Name() string {
	return ReleaseCollectionTaskName
}

func (t *ReleaseCollectionTask) Type() commonpb.MsgType {
	return t.Base.MsgType
}

func (t *ReleaseCollectionTask) BeginTs() Timestamp {
	return t.Base.Timestamp
}

func (t *ReleaseCollectionTask) EndTs() Timestamp {
	return t.Base.Timestamp
}

func (t *ReleaseCollectionTask) SetTs(ts Timestamp) {
	t.Base.Timestamp = ts
}

func (t *ReleaseCollectionTask) OnEnqueue() error {
	if t.Base == nil {
		t.Base = commonpbutil.NewMsgBase()
	}
	t.Base.MsgType = commonpb.MsgType_ReleaseCollection
	t.Base.SourceID = paramtable.GetNodeID()
	return nil
}

func (t *ReleaseCollectionTask) PreExecute(ctx context.Context) error {
	collName := t.CollectionName

	if err := validateCollectionName(collName); err != nil {
		return err
	}

	return nil
}

func (t *ReleaseCollectionTask) Execute(ctx context.Context) (err error) {
	collID, err := t.GetMetaCache().GetCollectionID(ctx, t.GetDbName(), t.CollectionName)
	if err != nil {
		return err
	}
	t.collectionID = collID
	request := &querypb.ReleaseCollectionRequest{
		Base: commonpbutil.UpdateMsgBase(
			t.Base,
			commonpbutil.WithMsgType(commonpb.MsgType_ReleaseCollection),
		),
		DbID:         0,
		CollectionID: collID,
	}

	t.result, err = t.mixCoord.ReleaseCollection(ctx, request)
	if err = merr.CheckRPCCall(t.result, err); err != nil {
		return err
	}

	return nil
}

func (t *ReleaseCollectionTask) PostExecute(ctx context.Context) error {
	return nil
}

type LoadPartitionsTask struct {
	baseTask
	Condition
	*milvuspb.LoadPartitionsRequest
	ctx      context.Context
	mixCoord types.MixCoordClient
	result   *commonpb.Status

	collectionID UniqueID
}

func (t *LoadPartitionsTask) TraceCtx() context.Context {
	return t.ctx
}

func (t *LoadPartitionsTask) ID() UniqueID {
	return t.Base.MsgID
}

func (t *LoadPartitionsTask) SetID(uid UniqueID) {
	t.Base.MsgID = uid
}

func (t *LoadPartitionsTask) Name() string {
	return LoadPartitionTaskName
}

func (t *LoadPartitionsTask) Type() commonpb.MsgType {
	return t.Base.MsgType
}

func (t *LoadPartitionsTask) BeginTs() Timestamp {
	return t.Base.Timestamp
}

func (t *LoadPartitionsTask) EndTs() Timestamp {
	return t.Base.Timestamp
}

func (t *LoadPartitionsTask) SetTs(ts Timestamp) {
	t.Base.Timestamp = ts
}

func (t *LoadPartitionsTask) OnEnqueue() error {
	if t.Base == nil {
		t.Base = commonpbutil.NewMsgBase()
	}
	t.Base.MsgType = commonpb.MsgType_LoadPartitions
	t.Base.SourceID = paramtable.GetNodeID()
	return nil
}

func (t *LoadPartitionsTask) PreExecute(ctx context.Context) error {
	collName := t.CollectionName

	if err := validateCollectionName(collName); err != nil {
		return err
	}

	partitionKeyMode, err := isPartitionKeyMode(ctx, t.GetMetaCache(), t.GetDbName(), collName)
	if err != nil {
		return err
	}
	if partitionKeyMode {
		return merr.WrapErrParameterInvalidMsg("disable load partitions if partition key mode is used")
	}

	return nil
}

func (t *LoadPartitionsTask) GetLoadPriority() commonpb.LoadPriority {
	loadPriority := commonpb.LoadPriority_HIGH
	loadPriorityStr, ok := t.LoadParams[LoadPriorityName]
	if ok && loadPriorityStr == "low" {
		loadPriority = commonpb.LoadPriority_LOW
	}
	return loadPriority
}

func (t *LoadPartitionsTask) Execute(ctx context.Context) error {
	var partitionIDs []int64
	collID, err := t.GetMetaCache().GetCollectionID(ctx, t.GetDbName(), t.CollectionName)
	if err != nil {
		return err
	}
	t.collectionID = collID
	collSchema, err := t.GetMetaCache().GetCollectionSchema(ctx, t.GetDbName(), t.CollectionName)
	if err != nil {
		return err
	}
	if err := validateTextStorageV3Enabled(collSchema.CollectionSchema); err != nil {
		return err
	}
	// prepare load field list
	loadFields, err := collSchema.GetLoadFieldIDs(t.GetLoadFields(), t.GetSkipLoadDynamicField())
	if err != nil {
		return err
	}
	if err := typeutil.ValidateNoRawDataFrozenForLoad(collSchema.CollectionSchema); err != nil {
		return err
	}
	// check index
	indexResponse, err := t.mixCoord.DescribeIndex(ctx, &indexpb.DescribeIndexRequest{
		CollectionID: collID,
		IndexName:    "",
	})
	if err == nil {
		err = merr.Error(indexResponse.GetStatus())
	}
	if err != nil {
		if errors.Is(err, merr.ErrIndexNotFound) {
			err = merr.WrapErrIndexNotFoundForCollection(t.GetCollectionName())
		}
		return err
	}

	// not support multiple indexes on one field
	fieldIndexIDs := make(map[int64]int64)
	for _, index := range indexResponse.IndexInfos {
		fieldIndexIDs[index.FieldID] = index.IndexID
	}

	loadFieldsSet := typeutil.NewSet(loadFields...)
	unindexedVecFields := make([]string, 0)
	allFields := typeutil.GetAllFieldSchemas(collSchema.CollectionSchema)
	for _, field := range allFields {
		if typeutil.IsVectorType(field.GetDataType()) && loadFieldsSet.Contain(field.GetFieldID()) {
			if _, ok := fieldIndexIDs[field.GetFieldID()]; !ok {
				unindexedVecFields = append(unindexedVecFields, field.GetName())
			}
		}
	}

	if len(unindexedVecFields) != 0 {
		errMsg := fmt.Sprintf("there is no vector index on field: %v, please create index firstly", unindexedVecFields)
		mlog.Debug(ctx, errMsg)
		return merr.WrapErrParameterInvalidMsg("%s", errMsg)
	}

	for _, partitionName := range t.PartitionNames {
		partitionID, err := t.GetMetaCache().GetPartitionID(ctx, t.GetDbName(), t.CollectionName, partitionName)
		if err != nil {
			return err
		}
		partitionIDs = append(partitionIDs, partitionID)
	}
	if len(partitionIDs) == 0 {
		return merr.WrapErrParameterInvalidMsg("failed to load partition, due to no partition specified")
	}
	request := &querypb.LoadPartitionsRequest{
		Base: commonpbutil.UpdateMsgBase(
			t.Base,
			commonpbutil.WithMsgType(commonpb.MsgType_LoadPartitions),
		),
		DbID:           0,
		CollectionID:   collID,
		PartitionIDs:   partitionIDs,
		Schema:         collSchema.CollectionSchema,
		ReplicaNumber:  t.ReplicaNumber,
		FieldIndexID:   fieldIndexIDs,
		Refresh:        t.Refresh,
		ResourceGroups: t.ResourceGroups,
		LoadFields:     loadFields,
		Priority:       t.GetLoadPriority(),
	}
	mlog.Info(context.TODO(), "send LoadPartitionRequest to query coordinator",
		mlog.FieldSchema(request.Schema),
		mlog.Int32("priority", int32(request.GetPriority())))
	t.result, err = t.mixCoord.LoadPartitions(ctx, request)
	if err != nil {
		return err
	}
	if t.result == nil {
		return merr.CheckRPCCall(t.result, nil)
	}

	return nil
}

func (t *LoadPartitionsTask) PostExecute(ctx context.Context) error {
	return nil
}

type ReleasePartitionsTask struct {
	baseTask
	Condition
	*milvuspb.ReleasePartitionsRequest
	ctx      context.Context
	mixCoord types.MixCoordClient
	result   *commonpb.Status

	collectionID UniqueID
}

func (t *ReleasePartitionsTask) TraceCtx() context.Context {
	return t.ctx
}

func (t *ReleasePartitionsTask) ID() UniqueID {
	return t.Base.MsgID
}

func (t *ReleasePartitionsTask) SetID(uid UniqueID) {
	t.Base.MsgID = uid
}

func (t *ReleasePartitionsTask) Type() commonpb.MsgType {
	return t.Base.MsgType
}

func (t *ReleasePartitionsTask) Name() string {
	return ReleasePartitionTaskName
}

func (t *ReleasePartitionsTask) BeginTs() Timestamp {
	return t.Base.Timestamp
}

func (t *ReleasePartitionsTask) EndTs() Timestamp {
	return t.Base.Timestamp
}

func (t *ReleasePartitionsTask) SetTs(ts Timestamp) {
	t.Base.Timestamp = ts
}

func (t *ReleasePartitionsTask) OnEnqueue() error {
	if t.Base == nil {
		t.Base = commonpbutil.NewMsgBase()
	}
	t.Base.MsgType = commonpb.MsgType_ReleasePartitions
	t.Base.SourceID = paramtable.GetNodeID()
	return nil
}

func (t *ReleasePartitionsTask) PreExecute(ctx context.Context) error {
	collName := t.CollectionName

	if err := validateCollectionName(collName); err != nil {
		return err
	}

	partitionKeyMode, err := isPartitionKeyMode(ctx, t.GetMetaCache(), t.GetDbName(), collName)
	if err != nil {
		return err
	}
	if partitionKeyMode {
		return merr.WrapErrParameterInvalidMsg("disable release partitions if partition key mode is used")
	}

	return nil
}

func (t *ReleasePartitionsTask) Execute(ctx context.Context) (err error) {
	var partitionIDs []int64
	collID, err := t.GetMetaCache().GetCollectionID(ctx, t.GetDbName(), t.CollectionName)
	if err != nil {
		return err
	}
	t.collectionID = collID
	for _, partitionName := range t.PartitionNames {
		partitionID, err := t.GetMetaCache().GetPartitionID(ctx, t.GetDbName(), t.CollectionName, partitionName)
		if err != nil {
			return err
		}
		partitionIDs = append(partitionIDs, partitionID)
	}
	request := &querypb.ReleasePartitionsRequest{
		Base: commonpbutil.UpdateMsgBase(
			t.Base,
			commonpbutil.WithMsgType(commonpb.MsgType_ReleasePartitions),
		),
		DbID:         0,
		CollectionID: collID,
		PartitionIDs: partitionIDs,
	}
	t.result, err = t.mixCoord.ReleasePartitions(ctx, request)
	if err = merr.CheckRPCCall(t.result, err); err != nil {
		return err
	}
	return nil
}

func (t *ReleasePartitionsTask) PostExecute(ctx context.Context) error {
	return nil
}

type CreateResourceGroupTask struct {
	baseTask
	Condition
	*milvuspb.CreateResourceGroupRequest
	ctx      context.Context
	mixCoord types.MixCoordClient
	result   *commonpb.Status
}

func (t *CreateResourceGroupTask) TraceCtx() context.Context {
	return t.ctx
}

func (t *CreateResourceGroupTask) ID() UniqueID {
	return t.Base.MsgID
}

func (t *CreateResourceGroupTask) SetID(uid UniqueID) {
	t.Base.MsgID = uid
}

func (t *CreateResourceGroupTask) Name() string {
	return CreateResourceGroupTaskName
}

func (t *CreateResourceGroupTask) Type() commonpb.MsgType {
	return t.Base.MsgType
}

func (t *CreateResourceGroupTask) BeginTs() Timestamp {
	return t.Base.Timestamp
}

func (t *CreateResourceGroupTask) EndTs() Timestamp {
	return t.Base.Timestamp
}

func (t *CreateResourceGroupTask) SetTs(ts Timestamp) {
	t.Base.Timestamp = ts
}

func (t *CreateResourceGroupTask) OnEnqueue() error {
	if t.Base == nil {
		t.Base = commonpbutil.NewMsgBase()
	}
	t.Base.MsgType = commonpb.MsgType_CreateResourceGroup
	t.Base.SourceID = paramtable.GetNodeID()
	return nil
}

func (t *CreateResourceGroupTask) PreExecute(ctx context.Context) error {
	return nil
}

func (t *CreateResourceGroupTask) Execute(ctx context.Context) error {
	var err error
	t.result, err = t.mixCoord.CreateResourceGroup(ctx, t.CreateResourceGroupRequest)
	return merr.CheckRPCCall(t.result, err)
}

func (t *CreateResourceGroupTask) PostExecute(ctx context.Context) error {
	return nil
}

type UpdateResourceGroupsTask struct {
	baseTask
	Condition
	*milvuspb.UpdateResourceGroupsRequest
	ctx      context.Context
	mixCoord types.MixCoordClient
	result   *commonpb.Status
}

func (t *UpdateResourceGroupsTask) TraceCtx() context.Context {
	return t.ctx
}

func (t *UpdateResourceGroupsTask) ID() UniqueID {
	return t.Base.MsgID
}

func (t *UpdateResourceGroupsTask) SetID(uid UniqueID) {
	t.Base.MsgID = uid
}

func (t *UpdateResourceGroupsTask) Name() string {
	return UpdateResourceGroupsTaskName
}

func (t *UpdateResourceGroupsTask) Type() commonpb.MsgType {
	return t.Base.MsgType
}

func (t *UpdateResourceGroupsTask) BeginTs() Timestamp {
	return t.Base.Timestamp
}

func (t *UpdateResourceGroupsTask) EndTs() Timestamp {
	return t.Base.Timestamp
}

func (t *UpdateResourceGroupsTask) SetTs(ts Timestamp) {
	t.Base.Timestamp = ts
}

func (t *UpdateResourceGroupsTask) OnEnqueue() error {
	if t.Base == nil {
		t.Base = commonpbutil.NewMsgBase()
	}
	t.Base.MsgType = commonpb.MsgType_UpdateResourceGroups
	t.Base.SourceID = paramtable.GetNodeID()
	return nil
}

func (t *UpdateResourceGroupsTask) PreExecute(ctx context.Context) error {
	return nil
}

func (t *UpdateResourceGroupsTask) Execute(ctx context.Context) error {
	var err error
	t.result, err = t.mixCoord.UpdateResourceGroups(ctx, &querypb.UpdateResourceGroupsRequest{
		Base:           t.GetBase(),
		ResourceGroups: t.GetResourceGroups(),
	})
	return merr.CheckRPCCall(t.result, err)
}

func (t *UpdateResourceGroupsTask) PostExecute(ctx context.Context) error {
	return nil
}

type DropResourceGroupTask struct {
	baseTask
	Condition
	*milvuspb.DropResourceGroupRequest
	ctx      context.Context
	mixCoord types.MixCoordClient
	result   *commonpb.Status
}

func (t *DropResourceGroupTask) TraceCtx() context.Context {
	return t.ctx
}

func (t *DropResourceGroupTask) ID() UniqueID {
	return t.Base.MsgID
}

func (t *DropResourceGroupTask) SetID(uid UniqueID) {
	t.Base.MsgID = uid
}

func (t *DropResourceGroupTask) Name() string {
	return DropResourceGroupTaskName
}

func (t *DropResourceGroupTask) Type() commonpb.MsgType {
	return t.Base.MsgType
}

func (t *DropResourceGroupTask) BeginTs() Timestamp {
	return t.Base.Timestamp
}

func (t *DropResourceGroupTask) EndTs() Timestamp {
	return t.Base.Timestamp
}

func (t *DropResourceGroupTask) SetTs(ts Timestamp) {
	t.Base.Timestamp = ts
}

func (t *DropResourceGroupTask) OnEnqueue() error {
	if t.Base == nil {
		t.Base = commonpbutil.NewMsgBase()
	}
	t.Base.MsgType = commonpb.MsgType_DropResourceGroup
	t.Base.SourceID = paramtable.GetNodeID()
	return nil
}

func (t *DropResourceGroupTask) PreExecute(ctx context.Context) error {
	return nil
}

func (t *DropResourceGroupTask) Execute(ctx context.Context) error {
	var err error
	t.result, err = t.mixCoord.DropResourceGroup(ctx, t.DropResourceGroupRequest)
	return merr.CheckRPCCall(t.result, err)
}

func (t *DropResourceGroupTask) PostExecute(ctx context.Context) error {
	return nil
}

type DescribeResourceGroupTask struct {
	baseTask
	Condition
	*milvuspb.DescribeResourceGroupRequest
	ctx      context.Context
	mixCoord types.MixCoordClient
	result   *milvuspb.DescribeResourceGroupResponse
}

func (t *DescribeResourceGroupTask) TraceCtx() context.Context {
	return t.ctx
}

func (t *DescribeResourceGroupTask) ID() UniqueID {
	return t.Base.MsgID
}

func (t *DescribeResourceGroupTask) SetID(uid UniqueID) {
	t.Base.MsgID = uid
}

func (t *DescribeResourceGroupTask) Name() string {
	return DescribeResourceGroupTaskName
}

func (t *DescribeResourceGroupTask) Type() commonpb.MsgType {
	return t.Base.MsgType
}

func (t *DescribeResourceGroupTask) BeginTs() Timestamp {
	return t.Base.Timestamp
}

func (t *DescribeResourceGroupTask) EndTs() Timestamp {
	return t.Base.Timestamp
}

func (t *DescribeResourceGroupTask) SetTs(ts Timestamp) {
	t.Base.Timestamp = ts
}

func (t *DescribeResourceGroupTask) OnEnqueue() error {
	if t.Base == nil {
		t.Base = commonpbutil.NewMsgBase()
	}
	t.Base.MsgType = commonpb.MsgType_DescribeResourceGroup
	t.Base.SourceID = paramtable.GetNodeID()
	return nil
}

func (t *DescribeResourceGroupTask) PreExecute(ctx context.Context) error {
	return nil
}

func (t *DescribeResourceGroupTask) Execute(ctx context.Context) error {
	var err error
	resp, err := t.mixCoord.DescribeResourceGroup(ctx, &querypb.DescribeResourceGroupRequest{
		ResourceGroup: t.ResourceGroup,
	})
	if err != nil {
		return err
	}

	getCollectionName := func(collections map[int64]int32) (map[string]int32, error) {
		ret := make(map[string]int32)
		for key, value := range collections {
			name, err := t.GetMetaCache().GetCollectionName(ctx, "", key)
			if err != nil {
				mlog.Warn(ctx, "failed to get collection name",
					mlog.Int64("collectionID", key),
					mlog.Err(err))

				// if collection has been dropped, skip it
				if errors.Is(err, merr.ErrCollectionNotFound) {
					continue
				}
				return nil, err
			}
			ret[name] = value
		}
		return ret, nil
	}

	if resp.GetStatus().GetErrorCode() == commonpb.ErrorCode_Success {
		rgInfo := resp.GetResourceGroup()

		numLoadedReplica, err := getCollectionName(rgInfo.NumLoadedReplica)
		if err != nil {
			return err
		}
		numOutgoingNode, err := getCollectionName(rgInfo.NumOutgoingNode)
		if err != nil {
			return err
		}
		numIncomingNode, err := getCollectionName(rgInfo.NumIncomingNode)
		if err != nil {
			return err
		}

		t.result = &milvuspb.DescribeResourceGroupResponse{
			Status: resp.Status,
			ResourceGroup: &milvuspb.ResourceGroup{
				Name:             rgInfo.GetName(),
				Capacity:         rgInfo.GetCapacity(),
				NumAvailableNode: rgInfo.NumAvailableNode,
				NumLoadedReplica: numLoadedReplica,
				NumOutgoingNode:  numOutgoingNode,
				NumIncomingNode:  numIncomingNode,
				Config:           rgInfo.Config,
				Nodes:            rgInfo.Nodes,
			},
		}
	} else {
		t.result = &milvuspb.DescribeResourceGroupResponse{
			Status: resp.Status,
		}
	}

	return nil
}

func (t *DescribeResourceGroupTask) PostExecute(ctx context.Context) error {
	return nil
}

type TransferNodeTask struct {
	baseTask
	Condition
	*milvuspb.TransferNodeRequest
	ctx      context.Context
	mixCoord types.MixCoordClient
	result   *commonpb.Status
}

func (t *TransferNodeTask) TraceCtx() context.Context {
	return t.ctx
}

func (t *TransferNodeTask) ID() UniqueID {
	return t.Base.MsgID
}

func (t *TransferNodeTask) SetID(uid UniqueID) {
	t.Base.MsgID = uid
}

func (t *TransferNodeTask) Name() string {
	return TransferNodeTaskName
}

func (t *TransferNodeTask) Type() commonpb.MsgType {
	return t.Base.MsgType
}

func (t *TransferNodeTask) BeginTs() Timestamp {
	return t.Base.Timestamp
}

func (t *TransferNodeTask) EndTs() Timestamp {
	return t.Base.Timestamp
}

func (t *TransferNodeTask) SetTs(ts Timestamp) {
	t.Base.Timestamp = ts
}

func (t *TransferNodeTask) OnEnqueue() error {
	if t.Base == nil {
		t.Base = commonpbutil.NewMsgBase()
	}
	t.Base.MsgType = commonpb.MsgType_TransferNode
	t.Base.SourceID = paramtable.GetNodeID()
	return nil
}

func (t *TransferNodeTask) PreExecute(ctx context.Context) error {
	return nil
}

func (t *TransferNodeTask) Execute(ctx context.Context) error {
	var err error
	t.result, err = t.mixCoord.TransferNode(ctx, t.TransferNodeRequest)
	return merr.CheckRPCCall(t.result, err)
}

func (t *TransferNodeTask) PostExecute(ctx context.Context) error {
	return nil
}

type TransferReplicaTask struct {
	baseTask
	Condition
	*milvuspb.TransferReplicaRequest
	ctx      context.Context
	mixCoord types.MixCoordClient
	result   *commonpb.Status
}

func (t *TransferReplicaTask) TraceCtx() context.Context {
	return t.ctx
}

func (t *TransferReplicaTask) ID() UniqueID {
	return t.Base.MsgID
}

func (t *TransferReplicaTask) SetID(uid UniqueID) {
	t.Base.MsgID = uid
}

func (t *TransferReplicaTask) Name() string {
	return TransferReplicaTaskName
}

func (t *TransferReplicaTask) Type() commonpb.MsgType {
	return t.Base.MsgType
}

func (t *TransferReplicaTask) BeginTs() Timestamp {
	return t.Base.Timestamp
}

func (t *TransferReplicaTask) EndTs() Timestamp {
	return t.Base.Timestamp
}

func (t *TransferReplicaTask) SetTs(ts Timestamp) {
	t.Base.Timestamp = ts
}

func (t *TransferReplicaTask) OnEnqueue() error {
	if t.Base == nil {
		t.Base = commonpbutil.NewMsgBase()
	}
	t.Base.MsgType = commonpb.MsgType_TransferReplica
	t.Base.SourceID = paramtable.GetNodeID()
	return nil
}

func (t *TransferReplicaTask) PreExecute(ctx context.Context) error {
	return nil
}

func (t *TransferReplicaTask) Execute(ctx context.Context) error {
	var err error
	collID, err := t.GetMetaCache().GetCollectionID(ctx, t.GetDbName(), t.CollectionName)
	if err != nil {
		return err
	}
	t.result, err = t.mixCoord.TransferReplica(ctx, &querypb.TransferReplicaRequest{
		SourceResourceGroup: t.SourceResourceGroup,
		TargetResourceGroup: t.TargetResourceGroup,
		CollectionID:        collID,
		NumReplica:          t.NumReplica,
	})
	return merr.CheckRPCCall(t.result, err)
}

func (t *TransferReplicaTask) PostExecute(ctx context.Context) error {
	return nil
}

type ListResourceGroupsTask struct {
	baseTask
	Condition
	*milvuspb.ListResourceGroupsRequest
	ctx      context.Context
	mixCoord types.MixCoordClient
	result   *milvuspb.ListResourceGroupsResponse
}

func (t *ListResourceGroupsTask) TraceCtx() context.Context {
	return t.ctx
}

func (t *ListResourceGroupsTask) ID() UniqueID {
	return t.Base.MsgID
}

func (t *ListResourceGroupsTask) SetID(uid UniqueID) {
	t.Base.MsgID = uid
}

func (t *ListResourceGroupsTask) Name() string {
	return ListResourceGroupsTaskName
}

func (t *ListResourceGroupsTask) Type() commonpb.MsgType {
	return t.Base.MsgType
}

func (t *ListResourceGroupsTask) BeginTs() Timestamp {
	return t.Base.Timestamp
}

func (t *ListResourceGroupsTask) EndTs() Timestamp {
	return t.Base.Timestamp
}

func (t *ListResourceGroupsTask) SetTs(ts Timestamp) {
	t.Base.Timestamp = ts
}

func (t *ListResourceGroupsTask) OnEnqueue() error {
	if t.Base == nil {
		t.Base = commonpbutil.NewMsgBase()
	}
	t.Base.MsgType = commonpb.MsgType_ListResourceGroups
	t.Base.SourceID = paramtable.GetNodeID()
	return nil
}

func (t *ListResourceGroupsTask) PreExecute(ctx context.Context) error {
	return nil
}

func (t *ListResourceGroupsTask) Execute(ctx context.Context) error {
	var err error
	t.result, err = t.mixCoord.ListResourceGroups(ctx, t.ListResourceGroupsRequest)
	return merr.CheckRPCCall(t.result, err)
}

func (t *ListResourceGroupsTask) PostExecute(ctx context.Context) error {
	return nil
}

type RunAnalyzerTask struct {
	baseTask
	Condition
	*milvuspb.RunAnalyzerRequest
	ctx          context.Context
	collectionID typeutil.UniqueID
	fieldID      typeutil.UniqueID
	dbName       string
	lb           shardclient.LBPolicy

	result *milvuspb.RunAnalyzerResponse
}

func (t *RunAnalyzerTask) TraceCtx() context.Context {
	return t.ctx
}

func (t *RunAnalyzerTask) ID() UniqueID {
	return t.Base.MsgID
}

func (t *RunAnalyzerTask) SetID(uid UniqueID) {
	t.Base.MsgID = uid
}

func (t *RunAnalyzerTask) Name() string {
	return RunAnalyzerTaskName
}

func (t *RunAnalyzerTask) Type() commonpb.MsgType {
	return t.Base.MsgType
}

func (t *RunAnalyzerTask) BeginTs() Timestamp {
	return t.Base.Timestamp
}

func (t *RunAnalyzerTask) EndTs() Timestamp {
	return t.Base.Timestamp
}

func (t *RunAnalyzerTask) SetTs(ts Timestamp) {
	t.Base.Timestamp = ts
}

func (t *RunAnalyzerTask) OnEnqueue() error {
	if t.Base == nil {
		t.Base = commonpbutil.NewMsgBase()
	}
	t.Base.MsgType = commonpb.MsgType_RunAnalyzer
	t.Base.SourceID = paramtable.GetNodeID()
	return nil
}

func (t *RunAnalyzerTask) PreExecute(ctx context.Context) error {
	t.dbName = t.GetDbName()

	collID, err := t.GetMetaCache().GetCollectionID(ctx, t.dbName, t.GetCollectionName())
	if err != nil { // err is not nil if collection not exists
		return err
	}

	t.collectionID = collID

	schema, err := t.GetMetaCache().GetCollectionSchema(ctx, t.dbName, t.GetCollectionName())
	if err != nil { // err is not nil if collection not exists
		return err
	}

	fieldId, ok := schema.MapFieldID(t.GetFieldName())
	if !ok {
		return merr.WrapErrAsInputError(merr.WrapErrFieldNotFound(t.GetFieldName()))
	}

	t.fieldID = fieldId
	t.result = &milvuspb.RunAnalyzerResponse{}
	return nil
}

func (t *RunAnalyzerTask) runAnalyzerOnShardleader(ctx context.Context, nodeID int64, qn types.QueryNodeClient, channel string) error {
	resp, err := qn.RunAnalyzer(ctx, &querypb.RunAnalyzerRequest{
		Channel:       channel,
		FieldId:       t.fieldID,
		AnalyzerNames: t.GetAnalyzerNames(),
		Placeholder:   t.GetPlaceholder(),
		WithDetail:    t.GetWithDetail(),
		WithHash:      t.GetWithHash(),
	})
	if err != nil {
		return err
	}

	if err := merr.Error(resp.GetStatus()); err != nil {
		return err
	}
	t.result = resp
	return nil
}

func (t *RunAnalyzerTask) Execute(ctx context.Context) error {
	err := t.lb.ExecuteOneChannel(ctx, shardclient.CollectionWorkLoad{
		OverloadRetryable: true,
		Db:                t.dbName,
		CollectionName:    t.GetCollectionName(),
		CollectionID:      t.collectionID,
		Nq:                int64(len(t.GetPlaceholder())),
		Exec:              t.runAnalyzerOnShardleader,
	})

	return err
}

func (t *RunAnalyzerTask) PostExecute(ctx context.Context) error {
	return nil
}

// UseInternalMetadata is selected only by the trusted Proxy provider. The provider
// must authorize the resolved result before it is returned to a user.
func (t *DescribeCollectionTask) UseInternalMetadata() { t.internalMetadata = true }
