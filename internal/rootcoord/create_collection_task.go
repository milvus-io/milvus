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

package rootcoord

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/coordinator/snmanager"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/json"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer"
	"github.com/milvus-io/milvus/internal/util/function/validator"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/internal/util/schemautil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	util "github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec/specutil"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timestamptz"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type createCollectionTask struct {
	*Core
	Req             *milvuspb.CreateCollectionRequest
	header          *message.CreateCollectionMessageHeader
	body            *message.CreateCollectionRequest
	preserveFieldID bool
	// Set only for a snapshot stored by this cluster, never from request properties.
	restoreAnalyzerDefinitions bool
	// Only PrepareRestoreCollection sets fromSnapshot. CreateCollection can
	// preserve field IDs but still has to validate a newly supplied schema.
	fromSnapshot        bool
	verifiedMilvusTable bool
	// A legacy retry can match the source before new dictionary roots are applied.
	newMilvusTablePathErr error

	// heldFileResourceIds tracks file resources whose refCnt was incremented
	// during validation, to be released if the task fails before Broadcast.
	heldFileResourceIds []int64
}

// releaseFileResources decrements refCnt for file resources that were
// incremented during validation. Called when the task fails before Broadcast.
func (t *createCollectionTask) releaseFileResources() {
	if len(t.heldFileResourceIds) > 0 {
		if t.fromSnapshot {
			rollbackAlterCollectionFileResourceRefs(t.ctx, t.meta, t.header.CollectionId, t.heldFileResourceIds)
		} else {
			t.meta.DecFileResourceRefCnt(t.heldFileResourceIds)
		}
		t.heldFileResourceIds = nil
	}
}

func (t *createCollectionTask) validate(ctx context.Context) error {
	if t.Req == nil {
		return merr.WrapErrServiceInternalMsg("empty requests")
	}
	Params := paramtable.Get()

	// 1. check shard number
	shardsNum := t.Req.GetShardsNum()
	var cfgMaxShardNum int32
	if Params.CommonCfg.PreCreatedTopicEnabled.GetAsBool() {
		cfgMaxShardNum = int32(len(Params.CommonCfg.TopicNames.GetAsStrings()))
	} else {
		cfgMaxShardNum = Params.RootCoordCfg.DmlChannelNum.GetAsInt32()
	}
	if shardsNum > cfgMaxShardNum {
		return merr.WrapErrParameterInvalidMsg("shard num (%d) exceeds max configuration (%d)", shardsNum, cfgMaxShardNum)
	}

	cfgShardLimit := Params.ProxyCfg.MaxShardNum.GetAsInt32()
	if shardsNum > cfgShardLimit {
		return merr.WrapErrParameterInvalidMsg("shard num (%d) exceeds system limit (%d)", shardsNum, cfgShardLimit)
	}

	// 2. check db-collection capacity
	dbCollectionCount, totalCollections, dbExists := t.meta.GetAvailableCollectionCount(ctx, t.header.DbId)
	if err := t.checkMaxCollectionsPerDB(ctx, dbCollectionCount, dbExists); err != nil {
		return err
	}

	// 3. check total collection number
	maxCollectionNum := Params.QuotaConfig.MaxCollectionNum.GetAsInt()
	if totalCollections >= maxCollectionNum {
		mlog.Warn(ctx, "unable to create collection because the number of collection has reached the limit", mlog.Int("max_collection_num", maxCollectionNum))
		return merr.WrapErrCollectionNumLimitExceeded(t.Req.GetDbName(), maxCollectionNum)
	}

	// 4. check collection * shard * partition
	var newPartNum int64 = 1
	if t.Req.GetNumPartitions() > 0 {
		newPartNum = t.Req.GetNumPartitions()
	}
	return checkGeneralCapacity(ctx, 1, newPartNum, t.Req.GetShardsNum(), t.Core)
}

// checkMaxCollectionsPerDB DB properties take precedence over quota configurations for max collections.
func (t *createCollectionTask) checkMaxCollectionsPerDB(ctx context.Context, dbCollectionCount int, dbExists bool) error {
	Params := paramtable.Get()

	if !dbExists {
		mlog.Warn(ctx, "can not found DB ID", mlog.String("collection", t.Req.GetCollectionName()), mlog.String("dbName", t.Req.GetDbName()))
		return merr.WrapErrDatabaseNotFound(t.Req.GetDbName(), "failed to create collection")
	}

	db, err := t.meta.GetDatabaseByName(ctx, t.Req.GetDbName(), typeutil.MaxTimestamp)
	if err != nil {
		mlog.Warn(ctx, "can not found DB ID", mlog.String("collection", t.Req.GetCollectionName()), mlog.String("dbName", t.Req.GetDbName()))
		return merr.WrapErrDatabaseNotFound(t.Req.GetDbName(), "failed to create collection")
	}

	check := func(maxColNumPerDB int) error {
		if dbCollectionCount >= maxColNumPerDB {
			mlog.Warn(ctx, "unable to create collection because the number of collection has reached the limit in DB", mlog.Int("maxCollectionNumPerDB", maxColNumPerDB))
			return merr.WrapErrCollectionNumLimitExceeded(t.Req.GetDbName(), maxColNumPerDB)
		}
		return nil
	}

	maxColNumPerDBStr := db.GetProperty(common.DatabaseMaxCollectionsKey)
	if maxColNumPerDBStr != "" {
		maxColNumPerDB, err := strconv.Atoi(maxColNumPerDBStr)
		if err != nil {
			mlog.Warn(ctx, "parse value of property fail", mlog.String("key", common.DatabaseMaxCollectionsKey),
				mlog.String("value", maxColNumPerDBStr), mlog.Err(err))
			return merr.WrapErrServiceInternalMsg("parse value of property fail, key:%s, value:%s", common.DatabaseMaxCollectionsKey, maxColNumPerDBStr)
		}
		return check(maxColNumPerDB)
	}

	maxColNumPerDB := Params.QuotaConfig.MaxCollectionNumPerDB.GetAsInt()
	return check(maxColNumPerDB)
}

func checkGeometryDefaultValue(value *schemapb.ValueField, stored bool) error {
	// Older versions could persist malformed WKT. Backfill reports it
	// when a segment actually needs the stored default.
	if _, isText := value.GetData().(*schemapb.ValueField_StringData); stored && isText {
		return nil
	}
	if _, err := common.ConvertWKTToWKB(value.GetStringData()); err != nil {
		mlog.Warn(context.TODO(), "invalid default value for geometry field", mlog.Err(err))
		return merr.WrapErrParameterInvalidMsg("invalid default value for geometry field")
	}

	return nil
}

func hasSystemFields(schema *schemapb.CollectionSchema, systemFields []string) bool {
	for _, f := range schema.GetFields() {
		if funcutil.SliceContain(systemFields, f.GetName()) {
			return true
		}
	}
	return false
}

func (t *createCollectionTask) validateSchema(ctx context.Context, schema *schemapb.CollectionSchema) error {
	mlog.With(mlog.String("CollectionName", t.Req.CollectionName))
	if t.Req.GetCollectionName() != schema.GetName() {
		mlog.Error(ctx, "collection name not matches schema name", mlog.String("SchemaName", schema.Name))
		msg := fmt.Sprintf("collection name = %s, schema.Name=%s", t.Req.GetCollectionName(), schema.Name)
		return merr.WrapErrParameterInvalid("collection name matches schema name", "don't match", msg)
	}

	if err := validateFieldSchemas(schema.GetFields(), t.fromSnapshot, t.verifiedMilvusTable); err != nil {
		return err
	}

	// The Proxy rejects this earlier so the client gets the error first; RootCoord
	// decides, so the gate holds even when proxies carry different configs.
	if !typeutil.HasVectorField(schema) && !Params.CommonCfg.EnableCollectionWithoutVector.GetAsBool() {
		return merr.WrapErrParameterInvalidMsg("schema does not contain vector field")
	}

	// Validate default
	if err := timestamptz.CheckAndRewriteTimestampTzDefaultValue(schema); err != nil {
		return err
	}

	if t.fromSnapshot {
		if err := validateRestoredStructSubFieldOriginMarkers(schema.GetStructArrayFields()); err != nil {
			return err
		}
	} else {
		if err := rejectStructSubFieldOriginMarkers(schema.GetStructArrayFields()); err != nil {
			return err
		}
	}
	if err := schemautil.ValidateStructSubFieldsTextMatchMarker(schema.GetStructArrayFields()); err != nil {
		return err
	}
	if !t.fromSnapshot && !t.preserveFieldID {
		if err := schemautil.ValidateStructSubFieldsTextMatch(schema.GetStructArrayFields()); err != nil {
			return err
		}
		schemautil.MarkStructSubFieldsTextMatch(schema.GetStructArrayFields())
	}
	if err := checkStructArrayFieldSchema(schema.GetStructArrayFields()); err != nil {
		return err
	}

	// Note: this call mutates schema (sets nullable=true on every user field).
	// See NormalizeAndValidateExternalCollectionSchema for the rationale.
	if err := typeutil.NormalizeAndValidateExternalCollectionSchema(schema); err != nil {
		return err
	}
	if err := typeutil.ValidateTextRequiresStorageV3(schema, Params.CommonCfg.UseLoonFFI.GetAsBool()); err != nil {
		return merr.WrapErrParameterInvalidMsg("%s", err.Error())
	}

	// For external collections, validate the source URL scheme allowlist and
	// the JSON spec structure (extfs allowlist + format whitelist) at the
	// RootCoord side as well — defense in depth in case a request bypasses
	// proxy-side validation.
	// Skip validation for empty ExternalSource — IsExternalCollection allows
	// it (external fields without a concrete source), so the validator must
	// too. When a source is eventually supplied via alter/refresh, validation
	// runs there.
	if typeutil.IsExternalCollection(schema) && schema.GetExternalSource() != "" {
		if err := externalspec.ValidateSourceAndSpec(schema.GetExternalSource(), schema.GetExternalSpec(), paramtable.Get().CommonCfg.CredentialBrokerPolicy()); err != nil {
			return err
		}
	}

	if hasSystemFields(schema, []string{RowIDFieldName, TimeStampFieldName, MetaFieldName}) {
		mlog.Error(ctx, "schema contains system field",
			mlog.String("RowIDFieldName", RowIDFieldName),
			mlog.String("TimeStampFieldName", TimeStampFieldName),
			mlog.String("MetaFieldName", MetaFieldName))
		msg := fmt.Sprintf("schema contains system field: %s, %s, %s", RowIDFieldName, TimeStampFieldName, MetaFieldName)
		return merr.WrapErrParameterInvalid("schema don't contains system field", "contains", msg)
	}

	if err := validateStructArrayFieldDataType(schema.GetStructArrayFields()); err != nil {
		return err
	}

	return validateFieldDataType(schema.GetFields())
}

func (t *createCollectionTask) admitCollectionAnalyzers(ctx context.Context, schema *schemapb.CollectionSchema) error {
	if t.newMilvusTablePathErr != nil {
		return t.newMilvusTablePathErr
	}
	var fileResourceIds []int64
	var err error
	if t.restoreAnalyzerDefinitions {
		previous := &model.Collection{
			Fields:            schema.GetFields(),
			StructArrayFields: model.UnmarshalStructArrayFieldModels(schema.GetStructArrayFields()),
			Functions:         model.UnmarshalFunctionModels(schema.GetFunctions()),
			FileResourceIds:   schema.GetFileResourceIds(),
		}
		fileResourceIds, err = t.rebuildSchemaAnalyzers(ctx, previous, schema)
	} else {
		fileResourceIds, err = t.validateSchemaAnalyzerFileResources(ctx, schema, t.fromSnapshot)
	}
	if err != nil {
		return err
	}
	schema.FileResourceIds = fileResourceIds

	if len(schema.FileResourceIds) > 0 {
		// Bind file resources to collection lifecycle: refCnt++ now, refCnt-- on
		// drop. Under ddLock, atomic with RemoveFileResource. See #48612.
		if t.fromSnapshot {
			err = reserveAlterCollectionFileResourceRefs(t.meta, t.header.CollectionId, schema.FileResourceIds)
		} else {
			err = reserveFileResourceRefs(t.meta, schema.FileResourceIds)
		}
		if err != nil {
			return err
		}
		t.heldFileResourceIds = schema.FileResourceIds
	}

	return nil
}

func (c *Core) validateSchemaAnalyzerFileResources(ctx context.Context, schema *schemapb.CollectionSchema, fromSnapshot bool) ([]int64, error) {
	analyzerInfos, err := collectAnalyzerInfos(schema, fromSnapshot)
	if err != nil {
		return nil, err
	}
	return c.validateAnalyzerInfos(ctx, analyzerInfos, nil, nil)
}

func (c *Core) validateAnalyzerInfos(ctx context.Context, changed, retained []*querypb.AnalyzerInfo, bindings []*internalpb.FileResourceInfo) ([]int64, error) {
	if len(changed)+len(retained) == 0 {
		return nil, nil
	}

	infos := make([]*streamingpb.StreamingAnalyzerInfo, 0, len(changed)+len(retained))
	appendInfos := func(group []*querypb.AnalyzerInfo, admitted bool) {
		for _, info := range group {
			infos = append(infos, &streamingpb.StreamingAnalyzerInfo{
				Params: info.GetParams(), Field: info.GetField(), Name: info.GetName(), PreviouslyAdmitted: admitted,
			})
		}
	}
	appendInfos(changed, false)
	appendInfos(retained, true)
	resp, err := streaming.WAL().AnalyzerClient().ValidateAnalyzer(ctx, &streamingpb.StreamingNodeValidateAnalyzerRequest{
		AnalyzerInfos: infos, AdmittedResources: bindings,
	})
	if err != nil {
		return nil, err
	}

	return resp.GetResourceIds(), nil
}

func (t *createCollectionTask) assignFieldAndFunctionID(schema *schemapb.CollectionSchema) error {
	idx := 0
	for _, field := range schema.GetFields() {
		field.FieldID = int64(idx + StartOfUserFieldID)
		idx++
	}

	for _, structArrayField := range schema.GetStructArrayFields() {
		structArrayField.FieldID = int64(idx + StartOfUserFieldID)
		idx++

		for _, field := range structArrayField.GetFields() {
			field.FieldID = int64(idx + StartOfUserFieldID)
			idx++
		}
	}

	return assignFunctionIDsFromFieldNames(schema)
}

// assignFunctionIDsFromFieldNames resolves function input/output field IDs
// after target field IDs have been assigned.
func assignFunctionIDsFromFieldNames(schema *schemapb.CollectionSchema) error {
	name2id := map[string]int64{}
	for _, field := range schema.GetFields() {
		name2id[field.GetName()] = field.GetFieldID()
	}
	for _, structArrayField := range schema.GetStructArrayFields() {
		for _, field := range structArrayField.GetFields() {
			name2id[field.GetName()] = field.GetFieldID()
		}
	}

	for fidx, function := range schema.GetFunctions() {
		function.InputFieldIds = make([]int64, len(function.InputFieldNames))
		function.Id = int64(fidx) + StartOfUserFunctionID
		for idx, name := range function.InputFieldNames {
			fieldId, ok := name2id[name]
			if !ok {
				return merr.WrapErrParameterInvalidMsg("input field %s of function %s not found", name, function.GetName())
			}
			function.InputFieldIds[idx] = fieldId
		}

		function.OutputFieldIds = make([]int64, len(function.OutputFieldNames))
		for idx, name := range function.OutputFieldNames {
			fieldId, ok := name2id[name]
			if !ok {
				return merr.WrapErrParameterInvalidMsg("output field %s of function %s not found", name, function.GetName())
			}
			function.OutputFieldIds[idx] = fieldId
		}
	}

	return nil
}

func (t *createCollectionTask) appendDynamicField(ctx context.Context, schema *schemapb.CollectionSchema) {
	if schema.EnableDynamicField {
		schema.Fields = append(schema.Fields, &schemapb.FieldSchema{
			Name:        MetaFieldName,
			Description: "dynamic schema",
			DataType:    schemapb.DataType_JSON,
			IsDynamic:   true,
			Nullable:    true,
			DefaultValue: &schemapb.ValueField{
				Data: &schemapb.ValueField_BytesData{
					BytesData: []byte("{}"),
				},
			},
		})
		if typeutil.NewStorageColumnResolver(schema).IsMilvusTable() {
			schema.Fields[len(schema.Fields)-1].ExternalField = MetaFieldName
		}
		mlog.Info(ctx, "append dynamic field", mlog.String("collection", schema.Name))
	}
}

func (t *createCollectionTask) appendConsistecyLevel() {
	if ok, _ := getConsistencyLevel(t.Req.Properties...); ok {
		return
	}
	for _, p := range t.Req.Properties {
		if p.GetKey() == common.ConsistencyLevel {
			// if there's already a consistency level, overwrite it.
			p.Value = strconv.Itoa(int(t.Req.ConsistencyLevel))
			return
		}
	}
	// append consistency level into schema properties
	t.Req.Properties = append(t.Req.Properties, &commonpb.KeyValuePair{
		Key:   common.ConsistencyLevel,
		Value: strconv.Itoa(int(t.Req.ConsistencyLevel)),
	})
}

func (t *createCollectionTask) appendSysFields(schema *schemapb.CollectionSchema) {
	schema.Fields = append(schema.Fields, &schemapb.FieldSchema{
		FieldID:      int64(RowIDField),
		Name:         RowIDFieldName,
		IsPrimaryKey: false,
		Description:  "row id",
		DataType:     schemapb.DataType_Int64,
	})
	schema.Fields = append(schema.Fields, &schemapb.FieldSchema{
		FieldID:      int64(TimeStampField),
		Name:         TimeStampFieldName,
		IsPrimaryKey: false,
		Description:  "time stamp",
		DataType:     schemapb.DataType_Int64,
	})
}

// prepareMilvusTableSnapshotSchema validates logical source compatibility.
// Target IDs use normal allocation; DataNode binds source IDs in manifests.
func (t *createCollectionTask) prepareMilvusTableSnapshotSchema(ctx context.Context) error {
	t.newMilvusTablePathErr = nil
	schema := t.body.CollectionSchema
	if schema == nil || schema.GetExternalSource() == "" || schema.GetExternalSpec() == "" {
		return nil
	}
	// Validate before reading snapshot metadata so RootCoord keeps the same
	// external source boundary even if a request bypasses Proxy.
	if err := externalspec.ValidateSourceAndSpec(schema.GetExternalSource(), schema.GetExternalSpec(), paramtable.Get().CommonCfg.CredentialBrokerPolicy()); err != nil {
		return err
	}
	spec, err := externalspec.ParseExternalSpec(schema.GetExternalSpec())
	if err != nil {
		return err
	}
	if spec.Format != externalspec.FormatMilvusTable {
		return nil
	}
	if t.preserveFieldID {
		// DDL replay already carries its resolved logical schema.
		// Re-reading the source snapshot here would make RootCoord recovery
		// depend on the external bucket and credentials still being available.
		return nil
	}

	metadata, err := packed.ReadMilvusTableSnapshotMetadata(
		schema.GetExternalSource(),
		schema.GetExternalSpec(),
		createMilvusTableSnapshotStorageConfig(),
		packed.ExternalSpecContext{
			Source: schema.GetExternalSource(),
			Spec:   schema.GetExternalSpec(),
		},
	)
	if err != nil {
		return merr.Wrap(err, "read milvus-table snapshot metadata for schema validation")
	}
	sourceSchema := metadata.GetCollection().GetSchema()
	if sourceSchema == nil {
		return merr.WrapErrParameterInvalidMsg("milvus-table snapshot metadata missing collection schema")
	}
	if typeutil.IsExternalCollection(sourceSchema) {
		// Avoid external-table chaining. A chained source would require refresh
		// and read paths to chase another collection's external source/storage
		// contract, which is not part of the milvus-table snapshot contract.
		return merr.WrapErrParameterInvalidMsg("milvus-table external collection cannot use an external collection snapshot as source")
	}
	// The hidden dynamic column is supplied by the source snapshot, not the caller.
	if schema.GetEnableDynamicField() && sourceSchema.GetEnableDynamicField() {
		sourceMeta := typeutil.GetDynamicField(sourceSchema)
		if sourceMeta == nil {
			return merr.WrapErrDataIntegrityMsg("source snapshot schema %q enables dynamic fields but has no dynamic field, target collection %q",
				sourceSchema.GetName(), schema.GetName())
		}
		if typeutil.GetDynamicField(schema) == nil {
			mapped := proto.Clone(sourceMeta).(*schemapb.FieldSchema)
			mapped.ExternalField = sourceMeta.GetName()
			schema.Fields = append(schema.Fields, mapped)
		}
	}
	if err := typeutil.NormalizeAndValidateExternalCollectionSchema(schema); err != nil {
		return err
	}
	// Preview the same text admission and paths as validateSchema and collectAnalyzerInfos.
	target := proto.Clone(schema).(*schemapb.CollectionSchema)
	schemautil.MarkStructSubFieldsTextMatch(target.GetStructArrayFields())
	err = resolveSchemaAnalyzerParams(target, nil)
	if err == nil {
		if mismatch := typeutil.ValidateMilvusTableSchemaIdentity(target, sourceSchema); mismatch != nil {
			err = merr.Wrap(mismatch, "milvus-table target schema must match source snapshot schema")
		}
	}
	if err != nil {
		// Only an identical duplicate can bypass fresh admission in Prepare.
		if typeutil.ValidateMilvusTableSchemaIdentity(schema, sourceSchema) != nil {
			return err
		}
		t.newMilvusTablePathErr = err
	}
	t.verifiedMilvusTable = true
	return nil
}

// createMilvusTableSnapshotStorageConfig builds the local Milvus storage config
// used to read source snapshot metadata during create collection.
func createMilvusTableSnapshotStorageConfig() *indexpb.StorageConfig {
	params := paramtable.Get()
	if params.CommonCfg.StorageType.GetValue() == "local" {
		return &indexpb.StorageConfig{
			RootPath:    params.LocalStorageCfg.Path.GetValue(),
			StorageType: params.CommonCfg.StorageType.GetValue(),
			// External collections may reference an s3:// source even when the
			// primary storage is local, so the connection cap still applies.
			MaxConnections:              uint32(params.MinioCfg.MaxConnections.GetAsInt()),
			TalonMode:                   params.CommonCfg.StorageTalonMode.GetAsUint32(),
			TalonEnabledStages:          params.CommonCfg.StorageTalonEnabledStages.GetAsUint32(),
			TalonSmallReadThreshold:     params.CommonCfg.StorageTalonSmallReadThreshold.GetAsUint32(),
			TalonCoordinator:            params.CommonCfg.StorageTalonCoordinator.GetValue(),
			TalonNamespace:              params.CommonCfg.TalonNamespace(),
			TalonBlockSize:              params.CommonCfg.StorageTalonBlockSize.GetAsUint32(),
			TalonMaxIdlePerAddr:         params.CommonCfg.StorageTalonMaxIdlePerAddr.GetAsUint32(),
			TalonEnableForExternalTable: params.CommonCfg.StorageTalonEnableForExternalTable.GetAsBool(),
		}
	}
	return &indexpb.StorageConfig{
		Address:                     params.MinioCfg.Address.GetValue(),
		AccessKeyID:                 params.MinioCfg.AccessKeyID.GetValue(),
		SecretAccessKey:             params.MinioCfg.SecretAccessKey.GetValue(),
		UseSSL:                      params.MinioCfg.UseSSL.GetAsBool(),
		SslCACert:                   params.MinioCfg.SslCACert.GetValue(),
		BucketName:                  params.MinioCfg.BucketName.GetValue(),
		RootPath:                    params.MinioCfg.RootPath.GetValue(),
		UseIAM:                      params.MinioCfg.UseIAM.GetAsBool(),
		IAMEndpoint:                 params.MinioCfg.IAMEndpoint.GetValue(),
		StorageType:                 params.CommonCfg.StorageType.GetValue(),
		Region:                      params.MinioCfg.Region.GetValue(),
		UseVirtualHost:              params.MinioCfg.UseVirtualHost.GetAsBool(),
		CloudProvider:               params.MinioCfg.CloudProvider.GetValue(),
		RequestTimeoutMs:            params.MinioCfg.RequestTimeoutMs.GetAsInt64(),
		MaxConnections:              uint32(params.MinioCfg.MaxConnections.GetAsInt()),
		GcpCredentialJSON:           params.MinioCfg.GcpCredentialJSON.GetValue(),
		SslTlsMinVersion:            params.MinioCfg.SslTLSMinVersion.GetValue(),
		UseCrc32CChecksum:           params.MinioCfg.UseCRC32C.GetAsBool(),
		TalonMode:                   params.CommonCfg.StorageTalonMode.GetAsUint32(),
		TalonEnabledStages:          params.CommonCfg.StorageTalonEnabledStages.GetAsUint32(),
		TalonSmallReadThreshold:     params.CommonCfg.StorageTalonSmallReadThreshold.GetAsUint32(),
		TalonCoordinator:            params.CommonCfg.StorageTalonCoordinator.GetValue(),
		TalonNamespace:              params.CommonCfg.TalonNamespace(),
		TalonBlockSize:              params.CommonCfg.StorageTalonBlockSize.GetAsUint32(),
		TalonMaxIdlePerAddr:         params.CommonCfg.StorageTalonMaxIdlePerAddr.GetAsUint32(),
		TalonEnableForExternalTable: params.CommonCfg.StorageTalonEnableForExternalTable.GetAsBool(),
	}
}

func (t *createCollectionTask) prepareSchema(ctx context.Context) error {
	// Snapshot restores reuse the source segments and their original tokenization.
	if !t.fromSnapshot {
		if err := expandFieldAnalyzers(typeutil.GetAllFieldSchemas(t.body.CollectionSchema)...); err != nil {
			return err
		}
	}
	if err := t.prepareMilvusTableSnapshotSchema(ctx); err != nil {
		return err
	}

	// if schema comes from restore snapshot or preserve_field_ids=true
	preservedDynamicFieldID := int64(-1)
	var preservedMilvusTableDynamicField *schemapb.FieldSchema
	if t.body.CollectionSchema.GetEnableNamespace() {
		return merr.WrapErrParameterInvalidMsg("enable_namespace is not supported")
	}
	if !t.preserveFieldID && typeutil.NewStorageColumnResolver(t.body.CollectionSchema).IsMilvusTable() {
		fields := make([]*schemapb.FieldSchema, 0, len(t.body.CollectionSchema.Fields))
		for _, field := range t.body.CollectionSchema.Fields {
			if field.GetName() == MetaFieldName && field.GetIsDynamic() {
				preservedMilvusTableDynamicField = field
				continue
			}
			fields = append(fields, field)
		}
		t.body.CollectionSchema.Fields = fields
	}
	if t.preserveFieldID {
		mlog.Info(ctx, "preserve field IDs from schema during create collection", mlog.FieldCollectionName(t.Req.CollectionName))
		if err := validatePreservedFieldIDs(t.body.CollectionSchema); err != nil {
			return err
		}
		if err := validatePreservedMaxFieldID(t.Req.GetProperties()); err != nil {
			return err
		}
		fields := make([]*schemapb.FieldSchema, 0)
		// filter out system fields
		for _, field := range t.body.CollectionSchema.Fields {
			if field.GetName() == MetaFieldName {
				preservedDynamicFieldID = field.GetFieldID()
				if typeutil.NewStorageColumnResolver(t.body.CollectionSchema).IsMilvusTable() {
					preservedMilvusTableDynamicField = field
				}
				continue
			}
			if field.GetName() == TimeStampFieldName || field.GetName() == RowIDFieldName {
				continue
			}
			fields = append(fields, field)
		}
		t.body.CollectionSchema.Fields = fields
	}

	if err := t.validateSchema(ctx, t.body.CollectionSchema); err != nil {
		return err
	}

	t.appendConsistecyLevel()
	if preservedMilvusTableDynamicField != nil && t.body.CollectionSchema.GetEnableDynamicField() {
		// Refresh compares the full source definition, including field parameters.
		t.body.CollectionSchema.Fields = append(t.body.CollectionSchema.Fields, preservedMilvusTableDynamicField)
	} else {
		t.appendDynamicField(ctx, t.body.CollectionSchema)
	}

	if t.preserveFieldID {
		// cause dynamic field is system field without internal id allocation
		// we need to restore its field id here
		for _, field := range t.body.CollectionSchema.Fields {
			if field.GetName() == MetaFieldName {
				field.FieldID = preservedDynamicFieldID
			}
		}
		if err := resolvePreservedFunctionFieldIDs(t.body.CollectionSchema); err != nil {
			return err
		}
	} else {
		if err := t.assignFieldAndFunctionID(t.body.CollectionSchema); err != nil {
			return err
		}
		// Function schema validation for requests entering RootCoord directly —
		// the proxy validates before forwarding, but nothing else on this path
		// does. Runs only for newly created schemas: preserveFieldID restores an
		// existing collection (snapshot/replication), whose historical schema
		// must not be re-judged by current-version rules. External collections
		// are validated too — the one resolution-sensitive rule (nullable
		// input) exempts externally-mapped fields at the rule level, so the
		// structural checks (e.g. the MinHash dim/num_hashes relation) stay
		// authoritative on this path for the RESOLVED schema as well.
		if err := validator.ValidateFunction(t.body.CollectionSchema, "", true); err != nil {
			return err
		}
	}
	if err := typeutil.ValidateExternalCollectionResolvedSchema(t.body.CollectionSchema); err != nil {
		return err
	}

	// Validate timezone
	tz, exist := funcutil.TryGetAttrByKeyFromRepeatedKV(common.TimezoneKey, t.Req.GetProperties())
	if exist && !timestamptz.IsTimezoneValid(tz) {
		return merr.WrapErrParameterInvalidMsg("unknown or invalid IANA Time Zone ID: %s", tz)
	}

	// Set persistent collection properties. Request-only directives such as
	// preserve_field_ids are stripped before entering the WAL message.
	persistedProperties := stripCreateOnlyProperties(t.Req.GetProperties())
	t.body.CollectionSchema.Properties = updateMaxFieldIDProperty(persistedProperties, maxAssignedFieldIDFromSchema(t.body.CollectionSchema))
	t.body.CollectionSchema.Version = 0
	t.appendSysFields(t.body.CollectionSchema)
	return nil
}

func (t *createCollectionTask) assignCollectionID() error {
	var err error
	t.header.CollectionId, err = t.idAllocator.AllocOne()
	t.body.CollectionID = t.header.CollectionId
	return err
}

func (t *createCollectionTask) assignPartitionIDs(ctx context.Context) error {
	Params := paramtable.Get()

	partitionNames := make([]string, 0, t.Req.GetNumPartitions())
	defaultPartitionName := Params.CommonCfg.DefaultPartitionName.GetValue()

	if _, err := typeutil.GetPartitionKeyFieldSchema(t.body.CollectionSchema); err == nil {
		// only when enabling partition key mode, we allow to create multiple partitions.
		partitionNums := t.Req.GetNumPartitions()
		// double check, default num of physical partitions should be greater than 0
		if partitionNums <= 0 {
			return merr.WrapErrParameterInvalidMsg("the specified partitions should be greater than 0 if partition key is used")
		}

		cfgMaxPartitionNum := Params.RootCoordCfg.MaxPartitionNum.GetAsInt64()
		if partitionNums > cfgMaxPartitionNum {
			return merr.WrapErrParameterInvalidMsg("partition number (%d) exceeds max configuration (%d), collection: %s",
				partitionNums, cfgMaxPartitionNum, t.Req.CollectionName)
		}

		for i := int64(0); i < partitionNums; i++ {
			partitionNames = append(partitionNames, fmt.Sprintf("%s_%d", defaultPartitionName, i))
		}
	} else {
		// compatible with old versions <= 2.2.8
		partitionNames = append(partitionNames, defaultPartitionName)
	}

	// allocate partition ids
	start, end, err := t.idAllocator.Alloc(uint32(len(partitionNames)))
	if err != nil {
		return err
	}
	t.header.PartitionIds = make([]int64, len(partitionNames))
	t.body.PartitionIDs = make([]int64, len(partitionNames))
	for i := start; i < end; i++ {
		t.header.PartitionIds[i-start] = i
		t.body.PartitionIDs[i-start] = i
	}
	t.body.PartitionNames = partitionNames

	mlog.Info(ctx, "assign partitions when create collection",
		mlog.String("collectionName", t.Req.GetCollectionName()),
		mlog.Int64s("partitionIds", t.header.PartitionIds),
		mlog.Strings("partitionNames", t.body.PartitionNames))
	return nil
}

func (t *createCollectionTask) assignChannels(ctx context.Context) error {
	vchannels, err := snmanager.StaticStreamingNodeManager.AllocVirtualChannels(ctx, balancer.AllocVChannelParam{
		CollectionID: t.header.GetCollectionId(),
		Num:          int(t.Req.GetShardsNum()),
	})
	if err != nil {
		return merr.Wrapf(err, "failed to allocate vchannels for collection %d (shards=%d)",
			t.header.GetCollectionId(), t.Req.GetShardsNum())
	}

	for _, vchannel := range vchannels {
		t.body.PhysicalChannelNames = append(t.body.PhysicalChannelNames, funcutil.ToPhysicalChannel(vchannel))
		t.body.VirtualChannelNames = append(t.body.VirtualChannelNames, vchannel)
	}
	return nil
}

func (t *createCollectionTask) Prepare(ctx context.Context) error {
	t.body.Base = &commonpb.MsgBase{
		MsgType: commonpb.MsgType_CreateCollection,
	}

	db, err := t.meta.GetDatabaseByName(ctx, t.Req.GetDbName(), typeutil.MaxTimestamp)
	if err != nil {
		return err
	}
	// External field mappings can precede the source URL and spec.
	if hookutil.IsDBEncrypted(db.Properties) && typeutil.IsExternalCollection(t.body.GetCollectionSchema()) {
		return merr.WrapErrParameterInvalidMsg("external collections are not supported in CMEK-encrypted databases")
	}
	// set collection timezone
	properties := t.Req.GetProperties()
	_, ok := funcutil.TryGetAttrByKeyFromRepeatedKV(common.TimezoneKey, properties)
	if !ok {
		dbTz, ok2 := funcutil.TryGetAttrByKeyFromRepeatedKV(common.TimezoneKey, db.Properties)
		if !ok2 {
			dbTz = common.DefaultTimezone
		}
		timezoneKV := &commonpb.KeyValuePair{Key: common.TimezoneKey, Value: dbTz}
		t.Req.Properties = append(properties, timezoneKV)
	}

	t.Req.Properties = hookutil.TidyCollPropsByDBProps(t.Req.Properties, db.Properties)

	t.header.DbId = db.ID
	t.body.DbID = t.header.DbId
	if err := t.validate(ctx); err != nil {
		return err
	}

	if err := t.prepareSchema(ctx); err != nil {
		return err
	}

	if err := t.assignCollectionID(); err != nil {
		return err
	}

	if err := t.assignPartitionIDs(ctx); err != nil {
		return err
	}

	if err := t.assignChannels(ctx); err != nil {
		return err
	}

	if err := t.validateIfCollectionExists(ctx); err != nil {
		return err
	}
	return t.admitCollectionAnalyzers(ctx, t.body.CollectionSchema)
}

// Collection.Equal omits the external source. Use the native reader's spec
// normalization so equivalent spellings still identify the same snapshot.
func differentMilvusTableSource(previous, candidate *schemapb.CollectionSchema) bool {
	sameSource := previous.GetExternalSource() == candidate.GetExternalSource()
	if sameSource && previous.GetExternalSpec() == candidate.GetExternalSpec() {
		return false
	}
	if !typeutil.NewStorageColumnResolver(previous).IsMilvusTable() && !typeutil.NewStorageColumnResolver(candidate).IsMilvusTable() {
		return false
	}
	if !sameSource {
		return true
	}
	comparable := func(raw string) map[string]string {
		normalized, err := specutil.NormalizeExternalSpec(raw)
		var fields map[string]json.RawMessage
		if err != nil || json.Unmarshal([]byte(normalized), &fields) != nil {
			return nil
		}
		// Match DescribeCollection's top-level keys without redacting credentials.
		spec := make(map[string]string, len(fields))
		for key, value := range fields {
			spec[specutil.CanonicalSpecKey(key)] = string(value)
		}
		return spec
	}
	before := comparable(previous.GetExternalSpec())
	return before == nil || !maps.EqualFunc(before, comparable(candidate.GetExternalSpec()), sameJSONParams)
}

func (t *createCollectionTask) validateIfCollectionExists(ctx context.Context) error {
	// Check if the collection name duplicates an alias.
	if _, err := t.meta.DescribeAlias(ctx, t.Req.GetDbName(), t.Req.GetCollectionName(), typeutil.MaxTimestamp); err == nil {
		err2 := merr.WrapErrAsInputError(merr.WrapErrAliasCollectionNameConflict(t.Req.GetDbName(), t.Req.GetCollectionName(), "please choose a unique name"))
		mlog.Warn(ctx, "create collection failed", mlog.String("database", t.Req.GetDbName()), mlog.Err(err2))
		return err2
	}

	// A restoring target reserves its name even though public metadata reads
	// hide it until data publication completes.
	if existing, err := t.meta.GetCollectionByName(ctx, t.Req.GetDbName(), t.Req.GetCollectionName(), typeutil.MaxTimestamp, true); err == nil && existing.IsRestoreTarget() {
		return merr.WrapErrParameterInvalidMsg("collection %s is reserved by a restore", t.Req.GetCollectionName())
	}
	// Check if the collection already exists.
	existedCollInfo, err := t.meta.GetCollectionByName(ctx, t.Req.GetDbName(), t.Req.GetCollectionName(), typeutil.MaxTimestamp, false)
	if err == nil {
		// Compare legacy spellings and pinned paths without reopening an admitted file.
		previous := existedCollInfo.SchemaView()
		if differentMilvusTableSource(previous, t.body.CollectionSchema) {
			return merr.WrapErrParameterInvalidMsg("create duplicate collection with different parameters, collection: %s", t.Req.GetCollectionName())
		}
		if !maps.Equal(analyzerFunctionInputs(previous), analyzerFunctionInputs(t.body.CollectionSchema)) {
			return merr.WrapErrParameterInvalidMsg("create duplicate collection with different analyzer function inputs, collection: %s", t.Req.GetCollectionName())
		}
		if err := resolveSchemaAnalyzerParams(t.body.CollectionSchema, previous); err != nil {
			return err
		}
		newCollInfo := newCollectionModel(t.header, t.body, 0)
		existedColl := withoutInternalStructSubFieldParams(existedCollInfo)
		newColl := withoutInternalStructSubFieldParams(newCollInfo)
		if !existedColl.Equal(*newColl) && !t.matchesPreUpgradePreservedCollection(existedColl, newColl) && !t.matchesExistingMilvusTable(existedColl, newColl) {
			return merr.WrapErrParameterInvalidMsg("create duplicate collection with different parameters, collection: %s", t.Req.GetCollectionName())
		}
		return errIgnoredCreateCollection
	}
	return nil
}

func withoutInternalStructSubFieldParams(coll *model.Collection) *model.Collection {
	if coll == nil || len(coll.StructArrayFields) == 0 {
		return coll
	}
	clone := coll.Clone()
	for _, structField := range clone.StructArrayFields {
		for _, field := range structField.Fields {
			field.TypeParams = schemautil.StripStructSubFieldComparisonParams(field.TypeParams)
		}
	}
	return clone
}

func (t *createCollectionTask) matchesExistingMilvusTable(existing, candidate *model.Collection) bool {
	if t.preserveFieldID ||
		!typeutil.NewStorageColumnResolver(t.body.GetCollectionSchema()).IsMilvusTable() ||
		len(existing.Fields) != len(candidate.Fields) {
		return false
	}

	// Pre-upgrade milvus-table collections persisted source-aligned field IDs
	// with preserve_field_ids=true. Compare using the committed field IDs and
	// derived properties so identical CreateCollection retries stay idempotent.
	existingIDs := make(map[string]int64, len(existing.Fields))
	for _, field := range existing.Fields {
		existingIDs[field.Name] = field.FieldID
	}
	for _, field := range candidate.Fields {
		id, ok := existingIDs[field.Name]
		if !ok {
			return false
		}
		field.FieldID = id
	}
	schema := candidate.ToCollectionSchemaPB()
	properties := append([]*commonpb.KeyValuePair(nil), t.Req.GetProperties()...)
	if preserve, ok := funcutil.TryGetAttrByKeyFromRepeatedKV(util.PreserveFieldIdsKey, existing.Properties); ok && preserve == "true" {
		if _, requested := funcutil.TryGetAttrByKeyFromRepeatedKV(util.PreserveFieldIdsKey, properties); !requested {
			properties = append(properties, &commonpb.KeyValuePair{Key: util.PreserveFieldIdsKey, Value: preserve})
		}
	}
	_, candidate.Properties = mustConsumeConsistencyLevel(updateMaxFieldIDProperty(properties, maxAssignedFieldIDFromSchema(schema)))
	return existing.Equal(*candidate)
}

func validateMultiAnalyzerParams(params string, coll *schemapb.CollectionSchema, fieldSchema *schemapb.FieldSchema, infos *[]*querypb.AnalyzerInfo) error {
	var m map[string]json.RawMessage
	var analyzerMap map[string]json.RawMessage
	var mFileName string

	err := json.Unmarshal([]byte(params), &m)
	if err != nil {
		return err
	}

	mfield, ok := m["by_field"]
	if !ok {
		return merr.WrapErrParameterInvalidMsg("multi analyzer params now must set by_field to specify with field decide analyzer")
	}

	err = json.Unmarshal(mfield, &mFileName)
	if err != nil {
		return merr.WrapErrParameterInvalidMsg("multi analyzer params by_field must be string but now: %s", mfield)
	}

	// check field exist
	fieldExist := false
	for _, field := range coll.GetFields() {
		if field.GetName() == mFileName {
			// only support string field now
			if field.GetDataType() != schemapb.DataType_VarChar {
				return merr.WrapErrParameterInvalidMsg("multi analyzer params now only support by string field, but field %s is not string", field.GetName())
			}
			fieldExist = true
			break
		}
	}

	if !fieldExist {
		return merr.WrapErrParameterInvalidMsg("multi analyzer dependent field %s not exist in collection %s", string(mfield), coll.GetName())
	}

	if value, ok := m["alias"]; ok {
		mapping := map[string]string{}
		err = json.Unmarshal(value, &mapping)
		if err != nil {
			return merr.WrapErrParameterInvalidMsg("multi analyzer alias must be string map but now: %s", value)
		}
	}

	analyzers, ok := m["analyzers"]
	if !ok {
		return merr.WrapErrParameterInvalidMsg("multi analyzer params must set analyzers ")
	}

	err = json.Unmarshal(analyzers, &analyzerMap)
	if err != nil {
		return merr.WrapErrParameterInvalidMsg("unmarshal analyzers failed: %s", err)
	}

	hasDefault := false
	for name, bytes := range analyzerMap {
		*infos = append(*infos, &querypb.AnalyzerInfo{
			Name:   name,
			Field:  fieldSchema.GetName(),
			Params: string(bytes),
		})
		if name == "default" {
			hasDefault = true
		}
	}

	if !hasDefault {
		return merr.WrapErrParameterInvalidMsg("multi analyzer must set default analyzer for all unknown value")
	}
	return nil
}

func validateMultiAnalyzerAdmission(collSchema *schemapb.CollectionSchema, field *schemapb.FieldSchema, fromSnapshot bool) error {
	if _, present := common.GetStringValue(field.GetTypeParams(), common.MultiAnalyzerParamKey); !present {
		return nil
	}
	if !slices.Contains(collSchema.GetFields(), field) {
		if fromSnapshot && field.GetDataType() == schemapb.DataType_Array && field.GetElementType() == schemapb.DataType_VarChar &&
			!typeutil.CreateFieldSchemaHelper(field).EnableAnalyzer() {
			// Legacy snapshots can retain ignored analyzer parameters on unmarked children.
			if _, marked := common.GetStringValue(field.GetTypeParams(), common.ArrayTextMatchKey); !marked {
				return nil
			}
		}
		return merr.WrapErrParameterInvalidMsg("%s is only supported on top-level VARCHAR/TEXT fields, got %s", common.MultiAnalyzerParamKey, field.GetName())
	}
	if field.GetDataType() != schemapb.DataType_VarChar && field.GetDataType() != schemapb.DataType_Text {
		return merr.WrapErrParameterInvalidMsg("%s is only supported on VARCHAR/TEXT fields, got %s", common.MultiAnalyzerParamKey, field.GetName())
	}
	if typeutil.IsTextMatchEnabled(field) {
		return merr.WrapErrParameterInvalidMsg("multi analyzer now only support for bm25, but now field %s enable match", field.GetName())
	}
	return nil
}

func collectAnalyzerInfos(collSchema *schemapb.CollectionSchema, fromSnapshot bool) ([]*querypb.AnalyzerInfo, error) {
	analyzerInfos := make([]*querypb.AnalyzerInfo, 0)
	for _, field := range typeutil.GetAllFieldSchemas(collSchema) {
		if err := validateMultiAnalyzerAdmission(collSchema, field, fromSnapshot); err != nil {
			return nil, err
		}
		if err := resolveFieldAnalyzerParams(collSchema, field, nil, nil, analyzerAdmission); err != nil {
			return nil, err
		}
		if err := validateAnalyzer(collSchema, field, &analyzerInfos); err != nil {
			return nil, err
		}
	}
	return analyzerInfos, nil
}

// validateAnalyzer covers every consumed analyzer, including MinHash inputs
// whose runner consumes analyzer_params without enable_analyzer.
func validateAnalyzer(collSchema *schemapb.CollectionSchema, fieldSchema *schemapb.FieldSchema, analyzerInfos *[]*querypb.AnalyzerInfo) error {
	h := typeutil.CreateFieldSchemaHelper(fieldSchema)
	matchEnabled := typeutil.IsTextMatchEnabled(fieldSchema)
	bm25 := typeutil.IsBm25FunctionInputField(collSchema, fieldSchema)
	active := matchEnabled || bm25
	if active && !h.EnableAnalyzer() {
		return merr.WrapErrParameterInvalidMsg("field %s which has enable_match or is input of BM25 function must also enable_analyzer", fieldSchema.Name)
	}
	if !h.EnableAnalyzer() && !typeutil.IsMinHashFunctionInputField(collSchema, fieldSchema) {
		return nil
	}

	if params, ok := h.GetMultiAnalyzerParams(); ok && bm25 {
		if matchEnabled {
			return merr.WrapErrParameterInvalidMsg("multi analyzer now only support for bm25, but now field %s enable match", fieldSchema.Name)
		}
		if h.HasAnalyzerParams() {
			return merr.WrapErrParameterInvalidMsg("field %s analyzer params should be none if has multi analyzer params", fieldSchema.Name)
		}

		return validateMultiAnalyzerParams(params, collSchema, fieldSchema, analyzerInfos)
	}

	for _, kv := range fieldSchema.GetTypeParams() {
		if kv.GetKey() == "analyzer_params" {
			*analyzerInfos = append(*analyzerInfos, &querypb.AnalyzerInfo{
				Field:  fieldSchema.GetName(),
				Params: kv.GetValue(),
			})
		}
	}
	// return nil when use default analyzer
	return nil
}
