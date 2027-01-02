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

package pkindex

import (
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/pkindex/dedup"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/timestamptz"
)

// TTLConfig holds the immutable TTL configuration of an indexed vchannel,
// resolved from CollectionSchema.Properties at openIndex.
type TTLConfig struct {
	Mode       dedup.TTLMode
	TTLSeconds int64 // > 0 when Mode == dedup.TTLModeCollectionSeconds
	FieldSpec  dedup.TTLFieldSpec
}

// resolveTTLConfig parses collection.ttl.seconds / ttl_field from schema.
func resolveTTLConfig(schema *schemapb.CollectionSchema) (TTLConfig, error) {
	if schema == nil {
		return TTLConfig{}, nil
	}
	ttlSecs, ttlFieldName := common.EffectiveCollectionTTL(schema.GetProperties())
	if ttlSecs > 0 && ttlFieldName != "" {
		return TTLConfig{}, merr.WrapErrServiceInternalMsg("collection %s has both %s (%d) and %s (%q) set",
			schema.GetName(), common.CollectionTTLConfigKey, ttlSecs, common.CollectionTTLFieldKey, ttlFieldName)
	}
	if ttlSecs > 0 {
		return TTLConfig{
			Mode:       dedup.TTLModeCollectionSeconds,
			TTLSeconds: ttlSecs,
		}, nil
	}
	if ttlFieldName == "" {
		return TTLConfig{}, nil
	}
	var field *schemapb.FieldSchema
	for _, f := range schema.GetFields() {
		if f.GetName() == ttlFieldName {
			field = f
			break
		}
	}
	if field == nil {
		return TTLConfig{}, merr.WrapErrServiceInternalMsg("ttl_field %q not found in collection %s schema", ttlFieldName, schema.GetName())
	}
	if field.GetDataType() != schemapb.DataType_Timestamptz {
		return TTLConfig{}, merr.WrapErrServiceInternalMsg("ttl_field %q has data type %s, want Timestamptz", ttlFieldName, field.GetDataType())
	}
	spec := dedup.TTLFieldSpec{
		FieldID:  field.GetFieldID(),
		Nullable: field.GetNullable(),
	}
	if dv := field.GetDefaultValue(); dv != nil {
		defaultUs := dv.GetTimestamptzData()
		if defaultUs == 0 {
			if strVal := dv.GetStringData(); strVal != "" {
				parsed, err := timestamptz.ValidateAndReturnUnixMicroTz(strVal, common.DefaultTimezone)
				if err != nil {
					return TTLConfig{}, merr.WrapErrServiceInternalMsg("invalid default value %q for ttl_field %q: %v", strVal, ttlFieldName, err)
				}
				defaultUs = parsed
			}
		}
		spec.HasDefault = true
		spec.DefaultUs = defaultUs
	}
	return TTLConfig{
		Mode:      dedup.TTLModeField,
		FieldSpec: spec,
	}, nil
}
