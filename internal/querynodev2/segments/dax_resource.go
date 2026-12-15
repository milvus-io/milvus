// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

package segments

import (
	"context"
	"strconv"
	"strings"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// daxRawFieldIDs is local to QueryNode admission. QueryCoord's final-resource
// estimate cannot infer a target node's backing from its own configuration.
func daxRawFieldIDs(ctx context.Context, schema *schemapb.CollectionSchema, info *querypb.SegmentLoadInfo) (map[int64]struct{}, error) {
	cfg := &paramtable.Get().QueryNodeCfg
	if !cfg.MmapDaxEnabled.GetAsBool() || cfg.TieredEvictionEnabled.GetAsBool() ||
		info.GetStorageVersion() != storage.StorageV3 || info.GetLevel() == datapb.SegmentLevel_L0 ||
		typeutil.IsExternalCollection(schema) {
		return nil, nil
	}
	manifest := packed.LoadManifestFromContext(ctx, info.GetManifestPath())
	if manifest == nil {
		// Legacy callers and missing/mismatched revisions keep the old estimate.
		return nil, nil
	}
	groups, err := manifest.ColumnGroupEntries()
	if err != nil {
		return nil, err
	}
	return confirmedDaxRawFieldIDs(schema, groups, cfg.MmapScalarField.GetAsBool(), cfg.MmapVectorField.GetAsBool()), nil
}

func confirmedDaxRawFieldIDs(schema *schemapb.CollectionSchema, groups []packed.ColumnGroupEntry, scalarMmap, vectorMmap bool) map[int64]struct{} {
	fields := make(map[string]*schemapb.FieldSchema, len(schema.GetFields()))
	for _, field := range schema.GetFields() {
		fields[strconv.FormatInt(field.GetFieldID(), 10)] = field
	}
	collectionMmap, collectionSetting := daxMmapSetting(schema.GetProperties())
	daxFields := make(map[int64]struct{})
	for _, group := range groups {
		// Parquet always takes the ordinary raw path. Vortex can select either
		// raw or Vortex locally; conservatively retain its existing disk charge.
		if group.Format != "parquet" || len(group.Columns) == 0 {
			continue
		}
		allMmap := true
		for _, column := range group.Columns {
			field, ok := fields[column]
			if !ok {
				// Unknown/dropped/struct columns cannot prove this group's backing.
				allMmap = false
				break
			}
			enabled, setting := daxMmapSetting(field.GetTypeParams())
			if !setting {
				enabled, setting = collectionMmap, collectionSetting
			}
			if !setting {
				enabled = scalarMmap
				if typeutil.IsVectorType(field.GetDataType()) {
					enabled = vectorMmap
				}
			}
			// Native loading ORs explicit overrides for the selected fields.
			// Requiring every field to enable mmap is conservative even when a
			// View selects only a subset of this physical column group.
			if !enabled {
				allMmap = false
				break
			}
		}
		if allMmap {
			for _, column := range group.Columns {
				daxFields[fields[column].GetFieldID()] = struct{}{}
			}
		}
	}
	return daxFields
}

// Match Schema::MmapEnabled/GetBoolFromRepeatedKVs, including the spelling of
// true. strconv.ParseBool also accepts "1" and "t", which native loading does not.
func daxMmapSetting(kvs []*commonpb.KeyValuePair) (enabled, present bool) {
	for _, kv := range kvs {
		if kv.GetKey() == common.MmapEnabledKey {
			return strings.EqualFold(kv.GetValue(), "true"), true
		}
	}
	return false, false
}
