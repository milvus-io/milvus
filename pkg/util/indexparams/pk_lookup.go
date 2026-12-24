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

package indexparams

import (
	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// PKLookupFieldID returns zero when a segment cannot use a single-column
// primary key lookup. Namespace collections require a different ordering.
func PKLookupFieldID(schema *schemapb.CollectionSchema) int64 {
	if schema == nil || schema.GetEnableNamespace() || typeutil.IsExternalCollection(schema) {
		return 0
	}
	for _, f := range schema.GetFields() {
		if f.GetIsPrimaryKey() && f.GetFieldID() > 0 && typeutil.IsPrimaryFieldType(f.GetDataType()) {
			return f.GetFieldID()
		}
	}
	return 0
}

// PKLookupIndex is an implicit physical definition. It never participates in
// user index DDL or CDC. The ID is scoped to the collection and survives restart.
func PKLookupIndex(collectionID, fieldID int64) *indexpb.IndexInfo {
	return &indexpb.IndexInfo{
		CollectionID: collectionID, FieldID: fieldID, IndexID: -fieldID,
		IndexName: "__milvus_pk_lookup",
		IndexParams: []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: common.PKIndexTypeSTLSort},
		},
	}
}

// IsPKLookupArtifact checks the reserved identity and the actual build type.
// User parameters cannot opt a scalar index into PK dispatch.
func IsPKLookupArtifact(indexID, fieldID int64, indexType string) bool {
	return fieldID > 0 && indexID == -fieldID && indexType == common.PKIndexTypeSTLSort
}
