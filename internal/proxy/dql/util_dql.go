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

	"github.com/milvus-io/milvus/internal/views/queryclient/frontend"
	"github.com/milvus-io/milvus/internal/views/queryclient/model"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func ValidatePartitionTag(partitionTag string, strictCheck bool) error {
	return frontend.ValidatePartitionTag(partitionTag, strictCheck)
}

func ValidateCollectionName(collName string) error {
	return frontend.ValidateCollectionName(collName)
}

func ValidateTextStorageV3Enabled(schema *schemapb.CollectionSchema) error {
	return frontend.ValidateTextStorageV3Enabled(schema)
}

func ValidateNoBlobField(schema *schemapb.CollectionSchema) error {
	return frontend.ValidateNoBlobField(schema)
}

func AssignPartitionKeys(ctx context.Context, metaCache Cache, dbName string, collName string, schema *schemapb.CollectionSchema, keys []*planpb.GenericValue) ([]string, error) {
	return frontend.AssignPartitionKeys(ctx, metaCache, dbName, collName, schema, keys)
}

func GetCurUserFromContext(ctx context.Context) (string, error) {
	return frontend.GetCurUserFromContext(ctx)
}

func parseGuaranteeTs(ts, tMax typeutil.Timestamp) typeutil.Timestamp {
	return frontend.ParseGuaranteeTs(ts, tMax)
}

func FormatTimestamptzFields(results []*schemapb.FieldData, colTimezone string) error {
	return frontend.FormatTimestamptzFields(results, colTimezone)
}

func GetColTimezone(colInfo *collectionInfo) string {
	return frontend.GetColTimezone(&model.CollectionMeta{Properties: colInfo.Properties})
}
