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

package clustering

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestGetClusteringKeyFieldDenseNonNullableVectors(t *testing.T) {
	paramtable.Init()
	cfg := paramtable.Get()
	for _, key := range []string{cfg.CommonCfg.EnableVectorClusteringKey.Key, cfg.CommonCfg.UseVectorAsClusteringKey.Key} {
		cfg.Save(key, "true")
		t.Cleanup(func() { cfg.Reset(key) })
	}
	for _, dtype := range []schemapb.DataType{schemapb.DataType_FloatVector, schemapb.DataType_Float16Vector, schemapb.DataType_BFloat16Vector} {
		field := &schemapb.FieldSchema{FieldID: 100, DataType: dtype}
		schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{field}}
		require.Same(t, field, GetClusteringKeyField(schema))
		field.Nullable = true
		require.Nil(t, GetClusteringKeyField(schema))
		field.Nullable = false
		// A second vector field (dense, sparse, or nullable) disables implicit single-vector selection.
		for _, secondType := range []schemapb.DataType{dtype, schemapb.DataType_SparseFloatVector, schemapb.DataType_BinaryVector} {
			twoVec := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
				field,
				{FieldID: 101, DataType: secondType},
			}}
			require.Nil(t, GetClusteringKeyField(twoVec))
			// Once a single-vector collection records its implicit clustering field ID across AddField, it stays stable.
			twoVec.Properties = []*commonpb.KeyValuePair{{Key: common.ImplicitClusteringKeyFieldIDKey, Value: "100"}}
			require.Same(t, field, GetClusteringKeyField(twoVec))
		}
	}
}
