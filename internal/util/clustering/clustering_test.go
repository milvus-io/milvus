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

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestGetClusteringKeyField(t *testing.T) {
	paramtable.Init()

	t.Run("explicit dense float vector and nullable vector and bool allowed regardless of legacy flag", func(t *testing.T) {
		old := paramtable.Get().CommonCfg.EnableVectorClusteringKey.SwapTempValue("false")
		defer paramtable.Get().CommonCfg.EnableVectorClusteringKey.SwapTempValue(old)

		for _, dt := range []schemapb.DataType{
			schemapb.DataType_FloatVector,
			schemapb.DataType_Float16Vector,
			schemapb.DataType_BFloat16Vector,
			schemapb.DataType_Bool,
		} {
			for _, nullable := range []bool{false, true} {
				sc := &schemapb.CollectionSchema{
					Fields: []*schemapb.FieldSchema{
						{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
						{FieldID: 101, Name: "ck", DataType: dt, Nullable: nullable, IsClusteringKey: true},
					},
				}
				ck := GetClusteringKeyField(sc)
				require.NotNil(t, ck)
				require.Equal(t, int64(101), ck.GetFieldID())
			}
		}
	})

	t.Run("never implicitly selects partition key or single dense vector without explicit IsClusteringKey", func(t *testing.T) {
		sc := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector},
				{FieldID: 102, Name: "part", DataType: schemapb.DataType_Int64, IsPartitionKey: true},
			},
		}
		require.Nil(t, GetClusteringKeyField(sc))
		require.Nil(t, ResolveExistingClusteringKeyField(sc))

		// Explicit IsClusteringKey on the Partition Key field is respected when user declares both.
		scWithExplicitOnPart := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector},
				{FieldID: 102, Name: "part", DataType: schemapb.DataType_Int64, IsPartitionKey: true, IsClusteringKey: true},
			},
		}
		require.Equal(t, int64(102), GetClusteringKeyField(scWithExplicitOnPart).GetFieldID())
		require.Equal(t, int64(102), ResolveExistingClusteringKeyField(scWithExplicitOnPart).GetFieldID())

		// Persisted ClusterScope.field_id still resolves historical persisted ownership by field ID.
		require.Equal(t, int64(101), ResolveExistingClusteringKeyFieldByID(sc, 101).GetFieldID())
		require.Equal(t, int64(102), ResolveExistingClusteringKeyFieldByID(sc, 102).GetFieldID())
		require.Nil(t, ResolveExistingClusteringKeyFieldByID(sc, 999))
	})
}
