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

package policy

import (
	"context"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestLegacyClusteringPolicySkipsBoolFP16AndBF16EvenWithoutDataViewManager(t *testing.T) {
	ctx := context.Background()
	paramtable.Init()
	pt := paramtable.Get()
	pt.Save(pt.DataCoordCfg.EnableAutoCompaction.Key, "true")
	pt.Save(pt.DataCoordCfg.ClusteringCompactionEnable.Key, "true")
	pt.Save(pt.DataCoordCfg.ClusteringCompactionAutoEnable.Key, "true")
	t.Cleanup(func() {
		pt.Reset(pt.DataCoordCfg.EnableAutoCompaction.Key)
		pt.Reset(pt.DataCoordCfg.ClusteringCompactionEnable.Key)
		pt.Reset(pt.DataCoordCfg.ClusteringCompactionAutoEnable.Key)
	})

	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	require.Nil(t, mt.DataViewManager)

	ctm, err := ctask.NewCompactionTaskMeta(ctx, mt.Catalog)
	require.NoError(t, err)
	mockAlloc := allocator.NewMockAllocator(t)
	mockHandler := meta.NewNMockHandler(t)
	legacyPol := NewClusteringCompactionPolicy(mt, ctm, nil, mockAlloc, mockHandler)

	for idx, tc := range []struct {
		dt       schemapb.DataType
		nullable bool
	}{
		{dt: schemapb.DataType_Bool, nullable: false},
		{dt: schemapb.DataType_Float16Vector, nullable: false},
		{dt: schemapb.DataType_BFloat16Vector, nullable: false},
		{dt: schemapb.DataType_FloatVector, nullable: true},
	} {
		collID := int64(500 + idx)
		field := &schemapb.FieldSchema{
			FieldID:         101,
			Name:            "ck",
			DataType:        tc.dt,
			Nullable:        tc.nullable,
			IsClusteringKey: true,
		}
		if tc.dt != schemapb.DataType_Bool {
			field.TypeParams = []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}}
		}
		coll := &meta.CollectionInfo{
			ID: collID,
			Schema: &schemapb.CollectionSchema{
				Name: "legacy_guard_coll",
				Fields: []*schemapb.FieldSchema{
					{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
					field,
				},
			},
		}
		mt.AddCollection(coll)
		mockHandler.EXPECT().GetCollection(mock.Anything, collID).Return(coll, nil).Once()

		views, trigID, tErr := legacyPol.TriggerOneCollection(ctx, collID, true)
		require.NoError(t, tErr)
		require.Zero(t, trigID)
		require.Empty(t, views, "legacy ClusteringCompactionPolicy must skip unsupported clustering key type %s (nullable=%v)", tc.dt.String(), tc.nullable)
	}
}
