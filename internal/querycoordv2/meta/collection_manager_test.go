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

package meta

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metacache/metacachetest"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestCollectionManager_GetSchemaFromSharedStore(t *testing.T) {
	store := metacache.NewMetaStore(nil)
	store.PutCollection(&metacache.CollectionInfo{
		ID: 100,
		Schema: &schemapb.CollectionSchema{Name: "shared_coll", Fields: []*schemapb.FieldSchema{
			{FieldID: 1, Name: "id", DataType: schemapb.DataType_Int64},
			{FieldID: 2, Name: "vec", DataType: schemapb.DataType_FloatVector},
		}},
		Partitions:    []int64{10},
		VChannelNames: []string{"ch-0"},
	})

	mgr := NewCollectionManager(store)

	schema := mgr.GetCollectionSchema(context.Background(), 100)
	assert.NotNil(t, schema)
	assert.Equal(t, "shared_coll", schema.GetName())
	assert.Len(t, schema.GetFields(), 2)
}

func TestCollectionManager_GetCollectionLoadInfo(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	params.Save(params.QueryCoordCfg.ClusterLevelLoadReplicaNumber.Key, "4")
	params.Save(params.QueryCoordCfg.ClusterLevelLoadResourceGroups.Key, "rg_cluster")
	defer params.Reset(params.QueryCoordCfg.ClusterLevelLoadReplicaNumber.Key)
	defer params.Reset(params.QueryCoordCfg.ClusterLevelLoadResourceGroups.Key)

	collProps := []*commonpb.KeyValuePair{
		{Key: common.CollectionReplicaNumber, Value: "2"},
		{Key: common.CollectionResourceGroups, Value: "rg_coll"},
	}
	dbProps := []*commonpb.KeyValuePair{
		{Key: common.DatabaseReplicaNumber, Value: "3"},
		{Key: common.DatabaseResourceGroups, Value: "rg1,rg2"},
	}
	tests := []struct {
		name         string
		collProps    []*commonpb.KeyValuePair
		dbProps      []*commonpb.KeyValuePair
		noCollection bool
		noDatabase   bool
		wantRGs      []string
		wantReplicas int64
		wantErr      error
	}{
		{name: "collection level", collProps: collProps, dbProps: dbProps, wantRGs: []string{"rg_coll"}, wantReplicas: 2},
		{name: "database level", dbProps: dbProps, wantRGs: []string{"rg1", "rg2"}, wantReplicas: 3},
		{name: "cluster level", wantRGs: []string{"rg_cluster"}, wantReplicas: 4},
		{name: "collection missing", noCollection: true, wantErr: merr.ErrCollectionNotFound},
		{name: "database missing", noDatabase: true, wantErr: merr.ErrDatabaseNotFound},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			store := metacache.NewMetaStore(nil)
			if !tc.noCollection {
				store.PutCollection(&metacache.CollectionInfo{ID: 1, DatabaseName: "db", Properties: tc.collProps})
			}
			if !tc.noDatabase {
				metacachetest.Collections(store).PutDatabase(&metacache.DatabaseInfo{Name: "db", Properties: tc.dbProps})
			}
			rgs, replicas, err := NewCollectionManager(store).GetCollectionLoadInfo(context.Background(), 1)
			if tc.wantErr != nil {
				assert.ErrorIs(t, err, tc.wantErr)
				return
			}
			assert.NoError(t, err)
			assert.ElementsMatch(t, tc.wantRGs, rgs)
			assert.Equal(t, tc.wantReplicas, replicas)
		})
	}
}

func TestRestoringCollectionRemainsRetriable(t *testing.T) {
	store := metacache.NewMetaStore(nil)
	manager := NewCollectionManager(store)
	store.PutCollection(&metacache.CollectionInfo{ID: 1000, State: etcdpb.CollectionState_CollectionRestoring})
	for range 3 {
		_, err := manager.GetCollectionInfo(1000)
		assert.ErrorIs(t, err, merr.ErrServiceNotReady)
	}
}
