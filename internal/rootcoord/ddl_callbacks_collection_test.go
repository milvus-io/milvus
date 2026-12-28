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
	"testing"

	"github.com/bytedance/mockey"
	"github.com/samber/lo"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metastore/model"
	qvresource "github.com/milvus-io/milvus/internal/views/coord/resource"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestCreateCollectionExternalCMEK(t *testing.T) {
	mockQueryViewDDLResource(t)
	core := initStreamingSystemAndCore(t)
	ctx := t.Context()
	plain := model.NewDefaultDatabase(nil)
	encrypted := model.NewDatabase(2, "encrypted", plain.State, []*commonpb.KeyValuePair{
		{Key: common.EncryptionEzIDKey, Value: "7"},
		{Key: common.EncryptionRootKeyKey, Value: "test-key"},
	})
	require.NoError(t, core.meta.CreateDatabase(ctx, plain, 1))
	require.NoError(t, core.meta.CreateDatabase(ctx, encrypted, 2))

	for _, tc := range []struct {
		name       string
		db         *model.Database
		external   bool
		withSource bool
	}{
		{"encrypted_deferred", encrypted, true, false},
		{"encrypted_source", encrypted, true, true},
		{"plain_deferred", plain, true, false},
		{"plain_source", plain, true, true},
		{"encrypted_internal", encrypted, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			schema := &schemapb.CollectionSchema{Name: tc.name, Fields: []*schemapb.FieldSchema{
				{Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "16"}}},
			}}
			if tc.external {
				schema.Fields[0].ExternalField = "vec_col"
			} else {
				schema.Fields = append(schema.Fields, &schemapb.FieldSchema{Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true})
			}
			if tc.withSource {
				schema.ExternalSource = "s3://bucket/object"
				schema.ExternalSpec = `{"format":"parquet","extfs":{"region":"us-west-2","anonymous":"true","cloud_provider":"aws"}}`
			}
			data, err := proto.Marshal(schema)
			require.NoError(t, err)
			status, err := core.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
				DbName: tc.db.Name, CollectionName: tc.name, Schema: data,
			})
			createErr := merr.CheckRPCCall(status, err)
			coll, lookupErr := core.meta.GetCollectionByName(ctx, tc.db.Name, tc.name, typeutil.MaxTimestamp, true)
			if tc.external && tc.db == encrypted {
				require.ErrorIs(t, createErr, merr.ErrParameterInvalid)
				require.ErrorContains(t, createErr, "CMEK")
				require.ErrorIs(t, lookupErr, merr.ErrCollectionNotFound)
				return
			}
			require.NoError(t, createErr)
			require.NoError(t, lookupErr)
			require.Equal(t, tc.name, coll.Name)
		})
	}
}

func TestDDLCallbacksCollectionDDL(t *testing.T) {
	mockQueryViewDDLResource(t)
	core := initStreamingSystemAndCore(t)

	ctx := context.Background()
	dbName := "testDB" + funcutil.RandomString(10)
	collectionName := "testCollection" + funcutil.RandomString(10)
	partitionName := "testPartition" + funcutil.RandomString(10)
	testSchema := &schemapb.CollectionSchema{
		Name:        collectionName,
		Description: "",
		AutoID:      false,
		Fields: []*schemapb.FieldSchema{
			{
				Name:     "field1",
				DataType: schemapb.DataType_Int64,
			},
		},
	}
	schemaBytes, err := proto.Marshal(testSchema)
	require.NoError(t, err)

	// drop a collection that db not exist should be ignored.
	status, err := core.DropCollection(ctx, &milvuspb.DropCollectionRequest{
		DbName:         "notExistDB",
		CollectionName: collectionName,
	})
	require.NoError(t, merr.CheckRPCCall(status, err))

	// drop a collection that collection not exist should be ignored.
	status, err = core.DropCollection(ctx, &milvuspb.DropCollectionRequest{
		DbName:         dbName,
		CollectionName: "notExistCollection",
	})
	require.NoError(t, merr.CheckRPCCall(status, err))

	// create a collection that database not exist should return error.
	status, err = core.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
		DbName:         "notExistDB",
		CollectionName: collectionName,
		Schema:         schemaBytes,
	})
	require.Error(t, merr.CheckRPCCall(status, err))

	// Test CreateCollection
	// create a database and a collection.
	status, err = core.CreateDatabase(ctx, &milvuspb.CreateDatabaseRequest{
		DbName: dbName,
	})
	require.NoError(t, merr.CheckRPCCall(status, err))
	status, err = core.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Schema:         schemaBytes,
	})
	require.NoError(t, merr.CheckRPCCall(status, err))
	coll, err := core.meta.GetCollectionByName(ctx, dbName, collectionName, typeutil.MaxTimestamp, false)
	require.NoError(t, err)
	require.Equal(t, coll.Name, collectionName)
	// create a collection with same schema should be idempotent.
	status, err = core.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Schema:         schemaBytes,
	})
	require.NoError(t, merr.CheckRPCCall(status, err))

	// Test CreatePartition
	status, err = core.CreatePartition(ctx, &milvuspb.CreatePartitionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		PartitionName:  partitionName,
	})
	require.NoError(t, merr.CheckRPCCall(status, err))
	coll, err = core.meta.GetCollectionByName(ctx, dbName, collectionName, typeutil.MaxTimestamp, false)
	require.NoError(t, err)
	require.Len(t, coll.Partitions, 2)
	require.Contains(t, lo.Map(coll.Partitions, func(p *model.Partition, _ int) string { return p.PartitionName }), partitionName)
	// create a partition with same name should be idempotent.
	status, err = core.CreatePartition(ctx, &milvuspb.CreatePartitionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		PartitionName:  partitionName,
	})
	require.NoError(t, merr.CheckRPCCall(status, err))
	coll, err = core.meta.GetCollectionByName(ctx, dbName, collectionName, typeutil.MaxTimestamp, false)
	require.NoError(t, err)
	require.Len(t, coll.Partitions, 2)

	status, err = core.DropPartition(ctx, &milvuspb.DropPartitionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		PartitionName:  partitionName,
	})
	require.NoError(t, merr.CheckRPCCall(status, err))
	// drop a partition that partition not exist should be idempotent.
	status, err = core.DropPartition(ctx, &milvuspb.DropPartitionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		PartitionName:  partitionName,
	})
	require.NoError(t, merr.CheckRPCCall(status, err))

	// Test TruncateCollection
	// truncate a collection that collection not exist should return error.
	resp, err := core.TruncateCollection(ctx, &milvuspb.TruncateCollectionRequest{
		DbName:         dbName,
		CollectionName: "notExistCollection",
	})
	require.Error(t, merr.CheckRPCCall(resp.GetStatus(), err))
	// truncate the collection should be ok.
	resp, err = core.TruncateCollection(ctx, &milvuspb.TruncateCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
	})
	require.NoError(t, merr.CheckRPCCall(resp.GetStatus(), err))
	// verify collection still exists after truncate
	coll, err = core.meta.GetCollectionByName(ctx, dbName, collectionName, typeutil.MaxTimestamp, false)
	require.NoError(t, err)
	require.Equal(t, coll.Name, collectionName)
	require.Equal(t, 1, len(coll.ShardInfos))
	for _, shardInfo := range coll.ShardInfos {
		require.Greater(t, shardInfo.LastTruncateTimeTick, uint64(0))
	}

	// Test DropCollection
	// drop the collection should be ok.
	status, err = core.DropCollection(ctx, &milvuspb.DropCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
	})
	require.NoError(t, merr.CheckRPCCall(status, err))
	_, err = core.meta.GetCollectionByName(ctx, dbName, collectionName, typeutil.MaxTimestamp, false)
	require.Error(t, err)
	// drop a dropped collection should be idempotent.
	status, err = core.DropCollection(ctx, &milvuspb.DropCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
	})
	require.NoError(t, merr.CheckRPCCall(status, err))
}

func TestCreatePartitionMaxCountIgnoresDroppedPartitions(t *testing.T) {
	mockQueryViewDDLResource(t)
	Params.Save(Params.RootCoordCfg.MaxPartitionNum.Key, "2")
	defer Params.Reset(Params.RootCoordCfg.MaxPartitionNum.Key)

	core := initStreamingSystemAndCore(t)

	ctx := context.Background()
	dbName := "testDB" + funcutil.RandomString(10)
	collectionName := "testCollection" + funcutil.RandomString(10)
	testSchema := &schemapb.CollectionSchema{
		Name:   collectionName,
		AutoID: false,
		Fields: []*schemapb.FieldSchema{
			{
				Name:     "field1",
				DataType: schemapb.DataType_Int64,
			},
		},
	}
	schemaBytes, err := proto.Marshal(testSchema)
	require.NoError(t, err)

	status, err := core.CreateDatabase(ctx, &milvuspb.CreateDatabaseRequest{DbName: dbName})
	require.NoError(t, merr.CheckRPCCall(status, err))
	status, err = core.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Schema:         schemaBytes,
	})
	require.NoError(t, merr.CheckRPCCall(status, err))

	status, err = core.CreatePartition(ctx, &milvuspb.CreatePartitionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		PartitionName:  "partition_1",
	})
	require.NoError(t, merr.CheckRPCCall(status, err))

	status, err = core.DropPartition(ctx, &milvuspb.DropPartitionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		PartitionName:  "partition_1",
	})
	require.NoError(t, merr.CheckRPCCall(status, err))

	coll, err := core.meta.GetCollectionByName(ctx, dbName, collectionName, typeutil.MaxTimestamp, true)
	require.NoError(t, err)
	require.Len(t, coll.Partitions, 2)
	require.Equal(t, 1, coll.GetPartitionNum(true))

	status, err = core.CreatePartition(ctx, &milvuspb.CreatePartitionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		PartitionName:  "partition_2",
	})
	require.NoError(t, merr.CheckRPCCall(status, err))

	status, err = core.CreatePartition(ctx, &milvuspb.CreatePartitionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		PartitionName:  "partition_3",
	})
	require.ErrorContains(t, merr.CheckRPCCall(status, err), "partition number (2) exceeds max configuration (2)")
}

func TestCreatePartitionAckCallbackSyncsLoadedPartition(t *testing.T) {
	core := initStreamingSystemAndCore(t)

	ctx := context.Background()
	dbName := "testDB" + funcutil.RandomString(10)
	collectionName := "testCollection" + funcutil.RandomString(10)
	partitionName := "testPartition" + funcutil.RandomString(10)
	schemaBytes, err := proto.Marshal(&schemapb.CollectionSchema{
		Name: collectionName,
		Fields: []*schemapb.FieldSchema{
			{Name: "field1", DataType: schemapb.DataType_Int64},
		},
	})
	require.NoError(t, err)

	status, err := core.CreateDatabase(ctx, &milvuspb.CreateDatabaseRequest{DbName: dbName})
	require.NoError(t, merr.CheckRPCCall(status, err))
	status, err = core.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Schema:         schemaBytes,
	})
	require.NoError(t, merr.CheckRPCCall(status, err))

	// The first sync fails, so the ack callback must retry until it succeeds.
	type syncCall struct{ collectionID, partitionID int64 }
	var calls []syncCall
	patch := mockey.Mock((*qvresource.Resources).AddPartition).To(func(_ *qvresource.Resources, ctx context.Context, collectionID UniqueID, partitionID UniqueID) error {
		calls = append(calls, syncCall{collectionID, partitionID})
		if len(calls) == 1 {
			return merr.WrapErrServiceNotReady("querycoord", 0, "initializing")
		}
		return nil
	}).Build()
	defer patch.UnPatch()

	status, err = core.CreatePartition(ctx, &milvuspb.CreatePartitionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		PartitionName:  partitionName,
	})
	require.NoError(t, merr.CheckRPCCall(status, err))

	coll, err := core.meta.GetCollectionByName(ctx, dbName, collectionName, typeutil.MaxTimestamp, false)
	require.NoError(t, err)
	partitionID, ok := core.meta.GetPartitionIDByName(coll.CollectionID, partitionName)
	require.True(t, ok)
	require.Len(t, calls, 2)
	for _, call := range calls {
		require.Equal(t, syncCall{coll.CollectionID, partitionID}, call)
	}
}
