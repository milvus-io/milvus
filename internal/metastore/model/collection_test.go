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

package model

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	pb "github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

var (
	colID        int64 = 1
	colName            = "c"
	fieldID      int64 = 101
	fieldName          = "field110"
	partID       int64 = 20
	partName           = "testPart"
	tenantID           = "tenant-1"
	functionID   int64 = 1
	functionName       = "test-bm25"
	typeParams         = []*commonpb.KeyValuePair{
		{
			Key:   "field110-k1",
			Value: "field110-v1",
		},
	}
	startPositions = []*commonpb.KeyDataPair{
		{
			Key:  "k1",
			Data: []byte{byte(1)},
		},
	}

	colModel = &Collection{
		TenantID:             tenantID,
		CollectionID:         colID,
		Name:                 colName,
		AutoID:               false,
		Description:          "none",
		Fields:               []*Field{fieldModel},
		StructArrayFields:    []*StructArrayField{structFieldModel},
		VirtualChannelNames:  []string{"vch"},
		PhysicalChannelNames: []string{"pch"},
		ShardsNum:            common.DefaultShardsNum,
		CreateTime:           1,
		StartPositions:       startPositions,
		ConsistencyLevel:     commonpb.ConsistencyLevel_Strong,
		Partitions: []*Partition{
			{
				PartitionID:               partID,
				PartitionName:             partName,
				PartitionCreatedTimestamp: 1,
			},
		},
		Properties: []*commonpb.KeyValuePair{
			{
				Key:   "k",
				Value: "v",
			},
		},
		ShardInfos: map[string]*ShardInfo{
			"vch": {
				PChannelName:         "pch",
				VChannelName:         "vch",
				LastTruncateTimeTick: 0,
			},
		},
	}

	deprecatedColPb = &pb.CollectionInfo{
		ID: colID,
		Schema: &schemapb.CollectionSchema{
			Name:              colName,
			Description:       "none",
			AutoID:            false,
			Fields:            []*schemapb.FieldSchema{filedSchemaPb},
			StructArrayFields: []*schemapb.StructArrayFieldSchema{structFieldPb},
		},
		CreateTime:                 1,
		PartitionIDs:               []int64{partID},
		PartitionNames:             []string{partName},
		PartitionCreatedTimestamps: []uint64{1},
		FieldIndexes: []*pb.FieldIndexInfo{
			{
				FiledID: fieldID,
				IndexID: indexID,
			},
		},
		VirtualChannelNames:  []string{"vch"},
		PhysicalChannelNames: []string{"pch"},
		ShardsNum:            common.DefaultShardsNum,
		StartPositions:       startPositions,
		ConsistencyLevel:     commonpb.ConsistencyLevel_Strong,
		Properties: []*commonpb.KeyValuePair{
			{
				Key:   "k",
				Value: "v",
			},
		},
	}
)

func TestUnmarshalCollectionModel(t *testing.T) {
	ret := UnmarshalCollectionModel(deprecatedColPb)
	ret.TenantID = tenantID
	assert.EqualExportedValues(t, colModel, ret)

	assert.Nil(t, UnmarshalCollectionModel(nil))
}

func TestMarshalCollectionModel(t *testing.T) {
	assert.Nil(t, MarshalCollectionModel(nil))
}

func TestCollection_GetPartitionNum(t *testing.T) {
	coll := &Collection{
		Partitions: []*Partition{
			{State: pb.PartitionState_PartitionCreated},
			{State: pb.PartitionState_PartitionCreating},
			{State: pb.PartitionState_PartitionCreated},
			{State: pb.PartitionState_PartitionDropping},
			{State: pb.PartitionState_PartitionCreated},
			{State: pb.PartitionState_PartitionDropped},
		},
	}
	assert.Equal(t, 3, coll.GetPartitionNum(true))
	assert.Equal(t, 6, coll.GetPartitionNum(false))
}

func TestCollection_Equal(t *testing.T) {
	equal := func(a, b Collection) bool {
		return a.Equal(b)
	}

	type args struct {
		a, b Collection
	}

	tests := []struct {
		name string
		args args
		want bool
	}{
		{
			args: args{
				a: Collection{TenantID: "aaa"},
				b: Collection{TenantID: "bbb"},
			},
			want: false,
		},
		{
			args: args{
				a: Collection{
					TenantID:   "aaa",
					Partitions: []*Partition{{PartitionName: "default"}},
				},
				b: Collection{
					TenantID: "aaa",
				},
			},
			want: false,
		},
		{
			args: args{
				a: Collection{
					TenantID:   "aaa",
					Partitions: []*Partition{{PartitionName: "default"}},
					Name:       "aaa",
				},
				b: Collection{
					TenantID:   "aaa",
					Partitions: []*Partition{{PartitionName: "default"}},
					Name:       "bbb",
				},
			},
			want: false,
		},
		{
			args: args{
				a: Collection{
					TenantID:    "aaa",
					Partitions:  []*Partition{{PartitionName: "default"}},
					Name:        "aaa",
					Description: "aaa",
				},
				b: Collection{
					TenantID:    "aaa",
					Partitions:  []*Partition{{PartitionName: "default"}},
					Name:        "aaa",
					Description: "bbb",
				},
			},
			want: false,
		},
		{
			args: args{
				a: Collection{
					TenantID:    "aaa",
					Partitions:  []*Partition{{PartitionName: "default"}},
					Name:        "aaa",
					Description: "aaa",
					AutoID:      false,
				},
				b: Collection{
					TenantID:    "aaa",
					Partitions:  []*Partition{{PartitionName: "default"}},
					Name:        "aaa",
					Description: "aaa",
					AutoID:      true,
				},
			},
			want: false,
		},
		{
			args: args{
				a: Collection{
					TenantID:    "aaa",
					Partitions:  []*Partition{{PartitionName: "default"}},
					Name:        "aaa",
					Description: "aaa",
					AutoID:      false,
					Fields: []*Field{{Name: "f1", TypeParams: []*commonpb.KeyValuePair{
						{Key: "dim", Value: "128"},
					}}},
				},
				b: Collection{
					TenantID:    "aaa",
					Partitions:  []*Partition{{PartitionName: "default"}},
					Name:        "aaa",
					Description: "aaa",
					AutoID:      false,
					Fields: []*Field{{Name: "f1", TypeParams: []*commonpb.KeyValuePair{
						{Key: "dim", Value: "256"},
					}}},
				},
			},
			want: false,
		},
		{
			args: args{
				a: Collection{
					TenantID:    "aaa",
					Partitions:  []*Partition{{PartitionName: "default"}},
					Name:        "aaa",
					Description: "aaa",
					AutoID:      false,
					Fields: []*Field{{Name: "f1", TypeParams: []*commonpb.KeyValuePair{
						{Key: "dim", Value: "128"},
					}}},
					ShardsNum: 1,
				},
				b: Collection{
					TenantID:    "aaa",
					Partitions:  []*Partition{{PartitionName: "default"}},
					Name:        "aaa",
					Description: "aaa",
					AutoID:      false,
					Fields: []*Field{{Name: "f1", TypeParams: []*commonpb.KeyValuePair{
						{Key: "dim", Value: "128"},
					}}},
					ShardsNum: 2,
				},
			},
			want: false,
		},
		{
			args: args{
				a: Collection{
					TenantID:    "aaa",
					Partitions:  []*Partition{{PartitionName: "default"}},
					Name:        "aaa",
					Description: "aaa",
					AutoID:      false,
					Fields: []*Field{{Name: "f1", TypeParams: []*commonpb.KeyValuePair{
						{Key: "dim", Value: "128"},
					}}},
					ShardsNum:        1,
					ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
				},
				b: Collection{
					TenantID:    "aaa",
					Partitions:  []*Partition{{PartitionName: "default"}},
					Name:        "aaa",
					Description: "aaa",
					AutoID:      false,
					Fields: []*Field{{Name: "f1", TypeParams: []*commonpb.KeyValuePair{
						{Key: "dim", Value: "128"},
					}}},
					ShardsNum:        1,
					ConsistencyLevel: commonpb.ConsistencyLevel_Bounded,
				},
			},
			want: false,
		},
		{
			args: args{
				a: Collection{
					TenantID:    "aaa",
					Partitions:  []*Partition{{PartitionName: "default"}},
					Name:        "aaa",
					Description: "aaa",
					AutoID:      false,
					Fields: []*Field{{Name: "f1", TypeParams: []*commonpb.KeyValuePair{
						{Key: "dim", Value: "128"},
					}}},
					ShardsNum:        1,
					ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
					Properties: []*commonpb.KeyValuePair{
						{Key: "ttl", Value: "200"},
					},
				},
				b: Collection{
					TenantID:    "aaa",
					Partitions:  []*Partition{{PartitionName: "default"}},
					Name:        "aaa",
					Description: "aaa",
					AutoID:      false,
					Fields: []*Field{{Name: "f1", TypeParams: []*commonpb.KeyValuePair{
						{Key: "dim", Value: "128"},
					}}},
					ShardsNum:        1,
					ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
					Properties: []*commonpb.KeyValuePair{
						{Key: "ttl", Value: "100"},
					},
				},
			},
			want: false,
		},
		{
			args: args{
				a: Collection{
					TenantID:    "aaa",
					Partitions:  []*Partition{{PartitionName: "default"}},
					Name:        "aaa",
					Description: "aaa",
					AutoID:      false,
					Fields: []*Field{{Name: "f1", TypeParams: []*commonpb.KeyValuePair{
						{Key: "dim", Value: "128"},
					}}},
					ShardsNum:        1,
					ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
					Properties: []*commonpb.KeyValuePair{
						{Key: "ttl", Value: "200"},
					},
					EnableDynamicField: false,
				},
				b: Collection{
					TenantID:    "aaa",
					Partitions:  []*Partition{{PartitionName: "default"}},
					Name:        "aaa",
					Description: "aaa",
					AutoID:      false,
					Fields: []*Field{{Name: "f1", TypeParams: []*commonpb.KeyValuePair{
						{Key: "dim", Value: "128"},
					}}},
					ShardsNum:        1,
					ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
					Properties: []*commonpb.KeyValuePair{
						{Key: "ttl", Value: "200"},
					},
					EnableDynamicField: true,
				},
			},
			want: false,
		},
		{
			args: args{
				a: Collection{
					TenantID:    "aaa",
					Partitions:  []*Partition{{PartitionName: "default"}},
					Name:        "aaa",
					Description: "aaa",
					AutoID:      false,
					Fields: []*Field{{Name: "f1", TypeParams: []*commonpb.KeyValuePair{
						{Key: "dim", Value: "128"},
					}}},
					ShardsNum:        1,
					ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
					Properties: []*commonpb.KeyValuePair{
						{Key: "ttl", Value: "200"},
					},
					EnableDynamicField: false,
				},
				b: Collection{
					TenantID:    "aaa",
					Partitions:  []*Partition{{PartitionName: "default"}},
					Name:        "aaa",
					Description: "aaa",
					AutoID:      false,
					Fields: []*Field{{Name: "f1", TypeParams: []*commonpb.KeyValuePair{
						{Key: "dim", Value: "128"},
					}}},
					ShardsNum:        1,
					ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
					Properties: []*commonpb.KeyValuePair{
						{Key: "ttl", Value: "200"},
					},
					EnableDynamicField: false,
				},
			},
			want: true,
		},
		{
			args: args{
				a: Collection{
					TenantID: "aaa",
					Fields: []*Field{{Name: "f1", TypeParams: []*commonpb.KeyValuePair{
						{Key: "dim", Value: "128"},
					}}},
					StructArrayFields: []*StructArrayField{
						{
							Name:        "f2",
							Description: "none",
							Fields: []*Field{{Name: "f3", TypeParams: []*commonpb.KeyValuePair{
								{Key: "dim", Value: "128"},
							}}},
						},
					},
				},
				b: Collection{
					TenantID: "aaa",
					Fields: []*Field{{Name: "f1", TypeParams: []*commonpb.KeyValuePair{
						{Key: "dim", Value: "128"},
					}}},
					StructArrayFields: []*StructArrayField{
						{
							Name:        "f2",
							Description: "none",
							Fields: []*Field{{Name: "f3", TypeParams: []*commonpb.KeyValuePair{
								{Key: "dim", Value: "128"},
							}}},
						},
					},
				},
			},
			want: true,
		},
		{
			args: args{
				a: Collection{
					TenantID: "aaa",
					Fields: []*Field{{Name: "f1", TypeParams: []*commonpb.KeyValuePair{
						{Key: "dim", Value: "128"},
					}}},
					StructArrayFields: []*StructArrayField{
						{
							Name:        "f2",
							Description: "none",
							Fields: []*Field{{Name: "f3", TypeParams: []*commonpb.KeyValuePair{
								{Key: "dim", Value: "128"},
							}}},
						},
					},
				},
				b: Collection{
					TenantID: "aaa",
					Fields: []*Field{{Name: "f1", TypeParams: []*commonpb.KeyValuePair{
						{Key: "dim", Value: "128"},
					}}},
					StructArrayFields: []*StructArrayField{
						{
							Name:        "f3",
							Description: "none",
							Fields: []*Field{{Name: "f3", TypeParams: []*commonpb.KeyValuePair{
								{Key: "dim", Value: "128"},
							}}},
						},
					},
				},
			},
			want: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := equal(tt.args.a, tt.args.b); got != tt.want {
				t.Errorf("equal() = %v, want %v, collection a: %v, collection b: %v", got, tt.want, tt.args.a, tt.args.b)
			}
		})
	}
}

func TestClone(t *testing.T) {
	collection := &Collection{
		TenantID:     "1",
		DBID:         2,
		CollectionID: 3,
		Partitions: []*Partition{
			{
				PartitionID:               4,
				PartitionName:             "5",
				PartitionCreatedTimestamp: 6,
				CollectionID:              7,
				State:                     pb.PartitionState_PartitionCreated,
			},
			{
				PartitionID:               8,
				PartitionName:             "9",
				PartitionCreatedTimestamp: 10,
				CollectionID:              11,
				State:                     pb.PartitionState_PartitionCreating,
			},
		},
		Name:        "12",
		DBName:      "13",
		Description: "14",
		AutoID:      true,
		Fields: []*Field{
			{
				FieldID:          15,
				Name:             "16",
				IsPrimaryKey:     false,
				Description:      "17",
				DataType:         schemapb.DataType_Double,
				TypeParams:       []*commonpb.KeyValuePair{{Key: "18", Value: "19"}},
				IndexParams:      []*commonpb.KeyValuePair{{Key: "20", Value: "21"}},
				AutoID:           true,
				State:            schemapb.FieldState_FieldDropping,
				IsDynamic:        true,
				IsPartitionKey:   false,
				IsClusteringKey:  true,
				IsFunctionOutput: false,
				DefaultValue:     nil,
				ElementType:      schemapb.DataType_String,
				Nullable:         true,
			},
			{
				FieldID:          22,
				Name:             "23",
				IsPrimaryKey:     true,
				Description:      "24",
				DataType:         schemapb.DataType_FloatVector,
				TypeParams:       []*commonpb.KeyValuePair{{Key: "25", Value: "26"}},
				IndexParams:      []*commonpb.KeyValuePair{{Key: "27", Value: "28"}},
				AutoID:           true,
				State:            schemapb.FieldState_FieldCreating,
				IsDynamic:        true,
				IsPartitionKey:   false,
				IsClusteringKey:  true,
				IsFunctionOutput: false,
				DefaultValue:     nil,
				ElementType:      schemapb.DataType_VarChar,
				Nullable:         true,
			},
		},
		StructArrayFields: []*StructArrayField{
			{
				FieldID:     25,
				Name:        "26",
				Description: "none",
				Fields: []*Field{{FieldID: 27, Name: "28", TypeParams: []*commonpb.KeyValuePair{
					{Key: "dim", Value: "128"},
				}}},
			},
		},
		Functions: []*Function{
			{
				ID:               functionID,
				Name:             functionName,
				Type:             schemapb.FunctionType_BM25,
				InputFieldIDs:    []int64{101},
				InputFieldNames:  []string{"text"},
				OutputFieldIDs:   []int64{103},
				OutputFieldNames: []string{"sparse"},
			},
		},
		VirtualChannelNames:  []string{"c1", "c2"},
		PhysicalChannelNames: []string{"c3", "c4"},
		ShardsNum:            2,
		StartPositions:       startPositions,
		CreateTime:           1234,
		ConsistencyLevel:     commonpb.ConsistencyLevel_Eventually,
		Aliases:              []string{"a1", "a2"},
		Properties:           []*commonpb.KeyValuePair{{Key: "32", Value: "33"}},
		State:                pb.CollectionState_CollectionCreated,
		EnableDynamicField:   true,
		ShardInfos: map[string]*ShardInfo{
			"c1": {
				PChannelName:         "c3",
				VChannelName:         "c1",
				LastTruncateTimeTick: 0,
			},
			"c2": {
				PChannelName:         "c4",
				VChannelName:         "c2",
				LastTruncateTimeTick: 0,
			},
		},
	}

	clone1 := collection.Clone()
	assert.Equal(t, clone1, collection)
	clone2 := collection.ShallowClone()
	assert.Equal(t, clone2, collection)
}

func TestApplyUpdates_ExternalSpecMaskOnlyOverwriteNonEmpty(t *testing.T) {
	mkBody := func(src, spec string) (*message.AlterCollectionMessageHeader, *message.AlterCollectionMessageBody) {
		hdr := &message.AlterCollectionMessageHeader{
			UpdateMask: &fieldmaskpb.FieldMask{
				Paths: []string{message.FieldMaskCollectionExternalSpec},
			},
		}
		body := &message.AlterCollectionMessageBody{
			Updates: &messagespb.AlterCollectionMessageUpdates{
				Schema: &schemapb.CollectionSchema{
					ExternalSource: src,
					ExternalSpec:   spec,
				},
			},
		}
		return hdr, body
	}

	t.Run("both empty preserves existing", func(t *testing.T) {
		c := &Collection{ExternalSource: "s3://orig", ExternalSpec: `{"format":"parquet"}`}
		hdr, body := mkBody("", "")
		c.ApplyUpdates(hdr, body)
		assert.Equal(t, "s3://orig", c.ExternalSource)
		assert.Equal(t, `{"format":"parquet"}`, c.ExternalSpec)
	})

	t.Run("source only overwrites source preserves spec", func(t *testing.T) {
		c := &Collection{ExternalSource: "s3://orig", ExternalSpec: `{"format":"parquet"}`}
		hdr, body := mkBody("s3://new", "")
		c.ApplyUpdates(hdr, body)
		assert.Equal(t, "s3://new", c.ExternalSource)
		assert.Equal(t, `{"format":"parquet"}`, c.ExternalSpec)
	})

	t.Run("spec only overwrites spec preserves source", func(t *testing.T) {
		c := &Collection{ExternalSource: "s3://orig", ExternalSpec: `{"format":"parquet"}`}
		hdr, body := mkBody("", `{"format":"lance"}`)
		c.ApplyUpdates(hdr, body)
		assert.Equal(t, "s3://orig", c.ExternalSource)
		assert.Equal(t, `{"format":"lance"}`, c.ExternalSpec)
	})

	t.Run("both overwrite both", func(t *testing.T) {
		c := &Collection{ExternalSource: "s3://orig", ExternalSpec: `{"format":"parquet"}`}
		hdr, body := mkBody("s3://new", `{"format":"lance"}`)
		c.ApplyUpdates(hdr, body)
		assert.Equal(t, "s3://new", c.ExternalSource)
		assert.Equal(t, `{"format":"lance"}`, c.ExternalSpec)
	})
}

func TestCollection_IgnoresDoPhysicalBackfill(t *testing.T) {
	coll := UnmarshalCollectionModel(&pb.CollectionInfo{
		ID: colID,
		Schema: &schemapb.CollectionSchema{
			Name:               colName,
			DoPhysicalBackfill: true,
		},
	})

	assert.False(t, coll.ToCollectionSchemaPB().GetDoPhysicalBackfill())
	assert.False(t, MarshalCollectionModel(coll).GetSchema().GetDoPhysicalBackfill())

	coll.ApplyUpdates(
		&message.AlterCollectionMessageHeader{UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{message.FieldMaskCollectionSchema}}},
		&message.AlterCollectionMessageBody{Updates: &messagespb.AlterCollectionMessageUpdates{Schema: &schemapb.CollectionSchema{
			Version:            3,
			Fields:             []*schemapb.FieldSchema{filedSchemaPb},
			Functions:          []*schemapb.FunctionSchema{functionSchemaPb},
			StructArrayFields:  []*schemapb.StructArrayFieldSchema{structFieldPb},
			DoPhysicalBackfill: true,
		}}},
	)
	assert.False(t, coll.ToCollectionSchemaPB().GetDoPhysicalBackfill())

	marshaled := MarshalCollectionModelWithOption(coll, WithFields(), WithPartitions(), WithStructArrayFields())
	assert.False(t, marshaled.GetSchema().GetDoPhysicalBackfill())
	assert.Len(t, marshaled.GetSchema().GetFields(), 1)
	assert.Len(t, marshaled.GetSchema().GetStructArrayFields(), 1)

	schema := coll.ToCollectionSchemaPB()
	assert.False(t, schema.GetDoPhysicalBackfill())
	assert.EqualValues(t, 3, schema.GetVersion())
	assert.Len(t, schema.GetFields(), 1)
	assert.Len(t, schema.GetFunctions(), 1)
}

func TestCollection_ToCollectionSchemaPB(t *testing.T) {
	// All schema-level fields populated with non-zero values so a future
	// addition that forgets to wire ToCollectionSchemaPB will trip an
	// assertion below — this is the tripwire that prevents the historical
	// "missing ExternalSource on broadcast" class of bugs from recurring.
	props := []*commonpb.KeyValuePair{{Key: "k", Value: "v"}}
	coll := &Collection{
		Name:               "c",
		DBName:             "db",
		Description:        "desc",
		AutoID:             true,
		Fields:             []*Field{fieldModel},
		StructArrayFields:  []*StructArrayField{structFieldModel},
		Functions:          []*Function{functionModel},
		EnableDynamicField: true,
		Properties:         props,
		SchemaVersion:      7,
		FileResourceIds:    []int64{11, 22},
		ExternalSource:     "s3://bucket/dataset",
		ExternalSpec:       `{"format":"parquet"}`,
	}

	schema := coll.ToCollectionSchemaPB()

	assert.Equal(t, "c", schema.GetName())
	assert.Equal(t, "db", schema.GetDbName())
	assert.Equal(t, "desc", schema.GetDescription())
	assert.True(t, schema.GetAutoID())
	assert.Equal(t, CloneFields(coll.Fields), schema.GetFields())
	assert.Equal(t, MarshalStructArrayFieldModels(coll.StructArrayFields), schema.GetStructArrayFields())
	assert.Equal(t, MarshalFunctionModels(coll.Functions), schema.GetFunctions())
	assert.True(t, schema.GetEnableDynamicField())
	assert.Equal(t, props, schema.GetProperties())
	assert.Equal(t, int32(7), schema.GetVersion())
	assert.Equal(t, []int64{11, 22}, schema.GetFileResourceIds())
	assert.Equal(t, "s3://bucket/dataset", schema.GetExternalSource())
	assert.Equal(t, `{"format":"parquet"}`, schema.GetExternalSpec())
}

// SchemaView reports what ToCollectionSchemaPB does, but shares the
// model's field schemas instead of copying them.
func TestSchemaView_SharesFields(t *testing.T) {
	full := &Collection{
		Name:        "c",
		DBName:      "db",
		Description: "desc",
		AutoID:      true,
		Fields: []*Field{
			CloneField(fieldModel),
			{FieldID: 102, Name: "creating", DataType: schemapb.DataType_Int64, State: schemapb.FieldState_FieldCreating},
		},
		StructArrayFields:  []*StructArrayField{structFieldModel.Clone()},
		Functions:          []*Function{functionModel},
		EnableDynamicField: true,
		Properties:         []*commonpb.KeyValuePair{{Key: "k", Value: "v"}},
		SchemaVersion:      7,
		FileResourceIds:    []int64{11, 22},
		ExternalSource:     "s3://bucket/dataset",
		ExternalSpec:       `{"format":"parquet"}`,
	}
	tests := []struct {
		name string
		coll *Collection
	}{
		{"all schema fields set", full},
		{"no fields", &Collection{Name: "empty"}},
		{"empty struct field", &Collection{Name: "s", StructArrayFields: []*StructArrayField{{FieldID: 200, Name: "s"}}}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			coll := tc.coll
			view := coll.SchemaView()
			assert.True(t, proto.Equal(coll.ToCollectionSchemaPB(), view))
			require.Len(t, view.GetFields(), len(coll.Fields))
			if len(coll.Fields) > 0 {
				assert.True(t, &view.Fields[0] == &coll.Fields[0], "view shares the model's field slice")
			}
			for i, field := range coll.Fields {
				assert.Same(t, field, view.Fields[i])
			}
			require.Len(t, view.GetStructArrayFields(), len(coll.StructArrayFields))
			for i, structField := range coll.StructArrayFields {
				require.Len(t, view.StructArrayFields[i].GetFields(), len(structField.Fields))
				for j, sub := range structField.Fields {
					assert.Same(t, sub, view.StructArrayFields[i].Fields[j])
				}
			}
		})
	}

	// The view is clipped: appending to it reallocates rather than writing
	// into the model's spare capacity.
	coll := &Collection{Fields: make([]*Field, 1, 4)}
	coll.Fields[0] = CloneField(fieldModel)
	view := coll.SchemaView()
	view.Fields = append(view.Fields, &Field{FieldID: 999})
	assert.Nil(t, coll.Fields[:2][1])

	// ToCollectionSchemaPB still copies: writes into it leave the model
	// alone.
	schema := full.ToCollectionSchemaPB()
	schema.Fields[0].Description = "changed"
	schema.StructArrayFields[0].Fields[0].Description = "changed"
	assert.NotEqual(t, "changed", full.Fields[0].GetDescription())
	assert.NotEqual(t, "changed", full.StructArrayFields[0].Fields[0].GetDescription())
}

func TestSplitCollectionRoundTrip(t *testing.T) {
	image := MarshalCollectionModel(colModel)
	image.ShardModulus = 7
	image.ShardInfos[0] = &pb.CollectionShardInfo{
		State:                pb.ShardState_ShardSplitTargetPreparing,
		Residues:             []uint32{1, 4},
		LastTruncateTimeTick: 2,
		SplitSourceVchannel:  "src_vch",
	}
	collection := UnmarshalCollectionModel(image)
	for _, copy := range []*Collection{collection, collection.ShallowClone(), collection.Clone()} {
		got := MarshalCollectionModel(copy)
		require.Equal(t, image.ShardModulus, got.ShardModulus)
		require.True(t, proto.Equal(image.ShardInfos[0], got.ShardInfos[0]))
		require.Equal(t, "src_vch", got.ShardInfos[0].GetSplitSourceVchannel())
	}
	clone := collection.Clone()
	clone.ShardInfos["vch"].Residues[0] = 6
	require.Equal(t, uint32(1), collection.ShardInfos["vch"].Residues[0])

	// Exercise DDLChannels and UnmarshalShardInfos directly.
	c := &Collection{
		VirtualChannelNames:  []string{"s", "u", "t0", "t1"},
		PhysicalChannelNames: []string{"p0", "p1", "p2", "p3"},
		ShardInfos: UnmarshalShardInfos(
			[]string{"s", "u", "t0", "t1"},
			[]string{"p0", "p1", "p2", "p3"},
			[]*pb.CollectionShardInfo{
				{State: pb.ShardState_ShardSplitSourcePreparing},
				{State: pb.ShardState_ShardNormal, Residues: []uint32{1, 3}},
				{State: pb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{0}},
				{State: pb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{2}},
			},
		),
	}
	require.Equal(t, []string{"s", "u", "t0", "t1"}, c.DDLChannels())
	c.ShardInfos["s"].State = pb.ShardState_ShardRetired
	require.Equal(t, []string{"u", "t0", "t1"}, c.DDLChannels())
	marshaled := c.MarshalShardInfos()
	require.Len(t, marshaled, 4)
	require.Equal(t, pb.ShardState_ShardRetired, marshaled[0].GetState())
	require.Equal(t, []uint32{0}, marshaled[2].GetResidues())

	// Missing ShardInfo entry defaults to empty CollectionShardInfo.
	delete(c.ShardInfos, "u")
	require.Zero(t, c.MarshalShardInfos()[1].GetLastTruncateTimeTick())

	// HasActiveShardSplit reports true only for Preparing/Fenced states;
	// HasFencedShardSplit reports true only for Fenced state.
	require.True(t, c.HasActiveShardSplit())
	require.False(t, c.HasFencedShardSplit())
	c.ShardInfos["t0"].State = pb.ShardState_ShardNormal
	c.ShardInfos["t1"].State = pb.ShardState_ShardNormal
	require.False(t, c.HasActiveShardSplit())
	require.False(t, c.HasFencedShardSplit())
	c.ShardInfos["s"].State = pb.ShardState_ShardFenced
	require.True(t, c.HasActiveShardSplit())
	require.True(t, c.HasFencedShardSplit())
	c.ShardInfos["s"].State = pb.ShardState_ShardRetired
	require.False(t, c.HasActiveShardSplit())
	require.False(t, c.HasFencedShardSplit())
}
