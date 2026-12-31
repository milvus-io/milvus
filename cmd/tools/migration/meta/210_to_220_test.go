package meta

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/cmd/tools/migration/versions"
	"github.com/milvus-io/milvus/internal/metastore/kv/rootcoord"
	pb "github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
)

func TestCollection210ToCollection220(t *testing.T) {
	t.Run("tombstone", func(t *testing.T) {
		require.Nil(t, collection210ToCollection220(nil))
		value, err := marshalCollection220(nil, versions.Version210)
		require.NoError(t, err)
		require.True(t, rootcoord.IsTombstone(value))
	})

	t.Run("embedded partitions", func(t *testing.T) {
		source := &pb.CollectionInfo{
			ID: 42,
			Schema: &schemapb.CollectionSchema{
				Name:              "books",
				Fields:            []*schemapb.FieldSchema{{FieldID: 101, Name: "title"}},
				StructArrayFields: []*schemapb.StructArrayFieldSchema{{FieldID: 102, Name: "authors"}},
			},
			PartitionIDs:               []int64{11, 7},
			PartitionNames:             []string{"_default", "fiction"},
			PartitionCreatedTimestamps: []uint64{100, 200},
		}
		got := collection210ToCollection220(source)
		require.NotNil(t, got)
		require.Equal(t, source.ID, got.CollectionID)
		require.Equal(t, source.Schema.Name, got.Name)
		require.Len(t, got.Partitions, 2)
		for i, partition := range got.Partitions {
			require.NotNil(t, partition)
			require.Equal(t, source.PartitionIDs[i], partition.PartitionID)
			require.Equal(t, source.PartitionNames[i], partition.PartitionName)
			require.Equal(t, source.PartitionCreatedTimestamps[i], partition.PartitionCreatedTimestamp)
		}

		value, err := marshalCollection220(got, versions.Version210)
		require.NoError(t, err)
		info := &pb.CollectionInfo{}
		require.NoError(t, proto.Unmarshal([]byte(value), info))
		require.Equal(t, source.PartitionIDs, info.PartitionIDs)
		require.Equal(t, source.PartitionNames, info.PartitionNames)
		require.Equal(t, source.PartitionCreatedTimestamps, info.PartitionCreatedTimestamps)
		require.Len(t, info.Schema.Fields, 1)
		require.Len(t, info.Schema.StructArrayFields, 1)

		value, err = marshalCollection220(got, versions.Version220)
		require.NoError(t, err)
		require.NoError(t, proto.Unmarshal([]byte(value), info))
		require.Empty(t, info.PartitionIDs)
		require.Empty(t, info.Schema.Fields)
		require.Empty(t, info.Schema.StructArrayFields)
	})
}
