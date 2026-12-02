package segcore_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/util/mock_segcore"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestCollection(t *testing.T) {
	paramtable.Init()
	schema := mock_segcore.GenTestCollectionSchema("test", schemapb.DataType_Int64, false)
	indexMeta := mock_segcore.GenTestIndexMeta(1, schema)
	ccollection, err := segcore.CreateCCollection(&segcore.CreateCCollectionRequest{
		CollectionID: 1,
		Schema:       schema,
		IndexMeta:    indexMeta,
	})
	assert.NoError(t, err)
	assert.NotNil(t, ccollection)
	assert.NotNil(t, ccollection.Schema())
	assert.NotNil(t, ccollection.IndexMeta())
	assert.Equal(t, int64(1), ccollection.ID())
	defer ccollection.Release()
}

func TestLoadFieldsWithUnusedMalformedGeometryDefault(t *testing.T) {
	paramtable.Init()
	schema := mock_segcore.GenTestCollectionSchema("partial_load", schemapb.DataType_Int64, false)
	var loaded []int64
	for _, field := range schema.GetFields() {
		loaded = append(loaded, field.GetFieldID())
	}
	schema.Fields = append(schema.Fields, &schemapb.FieldSchema{
		FieldID: 1000, Name: "historical_geo", DataType: schemapb.DataType_Geometry, Nullable: true,
		DefaultValue: &schemapb.ValueField{Data: &schemapb.ValueField_StringData{StringData: "invalid WKT"}},
	})
	coll, err := segcore.CreateCCollection(&segcore.CreateCCollectionRequest{
		CollectionID: 1, Schema: schema, LoadFieldList: loaded,
	})
	require.NoError(t, err)
	coll.Release()
}
