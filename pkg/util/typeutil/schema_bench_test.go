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

package typeutil

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
)

func TestIsExternalCollectionEdgeCasesAndZeroAlloc(t *testing.T) {
	assert.False(t, IsExternalCollection(nil))
	assert.False(t, IsExternalCollection(&schemapb.CollectionSchema{}))

	normal := buildBenchCollectionSchema(true)
	assert.False(t, IsExternalCollection(normal))

	topLevelExternal := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "ext", DataType: schemapb.DataType_VarChar, ExternalField: "col_a"},
		},
	}
	assert.True(t, IsExternalCollection(topLevelExternal))

	structParentExternal := &schemapb.CollectionSchema{
		StructArrayFields: []*schemapb.StructArrayFieldSchema{
			{
				FieldID:       200,
				Name:          "s_ext",
				ExternalField: "struct_col",
				Fields: []*schemapb.FieldSchema{
					{FieldID: 201, Name: "sub", DataType: schemapb.DataType_Int64},
				},
			},
		},
	}
	assert.True(t, IsExternalCollection(structParentExternal))

	structChildExternal := &schemapb.CollectionSchema{
		StructArrayFields: []*schemapb.StructArrayFieldSchema{
			{
				FieldID: 200,
				Name:    "s",
				Fields: []*schemapb.FieldSchema{
					{FieldID: 201, Name: "sub", DataType: schemapb.DataType_Int64, ExternalField: "sub_col"},
				},
			},
		},
	}
	assert.True(t, IsExternalCollection(structChildExternal))

	allocs := testing.AllocsPerRun(100, func() {
		if IsExternalCollection(normal) {
			t.Fatal("unexpected true")
		}
	})
	assert.Equal(t, float64(0), allocs)
}

func buildBenchCollectionSchema(withStruct bool) *schemapb.CollectionSchema {
	fields := []*schemapb.FieldSchema{
		{FieldID: 0, Name: "RowID", DataType: schemapb.DataType_Int64},
		{FieldID: 1, Name: "Timestamp", DataType: schemapb.DataType_Int64},
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "s1", DataType: schemapb.DataType_Int64},
		{FieldID: 102, Name: "s2", DataType: schemapb.DataType_VarChar},
		{FieldID: 103, Name: "s3", DataType: schemapb.DataType_Float},
		{FieldID: 104, Name: "s4", DataType: schemapb.DataType_Bool},
		{FieldID: 105, Name: "s5", DataType: schemapb.DataType_JSON},
		{FieldID: 106, Name: "v1", DataType: schemapb.DataType_FloatVector},
		{FieldID: 107, Name: "v2", DataType: schemapb.DataType_FloatVector},
	}
	var structFields []*schemapb.StructArrayFieldSchema
	if withStruct {
		structFields = []*schemapb.StructArrayFieldSchema{
			{
				FieldID: 200,
				Name:    "struct_arr",
				Fields: []*schemapb.FieldSchema{
					{FieldID: 201, Name: "sf1", DataType: schemapb.DataType_VarChar},
					{FieldID: 202, Name: "sf2", DataType: schemapb.DataType_FloatVector},
				},
			},
		}
	}
	return &schemapb.CollectionSchema{
		Name:              "bench_collection",
		Fields:            fields,
		StructArrayFields: structFields,
	}
}

func BenchmarkIsExternalCollection(b *testing.B) {
	b.Run("Standard10Fields", func(b *testing.B) {
		schema := buildBenchCollectionSchema(false)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if IsExternalCollection(schema) {
				b.Fatal("unexpected external collection")
			}
		}
	})

	b.Run("WithStructArrayFields", func(b *testing.B) {
		schema := buildBenchCollectionSchema(true)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if IsExternalCollection(schema) {
				b.Fatal("unexpected external collection")
			}
		}
	})

	b.Run("Batch100KCollections", func(b *testing.B) {
		const numCollections = 100000
		schema := buildBenchCollectionSchema(false)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			for c := 0; c < numCollections; c++ {
				if IsExternalCollection(schema) {
					b.Fatal("unexpected external collection")
				}
			}
		}
	})
}
