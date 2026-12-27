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

package queryutil

import (
	"context"
	"fmt"
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/reduce/orderby"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// makePKField creates a PK field (position 0 in segcore layout).
func makePKField(ids []int64) *schemapb.FieldData {
	return &schemapb.FieldData{
		Type:      schemapb.DataType_Int64,
		FieldName: "pk",
		FieldId:   1,
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_LongData{
					LongData: &schemapb.LongArray{Data: ids},
				},
			},
		},
	}
}

func TestOrderByLimitOperator_Name(t *testing.T) {
	op := NewOrderByLimitOperator(nil, 0)
	assert.Equal(t, OpOrderByLimit, op.Name())
}

func TestOrderByLimitOperator_EmptyInput(t *testing.T) {
	orderByFields := []*orderby.OrderByField{
		{FieldID: 2, FieldName: "value", Ascending: true, DataType: schemapb.DataType_Int64},
	}
	op := NewOrderByLimitOperator(orderByFields, 0)
	ctx := context.Background()

	result := &internalpb.RetrieveResults{}
	outputs, err := op.Run(ctx, nil, result)
	require.NoError(t, err)
	assert.NotNil(t, outputs[0])
}

func TestOrderByLimitOperator_SingleRow(t *testing.T) {
	orderByFields := []*orderby.OrderByField{
		{FieldID: 2, FieldName: "value", Ascending: true, DataType: schemapb.DataType_Int64},
	}
	op := NewOrderByLimitOperator(orderByFields, 0)
	ctx := context.Background()

	result := &internalpb.RetrieveResults{
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{1}},
			},
		},
		FieldsData: []*schemapb.FieldData{
			makePKField([]int64{1}),
			{
				Type:      schemapb.DataType_Int64,
				FieldName: "value",
				FieldId:   2,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_LongData{
							LongData: &schemapb.LongArray{Data: []int64{100}},
						},
					},
				},
			},
		},
	}

	outputs, err := op.Run(ctx, nil, result)
	require.NoError(t, err)

	sorted := outputs[0].(*internalpb.RetrieveResults)
	assert.Equal(t, int64(1), sorted.GetIds().GetIntId().GetData()[0])
}

func TestOrderByLimitOperator_NullableCompactVectorWithoutIDsUsesLogicalRows(t *testing.T) {
	orderByFields := []*orderby.OrderByField{
		{FieldID: 2, FieldName: "value", Ascending: true, DataType: schemapb.DataType_Int64},
	}
	op := NewOrderByLimitOperator(orderByFields, 0)
	ctx := context.Background()

	result := &internalpb.RetrieveResults{
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_FloatVector,
				FieldName: "nullable_vec",
				FieldId:   100,
				Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
					ValidData: []bool{true, false, true},
					Dim:       2,
					Data: &schemapb.VectorField_FloatVector{
						FloatVector: &schemapb.FloatArray{Data: []float32{1, 2, 3, 4}},
					},
				}},
			},
			{
				Type:      schemapb.DataType_Int64,
				FieldName: "value",
				FieldId:   2,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_LongData{
						LongData: &schemapb.LongArray{Data: []int64{30, 10, 20}},
					},
				}},
			},
		},
	}

	outputs, err := op.Run(ctx, nil, result)
	require.NoError(t, err)

	sorted := outputs[0].(*internalpb.RetrieveResults)
	require.Len(t, sorted.GetFieldsData(), 2)
	assert.Equal(t, []int64{10, 20, 30}, sorted.GetFieldsData()[1].GetScalars().GetLongData().GetData())
	assert.Equal(t, []bool{false, true, true}, typeutil.GetFieldDataValidData(sorted.GetFieldsData()[0]))
	assert.Equal(t, []float32{3, 4, 1, 2}, sorted.GetFieldsData()[0].GetVectors().GetFloatVector().GetData())
}

func TestOrderByLimitOperator_SortAscending(t *testing.T) {
	orderByFields := []*orderby.OrderByField{
		{FieldID: 2, FieldName: "value", Ascending: true, DataType: schemapb.DataType_Int64},
	}
	op := NewOrderByLimitOperator(orderByFields, 0)
	ctx := context.Background()

	result := &internalpb.RetrieveResults{
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{3, 1, 2}},
			},
		},
		FieldsData: []*schemapb.FieldData{
			makePKField([]int64{3, 1, 2}),
			{
				Type:      schemapb.DataType_Int64,
				FieldName: "value",
				FieldId:   2,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_LongData{
							LongData: &schemapb.LongArray{Data: []int64{300, 100, 200}},
						},
					},
				},
			},
		},
	}

	outputs, err := op.Run(ctx, nil, result)
	require.NoError(t, err)

	sorted := outputs[0].(*internalpb.RetrieveResults)
	values := sorted.GetFieldsData()[1].GetScalars().GetLongData().GetData()
	assert.Equal(t, int64(100), values[0])
	assert.Equal(t, int64(200), values[1])
	assert.Equal(t, int64(300), values[2])
}

func TestOrderByLimitOperator_SortDescending(t *testing.T) {
	orderByFields := []*orderby.OrderByField{
		{FieldID: 2, FieldName: "value", Ascending: false, DataType: schemapb.DataType_Int64},
	}
	op := NewOrderByLimitOperator(orderByFields, 0)
	ctx := context.Background()

	result := &internalpb.RetrieveResults{
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{1, 3, 2}},
			},
		},
		FieldsData: []*schemapb.FieldData{
			makePKField([]int64{1, 3, 2}),
			{
				Type:      schemapb.DataType_Int64,
				FieldName: "value",
				FieldId:   2,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_LongData{
							LongData: &schemapb.LongArray{Data: []int64{100, 300, 200}},
						},
					},
				},
			},
		},
	}

	outputs, err := op.Run(ctx, nil, result)
	require.NoError(t, err)

	sorted := outputs[0].(*internalpb.RetrieveResults)
	values := sorted.GetFieldsData()[1].GetScalars().GetLongData().GetData()
	assert.Equal(t, int64(300), values[0])
	assert.Equal(t, int64(200), values[1])
	assert.Equal(t, int64(100), values[2])
}

func TestOrderByLimitOperator_SortStrings(t *testing.T) {
	orderByFields := []*orderby.OrderByField{
		{FieldID: 2, FieldName: "name", Ascending: true, DataType: schemapb.DataType_VarChar},
	}
	op := NewOrderByLimitOperator(orderByFields, 0)
	ctx := context.Background()

	result := &internalpb.RetrieveResults{
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{3, 1, 2, 4}},
			},
		},
		FieldsData: []*schemapb.FieldData{
			makePKField([]int64{3, 1, 2, 4}),
			{
				Type:      schemapb.DataType_VarChar,
				FieldName: "name",
				FieldId:   2,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_StringData{
							StringData: &schemapb.StringArray{Data: []string{"Charlie", "Alice", "Bob", "David"}},
						},
					},
				},
			},
		},
	}

	outputs, err := op.Run(ctx, nil, result)
	require.NoError(t, err)

	sorted := outputs[0].(*internalpb.RetrieveResults)
	names := sorted.GetFieldsData()[1].GetScalars().GetStringData().GetData()
	assert.Equal(t, "Alice", names[0])
	assert.Equal(t, "Bob", names[1])
	assert.Equal(t, "Charlie", names[2])
	assert.Equal(t, "David", names[3])
}

func TestOrderByLimitOperator_MultipleFields(t *testing.T) {
	orderByFields := []*orderby.OrderByField{
		{FieldID: 2, FieldName: "category", Ascending: true, DataType: schemapb.DataType_Int32},
		{FieldID: 3, FieldName: "value", Ascending: false, DataType: schemapb.DataType_Int64},
	}
	op := NewOrderByLimitOperator(orderByFields, 0)
	ctx := context.Background()

	result := &internalpb.RetrieveResults{
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{1, 2, 3, 4}},
			},
		},
		FieldsData: []*schemapb.FieldData{
			makePKField([]int64{1, 2, 3, 4}),
			{
				Type:      schemapb.DataType_Int32,
				FieldName: "category",
				FieldId:   2,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_IntData{
							IntData: &schemapb.IntArray{Data: []int32{2, 1, 1, 2}},
						},
					},
				},
			},
			{
				Type:      schemapb.DataType_Int64,
				FieldName: "value",
				FieldId:   3,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_LongData{
							LongData: &schemapb.LongArray{Data: []int64{100, 200, 300, 50}},
						},
					},
				},
			},
		},
	}

	outputs, err := op.Run(ctx, nil, result)
	require.NoError(t, err)

	sorted := outputs[0].(*internalpb.RetrieveResults)
	categories := sorted.GetFieldsData()[1].GetScalars().GetIntData().GetData()
	values := sorted.GetFieldsData()[2].GetScalars().GetLongData().GetData()

	// Sorted by category ASC, then value DESC:
	// (cat=1, val=300), (cat=1, val=200), (cat=2, val=100), (cat=2, val=50)
	assert.Equal(t, int32(1), categories[0])
	assert.Equal(t, int64(300), values[0])
	assert.Equal(t, int32(1), categories[1])
	assert.Equal(t, int64(200), values[1])
	assert.Equal(t, int32(2), categories[2])
	assert.Equal(t, int64(100), values[2])
	assert.Equal(t, int32(2), categories[3])
	assert.Equal(t, int64(50), values[3])
}

func TestOrderByLimitOperator_PartialSort(t *testing.T) {
	orderByFields := []*orderby.OrderByField{
		{FieldID: 2, FieldName: "value", Ascending: true, DataType: schemapb.DataType_Int64},
	}
	// topK=2 → only need top-2 rows out of 5
	op := NewOrderByLimitOperator(orderByFields, 2)
	ctx := context.Background()

	result := &internalpb.RetrieveResults{
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{5, 1, 4, 2, 3}},
			},
		},
		FieldsData: []*schemapb.FieldData{
			makePKField([]int64{5, 1, 4, 2, 3}),
			{
				Type:      schemapb.DataType_Int64,
				FieldName: "value",
				FieldId:   2,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_LongData{
							LongData: &schemapb.LongArray{Data: []int64{500, 100, 400, 200, 300}},
						},
					},
				},
			},
		},
	}

	outputs, err := op.Run(ctx, nil, result)
	require.NoError(t, err)

	sorted := outputs[0].(*internalpb.RetrieveResults)
	values := sorted.GetFieldsData()[1].GetScalars().GetLongData().GetData()
	ids := sorted.GetIds().GetIntId().GetData()

	// Partial sort returns top-2 sorted: 100, 200
	require.Len(t, values, 2)
	assert.Equal(t, int64(100), values[0])
	assert.Equal(t, int64(200), values[1])
	assert.Equal(t, int64(1), ids[0])
	assert.Equal(t, int64(2), ids[1])
}

func TestOrderByLimitOperator_TopKWithOffset(t *testing.T) {
	orderByFields := []*orderby.OrderByField{
		{FieldID: 2, FieldName: "value", Ascending: true, DataType: schemapb.DataType_Int64},
	}
	// topK=3 (offset=1 + limit=2, caller passes offset+limit as topK)
	op := NewOrderByLimitOperator(orderByFields, 3)
	ctx := context.Background()

	result := &internalpb.RetrieveResults{
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{5, 1, 4, 2, 3}},
			},
		},
		FieldsData: []*schemapb.FieldData{
			makePKField([]int64{5, 1, 4, 2, 3}),
			{
				Type:      schemapb.DataType_Int64,
				FieldName: "value",
				FieldId:   2,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_LongData{
							LongData: &schemapb.LongArray{Data: []int64{500, 100, 400, 200, 300}},
						},
					},
				},
			},
		},
	}

	outputs, err := op.Run(ctx, nil, result)
	require.NoError(t, err)

	sorted := outputs[0].(*internalpb.RetrieveResults)
	values := sorted.GetFieldsData()[1].GetScalars().GetLongData().GetData()

	// Returns top-3 sorted: 100, 200, 300
	require.Len(t, values, 3)
	assert.Equal(t, int64(100), values[0])
	assert.Equal(t, int64(200), values[1])
	assert.Equal(t, int64(300), values[2])
}

func TestSelectTopKRowIndices(t *testing.T) {
	result := &internalpb.RetrieveResults{
		FieldsData: []*schemapb.FieldData{
			makeStringField(102, "region", []string{"a", "z", "a"}),
			makeInt64Field(101, "tenant", []int64{2, 1, 1}),
		},
	}
	order := []*orderby.OrderByField{
		{FieldID: 101, FieldName: "tenant", Ascending: true, NullsFirst: true, DataType: schemapb.DataType_Int64},
		{FieldID: 102, FieldName: "region", Ascending: true, NullsFirst: true, DataType: schemapb.DataType_VarChar},
	}

	indices, err := SelectTopKRowIndices(t.Context(), result, order, []int{1, 0}, 2)
	require.NoError(t, err)
	assert.Equal(t, []int{2, 1}, indices)
}

func TestOrderByLimitOperator_PartialSortDescending(t *testing.T) {
	orderByFields := []*orderby.OrderByField{
		{FieldID: 2, FieldName: "value", Ascending: false, DataType: schemapb.DataType_Int64},
	}
	// topK=2 → top-2 in DESC order
	op := NewOrderByLimitOperator(orderByFields, 2)
	ctx := context.Background()

	result := &internalpb.RetrieveResults{
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{1, 5, 3, 2, 4}},
			},
		},
		FieldsData: []*schemapb.FieldData{
			makePKField([]int64{1, 5, 3, 2, 4}),
			{
				Type:      schemapb.DataType_Int64,
				FieldName: "value",
				FieldId:   2,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_LongData{
							LongData: &schemapb.LongArray{Data: []int64{100, 500, 300, 200, 400}},
						},
					},
				},
			},
		},
	}

	outputs, err := op.Run(ctx, nil, result)
	require.NoError(t, err)

	sorted := outputs[0].(*internalpb.RetrieveResults)
	values := sorted.GetFieldsData()[1].GetScalars().GetLongData().GetData()

	// Top-2 descending: 500, 400
	require.Len(t, values, 2)
	assert.Equal(t, int64(500), values[0])
	assert.Equal(t, int64(400), values[1])
}

func TestOrderByLimitOperator_TopKExceedsRows(t *testing.T) {
	orderByFields := []*orderby.OrderByField{
		{FieldID: 2, FieldName: "value", Ascending: true, DataType: schemapb.DataType_Int64},
	}
	// topK=100 exceeds row count → should fall back to full sort
	op := NewOrderByLimitOperator(orderByFields, 100)
	ctx := context.Background()

	result := &internalpb.RetrieveResults{
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{3, 1, 2}},
			},
		},
		FieldsData: []*schemapb.FieldData{
			makePKField([]int64{3, 1, 2}),
			{
				Type:      schemapb.DataType_Int64,
				FieldName: "value",
				FieldId:   2,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_LongData{
							LongData: &schemapb.LongArray{Data: []int64{300, 100, 200}},
						},
					},
				},
			},
		},
	}

	outputs, err := op.Run(ctx, nil, result)
	require.NoError(t, err)

	sorted := outputs[0].(*internalpb.RetrieveResults)
	values := sorted.GetFieldsData()[1].GetScalars().GetLongData().GetData()

	// Full sort: all 3 rows returned sorted
	require.Len(t, values, 3)
	assert.Equal(t, int64(100), values[0])
	assert.Equal(t, int64(200), values[1])
	assert.Equal(t, int64(300), values[2])
}

func TestOrderByLimitOperator_WithFieldPositions(t *testing.T) {
	// Simulate GROUP BY + ORDER BY: layout [group_col, agg_col]
	// ORDER BY agg_col (at position 1)
	orderByFields := []*orderby.OrderByField{
		{FieldID: 0, FieldName: "count", Ascending: false, DataType: schemapb.DataType_Int64},
	}
	op := NewOrderByLimitOperatorWithPositions(orderByFields, []int{1}, 2)
	ctx := context.Background()

	// Layout: [group_col(category), agg_col(count)]
	result := &internalpb.RetrieveResults{
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_VarChar,
				FieldName: "category",
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_StringData{
							StringData: &schemapb.StringArray{Data: []string{"A", "B", "C"}},
						},
					},
				},
			},
			{
				Type:      schemapb.DataType_Int64,
				FieldName: "count",
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_LongData{
							LongData: &schemapb.LongArray{Data: []int64{10, 30, 20}},
						},
					},
				},
			},
		},
	}

	outputs, err := op.Run(ctx, nil, result)
	require.NoError(t, err)

	sorted := outputs[0].(*internalpb.RetrieveResults)
	counts := sorted.GetFieldsData()[1].GetScalars().GetLongData().GetData()
	categories := sorted.GetFieldsData()[0].GetScalars().GetStringData().GetData()

	// Top-2 DESC by count: B(30), C(20)
	require.Len(t, counts, 2)
	assert.Equal(t, int64(30), counts[0])
	assert.Equal(t, "B", categories[0])
	assert.Equal(t, int64(20), counts[1])
	assert.Equal(t, "C", categories[1])
}

// makeNullableInt64Field creates a nullable Int64 field where ValidData[i]=false marks row i as NULL.
// Values at null positions are placeholder zeros (ignored by getFieldValue).
func makeNullableInt64Field(fieldID int64, name string, vals []int64, validData []bool) *schemapb.FieldData {
	return &schemapb.FieldData{
		Type:      schemapb.DataType_Int64,
		FieldName: name,
		FieldId:   fieldID,
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				ValidData: validData,
				Data: &schemapb.ScalarField_LongData{
					LongData: &schemapb.LongArray{Data: vals},
				},
			},
		},
	}
}

// makeOrderByResultWithIDs builds a RetrieveResults with IDs and a single nullable field.
func makeOrderByResultWithIDs(ids []int64, fieldID int64, name string, vals []int64, validData []bool) *internalpb.RetrieveResults {
	return &internalpb.RetrieveResults{
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: ids},
			},
		},
		FieldsData: []*schemapb.FieldData{
			makePKField(ids),
			makeNullableInt64Field(fieldID, name, vals, validData),
		},
	}
}

// TestOrderByLimitOperator_NullsFirst_AscDefault verifies the PostgreSQL default for ASC:
// NULLs sort last (NullsFirst=false).
func TestOrderByLimitOperator_NullsFirst_AscDefault(t *testing.T) {
	// Rows: pk=[1,2,3], value=[200, NULL, 100]
	// ASC default (NullsFirst=false) → expected order: 100(pk=3), 200(pk=1), NULL(pk=2)
	orderByFields := []*orderby.OrderByField{
		{FieldID: 2, FieldName: "value", Ascending: true, NullsFirst: false, DataType: schemapb.DataType_Int64},
	}
	op := NewOrderByLimitOperator(orderByFields, 0)
	ctx := context.Background()

	result := makeOrderByResultWithIDs(
		[]int64{1, 2, 3},
		2, "value",
		[]int64{200, 0, 100}, // 0 is placeholder for NULL at index 1
		[]bool{true, false, true},
	)

	outputs, err := op.Run(ctx, nil, result)
	require.NoError(t, err)

	sorted := outputs[0].(*internalpb.RetrieveResults)
	ids := sorted.GetIds().GetIntId().GetData()
	require.Len(t, ids, 3)
	// Non-null values first (ASC), then NULL at end
	assert.Equal(t, int64(3), ids[0]) // value=100
	assert.Equal(t, int64(1), ids[1]) // value=200
	assert.Equal(t, int64(2), ids[2]) // NULL last
}

// TestOrderByLimitOperator_NullsFirst_AscNullsFirst verifies ASC NULLS FIRST:
// NULLs sort before all non-null values.
func TestOrderByLimitOperator_NullsFirst_AscNullsFirst(t *testing.T) {
	// Rows: pk=[1,2,3], value=[200, NULL, 100]
	// ASC NULLS FIRST → expected order: NULL(pk=2), 100(pk=3), 200(pk=1)
	orderByFields := []*orderby.OrderByField{
		{FieldID: 2, FieldName: "value", Ascending: true, NullsFirst: true, DataType: schemapb.DataType_Int64},
	}
	op := NewOrderByLimitOperator(orderByFields, 0)
	ctx := context.Background()

	result := makeOrderByResultWithIDs(
		[]int64{1, 2, 3},
		2, "value",
		[]int64{200, 0, 100},
		[]bool{true, false, true},
	)

	outputs, err := op.Run(ctx, nil, result)
	require.NoError(t, err)

	sorted := outputs[0].(*internalpb.RetrieveResults)
	ids := sorted.GetIds().GetIntId().GetData()
	require.Len(t, ids, 3)
	// NULL first, then non-null values ASC
	assert.Equal(t, int64(2), ids[0]) // NULL first
	assert.Equal(t, int64(3), ids[1]) // value=100
	assert.Equal(t, int64(1), ids[2]) // value=200
}

// TestOrderByLimitOperator_NullsFirst_DescDefault verifies the PostgreSQL default for DESC:
// NULLs sort first (NullsFirst=true is the default for DESC).
func TestOrderByLimitOperator_NullsFirst_DescDefault(t *testing.T) {
	// Rows: pk=[1,2,3], value=[200, NULL, 100]
	// DESC default (NullsFirst=true) → expected order: NULL(pk=2), 200(pk=1), 100(pk=3)
	orderByFields := []*orderby.OrderByField{
		{FieldID: 2, FieldName: "value", Ascending: false, NullsFirst: true, DataType: schemapb.DataType_Int64},
	}
	op := NewOrderByLimitOperator(orderByFields, 0)
	ctx := context.Background()

	result := makeOrderByResultWithIDs(
		[]int64{1, 2, 3},
		2, "value",
		[]int64{200, 0, 100},
		[]bool{true, false, true},
	)

	outputs, err := op.Run(ctx, nil, result)
	require.NoError(t, err)

	sorted := outputs[0].(*internalpb.RetrieveResults)
	ids := sorted.GetIds().GetIntId().GetData()
	require.Len(t, ids, 3)
	// NULL first, then non-null values DESC
	assert.Equal(t, int64(2), ids[0]) // NULL first
	assert.Equal(t, int64(1), ids[1]) // value=200
	assert.Equal(t, int64(3), ids[2]) // value=100
}

// TestOrderByLimitOperator_NullsFirst_DescNullsLast verifies DESC NULLS LAST override:
// NULLs sort after all non-null values despite DESC direction.
func TestOrderByLimitOperator_NullsFirst_DescNullsLast(t *testing.T) {
	// Rows: pk=[1,2,3], value=[200, NULL, 100]
	// DESC NULLS LAST → expected order: 200(pk=1), 100(pk=3), NULL(pk=2)
	orderByFields := []*orderby.OrderByField{
		{FieldID: 2, FieldName: "value", Ascending: false, NullsFirst: false, DataType: schemapb.DataType_Int64},
	}
	op := NewOrderByLimitOperator(orderByFields, 0)
	ctx := context.Background()

	result := makeOrderByResultWithIDs(
		[]int64{1, 2, 3},
		2, "value",
		[]int64{200, 0, 100},
		[]bool{true, false, true},
	)

	outputs, err := op.Run(ctx, nil, result)
	require.NoError(t, err)

	sorted := outputs[0].(*internalpb.RetrieveResults)
	ids := sorted.GetIds().GetIntId().GetData()
	require.Len(t, ids, 3)
	// Non-null DESC first, NULL at end
	assert.Equal(t, int64(1), ids[0]) // value=200
	assert.Equal(t, int64(3), ids[1]) // value=100
	assert.Equal(t, int64(2), ids[2]) // NULL last
}

// TestOrderByLimitOperator_NullsFirst_AllNull verifies that all-null inputs sort stably.
func TestOrderByLimitOperator_NullsFirst_AllNull(t *testing.T) {
	// Rows: pk=[1,2,3], all values NULL
	// With NullsFirst=true ASC: all equal → stable sort preserves original order
	orderByFields := []*orderby.OrderByField{
		{FieldID: 2, FieldName: "value", Ascending: true, NullsFirst: true, DataType: schemapb.DataType_Int64},
	}
	op := NewOrderByLimitOperator(orderByFields, 0)
	ctx := context.Background()

	result := makeOrderByResultWithIDs(
		[]int64{1, 2, 3},
		2, "value",
		[]int64{0, 0, 0},
		[]bool{false, false, false},
	)

	outputs, err := op.Run(ctx, nil, result)
	require.NoError(t, err)

	sorted := outputs[0].(*internalpb.RetrieveResults)
	ids := sorted.GetIds().GetIntId().GetData()
	// All null → stable sort preserves PK tie-breaker order
	require.Len(t, ids, 3)
	assert.Equal(t, int64(1), ids[0])
	assert.Equal(t, int64(2), ids[1])
	assert.Equal(t, int64(3), ids[2])
}

// TestOrderByLimitOperator_NullsFirst_PartialSort verifies NullsFirst with topK < rowCount.
// Ensures the heap-based partial sort also respects NullsFirst semantics.
func TestOrderByLimitOperator_NullsFirst_PartialSort(t *testing.T) {
	// Rows: pk=[1,2,3,4,5], value=[300, NULL, 100, NULL, 200]
	// ASC NULLS FIRST, topK=3 → top-3: NULL(pk=2), NULL(pk=4), 100(pk=3)
	orderByFields := []*orderby.OrderByField{
		{FieldID: 2, FieldName: "value", Ascending: true, NullsFirst: true, DataType: schemapb.DataType_Int64},
	}
	op := NewOrderByLimitOperator(orderByFields, 3)
	ctx := context.Background()

	result := makeOrderByResultWithIDs(
		[]int64{1, 2, 3, 4, 5},
		2, "value",
		[]int64{300, 0, 100, 0, 200},
		[]bool{true, false, true, false, true},
	)

	outputs, err := op.Run(ctx, nil, result)
	require.NoError(t, err)

	sorted := outputs[0].(*internalpb.RetrieveResults)
	ids := sorted.GetIds().GetIntId().GetData()
	require.Len(t, ids, 3)
	// Two NULLs (sorted by PK tie-breaker: pk=2 < pk=4), then value=100
	assert.Equal(t, int64(2), ids[0]) // NULL, pk=2 (tie-breaker)
	assert.Equal(t, int64(4), ids[1]) // NULL, pk=4 (tie-breaker)
	assert.Equal(t, int64(3), ids[2]) // value=100
}

func TestOrderByLimitOperator_TimestamptzGroupTieBreaker(t *testing.T) {
	op := NewOrderByLimitOperatorWithPositions([]*orderby.OrderByField{
		orderby.NewOrderByField(201, "region", schemapb.DataType_Int64),
		orderby.NewOrderByField(202, "event_time", schemapb.DataType_Timestamptz),
	}, []int{0, 1}, 1)
	result := &internalpb.RetrieveResults{FieldsData: []*schemapb.FieldData{
		makeInt64Field(201, "region", []int64{1, 1}),
		{
			FieldId:   202,
			FieldName: "event_time",
			Type:      schemapb.DataType_Timestamptz,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_TimestamptzData{
					TimestamptzData: &schemapb.TimestamptzArray{Data: []int64{200, 100}},
				},
			}},
		},
	}}

	outputs, err := op.Run(context.Background(), nil, result)
	require.NoError(t, err)
	sorted := outputs[0].(*internalpb.RetrieveResults)
	assert.Equal(t, []int64{100}, sorted.GetFieldsData()[1].GetScalars().GetTimestamptzData().GetData())
}

// Aggregate rows have no PK. Heap selection must preserve the same tied rows
// and row order as the full stable sort, including at the K boundary.
func TestOrderByTopKMatchesStableSort(t *testing.T) {
	const n = 257
	ids, values, secondary := make([]int64, n), make([]int64, n), make([]int64, n)
	valid := make([]bool, n)
	for i := range ids {
		ids[i], values[i], secondary[i], valid[i] = int64(i), int64((i*17)%7), int64(i%3), i%11 != 0
	}
	key, second := makePKField(values), makePKField(secondary)
	key.FieldId, second.FieldId = 2, 3
	typeutil.SetFieldDataValidData(key, valid)
	input := &internalpb.RetrieveResults{FieldsData: []*schemapb.FieldData{makePKField(ids), key, second}}
	for _, ascending := range []bool{false, true} {
		for _, nullsFirst := range []bool{false, true} {
			for _, multiKey := range []bool{false, true} {
				fields := []*orderby.OrderByField{orderby.NewOrderByField(2, "", schemapb.DataType_Int64, orderby.WithAscending(ascending), orderby.WithNullsFirst(nullsFirst))}
				positions := []int{1}
				if multiKey {
					fields = append(fields, orderby.NewOrderByField(3, "", schemapb.DataType_Int64))
					positions = append(positions, 2)
				}
				full, err := NewOrderByLimitOperatorWithPositions(fields, positions, -1).Run(t.Context(), nil, input)
				require.NoError(t, err)
				for _, k := range []int64{1, 3, 17, 128, n, n + 1} {
					got, err := NewOrderByLimitOperatorWithPositions(fields, positions, k).Run(t.Context(), nil, input)
					require.NoError(t, err)
					want, err := NewSliceOperator(k, 0).Run(t.Context(), nil, full[0])
					require.NoError(t, err)
					require.Equal(t, want[0].(*internalpb.RetrieveResults).FieldsData[0].GetScalars().GetLongData().Data,
						got[0].(*internalpb.RetrieveResults).FieldsData[0].GetScalars().GetLongData().Data,
						"ascending=%t nullsFirst=%t multiKey=%t K=%d", ascending, nullsFirst, multiKey, k)
				}
			}
		}
	}
}

type orderCancelContext struct {
	context.Context
	calls int
	err   error
}

func (c *orderCancelContext) Err() error {
	c.calls++
	if c.calls > 3 {
		return c.err
	}
	return nil
}

func TestOrderByTopKCancellation(t *testing.T) {
	values := make([]int64, 4096)
	input := &internalpb.RetrieveResults{FieldsData: []*schemapb.FieldData{makePKField(values)}}
	for _, k := range []int64{3, 3072} {
		t.Run(fmt.Sprintf("K=%d", k), func(t *testing.T) {
			op := NewOrderByLimitOperatorWithPositions([]*orderby.OrderByField{orderby.NewOrderByField(1, "", schemapb.DataType_Int64)}, []int{0}, k)
			for _, cause := range []error{context.Canceled, context.DeadlineExceeded} {
				t.Run(cause.Error(), func(t *testing.T) {
					// Small K exercises cancellation while scanning candidates;
					// large K exercises it while filling the initial heap.
					ctx := &orderCancelContext{Context: t.Context(), err: cause}
					_, err := op.Run(ctx, nil, input)
					require.ErrorIs(t, err, cause)

					// Grouped aggregate ordering in the Proxy calls the selector directly.
					ctx = &orderCancelContext{Context: t.Context(), err: cause}
					_, err = SelectTopKRowIndices(ctx, input, op.orderByFields, op.fieldPositions, op.topK)
					require.ErrorIs(t, err, cause)
				})
			}
			canceled, cancel := context.WithCancel(t.Context())
			cancel()
			_, err := op.Run(canceled, nil, input)
			require.ErrorIs(t, err, context.Canceled)
			_, err = SelectTopKRowIndices(canceled, input, op.orderByFields, op.fieldPositions, op.topK)
			require.ErrorIs(t, err, context.Canceled)
		})
	}
}

func TestOrderByTopKAllTied(t *testing.T) {
	const n = 4096
	input := &internalpb.RetrieveResults{FieldsData: []*schemapb.FieldData{makePKField(make([]int64, n))}}
	fields := []*orderby.OrderByField{orderby.NewOrderByField(1, "", schemapb.DataType_Int64)}
	for _, k := range []int64{1, 3, 2048, n - 1} {
		indices, err := SelectTopKRowIndices(t.Context(), input, fields, []int{0}, k)
		require.NoError(t, err)
		require.Len(t, indices, int(k))
		for i, index := range indices {
			require.Equal(t, i, index, "K=%d", k)
		}
	}
}

// NaN sorts after every number, so LIMIT k returns the first k rows of the
// full order for every k.
func TestOrderByLimitOperator_NaNOrdering(t *testing.T) {
	nan := math.NaN()
	ids := []int64{1, 2, 3, 4, 5}
	values := []float64{2, nan, 1, nan, math.Inf(1)}

	makeResult := func(dataType schemapb.DataType) *internalpb.RetrieveResults {
		scalars := &schemapb.ScalarField{}
		if dataType == schemapb.DataType_Float {
			data := make([]float32, len(values))
			for i, v := range values {
				data[i] = float32(v)
			}
			scalars.Data = &schemapb.ScalarField_FloatData{FloatData: &schemapb.FloatArray{Data: data}}
		} else {
			scalars.Data = &schemapb.ScalarField_DoubleData{DoubleData: &schemapb.DoubleArray{Data: append([]float64(nil), values...)}}
		}
		return &internalpb.RetrieveResults{
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: append([]int64(nil), ids...)}},
			},
			FieldsData: []*schemapb.FieldData{
				makePKField(append([]int64(nil), ids...)),
				{Type: dataType, FieldName: "value", FieldId: 2, Field: &schemapb.FieldData_Scalars{Scalars: scalars}},
			},
		}
	}

	tests := []struct {
		name      string
		ascending bool
		expected  []int64
	}{
		{"asc", true, []int64{3, 1, 5, 2, 4}},
		{"desc", false, []int64{2, 4, 5, 1, 3}},
	}
	for _, dataType := range []schemapb.DataType{schemapb.DataType_Float, schemapb.DataType_Double} {
		for _, tt := range tests {
			t.Run(fmt.Sprintf("%s_%s", dataType, tt.name), func(t *testing.T) {
				orderByFields := []*orderby.OrderByField{
					{FieldID: 2, FieldName: "value", Ascending: tt.ascending, DataType: dataType},
				}
				for limit := 1; limit <= len(ids); limit++ {
					op := NewOrderByLimitOperator(orderByFields, int64(limit))
					outputs, err := op.Run(context.Background(), nil, makeResult(dataType))
					require.NoError(t, err)
					sorted := outputs[0].(*internalpb.RetrieveResults)
					assert.Equal(t, tt.expected[:limit], sorted.GetIds().GetIntId().GetData(), "limit %d", limit)
				}
			})
		}
	}
}

// Exercise both full sorting and heap-based LIMIT selection on actual scalar
// results. NaN payloads and signed zeros tie by PK; NULL placement is independent
// of the floating order and sort direction.
func TestOrderByLimitOperator_FloatingTotalOrder(t *testing.T) {
	ids := []int64{91, 8, 5, 3, 90, 4, 6, 2, 10, 9}
	valid := []bool{true, true, true, true, true, true, true, true, false, false}
	floatValues := []float32{math.Float32frombits(0x7fc00001), float32(math.Inf(1)), 0, float32(math.Inf(-1)), math.Float32frombits(0xffc00002), math.Float32frombits(0x80000000), 1, -1, 0, 0}
	doubleValues := []float64{math.Float64frombits(0x7ff8000000000001), math.Inf(1), 0, math.Inf(-1), math.Float64frombits(0xfff8000000000002), math.Copysign(0, -1), 1, -1, 0, 0}
	for _, dataType := range []schemapb.DataType{schemapb.DataType_Float, schemapb.DataType_Double} {
		for _, ascending := range []bool{true, false} {
			for _, nullsFirst := range []bool{true, false} {
				for _, limit := range []int64{0, 1, 4, 9} {
					for _, explicitPositions := range []bool{false, true} {
						t.Run(fmt.Sprintf("%s/asc=%t/nullsFirst=%t/limit=%d/positions=%t", dataType, ascending, nullsFirst, limit, explicitPositions), func(t *testing.T) {
							scalar := &schemapb.ScalarField{ValidData: valid}
							if dataType == schemapb.DataType_Float {
								scalar.Data = &schemapb.ScalarField_FloatData{FloatData: &schemapb.FloatArray{Data: floatValues}}
							} else {
								scalar.Data = &schemapb.ScalarField_DoubleData{DoubleData: &schemapb.DoubleArray{Data: doubleValues}}
							}
							result := &internalpb.RetrieveResults{
								Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}}},
								FieldsData: []*schemapb.FieldData{makePKField(ids), {
									Type: dataType, FieldId: 2, FieldName: "value",
									Field: &schemapb.FieldData_Scalars{Scalars: scalar},
								}},
							}
							order := []*orderby.OrderByField{{FieldID: 2, FieldName: "value", DataType: dataType, Ascending: ascending, NullsFirst: nullsFirst}}
							op := NewOrderByLimitOperator(order, limit)
							if explicitPositions {
								op = NewOrderByLimitOperatorWithPositions(order, []int{1}, limit)
							}
							outputs, err := op.Run(context.Background(), nil, result)
							require.NoError(t, err)
							want := []int64{3, 2, 4, 5, 6, 8, 90, 91}
							if !ascending {
								want = []int64{90, 91, 8, 6, 4, 5, 2, 3}
							}
							if nullsFirst {
								want = append([]int64{9, 10}, want...)
							} else {
								want = append(want, 9, 10)
							}
							if limit > 0 {
								want = want[:limit]
							}
							sorted := outputs[0].(*internalpb.RetrieveResults)
							require.Equal(t, want, sorted.GetIds().GetIntId().GetData())
							// Sorting must preserve the original payload, including NaN bits
							// and the sign of zero, and keep validity aligned with rows.
							for row, id := range want {
								for original, originalID := range ids {
									if id != originalID {
										continue
									}
									got, null := getFieldValue(sorted.FieldsData[1], row)
									require.Equal(t, !valid[original], null)
									if !null && dataType == schemapb.DataType_Float {
										assert.Equal(t, math.Float32bits(floatValues[original]), math.Float32bits(got.(float32)))
									} else if !null {
										assert.Equal(t, math.Float64bits(doubleValues[original]), math.Float64bits(got.(float64)))
									}
								}
							}
						})
					}
				}
			}
		}
	}
}
