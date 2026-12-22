package proxy

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

type AggregateOperatorsSuite struct {
	suite.Suite
}

func (s *AggregateOperatorsSuite) TestNewAggregate() {
	t := s.T()
	tests := []struct {
		name          string
		aggregateName string
		fieldID       int64
		originalName  string
		expectError   bool
		expectType    string
	}{
		{"count aggregate", "count", 101, "count(f1)", false, "count"},
		{"sum aggregate", "sum", 102, "sum(f2)", false, "sum"},
		{"avg aggregate", "avg", 103, "avg(f3)", false, "avg"},
		{"min aggregate", "min", 104, "min(f4)", false, "min"},
		{"max aggregate", "max", 105, "max(f5)", false, "max"},
		{"invalid aggregate", "invalid", 106, "invalid(f6)", true, ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			op, err := agg.NewAggregate(tt.aggregateName, tt.fieldID, tt.originalName, schemapb.DataType_Int64)
			if tt.expectError {
				assert.Error(t, err)
				assert.Nil(t, op)
			} else {
				assert.NoError(t, err)
				assert.NotNil(t, op)
				assert.Equal(t, tt.expectType, op.Name())
				assert.Equal(t, tt.fieldID, op.FieldID())
				assert.Equal(t, tt.originalName, op.OriginalName())
			}
		})
	}
}

func (s *AggregateOperatorsSuite) TestAggregatesToPB() {
	t := s.T()
	countAgg, _ := agg.NewAggregate("count", 101, "count(f1)", schemapb.DataType_None)
	sumAgg, _ := agg.NewAggregate("sum", 102, "sum(f2)", schemapb.DataType_Int64)
	avgAgg, _ := agg.NewAggregate("avg", 103, "avg(f3)", schemapb.DataType_Int64)
	minAgg, _ := agg.NewAggregate("min", 104, "min(f4)", schemapb.DataType_Int64)
	maxAgg, _ := agg.NewAggregate("max", 105, "max(f5)", schemapb.DataType_Int64)

	aggs := []agg.LogicalAggregate{
		countAgg,
		sumAgg,
		avgAgg, // logical avg expands to two physical plan columns
		minAgg,
		maxAgg,
	}

	compiled, err := agg.CompileAggregationPlan(aggs)
	assert.NoError(t, err)
	pbAggs := compiled.Physical
	assert.Equal(t, len(aggs)+1, len(pbAggs))
	assert.Equal(t, planpb.AggregateOp_count, pbAggs[0].Op)
	assert.Equal(t, planpb.AggregateOp_sum, pbAggs[1].Op)
	assert.Equal(t, planpb.AggregateOp_sum, pbAggs[2].Op)   // avg's sum
	assert.Equal(t, planpb.AggregateOp_count, pbAggs[3].Op) // avg's count
	assert.Equal(t, planpb.AggregateOp_min, pbAggs[4].Op)
	assert.Equal(t, planpb.AggregateOp_max, pbAggs[5].Op)
}

func (s *AggregateOperatorsSuite) TestAvgAggregate_ToPB() {
	t := s.T()
	avgAgg, _ := agg.NewAggregate("avg", 103, "avg(f3)", schemapb.DataType_Int64)
	// Check the two physical partial columns.
	compiled, err := agg.CompileAggregationPlan([]agg.LogicalAggregate{avgAgg})
	assert.NoError(t, err)
	physical := compiled.Physical
	sumPB, countPB := physical[0], physical[1]
	assert.NotNil(t, sumPB)
	assert.NotNil(t, countPB)
	assert.Equal(t, planpb.AggregateOp_sum, sumPB.Op)
	assert.Equal(t, planpb.AggregateOp_count, countPB.Op)
	assert.Equal(t, int64(103), sumPB.FieldId)
	assert.Equal(t, int64(103), countPB.FieldId)
}

func (s *AggregateOperatorsSuite) TestAvgAggregate_FieldID_OriginalName() {
	t := s.T()
	operator, err := agg.NewAggregate("avg", 103, "avg(f3)", schemapb.DataType_Int64)
	require.NoError(t, err)
	assert.Equal(t, int64(103), operator.FieldID())
	assert.Equal(t, "avg(f3)", operator.OriginalName())
	assert.Equal(t, "avg", operator.Name())
}

// ==================== Null Handling Tests ====================

// Test FieldAccessor.IsNullAt for various types
func (s *AggregateOperatorsSuite) TestFieldAccessor_IsNullAt() {
	t := s.T()

	// Test Int64FieldAccessor with validity data
	int64Accessor, err := agg.NewFieldAccessor(schemapb.DataType_Int64)
	assert.NoError(t, err)
	fieldData := &schemapb.FieldData{
		Type: schemapb.DataType_Int64,
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				ValidData: []bool{true, false, true, false}, // 2nd and 4th are null
				Data: &schemapb.ScalarField_LongData{
					LongData: &schemapb.LongArray{
						Data: []int64{10, 20, 30, 40},
					},
				},
			},
		},
	}
	int64Accessor.SetVals(fieldData)
	assert.False(t, int64Accessor.IsNullAt(0), "index 0 should be valid")
	assert.True(t, int64Accessor.IsNullAt(1), "index 1 should be null")
	assert.False(t, int64Accessor.IsNullAt(2), "index 2 should be valid")
	assert.True(t, int64Accessor.IsNullAt(3), "index 3 should be null")

	// Test Int32FieldAccessor without validity data (all valid)
	int32Accessor, err := agg.NewFieldAccessor(schemapb.DataType_Int32)
	assert.NoError(t, err)
	fieldDataNoValid := &schemapb.FieldData{
		Type: schemapb.DataType_Int32,
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_IntData{
					IntData: &schemapb.IntArray{
						Data: []int32{1, 2, 3},
					},
				},
			},
		},
		// No ValidData means all values are valid
	}
	int32Accessor.SetVals(fieldDataNoValid)
	assert.False(t, int32Accessor.IsNullAt(0), "without ValidData, all should be valid")
	assert.False(t, int32Accessor.IsNullAt(1), "without ValidData, all should be valid")
	assert.False(t, int32Accessor.IsNullAt(2), "without ValidData, all should be valid")

	// Test StringFieldAccessor with validity data
	stringAccessor, err := agg.NewFieldAccessor(schemapb.DataType_VarChar)
	assert.NoError(t, err)
	stringFieldData := &schemapb.FieldData{
		Type: schemapb.DataType_VarChar,
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				ValidData: []bool{false, true, false}, // 1st and 3rd are null
				Data: &schemapb.ScalarField_StringData{
					StringData: &schemapb.StringArray{
						Data: []string{"a", "b", "c"},
					},
				},
			},
		},
	}
	stringAccessor.SetVals(stringFieldData)
	assert.True(t, stringAccessor.IsNullAt(0), "index 0 should be null")
	assert.False(t, stringAccessor.IsNullAt(1), "index 1 should be valid")
	assert.True(t, stringAccessor.IsNullAt(2), "index 2 should be null")

	// Test Float64FieldAccessor with validity data
	float64Accessor, err := agg.NewFieldAccessor(schemapb.DataType_Double)
	assert.NoError(t, err)
	floatFieldData := &schemapb.FieldData{
		Type: schemapb.DataType_Double,
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				ValidData: []bool{true, false},
				Data: &schemapb.ScalarField_DoubleData{
					DoubleData: &schemapb.DoubleArray{
						Data: []float64{1.1, 2.2},
					},
				},
			},
		},
	}
	float64Accessor.SetVals(floatFieldData)
	assert.False(t, float64Accessor.IsNullAt(0))
	assert.True(t, float64Accessor.IsNullAt(1))

	// Test BoolFieldAccessor with validity data
	boolAccessor, err := agg.NewFieldAccessor(schemapb.DataType_Bool)
	assert.NoError(t, err)
	boolFieldData := &schemapb.FieldData{
		Type: schemapb.DataType_Bool,
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				ValidData: []bool{true, true, false},
				Data: &schemapb.ScalarField_BoolData{
					BoolData: &schemapb.BoolArray{
						Data: []bool{true, false, true},
					},
				},
			},
		},
	}
	boolAccessor.SetVals(boolFieldData)
	assert.False(t, boolAccessor.IsNullAt(0))
	assert.False(t, boolAccessor.IsNullAt(1))
	assert.True(t, boolAccessor.IsNullAt(2))
}

// Test FieldAccessor.Hash returns nullHashValue for null entries
func (s *AggregateOperatorsSuite) TestFieldAccessor_Hash_NullValue() {
	t := s.T()
	const nullHashValue uint64 = 0x9E3779B97F4A7C15

	// Test Int64FieldAccessor Hash with null
	int64Accessor, _ := agg.NewFieldAccessor(schemapb.DataType_Int64)
	fieldData := &schemapb.FieldData{
		Type: schemapb.DataType_Int64,
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				ValidData: []bool{true, false}, // 2nd is null
				Data: &schemapb.ScalarField_LongData{
					LongData: &schemapb.LongArray{
						Data: []int64{100, 200},
					},
				},
			},
		},
	}
	int64Accessor.SetVals(fieldData)

	hash0 := int64Accessor.Hash(0)
	hash1 := int64Accessor.Hash(1)

	assert.NotEqual(t, nullHashValue, hash0, "valid value should not have nullHashValue")
	assert.Equal(t, nullHashValue, hash1, "null value should return nullHashValue")

	// Test StringFieldAccessor Hash with null
	stringAccessor, _ := agg.NewFieldAccessor(schemapb.DataType_VarChar)
	stringFieldData := &schemapb.FieldData{
		Type: schemapb.DataType_VarChar,
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				ValidData: []bool{false, true}, // 1st is null
				Data: &schemapb.ScalarField_StringData{
					StringData: &schemapb.StringArray{
						Data: []string{"hello", "world"},
					},
				},
			},
		},
	}
	stringAccessor.SetVals(stringFieldData)

	stringHash0 := stringAccessor.Hash(0)
	stringHash1 := stringAccessor.Hash(1)

	assert.Equal(t, nullHashValue, stringHash0, "null string should return nullHashValue")
	assert.NotEqual(t, nullHashValue, stringHash1, "valid string should not have nullHashValue")
}

// Test Float32FieldAccessor.IsNullAt
func (s *AggregateOperatorsSuite) TestFieldAccessor_Float32_IsNullAt() {
	t := s.T()

	float32Accessor, err := agg.NewFieldAccessor(schemapb.DataType_Float)
	assert.NoError(t, err)
	fieldData := &schemapb.FieldData{
		Type: schemapb.DataType_Float,
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				ValidData: []bool{true, false, true}, // 2nd is null
				Data: &schemapb.ScalarField_FloatData{
					FloatData: &schemapb.FloatArray{
						Data: []float32{1.1, 2.2, 3.3},
					},
				},
			},
		},
	}
	float32Accessor.SetVals(fieldData)
	assert.False(t, float32Accessor.IsNullAt(0), "index 0 should be valid")
	assert.True(t, float32Accessor.IsNullAt(1), "index 1 should be null")
	assert.False(t, float32Accessor.IsNullAt(2), "index 2 should be valid")

	// Test without validity data (all valid)
	fieldDataNoValid := &schemapb.FieldData{
		Type: schemapb.DataType_Float,
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_FloatData{
					FloatData: &schemapb.FloatArray{
						Data: []float32{1.0, 2.0},
					},
				},
			},
		},
	}
	float32Accessor.SetVals(fieldDataNoValid)
	assert.False(t, float32Accessor.IsNullAt(0), "without ValidData, all should be valid")
	assert.False(t, float32Accessor.IsNullAt(1), "without ValidData, all should be valid")
}

// Test TimestamptzFieldAccessor.IsNullAt
func (s *AggregateOperatorsSuite) TestFieldAccessor_Timestamptz_IsNullAt() {
	t := s.T()

	tzAccessor, err := agg.NewFieldAccessor(schemapb.DataType_Timestamptz)
	assert.NoError(t, err)
	fieldData := &schemapb.FieldData{
		Type: schemapb.DataType_Timestamptz,
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				ValidData: []bool{false, true, false}, // 1st and 3rd are null
				Data: &schemapb.ScalarField_TimestamptzData{
					TimestamptzData: &schemapb.TimestamptzArray{
						Data: []int64{1000, 2000, 3000},
					},
				},
			},
		},
	}
	tzAccessor.SetVals(fieldData)
	assert.True(t, tzAccessor.IsNullAt(0), "index 0 should be null")
	assert.False(t, tzAccessor.IsNullAt(1), "index 1 should be valid")
	assert.True(t, tzAccessor.IsNullAt(2), "index 2 should be null")

	// Test without validity data (all valid)
	fieldDataNoValid := &schemapb.FieldData{
		Type: schemapb.DataType_Timestamptz,
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_TimestamptzData{
					TimestamptzData: &schemapb.TimestamptzArray{
						Data: []int64{1000, 2000},
					},
				},
			},
		},
	}
	tzAccessor.SetVals(fieldDataNoValid)
	assert.False(t, tzAccessor.IsNullAt(0), "without ValidData, all should be valid")
	assert.False(t, tzAccessor.IsNullAt(1), "without ValidData, all should be valid")
}

// Test Float32FieldAccessor.Hash returns nullHashValue for null entries
func (s *AggregateOperatorsSuite) TestFieldAccessor_Float32_Hash_NullValue() {
	t := s.T()
	const nullHashValue uint64 = 0x9E3779B97F4A7C15

	float32Accessor, _ := agg.NewFieldAccessor(schemapb.DataType_Float)
	fieldData := &schemapb.FieldData{
		Type: schemapb.DataType_Float,
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				ValidData: []bool{true, false}, // 2nd is null
				Data: &schemapb.ScalarField_FloatData{
					FloatData: &schemapb.FloatArray{
						Data: []float32{1.5, 2.5},
					},
				},
			},
		},
	}
	float32Accessor.SetVals(fieldData)

	hash0 := float32Accessor.Hash(0)
	hash1 := float32Accessor.Hash(1)

	assert.NotEqual(t, nullHashValue, hash0, "valid value should not have nullHashValue")
	assert.Equal(t, nullHashValue, hash1, "null value should return nullHashValue")
}

// Test TimestamptzFieldAccessor.Hash returns nullHashValue for null entries
func (s *AggregateOperatorsSuite) TestFieldAccessor_Timestamptz_Hash_NullValue() {
	t := s.T()
	const nullHashValue uint64 = 0x9E3779B97F4A7C15

	tzAccessor, _ := agg.NewFieldAccessor(schemapb.DataType_Timestamptz)
	fieldData := &schemapb.FieldData{
		Type: schemapb.DataType_Timestamptz,
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				ValidData: []bool{false, true}, // 1st is null
				Data: &schemapb.ScalarField_TimestamptzData{
					TimestamptzData: &schemapb.TimestamptzArray{
						Data: []int64{1000, 2000},
					},
				},
			},
		},
	}
	tzAccessor.SetVals(fieldData)

	hash0 := tzAccessor.Hash(0)
	hash1 := tzAccessor.Hash(1)

	assert.Equal(t, nullHashValue, hash0, "null value should return nullHashValue")
	assert.NotEqual(t, nullHashValue, hash1, "valid value should not have nullHashValue")
}

func TestAggregateOperators(t *testing.T) {
	suite.Run(t, new(AggregateOperatorsSuite))
}
