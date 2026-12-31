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

package column

import (
	"fmt"
	"math/rand"
	"testing"

	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/client/v3/entity"
)

type GenericBaseSuite struct {
	suite.Suite
}

func (s *GenericBaseSuite) TestBasic() {
	name := fmt.Sprintf("test_%d", rand.Intn(10))
	gb := &genericColumnBase[int64]{
		name:      name,
		fieldType: entity.FieldTypeInt64,
		values:    []int64{1, 2, 3},
	}

	s.Equal(name, gb.Name())
	s.Equal(entity.FieldTypeInt64, gb.Type())
	s.EqualValues(3, gb.Len())

	err := gb.AppendValue("abc")
	s.Error(err)
	s.EqualValues(3, gb.Len())

	err = gb.AppendValue(int64(4))
	s.NoError(err)
	s.EqualValues(4, gb.Len())
}

func (s *GenericBaseSuite) TestIndexAccess() {
	name := fmt.Sprintf("test_%d", rand.Intn(10))
	values := []int64{1, 2, 3}
	gb := &genericColumnBase[int64]{
		name:      name,
		fieldType: entity.FieldTypeInt64,
		values:    values,
	}

	for idx, value := range values {
		v, err := gb.Value(idx)
		s.NoError(err)
		s.Equal(value, v)

		s.NotPanics(func() {
			v = gb.MustValue(idx)
		})
		s.Equal(value, v)
	}

	s.Panics(func() {
		gb.MustValue(-1)
	}, "out of range, negative index")

	s.Panics(func() {
		gb.MustValue(3)
	}, "out of range, LTE len")

	s.NotPanics(func() {
		_, err := gb.Value(-1)
		s.Error(err)

		_, err = gb.Value(3)
		s.Error(err)
	})
}

func (s *GenericBaseSuite) TestCompactNullableRowBounds() {
	col, err := NewNullableColumnInt64("n", []int64{42}, []bool{false, true})
	s.Require().NoError(err)

	value, err := col.Get(1)
	s.Require().NoError(err)
	s.Equal(int64(42), value)
	for _, idx := range []int{2, 3} {
		_, err := col.Get(idx)
		s.EqualError(err, fmt.Sprintf("index %d out of range[0, 2)", idx))
	}
}

func (s *GenericBaseSuite) TestIndexAccess_Nullable() {
	name := fmt.Sprintf("test_%d", rand.Intn(10))

	s.Run("compact_mode", func() {
		values := []int64{1, 2, 3}
		validData := []bool{true, false, true, false, true}
		gb := &genericColumnBase[int64]{
			name:       name,
			fieldType:  entity.FieldTypeInt64,
			values:     values,
			nullable:   true,
			validData:  validData,
			sparseMode: false,
		}

		err := gb.ValidateNullable()
		s.NoError(err)

		for _, idx := range []int{-1, gb.Len()} {
			_, err := gb.Get(idx)
			s.Error(err)
			_, err = gb.GetAsInt64(idx)
			s.Error(err)
			_, err = gb.Value(idx)
			s.Error(err)
			s.Panics(func() { gb.MustValue(idx) })
		}

		for idx, valid := range validData {
			if valid {
				v, err := gb.Value(idx)
				s.NoError(err)
				s.Equal(values[gb.indexMapping[idx]], v)

				s.NotPanics(func() {
					v = gb.MustValue(idx)
				})
				s.Equal(values[gb.indexMapping[idx]], v)
			} else {
				result, err := gb.IsNull(idx)
				s.NoError(err)
				s.True(result)

				_, err = gb.Value(idx)
				s.Error(err)
			}
		}
	})

	s.Run("sparse_mode", func() {
		values := []int64{1, 0, 2, 0, 3}
		validData := []bool{true, false, true, false, true}
		gb := &genericColumnBase[int64]{
			name:       name,
			fieldType:  entity.FieldTypeInt64,
			values:     values,
			nullable:   true,
			validData:  validData,
			sparseMode: true,
		}

		err := gb.ValidateNullable()
		s.NoError(err)

		for idx, valid := range validData {
			if valid {
				v, err := gb.Value(idx)
				s.NoError(err)
				s.Equal(values[idx], v)

				s.NotPanics(func() {
					v = gb.MustValue(idx)
				})
				s.Equal(values[idx], v)
			} else {
				result, err := gb.IsNull(idx)
				s.NoError(err)
				s.True(result)

				_, err = gb.Value(idx)
				s.NoError(err)
			}
		}
	})
}

func (s *GenericBaseSuite) TestSlice() {
	name := fmt.Sprintf("test_%d", rand.Intn(10))
	values := []int64{1, 2, 3}
	gb := &genericColumnBase[int64]{
		name:      name,
		fieldType: entity.FieldTypeInt64,
		values:    values,
	}

	l := rand.Intn(3)
	another := gb.Slice(0, l)
	s.Equal(l, another.Len())
	agb, ok := another.(*genericColumnBase[int64])
	s.Require().True(ok)

	for i := 0; i < l; i++ {
		s.Equal(gb.MustValue(i), agb.MustValue(i))
	}

	s.NotPanics(func() {
		agb := gb.Slice(10, 10)
		s.Equal(0, agb.Len())
	})

	s.Run("compact nullable ranges", func() {
		nullable := &genericColumnBase[int64]{
			name:       name,
			fieldType:  entity.FieldTypeInt64,
			values:     []int64{10, 40},
			nullable:   true,
			validData:  []bool{true, false, false, true},
			sparseMode: false,
		}
		s.Require().NoError(nullable.ValidateNullable())

		first := nullable.Slice(0, 2)
		s.Equal(2, first.Len())
		value, err := first.Get(0)
		s.Require().NoError(err)
		s.EqualValues(10, value)
		isNull, err := first.IsNull(1)
		s.Require().NoError(err)
		s.True(isNull)

		allNull := nullable.Slice(1, 3)
		s.Equal(2, allNull.Len())
		s.Zero(allNull.ValidCount())

		last := nullable.Slice(2, 4)
		s.Equal(2, last.Len())
		isNull, err = last.IsNull(0)
		s.Require().NoError(err)
		s.True(isNull)
		value, err = last.Get(1)
		s.Require().NoError(err)
		s.EqualValues(40, value)
	})

	s.Run("compacting slice does not mutate source", func() {
		source := &genericColumnBase[int64]{
			name:       name,
			fieldType:  entity.FieldTypeInt64,
			values:     []int64{0, 10, 40},
			nullable:   true,
			validData:  []bool{false, true, true},
			sparseMode: true,
		}
		s.Require().NoError(source.ValidateNullable())

		sliced := source.Slice(0, -1)
		sliced.CompactNullableValues()

		value, err := source.Get(1)
		s.Require().NoError(err)
		s.EqualValues(10, value)
		value, err = source.Get(2)
		s.Require().NoError(err)
		s.EqualValues(40, value)
	})

	s.Run("empty slice preserves initialized storage", func() {
		source := &genericColumnBase[int64]{
			name:       name,
			fieldType:  entity.FieldTypeInt64,
			values:     []int64{10},
			nullable:   true,
			validData:  []bool{true},
			sparseMode: true,
		}

		sliced := source.slice(0, 0)
		s.NotNil(sliced.values)
		s.Empty(sliced.values)
		s.NotNil(sliced.validData)
		s.Empty(sliced.validData)
	})
}

func (s *GenericBaseSuite) TestFieldData() {
	name := fmt.Sprintf("test_%d", rand.Intn(10))
	values := []int64{1, 2, 3}
	gb := &genericColumnBase[int64]{
		name:      name,
		fieldType: entity.FieldTypeInt64,
		values:    values,
	}

	fd := gb.FieldData()
	s.Equal(name, fd.GetFieldName())
	s.Equal(schemapb.DataType_Int64, fd.GetType())
}

func (s *GenericBaseSuite) TestConversion() {
	name := fmt.Sprintf("test_%d", rand.Intn(10))
	values := []int64{1, 2, 3}
	gb := &genericColumnBase[int64]{
		name:      name,
		fieldType: entity.FieldTypeInt64,
		values:    values,
	}

	val, err := gb.GetAsInt64(0)
	s.NoError(err)
	s.EqualValues(1, val)

	_, err = gb.GetAsBool(0)
	s.Error(err)

	_, err = gb.GetAsString(0)
	s.Error(err)

	_, err = gb.GetAsDouble(0)
	s.Error(err)

	strValues := []string{"1", "2", "3"}
	strGb := &genericColumnBase[string]{
		name:      name,
		fieldType: entity.FieldTypeVarChar,
		values:    strValues,
	}
	sv, err := strGb.GetAsString(0)
	s.NoError(err)
	s.Equal("1", sv)
}

func (s *GenericBaseSuite) TestNullable() {
	name := fmt.Sprintf("test_%d", rand.Intn(10))
	var values []int64
	gb := &genericColumnBase[int64]{
		name:      name,
		fieldType: entity.FieldTypeInt64,
		values:    values,
	}

	s.False(gb.Nullable())
	s.NoError(gb.ValidateNullable())
	s.Error(gb.AppendNull())
	s.EqualValues(0, gb.Len())

	gb.SetNullable(true)
	s.NoError(gb.ValidateNullable())
	s.NoError(gb.AppendNull())
	s.EqualValues(1, gb.Len())

	gb.SetNullable(false)
	s.NoError(gb.ValidateNullable())
	s.EqualValues(0, gb.Len())

	gb = &genericColumnBase[int64]{
		name:       name,
		fieldType:  entity.FieldTypeInt64,
		values:     []int64{0},
		validData:  []bool{true, false},
		sparseMode: true,
		nullable:   true,
	}
	s.Error(gb.ValidateNullable())
}

func TestGenericBase(t *testing.T) {
	suite.Run(t, new(GenericBaseSuite))
}
