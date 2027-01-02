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

package rowutil

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type rowWithArrayField struct {
	ID      int64
	Vec     [4]float32
	Skipped [2]int `milvus:"-"`
}

type embeddedArrayRow struct {
	rowWithArrayField
	Extra string
}

func TestParseFieldsValueStructWithArrayField(t *testing.T) {
	// A struct row passed by value (not pointer) used to panic with
	// "reflect.Value.Slice: slice of unaddressable array" when it contained
	// a fixed-size array field.
	row := rowWithArrayField{ID: 1, Vec: [4]float32{1, 2, 3, 4}}

	fields, err := ParseFields(reflect.ValueOf(row))
	require.NoError(t, err)

	assert.Len(t, fields, 2)
	assert.Contains(t, fields, "ID")
	assert.Contains(t, fields, "Vec")

	// The array field must be sliceable (the original array is preserved).
	vecField := fields["Vec"]
	assert.Equal(t, reflect.Array, reflect.TypeOf(row.Vec).Kind())
	sliced := vecField.Value.Slice(0, vecField.Value.Len())
	assert.Equal(t, []float32{1, 2, 3, 4}, sliced.Interface())
}

func TestParseFieldsPointerStructWithArrayField(t *testing.T) {
	row := &rowWithArrayField{ID: 2, Vec: [4]float32{5, 6, 7, 8}}

	fields, err := ParseFields(reflect.ValueOf(row))
	require.NoError(t, err)

	assert.Len(t, fields, 2)
	vecField := fields["Vec"]
	assert.Equal(t, []float32{5, 6, 7, 8}, vecField.Value.Slice(0, vecField.Value.Len()).Interface())
}

func TestParseFieldsEmbeddedValueStructWithArrayField(t *testing.T) {
	// Embedded value structs are flattened recursively; the array field
	// inside the embedded struct must not panic either.
	row := embeddedArrayRow{Extra: "x"}
	row.ID = 3
	row.Vec = [4]float32{9, 10, 11, 12}

	fields, err := ParseFields(reflect.ValueOf(row))
	require.NoError(t, err)

	assert.Len(t, fields, 3)
	assert.Contains(t, fields, "Extra")
	assert.Contains(t, fields, "Vec")
	assert.Equal(t, []float32{9, 10, 11, 12}, fields["Vec"].Value.Slice(0, fields["Vec"].Value.Len()).Interface())
}
