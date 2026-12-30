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

package deltacodec

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
)

func TestMutationRowSize(t *testing.T) {
	ids := &schemapb.LongArray{Data: []int64{1}}
	r := Row{PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: ids}}}
	for i := 0; i < 64; i++ {
		r.Assignments = append(r.Assignments, &messagespb.UpdateAssignment{FieldId: int64(i + 100), Literal: &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: 5}}}}})
	}
	wide := r.MemorySize()
	r.Assignments = r.Assignments[:1]
	narrow := r.MemorySize()
	require.Greater(t, wide, narrow*25)
	ids.Data = append(ids.Data, make([]int64, 64)...)
	require.Equal(t, narrow+64*8, r.MemorySize())
	array := &schemapb.IntArray{}
	r.Assignments[0].Literal = &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_ArrayValue{ArrayValue: &schemapb.ScalarField{Data: &schemapb.ScalarField_IntData{IntData: array}}}}
	before := r.MemorySize()
	array.Data = make([]int32, 100)
	require.GreaterOrEqual(t, r.MemorySize()-before, int64(400))
	strs := &schemapb.StringArray{Data: []string{"one"}}
	r.PrimaryKeys = &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: strs}}
	before = r.MemorySize()
	strs.Data[0] += "longer"
	require.Equal(t, before+6, r.MemorySize())
	t.Logf("one scalar: %d, 64 scalars: %d", narrow, wide)
}

func TestMutationRowArrayValidityBytes(t *testing.T) {
	values := &schemapb.LongArray{}
	array := &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: values}}
	row := Row{
		Operation: Update,
		Assignments: []*messagespb.UpdateAssignment{{
			FieldId: 105,
			Literal: &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_ArrayValue{ArrayValue: array}},
		}},
	}
	base := row.MemorySize()
	for _, tc := range []struct {
		name  string
		data  []int64
		valid []bool
		bytes int64
	}{
		{"omitted", []int64{10, 20}, nil, 2*8 + 2},
		{"dense", []int64{10, 0, 20}, []bool{true, false, true}, 3*8 + 3},
		{"compact", []int64{10, 20}, []bool{true, false, true}, 2*8 + 3},
		{"all null", nil, make([]bool, 4096), 4096},
	} {
		t.Run(tc.name, func(t *testing.T) {
			values.Data, array.ValidData = tc.data, tc.valid
			require.Equal(t, tc.bytes, row.MemorySize()-base)
		})
	}
}
