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

package reduce

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
)

func TestFieldDataRowSizeAllNullOmittedVectorWrapper(t *testing.T) {
	for _, dt := range []schemapb.DataType{
		schemapb.DataType_FloatVector,
		schemapb.DataType_BinaryVector,
		schemapb.DataType_Float16Vector,
		schemapb.DataType_BFloat16Vector,
		schemapb.DataType_Int8Vector,
		schemapb.DataType_SparseFloatVector,
		schemapb.DataType_ArrayOfVector,
	} {
		t.Run(dt.String(), func(t *testing.T) {
			field := &schemapb.FieldData{
				FieldId:   100,
				Type:      dt,
				ValidData: []bool{false},
			}
			size, err := FieldDataRowSize(field, 0, -1)
			require.NoError(t, err)
			require.Zero(t, size)

			size, err = FieldDataRowSize(field, 0, 0)
			require.NoError(t, err)
			require.Zero(t, size)

			// Non-null row with omitted wrapper must still fail.
			nonNull := &schemapb.FieldData{
				FieldId:   100,
				Type:      dt,
				ValidData: []bool{true},
			}
			_, err = FieldDataRowSize(nonNull, 0, 0)
			require.Error(t, err)
		})
	}
}
