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

package parquet

import (
	"strings"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestAppendArrowColumn(t *testing.T) {
	newColumn := func(dataType arrow.DataType, rows string) arrow.Array {
		col, _, err := array.FromJSON(memory.NewGoAllocator(), dataType, strings.NewReader(rows))
		require.NoError(t, err)
		return col
	}
	appendTo := func(field *schemapb.FieldSchema, cols ...arrow.Array) (storage.FieldData, error) {
		data, err := storage.NewFieldData(field.GetDataType(), field)
		require.NoError(t, err)
		for _, col := range cols {
			if err := AppendArrowColumn(data, field, common.DefaultTimezone, col); err != nil {
				return data, err
			}
		}
		return data, nil
	}

	ids := &schemapb.FieldSchema{Name: "id", DataType: schemapb.DataType_Int64}
	data, err := appendTo(ids, newColumn(arrow.PrimitiveTypes.Int64, `[1, 2]`), newColumn(arrow.PrimitiveTypes.Int8, `[]`),
		newColumn(arrow.PrimitiveTypes.Int8, `[3]`))
	require.NoError(t, err)
	assert.Equal(t, []int64{1, 2, 3}, data.GetDataRows())

	// An error of a value is the input's, not one to retry.
	_, err = appendTo(&schemapb.FieldSchema{Name: "doc", DataType: schemapb.DataType_JSON}, newColumn(arrow.BinaryTypes.String, `["{"]`))
	assert.ErrorIs(t, err, merr.ErrImportFailed)

	// Binary vectors have dim/8 bytes, also when the bytes of all rows add up.
	for _, nullable := range []bool{false, true} {
		_, err = appendTo(&schemapb.FieldSchema{
			Name: "vec", DataType: schemapb.DataType_BinaryVector, Nullable: nullable,
			TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "16"}},
		}, newColumn(arrow.BinaryTypes.Binary, `["AQ==", "AQID"]`))
		assert.ErrorIs(t, err, merr.ErrImportFailed)
		assert.ErrorContains(t, err, "vector row width mismatch")
	}
}
