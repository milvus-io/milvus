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
	"github.com/apache/arrow/go/v17/arrow"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
)

// arrowColumn is a column that is in memory already, not in a Parquet file.
type arrowColumn struct {
	arrow.Array
}

func (c arrowColumn) NextBatch(int64) (*arrow.Chunked, error) {
	return arrow.NewChunked(c.DataType(), []arrow.Array{c.Array}), nil
}

func (c arrowColumn) Field() *arrow.Field {
	return &arrow.Field{Type: c.DataType()}
}

// AppendArrowColumn appends every row of col to dst. It accepts, converts and checks
// the values as an import of a Parquet file does, so that the import of another
// format has the same rules. dst does not refer to the memory of col afterwards.
//
// col must look like a column read from a Parquet file: it is not a slice of another
// array, its offsets have 32 bits, and its lists hold the values of its rows only.
// ValidateSchema tells whether its type fits the field.
func AppendArrowColumn(dst storage.FieldData, field *schemapb.FieldSchema, timezone string, col arrow.Array) error {
	c, err := newFieldReader(arrowColumn{col}, 0, field, timezone)
	if err != nil {
		return err
	}
	_, err = c.appendNext(dst, int64(col.Len()))
	return err
}
