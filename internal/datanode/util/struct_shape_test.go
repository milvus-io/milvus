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

package util

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
)

func TestStructShapeProviderPreservesSelectionAndReadCost(t *testing.T) {
	vector := &schemapb.FieldSchema{FieldID: 1, DataType: schemapb.DataType_ArrayOfVector, ElementType: schemapb.DataType_FloatVector}
	legacy := &schemapb.FieldSchema{FieldID: 2, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64}
	native := &schemapb.FieldSchema{FieldID: 3, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, ElementNullable: true}
	st := &schemapb.StructArrayFieldSchema{Fields: []*schemapb.FieldSchema{vector, legacy, native}}
	present := map[int64]struct{}{1: {}, 2: {}, 3: {}}
	require.Same(t, native, StructShapeProvider(st, present, nil))
	require.Same(t, vector, StructShapeProvider(st, present, map[int64]struct{}{1: {}}), "an already selected stored column needs no extra sibling read")
	delete(present, 3)
	require.Same(t, legacy, StructShapeProvider(st, present, nil))
	delete(present, 2)
	require.Same(t, vector, StructShapeProvider(st, present, nil))
	require.Nil(t, StructShapeProvider(st, nil, nil))
}
