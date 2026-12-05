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

package entity

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
)

func TestFieldDecimalTypeParams(t *testing.T) {
	f := NewField().WithName("price").WithDataType(FieldTypeDecimal).WithDecimal(20, 4)
	spec, err := f.GetDecimalSpec()
	require.NoError(t, err)
	assert.Equal(t, DecimalSpec{Precision: 20, Scale: 4}, spec)
	assert.Equal(t, 16, spec.WireWidth())

	pb := f.ProtoMessage()
	assert.Equal(t, schemapb.DataType_Decimal, pb.GetDataType())
	params := map[string]string{}
	for _, kv := range pb.GetTypeParams() {
		params[kv.GetKey()] = kv.GetValue()
	}
	assert.Equal(t, "20", params[TypeParamPrecision])
	assert.Equal(t, "4", params[TypeParamScale])

	assert.Equal(t, "Decimal", FieldTypeDecimal.Name())
	assert.EqualValues(t, schemapb.DataType_Decimal, FieldTypeDecimal)
}

func TestFieldDecimalSpecErrors(t *testing.T) {
	_, err := NewField().WithName("p").WithDataType(FieldTypeDecimal).GetDecimalSpec()
	assert.ErrorContains(t, err, "no precision")
	_, err = NewField().WithName("p").WithTypeParams(TypeParamPrecision, "10").GetDecimalSpec()
	assert.ErrorContains(t, err, "no scale")
	_, err = NewField().WithName("p").WithTypeParams(TypeParamPrecision, "ten").WithTypeParams(TypeParamScale, "2").GetDecimalSpec()
	assert.ErrorContains(t, err, "malformed precision")
	_, err = NewField().WithName("p").WithDecimal(10, 11).GetDecimalSpec()
	assert.ErrorContains(t, err, "scale 11")
	_, err = NewField().WithName("p").WithDecimal(39, 0).GetDecimalSpec()
	assert.ErrorContains(t, err, "precision 39")
}
