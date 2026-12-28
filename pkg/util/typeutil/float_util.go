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

package typeutil

import (
	"encoding/binary"
	"math"

	"golang.org/x/exp/constraints"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// ScalarLess implements Milvus scalar order. Only a NaN compares unequal to
// itself, so this handles named floats without widening or converting integers.
func ScalarLess[T constraints.Ordered](a, b T) bool {
	return a < b || (a == a && b != b)
}

// ScalarCompare returns -1, 0 or 1 according to ScalarLess. The comparison
// stays in the operand type, including for large integers and named types.
func ScalarCompare[T constraints.Ordered](a, b T) int {
	if ScalarLess(a, b) {
		return -1
	}
	if ScalarLess(b, a) {
		return 1
	}
	return 0
}

// ScalarEqual compares individual non-null scalar values. NaN payloads and
// the sign of zero do not distinguish keys. For maps use canonical keys.
func ScalarEqual[T comparable](a, b T) bool {
	return a == b || (a != a && b != b)
}

// Float32ToSortableUint32 encodes the scalar SQL order without widening FLOAT.
// All NaNs share the maximum key; signed zeros share one key.
func Float32ToSortableUint32(value float32) uint32 {
	if math.IsNaN(float64(value)) {
		return math.MaxUint32
	}
	if value == 0 {
		value = 0
	}
	bits := math.Float32bits(value)
	const sign = uint32(1) << 31
	if bits&sign != 0 {
		return ^bits
	}
	return bits ^ sign
}

// Float64ToSortableUint64 is the DOUBLE form of Float32ToSortableUint32.
func Float64ToSortableUint64(value float64) uint64 {
	if math.IsNaN(value) {
		return math.MaxUint64
	}
	if value == 0 {
		value = 0
	}
	bits := math.Float64bits(value)
	const sign = uint64(1) << 63
	if bits&sign != 0 {
		return ^bits
	}
	return bits ^ sign
}

func bfloat16IsNaN(f uint16) bool {
	// the nan value of bfloat16 is x111 1111 1xxx xxxx
	return (f&0x7F80 == 0x7F80) && (f&0x007f != 0)
}

func bfloat16IsInf(f uint16, sign int) bool {
	// +inf: 0111 1111 1000 0000
	// -inf: 1111 1111 1000 0000
	return ((f == 0x7F80) && sign >= 0) ||
		(f == 0xFF80 && sign <= 0)
}

func float16IsNaN(f uint16) bool {
	// the nan value of bfloat16 is x111 1100 0000 0000
	return (f&0x7c00 == 0x7c00) && (f&0x03ff != 0)
}

func float16IsInf(f uint16, sign int) bool {
	// +inf: 0111 1100 0000 0000
	// -inf: 1111 1100 0000 0000
	return ((f == 0x7c00) && sign >= 0) ||
		(f == 0xfc00 && sign <= 0)
}

func VerifyFloat(value float64) error {
	// not allow not-a-number and infinity
	if math.IsNaN(value) || math.IsInf(value, -1) || math.IsInf(value, 1) {
		return merr.WrapErrParameterInvalidMsg("value '%f' is not a number or infinity", value)
	}

	return nil
}

func VerifyFloats32(values []float32) error {
	for _, f := range values {
		err := VerifyFloat(float64(f))
		if err != nil {
			return err
		}
	}

	return nil
}

func VerifyFloats64(values []float64) error {
	for _, f := range values {
		err := VerifyFloat(f)
		if err != nil {
			return err
		}
	}

	return nil
}

func VerifyFloats16(value []byte) error {
	if len(value)%2 != 0 {
		return merr.WrapErrParameterInvalidMsg("The length of float16 is not aligned to 2.")
	}
	dataSize := len(value) / 2
	for i := 0; i < dataSize; i++ {
		v := binary.LittleEndian.Uint16(value[i*2:])
		if float16IsNaN(v) || float16IsInf(v, -1) || float16IsInf(v, 1) {
			return merr.WrapErrParameterInvalidMsg("float16 vector contain nan or infinity value.")
		}
	}
	return nil
}

func VerifyBFloats16(value []byte) error {
	if len(value)%2 != 0 {
		return merr.WrapErrParameterInvalidMsg("The length of bfloat16 in not aligned to 2")
	}
	dataSize := len(value) / 2
	for i := 0; i < dataSize; i++ {
		v := binary.LittleEndian.Uint16(value[i*2:])
		if bfloat16IsNaN(v) || bfloat16IsInf(v, -1) || bfloat16IsInf(v, 1) {
			return merr.WrapErrParameterInvalidMsg("bfloat16 vector contain nan or infinity value.")
		}
	}
	return nil
}

func ConvertFloat32ToFP16BF16Bytes(floatData []float32, dataType schemapb.DataType) ([]byte, error) {
	if err := VerifyFloats32(floatData); err != nil {
		return nil, err
	}
	switch dataType {
	case schemapb.DataType_Float16Vector:
		converted := Float32ArrayToFloat16Bytes(floatData)
		return converted, VerifyFloats16(converted)
	case schemapb.DataType_BFloat16Vector:
		converted := Float32ArrayToBFloat16Bytes(floatData)
		return converted, VerifyBFloats16(converted)
	default:
		return nil, merr.WrapErrParameterInvalidMsg("unsupported fp16/bf16 vector type: %s", dataType.String())
	}
}
