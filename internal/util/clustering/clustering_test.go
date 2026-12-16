// Copyright (c) KIOXIA Corporation. All rights reserved.
// Licensed under the MIT license.

package clustering

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestDeserializeQueryVectors(t *testing.T) {
	want := []float32{1.5, -2, 0, 3.25}

	got, err := DeserializeQueryVectors([][]byte{SerializeFloatVector(want)}, commonpb.PlaceholderType_FloatVector)
	assert.NoError(t, err)
	assert.Equal(t, [][]float32{want}, got)

	// All values are exact in fp16 and bf16.
	var fp16, bf16 []byte
	for _, f := range want {
		fp16 = append(fp16, typeutil.Float32ToFloat16Bytes(f)...)
		bf16 = append(bf16, typeutil.Float32ToBFloat16Bytes(f)...)
	}
	got, err = DeserializeQueryVectors([][]byte{fp16}, commonpb.PlaceholderType_Float16Vector)
	assert.NoError(t, err)
	assert.Equal(t, [][]float32{want}, got)

	got, err = DeserializeQueryVectors([][]byte{bf16}, commonpb.PlaceholderType_BFloat16Vector)
	assert.NoError(t, err)
	assert.Equal(t, [][]float32{want}, got)

	int8Vec := []byte{1, 0xFE, 0, 127, 0x80} // 1, -2, 0, 127, -128
	got, err = DeserializeQueryVectors([][]byte{int8Vec, int8Vec}, commonpb.PlaceholderType_Int8Vector)
	assert.NoError(t, err)
	assert.Len(t, got, 2)
	assert.Equal(t, []float32{1, -2, 0, 127, -128}, got[1])

	_, err = DeserializeQueryVectors([][]byte{{0xFF}}, commonpb.PlaceholderType_BinaryVector)
	assert.Error(t, err)
}

func TestFloat16BytesToFloat32Vector(t *testing.T) {
	// Every float16 bit pattern must decode exactly as typeutil does.
	b := make([]byte, 2<<16)
	for i := 0; i < 1<<16; i++ {
		b[2*i], b[2*i+1] = byte(i), byte(i>>8)
	}
	got := float16BytesToFloat32Vector(b)
	want := typeutil.Float16BytesToFloat32Vector(b)
	assert.Len(t, got, 1<<16)
	for i := range want {
		if want[i] != want[i] { // NaN
			assert.True(t, got[i] != got[i], "pattern %#04x", i)
			continue
		}
		assert.Equal(t, math.Float32bits(want[i]), math.Float32bits(got[i]), "pattern %#04x", i)
	}
}
