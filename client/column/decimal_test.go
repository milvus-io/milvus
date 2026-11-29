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
	"encoding/hex"
	"math/big"
	"math/rand"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/client/v3/entity"
)

func spec(p, s int) entity.DecimalSpec { return entity.DecimalSpec{Precision: p, Scale: s} }

// Golden vectors were generated independently with Python's
// int.to_bytes(width, "little", signed=True) from exact integer arithmetic.
func TestDecimalGoldenEncoding(t *testing.T) {
	cases := []struct {
		literal string
		p, s    int
		hex     string
	}{
		{"0", 4, 2, "0000000000000000"},
		{"19.99", 4, 2, "cf07000000000000"},
		{"-19.99", 4, 2, "31f8ffffffffffff"},
		{"-1", 18, 0, "ffffffffffffffff"},
		{"999999999999999999", 18, 0, "ffff63a7b3b6e00d"},
		{"-999999999999999999", 18, 0, "01009c584c491ff2"},
		{"1", 19, 0, "01000000000000000000000000000000"},
		{"-1", 19, 0, "ffffffffffffffffffffffffffffffff"},
		{"99999999999999999999999999999999999999", 38, 0, "ffffffff3f228a097ac4865aa84c3b4b"},
		{"-99999999999999999999999999999999999999", 38, 0, "01000000c0dd75f6853b79a557b3c4b4"},
		{"12345678901234567890.123456789012345678", 38, 18, "4ef338de509049c4133302f0f6b04909"},
		{"-0.00000000000000000000000000000000000001", 38, 38, "ffffffffffffffffffffffffffffffff"},
	}
	for _, c := range cases {
		t.Run(c.literal, func(t *testing.T) {
			got, err := EncodeDecimal(c.literal, spec(c.p, c.s))
			require.NoError(t, err)
			assert.Equal(t, c.hex, hex.EncodeToString(got))
			assert.Len(t, got, spec(c.p, c.s).WireWidth())

			back, err := DecodeDecimal(got, spec(c.p, c.s))
			require.NoError(t, err)
			want, err := ParseDecimalUnscaled(c.literal, spec(c.p, c.s))
			require.NoError(t, err)
			assert.Equal(t, FormatDecimalUnscaled(want, c.s), back)
		})
	}
}

func TestDecimalWireWidth(t *testing.T) {
	assert.Equal(t, 8, spec(1, 0).WireWidth())
	assert.Equal(t, 8, spec(18, 6).WireWidth())
	assert.Equal(t, 16, spec(19, 0).WireWidth())
	assert.Equal(t, 16, spec(38, 10).WireWidth())
}

func TestDecimalParseCanonicalization(t *testing.T) {
	cases := []struct {
		literal string
		p, s    int
		want    string
	}{
		{"19.99", 5, 2, "19.99"},
		{"+19.9", 5, 2, "19.90"},
		{"0019.990", 5, 2, "19.99"}, // leading zeros and zero fraction beyond scale are exact
		{"-0", 5, 2, "0.00"},        // no negative zero
		{"-0.00", 5, 2, "0.00"},
		{"0.001", 3, 3, "0.001"}, // DECIMAL(3,3) accepts 0.001
		{"7", 1, 0, "7"},
		{"-0.5", 1, 1, "-0.5"},
	}
	for _, c := range cases {
		u, err := ParseDecimalUnscaled(c.literal, spec(c.p, c.s))
		require.NoError(t, err, c.literal)
		assert.Equal(t, c.want, FormatDecimalUnscaled(u, c.s), c.literal)
	}
}

func TestDecimalRejectsInvalidAndOverflow(t *testing.T) {
	cases := []struct {
		literal string
		p, s    int
		msg     string
	}{
		{"12345", 5, 2, "overflows"}, // padded to scale it needs 7 digits
		{"1000", 5, 2, "overflows"},
		{"-1000", 5, 2, "overflows"},
		{"100000000000000000000000000000000000000", 38, 0, "overflows"},
		{"1", 38, 38, "overflows"},
		{"19.999", 5, 2, "rounding is not performed"},
		{"0.0001", 3, 3, "rounding is not performed"},
		{"", 5, 2, "invalid"},
		{"-", 5, 2, "invalid"},
		{".5", 5, 2, "invalid"},
		{"5.", 5, 2, "invalid"},
		{"1e3", 5, 2, "invalid"},
		{" 1", 5, 2, "invalid"},
		{"1_000", 5, 2, "invalid"},
		{"NaN", 5, 2, "invalid"},
		{"Infinity", 5, 2, "invalid"},
		{"1.2.3", 5, 2, "invalid"},
		{"--1", 5, 2, "invalid"},
		{"١٢", 5, 2, "invalid"}, // non-ASCII digits
	}
	for _, c := range cases {
		_, err := EncodeDecimal(c.literal, spec(c.p, c.s))
		require.Error(t, err, c.literal)
		assert.Contains(t, err.Error(), c.msg, c.literal)
	}
}

func TestDecimalSpecValidation(t *testing.T) {
	for _, bad := range []entity.DecimalSpec{spec(0, 0), spec(39, 0), spec(-1, 0), spec(5, 6), spec(5, -1)} {
		assert.Error(t, bad.Validate(), "%+v", bad)
		_, err := EncodeDecimal("1", bad)
		assert.Error(t, err, "%+v", bad)
	}
	for _, ok := range []entity.DecimalSpec{spec(1, 0), spec(1, 1), spec(38, 0), spec(38, 38)} {
		assert.NoError(t, ok.Validate(), "%+v", ok)
	}
}

func TestDecimalDecodeRejectsBadInput(t *testing.T) {
	_, err := DecodeDecimal(make([]byte, 16), spec(10, 2)) // wrong width for precision <= 18
	assert.ErrorContains(t, err, "uses 8")
	_, err = DecodeDecimal(make([]byte, 8), spec(20, 2))
	assert.ErrorContains(t, err, "uses 16")
	_, err = DecodeDecimal(nil, spec(10, 2)) // a null placeholder must never be decoded
	assert.Error(t, err)

	// 100000 does not fit Decimal(5, 2).
	encoded, err := EncodeDecimalUnscaled(big.NewInt(99999), spec(5, 2))
	require.NoError(t, err)
	_, err = EncodeDecimalUnscaled(big.NewInt(100000), spec(5, 2))
	assert.Error(t, err)
	encoded[0]++ // 99999 -> 100000
	_, err = DecodeDecimal(encoded, spec(5, 2))
	assert.ErrorContains(t, err, "does not fit precision")
}

// Randomized round trip against an independent oracle (math/big arithmetic on
// the generated digits), across every precision and several scales.
func TestDecimalRandomRoundTrip(t *testing.T) {
	rng := rand.New(rand.NewSource(53838))
	for p := 1; p <= entity.DecimalMaxPrecision128; p++ {
		for _, s := range []int{0, p / 2, p} {
			sp := spec(p, s)
			for i := 0; i < 50; i++ {
				intDigits := rng.Intn(p - s + 1)
				fracDigits := rng.Intn(s + 1)
				var sb strings.Builder
				if rng.Intn(2) == 0 {
					sb.WriteByte('-')
				}
				sb.WriteByte('0')
				for j := 0; j < intDigits; j++ {
					sb.WriteByte(byte('0' + rng.Intn(10)))
				}
				if fracDigits > 0 {
					sb.WriteByte('.')
					for j := 0; j < fracDigits; j++ {
						sb.WriteByte(byte('0' + rng.Intn(10)))
					}
				}
				literal := sb.String()

				encoded, err := EncodeDecimal(literal, sp)
				require.NoError(t, err, "%s %+v", literal, sp)
				require.Len(t, encoded, sp.WireWidth())

				// Oracle: literal * 10^s via big.Rat, which is exact.
				rat, ok := new(big.Rat).SetString(literal)
				require.True(t, ok)
				rat.Mul(rat, new(big.Rat).SetInt(new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(s)), nil)))
				require.True(t, rat.IsInt())
				got, err := DecodeDecimalUnscaled(encoded, sp)
				require.NoError(t, err)
				require.Zero(t, rat.Num().Cmp(got), "%s %+v", literal, sp)
			}
		}
	}
}

func TestColumnDecimalFieldData(t *testing.T) {
	col, err := NewColumnDecimal("price", spec(10, 2), []string{"19.99", "-0.5", "0"})
	require.NoError(t, err)
	assert.Equal(t, entity.FieldTypeDecimal, col.Type())
	assert.Equal(t, 3, col.Len())
	assert.False(t, col.Nullable())

	fd := col.FieldData()
	assert.Equal(t, schemapb.DataType_Decimal, fd.GetType())
	assert.Equal(t, "price", fd.GetFieldName())
	data := fd.GetScalars().GetBytesData().GetData()
	require.Len(t, data, 3)
	assert.Equal(t, "cf07000000000000", hex.EncodeToString(data[0]))
	assert.Equal(t, "ceffffffffffffff", hex.EncodeToString(data[1]))
	assert.Empty(t, fd.GetValidData())

	v, err := col.Get(1)
	require.NoError(t, err)
	assert.Equal(t, "-0.50", v)
	s, err := col.GetAsString(0)
	require.NoError(t, err)
	assert.Equal(t, "19.99", s)
	_, err = col.GetAsDouble(0)
	assert.Error(t, err, "no lossy float conversion")
	_, err = col.GetAsInt64(0)
	assert.Error(t, err)
	_, err = col.Get(3)
	assert.Error(t, err)
	assert.NoError(t, col.ValidateNullable())

	assert.ErrorContains(t, col.AppendValue("123456789.00"), "overflows")
	assert.Error(t, col.AppendValue(19.99), "float input is rejected")
	assert.Error(t, col.AppendNull())
	assert.Equal(t, 3, col.Len(), "failed appends leave the column unchanged")

	sliced := col.Slice(1, 3).(*ColumnDecimal)
	assert.Equal(t, 2, sliced.Len())
	assert.Equal(t, col.Spec(), sliced.Spec())
	v, err = sliced.Get(0)
	require.NoError(t, err)
	assert.Equal(t, "-0.50", v)
}

func TestColumnDecimalNullable(t *testing.T) {
	col, err := NewNullableColumnDecimal("price", spec(20, 4), []string{"1.5", "-2"}, []bool{true, false, true, false}, WithExperimentalDecimal128())
	require.NoError(t, err)
	assert.True(t, col.Nullable())
	assert.Equal(t, 4, col.Len())
	assert.Equal(t, 2, col.ValidCount())

	fd := col.FieldData()
	data := fd.GetScalars().GetBytesData().GetData()
	require.Len(t, data, 4, "one entry per logical row")
	assert.Len(t, data[0], 16)
	assert.Empty(t, data[1], "null rows carry an empty placeholder")
	assert.Len(t, data[2], 16)
	assert.Empty(t, data[3])
	assert.Equal(t, []bool{true, false, true, false}, fd.GetValidData())
	assert.Equal(t, []bool{true, false, true, false}, fd.GetScalars().GetValidData())

	col.CompactNullableValues()
	assert.Len(t, col.FieldData().GetScalars().GetBytesData().GetData(), 4, "compaction keeps placeholders")

	null, err := col.IsNull(1)
	require.NoError(t, err)
	assert.True(t, null)
	v, err := col.Get(1)
	require.NoError(t, err)
	assert.Nil(t, v)
	_, err = col.GetAsString(1)
	assert.Error(t, err)
	v, err = col.Get(2)
	require.NoError(t, err)
	assert.Equal(t, "-2.0000", v)

	require.NoError(t, col.AppendValue(nil))
	assert.Equal(t, 5, col.Len())
	assert.NoError(t, col.ValidateNullable())

	_, err = NewNullableColumnDecimal("price", spec(20, 4), []string{"1"}, []bool{true, true}, WithExperimentalDecimal128())
	assert.Error(t, err, "too few values")
	_, err = NewNullableColumnDecimal("price", spec(20, 4), []string{"1", "2"}, []bool{true}, WithExperimentalDecimal128())
	assert.Error(t, err, "too many values")
}

func TestColumnDecimalExperimentalGate(t *testing.T) {
	_, err := NewColumnDecimal("big", spec(19, 0), []string{"1"})
	assert.ErrorContains(t, err, "WithExperimentalDecimal128")
	_, err = NewColumnDecimal("big", spec(38, 2), nil)
	assert.Error(t, err)

	col, err := NewColumnDecimal("big", spec(38, 2), []string{"-123456789012345678901234567890123456.78"}, WithExperimentalDecimal128())
	require.NoError(t, err)
	assert.Len(t, col.Encoded()[0], 16)

	_, err = NewColumnDecimal("small", spec(18, 2), []string{"1"})
	assert.NoError(t, err, "precision <= 18 needs no opt-in")
	_, err = NewColumnDecimal("bad", spec(39, 0), nil, WithExperimentalDecimal128())
	assert.Error(t, err)
}
