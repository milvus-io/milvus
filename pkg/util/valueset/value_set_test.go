// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package valueset

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// The same bytes are decoded by segcore in ValueSetTest.cpp.
const (
	goldenInt64 = "4d565331010001000300000000000000180000000000000000000000" +
		"00000000" + "ffffffffffffffff" + "0000000000000000" + "0700000000000000"
	goldenString = "4d565331010002000300000000000000130000000000000000000000" +
		"00000000" + "61" + "6262" + "00000000" + "00000000" + "01000000" + "03000000"
)

func encodeInt64(t *testing.T, values ...int64) []byte {
	b := NewInt64Builder(MaxBodyBytes)
	for _, value := range values {
		require.NoError(t, b.Add(value))
	}
	set, err := b.Finish()
	require.NoError(t, err)
	require.Equal(t, Int64, set.Type())
	return set.Blob()
}

func encodeString(t *testing.T, values ...string) []byte {
	b := NewStringBuilder(MaxBodyBytes)
	for _, value := range values {
		require.NoError(t, b.Add(value))
	}
	set, err := b.Finish()
	require.NoError(t, err)
	require.Equal(t, String, set.Type())
	return set.Blob()
}

// rawString writes strings as they are, which the builder may refuse.
func rawString(values ...string) []byte {
	blob, offsets := make([]byte, HeaderSize), make([]byte, offsetSize)
	for _, value := range values {
		blob = append(blob, value...)
		offsets = binary.LittleEndian.AppendUint32(offsets, uint32(len(blob)-HeaderSize))
	}
	return seal(append(blob, offsets...), String, len(values)).Blob()
}

func TestGolden(t *testing.T) {
	require.Equal(t, goldenInt64, hex.EncodeToString(encodeInt64(t, -1, 0, 7)))
	require.Equal(t, goldenString, hex.EncodeToString(encodeString(t, "", "a", "bb")))
	require.Equal(t, goldenString, hex.EncodeToString(rawString("", "a", "bb")))
}

func TestEmptyAndZeroSet(t *testing.T) {
	require.Equal(t, encodeInt64(t), Empty(Int64).Blob())
	require.Equal(t, encodeString(t), Empty(String).Blob())
	for _, valueType := range []ValueType{Int64, String} {
		require.Equal(t, valueType, Empty(valueType).Type())
		require.Zero(t, Empty(valueType).Len())
	}
	var none Set
	require.Zero(t, none.Type())
	require.Zero(t, none.Len())
	require.Empty(t, none.Blob())
}

// decode returns the values of a set that Parse has accepted.
func decode(set Set) (ints []int64, strs []string) {
	body := set.Blob()[HeaderSize:]
	if set.Type() == Int64 {
		for ; len(body) > 0; body = body[int64Size:] {
			ints = append(ints, int64(binary.LittleEndian.Uint64(body)))
		}
		return ints, nil
	}
	offsets := body[len(body)-(set.Len()+1)*offsetSize:]
	for i := 0; i < set.Len(); i++ {
		begin, end := binary.LittleEndian.Uint32(offsets[i*offsetSize:]), binary.LittleEndian.Uint32(offsets[(i+1)*offsetSize:])
		strs = append(strs, string(body[begin:end]))
	}
	return nil, strs
}

// Parse accepts what the SDKs build, and the server's encoder writes the same bytes.
func TestSDKGoldenVectors(t *testing.T) {
	payload, err := os.ReadFile("../../../client/membership/valueset/testdata/golden_vectors.json")
	require.NoError(t, err)
	var golden struct {
		Cases []struct {
			Name    string `json:"name"`
			Type    string `json:"type"`
			Members []struct {
				Start  int64   `json:"start,string"`
				Count  int     `json:"count"`
				Step   int64   `json:"step,string"`
				Value  *string `json:"value"`
				Repeat int     `json:"repeat"`
				Prefix string  `json:"prefix"`
				Width  int     `json:"width"`
			} `json:"members"`
			Cardinality int    `json:"cardinality"`
			BlobSHA256  string `json:"blob_sha256"`
		} `json:"cases"`
	}
	require.NoError(t, json.Unmarshal(payload, &golden))
	require.Len(t, golden.Cases, 28)

	for _, tc := range golden.Cases {
		t.Run(tc.Name, func(t *testing.T) {
			var ints []int64
			var strs []string
			for _, m := range tc.Members {
				if m.Value != nil {
					strs = append(strs, strings.Repeat(*m.Value, max(m.Repeat, 1)))
				}
				for i := 0; i < m.Count; i++ {
					value := m.Start + int64(i)*m.Step
					if tc.Type == "int64" {
						ints = append(ints, value)
					} else {
						strs = append(strs, fmt.Sprintf("%s%0*d", m.Prefix, m.Width, value))
					}
				}
			}
			blob := encodeInt64(t, ints...)
			if tc.Type == "string" {
				blob = encodeString(t, strs...)
			}
			sum := sha256.Sum256(blob)
			require.Equal(t, tc.BlobSHA256, hex.EncodeToString(sum[:]))
			set, err := Parse(blob)
			require.NoError(t, err)
			require.Equal(t, tc.Type, set.Type().String())
			require.Equal(t, tc.Cardinality, set.Len())
		})
	}
}

func TestParse(t *testing.T) {
	for _, blob := range [][]byte{
		encodeInt64(t), encodeInt64(t, 5), encodeInt64(t, math.MinInt64, -1, 0, math.MaxInt64),
	} {
		set, err := Parse(blob)
		require.NoError(t, err)
		require.Equal(t, Int64, set.Type())
		ints, _ := decode(set)
		require.Len(t, ints, set.Len())
		require.Equal(t, blob, encodeInt64(t, ints...))
	}
	for _, blob := range [][]byte{
		encodeString(t), encodeString(t, ""), encodeString(t, "a", "ab", "b\x00", "é", "\U0001F600"),
	} {
		set, err := Parse(blob)
		require.NoError(t, err)
		require.Equal(t, String, set.Type())
		_, strs := decode(set)
		require.Len(t, strs, set.Len())
		require.Equal(t, blob, encodeString(t, strs...))
	}
}

func TestParseRejectsMalformedSets(t *testing.T) {
	ints := encodeInt64(t, -1, 0, 7654321)
	strs := encodeString(t, "", "secret", "tail")
	// The blob of strs ends with the offsets 0, 0, 6, 10.
	offset := func(i int) int { return len(strs) - (4-i)*offsetSize }
	put16 := func(at int, v uint16) func([]byte) []byte {
		return func(b []byte) []byte { binary.LittleEndian.PutUint16(b[at:], v); return b }
	}
	put32 := func(at int, v uint32) func([]byte) []byte {
		return func(b []byte) []byte { binary.LittleEndian.PutUint32(b[at:], v); return b }
	}
	put64 := func(at int, v uint64) func([]byte) []byte {
		return func(b []byte) []byte { binary.LittleEndian.PutUint64(b[at:], v); return b }
	}
	unchanged := func(b []byte) []byte { return b }
	for name, tc := range map[string]struct {
		blob   []byte
		change func([]byte) []byte
		want   string
	}{
		"no header":            {ints, func(b []byte) []byte { return b[:HeaderSize-1] }, "fewer than its header"},
		"magic":                {ints, func(b []byte) []byte { b[0] = 'X'; return b }, "does not start with"},
		"version 0":            {ints, put16(4, 0), "version 0"},
		"version 2":            {ints, put16(4, 2), "version 2"},
		"value type":           {ints, put16(6, 3), "value type 3"},
		"body length":          {ints, put64(16, 25), "declares a body of 25 bytes but has 24"},
		"truncated":            {ints, func(b []byte) []byte { return b[:len(b)-1] }, "declares a body of 24 bytes but has 23"},
		"trailing bytes":       {ints, func(b []byte) []byte { return append(b, make([]byte, 8)...) }, "declares a body of 24 bytes but has 32"},
		"reserved":             {ints, put64(24, 1<<32), "reserved"},
		"int64 count":          {ints, put64(8, 2), "declares 2 values"},
		"int64 count wraps":    {ints, put64(8, 3+1<<61), "values, which does not fit"},
		"part of an int64":     {seal(make([]byte, HeaderSize+9), Int64, 1).Blob(), unchanged, "declares 1 values"},
		"int64 order":          {ints, put64(HeaderSize+8, 7654322), "not strictly ascending at value 2"},
		"int64 repeat":         {ints, put64(HeaderSize+16, 0), "not strictly ascending at value 2"},
		"string count":         {strs, put64(8, 1000), "declares 1000 values"},
		"string count wraps":   {strs, put64(8, 1<<62-1), "values, which does not fit"},
		"string count by one":  {seal(make([]byte, HeaderSize+4), String, 1).Blob(), unchanged, "declares 1 values"},
		"part of an offset":    {seal(make([]byte, HeaderSize+3), String, 0).Blob(), unchanged, "declares 0 values"},
		"string count too low": {strs, put64(8, 2), "4 bytes that belong to no value"},
		"first offset":         {strs, put32(offset(0), 1), "first offset that is not 0"},
		"offset backwards":     {strs, put32(offset(3), 5), "wrong offset at the end of value 2"},
		"offset past the end":  {strs, put32(offset(3), 1<<31), "wrong offset at the end of value 2"},
		"unused bytes":         {strs, put32(offset(3), 9), "1 bytes that belong to no value"},
		"string order":         {strs, put32(offset(2), 7), "not strictly ascending at value 2"},
		"string repeat":        {strs, put32(offset(2), 0), "not strictly ascending at value 1"},
		"descending strings":   {rawString("tail", "a secret"), unchanged, "not strictly ascending at value 1"},
		"not UTF-8":            {rawString("a", "secret\xff", "tail"), unchanged, "not valid UTF-8 at value 1"},
		"no first byte":        {rawString("a", "\xa9 secret"), unchanged, "not valid UTF-8 at value 1"},
		"cut inside é":         {rawString("a\xc3", "\xa9"), unchanged, "not valid UTF-8 at value 0"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := Parse(tc.change(slices.Clone(tc.blob)))
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.ErrorContains(t, err, tc.want)
			require.NotContains(t, err.Error(), "secret")
			require.NotContains(t, err.Error(), "765432")
			require.Equal(t, merr.InputError, merr.GetErrorType(err))
		})
	}
}

func TestParseSizeLimit(t *testing.T) {
	// All values are 0, so a set that is not too large fails for its order.
	parse := func(count int) error {
		_, err := Parse(seal(make([]byte, HeaderSize+count*int64Size), Int64, count).Blob())
		return err
	}
	const most = 128 * 1024 * 1024 / int64Size // the SDKs have the same limit
	require.ErrorContains(t, parse(most), "not strictly ascending at value 1")
	require.ErrorIs(t, parse(most+1), merr.ErrParameterTooLarge)
}

func FuzzParse(f *testing.F) {
	for _, golden := range []string{goldenInt64, goldenString} {
		blob, err := hex.DecodeString(golden)
		require.NoError(f, err)
		f.Add(blob)
	}
	f.Fuzz(func(t *testing.T, blob []byte) {
		set, err := Parse(blob)
		if err != nil {
			require.Equal(t, merr.InputError, merr.GetErrorType(err))
			return
		}
		// Every accepted blob is the one encoding of its values.
		ints, strs := decode(set)
		if set.Type() == Int64 {
			require.Equal(t, blob, encodeInt64(t, ints...))
		} else {
			require.Equal(t, blob, encodeString(t, strs...))
			for _, value := range strs {
				require.True(t, utf8.ValidString(value))
			}
		}
	})
}

func TestUnorderedInputEncodesLikeSortedInput(t *testing.T) {
	require.Equal(t, encodeInt64(t, -1, 0, 7), encodeInt64(t, 7, -1, 0, 7, -1))
	// The largest value is out of order only because it comes twice.
	require.Equal(t, encodeInt64(t, -1, 0, 7), encodeInt64(t, 7, -1, 0, 7))
	require.Equal(t, encodeString(t, "", "a", "bb"), encodeString(t, "bb", "", "a", "", "bb"))
	// Bytewise order, as in segcore: a multi-byte rune sorts after ASCII.
	require.Equal(t, encodeString(t, "z", "é"), encodeString(t, "é", "z"))
}

func TestStringBuilderRejectsInvalidUTF8(t *testing.T) {
	b := NewStringBuilder(MaxBodyBytes)
	require.NoError(t, b.Add("a"))
	for _, value := range []string{"secret\xff", "\xc3", "\xed\xa0\x80"} {
		err := b.Add(value)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
		require.NotContains(t, err.Error(), "secret")
	}
	require.NoError(t, b.Add("é"))
	set, err := b.Finish()
	require.NoError(t, err)
	require.Equal(t, encodeString(t, "a", "é"), set.Blob())
}

// A child table repeats its foreign keys, and not always back to back. Only the
// distinct values count against the size limit.
func TestRepeatsDoNotCountAgainstTheLimit(t *testing.T) {
	const distinct = 3
	for name, order := range map[string][]int64{
		"back to back": {5, 5, 5, 6, 6, 7, 7},
		"descending":   {7, 7, 6, 5, 5},
		"rounds":       {5, 6, 7, 5, 6, 7, 5, 6, 7, 5, 6, 7, 5, 6, 7, 5, 6, 7},
		"backwards":    {7, 6, 5, 7, 6, 5, 7, 6, 5, 7, 6, 5, 7, 6, 5, 7, 6, 5},
	} {
		t.Run(name, func(t *testing.T) {
			// Room for the distinct values and nothing else.
			ints := NewInt64Builder(distinct * int64Size)
			strs := NewStringBuilder(distinct + (distinct+1)*offsetSize)
			for _, value := range order {
				require.NoError(t, ints.Add(value))
				require.NoError(t, strs.Add(string(rune('a'+value-5))))
			}
			intSet, err := ints.Finish()
			require.NoError(t, err)
			require.Equal(t, encodeInt64(t, 5, 6, 7), intSet.Blob())
			strSet, err := strs.Finish()
			require.NoError(t, err)
			require.Equal(t, encodeString(t, "a", "b", "c"), strSet.Blob())
		})
	}
}

func TestSizeLimit(t *testing.T) {
	addInts := func(b *Int64Builder, values ...int64) error {
		for _, value := range values {
			if err := b.Add(value); err != nil {
				return err
			}
		}
		return nil
	}
	// Ordered values fail as soon as one does not fit. There is no set without it.
	ints := NewInt64Builder(2 * int64Size)
	require.NoError(t, addInts(ints, 1, 2))
	require.ErrorIs(t, ints.Add(3), merr.ErrParameterTooLarge)
	require.ErrorIs(t, ints.Add(2), merr.ErrParameterTooLarge)
	_, err := ints.Finish()
	require.ErrorIs(t, err, merr.ErrParameterTooLarge)
	// Unordered values fail when they are sorted: at the end, or once they take up
	// twice the limit.
	ints = NewInt64Builder(2 * int64Size)
	require.NoError(t, addInts(ints, 3, 2, 1))
	_, err = ints.Finish()
	require.ErrorIs(t, err, merr.ErrParameterTooLarge)
	ints = NewInt64Builder(2 * int64Size)
	require.NoError(t, addInts(ints, 4, 3, 2, 1))
	require.ErrorIs(t, ints.Add(0), merr.ErrParameterTooLarge)
	_, err = ints.Finish()
	require.ErrorIs(t, err, merr.ErrParameterTooLarge)
	// Sorted values are in order again.
	ints = NewInt64Builder(2 * int64Size)
	require.NoError(t, addInts(ints, 2, 1, 2, 1))
	require.ErrorIs(t, ints.Add(3), merr.ErrParameterTooLarge)

	addStrs := func(b *StringBuilder, values ...string) error {
		for _, value := range values {
			if err := b.Add(value); err != nil {
				return err
			}
		}
		return nil
	}
	// One value costs its bytes plus one offset; the set has one more offset.
	strs := NewStringBuilder(4 + 2*offsetSize)
	require.NoError(t, strs.Add("abcd"))
	set, err := strs.Finish()
	require.NoError(t, err)
	require.Len(t, set.Blob(), HeaderSize+12)
	strs = NewStringBuilder(4 + 2*offsetSize)
	require.NoError(t, strs.Add("abcd"))
	require.ErrorIs(t, strs.Add("b"), merr.ErrParameterTooLarge)
	_, err = strs.Finish()
	require.ErrorIs(t, err, merr.ErrParameterTooLarge)
	strs = NewStringBuilder(4 + 2*offsetSize)
	require.NoError(t, addStrs(strs, "abcd", ""))
	_, err = strs.Finish()
	require.ErrorIs(t, err, merr.ErrParameterTooLarge)
	strs = NewStringBuilder(4 + 2*offsetSize)
	require.NoError(t, addStrs(strs, "d", "c", "b", "a"))
	require.ErrorIs(t, strs.Add(""), merr.ErrParameterTooLarge)
	_, err = strs.Finish()
	require.ErrorIs(t, err, merr.ErrParameterTooLarge)
	strs = NewStringBuilder(2 + 3*offsetSize)
	require.NoError(t, addStrs(strs, "b", "a", "b", "a"))
	require.ErrorIs(t, strs.Add("c"), merr.ErrParameterTooLarge)
	// A value that is too long on its own fails at once, wherever it comes.
	const limit = 100
	strs = NewStringBuilder(limit)
	require.NoError(t, strs.Add(strings.Repeat("x", limit-2*offsetSize)))
	strs = NewStringBuilder(limit)
	require.NoError(t, addStrs(strs, "b", "a"))
	require.ErrorIs(t, strs.Add(strings.Repeat("x", limit-2*offsetSize+1)), merr.ErrParameterTooLarge)

	require.Equal(t, MaxBodyBytes, NewInt64Builder(math.MaxInt).maxBodyBytes)
	require.Equal(t, MaxBodyBytes, NewStringBuilder(math.MaxInt).maxBodyBytes)
}

// The set lives as long as the request. It must not hold on to the room that the
// repeats have taken.
func TestSetDoesNotKeepTheBuffer(t *testing.T) {
	ints, strs := NewInt64Builder(MaxBodyBytes), NewStringBuilder(MaxBodyBytes)
	for i := int64(0); i < 10_000; i++ {
		require.NoError(t, ints.Add(i%10))
		require.NoError(t, strs.Add(strconv.FormatInt(i%10, 10)))
	}
	for _, finish := range []func() (Set, error){ints.Finish, strs.Finish} {
		set, err := finish()
		require.NoError(t, err)
		require.Equal(t, 10, set.Len())
		require.LessOrEqual(t, cap(set.Blob()), 2*len(set.Blob()))
	}
}

func BenchmarkStringBuilder(b *testing.B) {
	const n = 1_000_000
	sorted := make([]string, n)
	for i := range sorted {
		sorted[i] = fmt.Sprintf("%032x-%03d", i, i%1000)
	}
	shuffled := make([]string, n)
	for i := range shuffled {
		shuffled[i] = sorted[(i*7_368_787)%n]
	}
	for name, values := range map[string][]string{"sorted": sorted, "shuffled": shuffled} {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				builder := NewStringBuilder(MaxBodyBytes)
				for _, value := range values {
					if err := builder.Add(value); err != nil {
						b.Fatal(err)
					}
				}
				if _, err := builder.Finish(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkParse(b *testing.B) {
	const n = 1_000_000
	ints, strs := NewInt64Builder(MaxBodyBytes), NewStringBuilder(MaxBodyBytes)
	for i := 0; i < n; i++ {
		require.NoError(b, ints.Add(int64(i)))
		require.NoError(b, strs.Add(fmt.Sprintf("%032x-%03d", i, i%1000)))
	}
	intSet, err := ints.Finish()
	require.NoError(b, err)
	strSet, err := strs.Finish()
	require.NoError(b, err)
	for name, set := range map[string]Set{"int64": intSet, "string": strSet} {
		b.Run(name, func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				if _, err := Parse(set.Blob()); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
