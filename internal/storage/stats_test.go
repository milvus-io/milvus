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

package storage

import (
	"bytes"
	"encoding/binary"
	"io"
	"strconv"
	"testing"
	"testing/iotest"
	"unsafe"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/json"
	"github.com/milvus-io/milvus/internal/util/bloomfilter"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestStatsWriter_Int64PrimaryKey(t *testing.T) {
	data := &Int64FieldData{
		Data: []int64{1, 2, 3, 4, 5, 6, 7, 8, 9},
	}
	sw := &StatsWriter{}
	err := sw.GenerateByData(common.RowIDField, schemapb.DataType_Int64, data)
	assert.NoError(t, err)
	b := sw.GetBuffer()

	sr := &StatsReader{}
	sr.SetBuffer(b)
	stats, err := sr.GetPrimaryKeyStats()
	assert.NoError(t, err)
	maxPk := &Int64PrimaryKey{
		Value: 9,
	}
	minPk := &Int64PrimaryKey{
		Value: 1,
	}
	assert.Equal(t, true, stats.MaxPk.EQ(maxPk))
	assert.Equal(t, true, stats.MinPk.EQ(minPk))
	buffer := make([]byte, 8)
	for _, id := range data.Data {
		common.Endian.PutUint64(buffer, uint64(id))
		assert.True(t, stats.BF.Test(buffer))
	}

	msgs := &Int64FieldData{
		Data: []int64{},
	}
	err = sw.GenerateByData(common.RowIDField, schemapb.DataType_Int64, msgs)
	assert.NoError(t, err)
}

func TestStatsWriter_BF(t *testing.T) {
	value := make([]int64, 1000000)
	for i := 0; i < 1000000; i++ {
		value[i] = int64(i)
	}
	data := &Int64FieldData{
		Data: value,
	}
	t.Log(data.RowNum())
	sw := &StatsWriter{}
	err := sw.GenerateByData(common.RowIDField, schemapb.DataType_Int64, data)
	assert.NoError(t, err)

	stats := &PrimaryKeyStats{}
	stats.UnmarshalJSON(sw.buffer)
	buf := make([]byte, 8)

	for i := 0; i < 1000000; i++ {
		common.Endian.PutUint64(buf, uint64(i))
		assert.True(t, stats.BF.Test(buf))
	}

	common.Endian.PutUint64(buf, uint64(1000001))
	assert.False(t, stats.BF.Test(buf))

	assert.True(t, stats.MinPk.EQ(NewInt64PrimaryKey(0)))
	assert.True(t, stats.MaxPk.EQ(NewInt64PrimaryKey(999999)))
}

func TestStatsWriter_VarCharPrimaryKey(t *testing.T) {
	data := &StringFieldData{
		Data: []string{"bc", "ac", "abd", "cd", "milvus"},
	}
	sw := &StatsWriter{}
	err := sw.GenerateByData(common.RowIDField, schemapb.DataType_VarChar, data)
	assert.NoError(t, err)
	b := sw.GetBuffer()

	sr := &StatsReader{}
	sr.SetBuffer(b)
	stats, err := sr.GetPrimaryKeyStats()
	assert.NoError(t, err)
	maxPk := NewVarCharPrimaryKey("milvus")
	minPk := NewVarCharPrimaryKey("abd")
	assert.Equal(t, true, stats.MaxPk.EQ(maxPk))
	assert.Equal(t, true, stats.MinPk.EQ(minPk))
	for _, id := range data.Data {
		assert.True(t, stats.BF.TestString(id))
	}

	msgs := &Int64FieldData{
		Data: []int64{},
	}
	err = sw.GenerateByData(common.RowIDField, schemapb.DataType_Int64, msgs)
	assert.NoError(t, err)
}

func TestStatsWriter_UpgradePrimaryKey(t *testing.T) {
	data := &Int64FieldData{
		Data: []int64{1, 2, 3, 4, 5, 6, 7, 8, 9},
	}

	bfType := paramtable.Get().CommonCfg.BloomFilterType.GetValue()
	stats := &PrimaryKeyStats{
		FieldID: common.RowIDField,
		Min:     1,
		Max:     9,
		BFType:  bloomfilter.BFTypeFromString(bfType),
		BF:      bloomfilter.NewBloomFilterWithType(100000, 0.05, bfType),
	}

	b := make([]byte, 8)
	for _, int64Value := range data.Data {
		common.Endian.PutUint64(b, uint64(int64Value))
		stats.BF.Add(b)
	}
	blob, err := json.Marshal(stats)
	assert.NoError(t, err)
	sr := &StatsReader{}
	sr.SetBuffer(blob)
	unmarshaledStats, err := sr.GetPrimaryKeyStats()
	assert.NoError(t, err)
	maxPk := &Int64PrimaryKey{
		Value: 9,
	}
	minPk := &Int64PrimaryKey{
		Value: 1,
	}
	assert.Equal(t, true, unmarshaledStats.MaxPk.EQ(maxPk))
	assert.Equal(t, true, unmarshaledStats.MinPk.EQ(minPk))
	buffer := make([]byte, 8)
	for _, id := range data.Data {
		common.Endian.PutUint64(buffer, uint64(id))
		assert.True(t, unmarshaledStats.BF.Test(buffer))
	}
}

func TestDeserializeBloomFilterStats(t *testing.T) {
	// Build a compound stats blob using GenerateList.
	stat, err := NewPrimaryKeyStats(1, int64(schemapb.DataType_Int64), 100)
	assert.NoError(t, err)
	stat.Update(NewInt64PrimaryKey(1))
	stat.Update(NewInt64PrimaryKey(2))

	sw := &StatsWriter{}
	sw.GenerateList([]*PrimaryKeyStats{stat})
	compoundBlob := &Blob{Value: sw.GetBuffer()}

	// Build a default (per-row) stats blob.
	sw2 := &StatsWriter{}
	err = sw2.GenerateByData(common.RowIDField, schemapb.DataType_Int64, &Int64FieldData{
		Data: []int64{10, 20},
	})
	assert.NoError(t, err)
	defaultBlob := &Blob{Value: sw2.GetBuffer()}

	t.Run("compound path at non-zero index", func(t *testing.T) {
		// The compound blob is at index 1 (not 0). Before the fix this
		// would incorrectly use blobs[0] (the default blob) and fail.
		paths := []string{
			"root/stats/0",
			"root/stats/" + CompoundStatsType.LogIdx(),
		}
		blobs := []*Blob{defaultBlob, compoundBlob}

		stats, err := DeserializeBloomFilterStats(paths, blobs)
		assert.NoError(t, err)
		assert.Equal(t, 1, len(stats))
		assert.True(t, stats[0].MinPk.EQ(NewInt64PrimaryKey(1)))
		assert.True(t, stats[0].MaxPk.EQ(NewInt64PrimaryKey(2)))
	})

	t.Run("compound path at index zero", func(t *testing.T) {
		paths := []string{
			"root/stats/" + CompoundStatsType.LogIdx(),
		}
		blobs := []*Blob{compoundBlob}

		stats, err := DeserializeBloomFilterStats(paths, blobs)
		assert.NoError(t, err)
		assert.Equal(t, 1, len(stats))
		assert.True(t, stats[0].MinPk.EQ(NewInt64PrimaryKey(1)))
	})

	t.Run("default stats fallback", func(t *testing.T) {
		paths := []string{"root/stats/0"}
		blobs := []*Blob{defaultBlob}

		stats, err := DeserializeBloomFilterStats(paths, blobs)
		assert.NoError(t, err)
		assert.Equal(t, 1, len(stats))
		assert.True(t, stats[0].MinPk.EQ(NewInt64PrimaryKey(10)))
		assert.True(t, stats[0].MaxPk.EQ(NewInt64PrimaryKey(20)))
	})
}

func TestDeserializeStatsFailed(t *testing.T) {
	blob := &Blob{
		Value: []byte("abc"),
	}

	_, err := DeserializeStatsList(blob)
	assert.ErrorIs(t, err, merr.ErrDataIntegrity)
}

func TestDeserializeEmptyStats(t *testing.T) {
	blob := &Blob{
		Value: []byte{},
	}

	_, err := DeserializeStats([]*Blob{blob})
	assert.NoError(t, err)
}

func TestMarshalStats(t *testing.T) {
	stat, err := NewPrimaryKeyStats(1, int64(schemapb.DataType_Int64), 100000)
	assert.NoError(t, err)

	for i := 0; i < 10000; i++ {
		stat.Update(NewInt64PrimaryKey(int64(i)))
	}

	sw := &StatsWriter{}
	sw.GenerateList([]*PrimaryKeyStats{stat})
	bytes := sw.GetBuffer()

	sr := &StatsReader{}
	sr.SetBuffer(bytes)
	stat1, err := sr.GetPrimaryKeyStatsList()
	assert.NoError(t, err)
	assert.Equal(t, 1, len(stat1))
	assert.Equal(t, stat.Min, stat1[0].Min)
	assert.Equal(t, stat.Max, stat1[0].Max)

	for i := 0; i < 10000; i++ {
		b := make([]byte, 8)
		common.Endian.PutUint64(b, uint64(i))
		assert.True(t, stat1[0].BF.Test(b))
	}
}

func TestBM25Stats_MemSize(t *testing.T) {
	stats := NewBM25Stats()
	baseSize := stats.MemSize()
	assert.Equal(t, int64(unsafe.Sizeof(*stats)), baseSize)

	// Add tokens and verify size grows
	for i := uint32(0); i < 100; i++ {
		stats.Append(map[uint32]float32{i: 1})
	}
	bytesPerEntry := paramtable.Get().QueryNodeCfg.BM25StatsBytesPerEntry.GetAsInt64()
	assert.Equal(t, baseSize+bm25StatsShards*bm25StatsMapOverhead+100*bytesPerEntry, stats.MemSize())
}

func TestBM25Stats_MinusRemovesZeroEntries(t *testing.T) {
	stats := NewBM25Stats()
	stats.Append(
		map[uint32]float32{1: 1, 2: 1},
		map[uint32]float32{2: 1},
	)
	removed := NewBM25Stats()
	removed.Append(map[uint32]float32{1: 1})

	stats.Minus(removed)

	assert.NotContains(t, stats.rowsWithToken[shardOf(1)], uint32(1))
	assert.Equal(t, int32(2), stats.rowsWithToken.get(2))
	assert.Equal(t, int64(1), stats.NumRow())

	missing := NewBM25Stats()
	missing.Append(map[uint32]float32{3: 1})
	stats.Minus(missing)
	assert.Equal(t, int32(-1), stats.rowsWithToken.get(3))
}

func TestBM25Stats_DeserializeFromReader(t *testing.T) {
	t.Run("roundtrip", func(t *testing.T) {
		original := NewBM25Stats()
		for i := uint32(0); i < 50; i++ {
			original.Append(map[uint32]float32{i: 1})
		}

		data, err := original.Serialize()
		assert.NoError(t, err)

		restored := NewBM25Stats()
		err = restored.DeserializeFromReader(bytes.NewReader(data))
		assert.NoError(t, err)
		assert.Equal(t, original.NumRow(), restored.NumRow())
		assert.Equal(t, original.GetAvgdl(), restored.GetAvgdl())
	})

	t.Run("short_reads_across_chunks", func(t *testing.T) {
		original := NewBM25Stats()
		for token := uint32(0); token < 520; token++ {
			original.Append(map[uint32]float32{token: 1})
		}
		data, err := original.Serialize()
		assert.NoError(t, err)

		restored := NewBM25Stats()
		assert.NoError(t, restored.DeserializeFromReader(iotest.OneByteReader(bytes.NewReader(data))))
		assert.Equal(t, original.rowsWithToken, restored.rowsWithToken)
		assert.Equal(t, original.NumRow(), restored.NumRow())
		assert.Equal(t, original.NumToken(), restored.NumToken())
		fromBytes, err := NewBM25StatsWithBytes(data)
		assert.NoError(t, err)
		assert.Equal(t, original.rowsWithToken, fromBytes.rowsWithToken)
	})

	t.Run("reader_error", func(t *testing.T) {
		original := NewBM25Stats()
		original.Append(map[uint32]float32{1: 1, 2: 1, 3: 1, 4: 1})
		data, err := original.Serialize()
		assert.NoError(t, err)

		reader := io.MultiReader(bytes.NewReader(data[:28]), iotest.ErrReader(merr.ErrIoTooManyRequests))
		restored := NewBM25Stats()
		assert.ErrorIs(t, restored.DeserializeFromReader(reader), merr.ErrIoTooManyRequests)
	})

	t.Run("accumulate_multiple", func(t *testing.T) {
		s1 := NewBM25Stats()
		s1.Append(map[uint32]float32{1: 1, 2: 1})
		d1, _ := s1.Serialize()

		s2 := NewBM25Stats()
		s2.Append(map[uint32]float32{2: 1, 3: 1})
		d2, _ := s2.Serialize()

		merged := NewBM25Stats()
		assert.NoError(t, merged.DeserializeFromReader(bytes.NewReader(d1)))
		assert.NoError(t, merged.DeserializeFromReader(bytes.NewReader(d2)))
		assert.Equal(t, int64(2), merged.NumRow())
	})

	t.Run("truncated_header", func(t *testing.T) {
		// Only 10 bytes, header needs 20 (version + numRow + tokenNum)
		data := make([]byte, 10)
		restored := NewBM25Stats()
		err := restored.DeserializeFromReader(bytes.NewReader(data))
		assert.Error(t, err)
	})

	t.Run("truncated_value", func(t *testing.T) {
		// Valid header + key but truncated value
		buf := new(bytes.Buffer)
		binary.Write(buf, common.Endian, int32(0))   // version
		binary.Write(buf, common.Endian, int64(1))   // numRow
		binary.Write(buf, common.Endian, int64(1))   // numToken
		binary.Write(buf, common.Endian, uint32(42)) // key
		binary.Write(buf, common.Endian, int16(1))   // truncated value (2 bytes instead of 4)

		restored := NewBM25Stats()
		err := restored.DeserializeFromReader(buf)
		assert.Error(t, err)
	})

	t.Run("empty_tokens", func(t *testing.T) {
		// Valid header, zero tokens
		buf := new(bytes.Buffer)
		binary.Write(buf, common.Endian, int32(0)) // version
		binary.Write(buf, common.Endian, int64(5)) // numRow
		binary.Write(buf, common.Endian, int64(0)) // numToken

		restored := NewBM25Stats()
		err := restored.DeserializeFromReader(buf)
		assert.NoError(t, err)
		assert.Equal(t, int64(5), restored.NumRow())
	})
}

func TestBM25StatsAtomicDeltaAndVocabularyCleanup(t *testing.T) {
	aggregate, remove, add := NewBM25Stats(), NewBM25Stats(), NewBM25Stats()
	for i := uint32(0); i < 2048; i++ {
		remove.Append(map[uint32]float32{i: 2})
	}
	aggregate.Merge(remove)
	add.Append(map[uint32]float32{9000: 3})
	require.NoError(t, aggregate.ValidateDelta(add, remove))
	aggregate.ApplyDelta(add, remove)
	require.Equal(t, int64(1), aggregate.NumRow())
	require.Equal(t, float64(3), aggregate.GetAvgdl())
	require.Equal(t, 1, aggregate.rowsWithToken.len())
	before := aggregate.Clone()
	require.Error(t, aggregate.ValidateDelta(NewBM25Stats(), remove))
	require.Equal(t, before, aggregate)
	corrupt := NewBM25Stats()
	corrupt.rowsWithToken.add(9000, 2)
	require.Error(t, aggregate.ValidateDelta(NewBM25Stats(), corrupt))
}

// The optimized decoder preserves the original binary.Read field boundaries.
func TestBM25DeserializeTruncatedBoundaries(t *testing.T) {
	data := make([]byte, 36)
	common.Endian.PutUint64(data[4:12], 2)
	common.Endian.PutUint64(data[12:20], 3)
	common.Endian.PutUint32(data[20:24], 7)
	common.Endian.PutUint32(data[24:28], 2)
	for n := 0; n <= len(data); n++ {
		t.Run(strconv.Itoa(n), func(t *testing.T) {
			want := error(nil)
			if n < 20 {
				want = io.ErrUnexpectedEOF
				if n == 0 || n == 4 || n == 12 {
					want = io.EOF
				}
			} else if remainder := (n - 20) % 8; remainder != 0 {
				want = io.ErrUnexpectedEOF
				if remainder == 4 {
					want = io.EOF
				}
			}
			stats := NewBM25Stats()
			assert.Equal(t, want, stats.DeserializeFromReader(bytes.NewReader(data[:n])))
			if n >= 28 {
				assert.Equal(t, int32(2), stats.rowsWithToken.get(7))
			}
			assert.Equal(t, want, NewBM25Stats().Deserialize(data[:n]))
		})
	}
}

func TestPrimaryKeyStatsBounds(t *testing.T) {
	tests := []struct {
		name    string
		fields  string
		pkType  schemapb.DataType
		min     PrimaryKey
		max     PrimaryKey
		wantErr bool
	}{
		{name: "varchar absent max", fields: `"pkType":21,"minPk":"alice"`, pkType: schemapb.DataType_VarChar, min: NewVarCharPrimaryKey("alice")},
		{name: "varchar null min and empty max", fields: `"pkType":21,"minPk":null,"maxPk":""`, pkType: schemapb.DataType_VarChar, max: NewVarCharPrimaryKey("")},
		{name: "varchar empty min and null max", fields: `"pkType":21,"minPk":"","maxPk":null`, pkType: schemapb.DataType_VarChar, min: NewVarCharPrimaryKey("")},
		{name: "varchar wrong min type", fields: `"pkType":21,"minPk":42,"maxPk":"alice"`, wantErr: true},
		{name: "varchar wrong max type", fields: `"pkType":21,"minPk":"alice","maxPk":false`, wantErr: true},
		{name: "modern int64 typed zero", fields: `"pkType":5,"minPk":0,"maxPk":0,"min":-1,"max":1`, pkType: schemapb.DataType_Int64, min: NewInt64PrimaryKey(0), max: NewInt64PrimaryKey(0)},
		{name: "modern int64 absent and null overrides", fields: `"pkType":5,"maxPk":null,"min":-1,"max":1`, pkType: schemapb.DataType_Int64, min: NewInt64PrimaryKey(-1), max: NewInt64PrimaryKey(1)},
		{name: "modern int64 missing deprecated bounds despite typed overrides", fields: `"pkType":5,"minPk":-1,"maxPk":1`, wantErr: true},
		{name: "modern int64 missing deprecated max", fields: `"pkType":5,"min":0,"maxPk":1`, wantErr: true},
		{name: "modern int64 null deprecated min", fields: `"pkType":5,"min":null,"max":1,"minPk":0`, wantErr: true},
		{name: "modern int64 wrong typed bound", fields: `"pkType":5,"min":0,"max":3,"maxPk":"3"`, wantErr: true},
		{name: "legacy int64 only deprecated bounds", fields: `"min":0,"max":5`, pkType: schemapb.DataType_Int64, min: NewInt64PrimaryKey(0), max: NewInt64PrimaryKey(5)},
		{name: "legacy int64 null type and one typed override", fields: `"pkType":null,"min":-5,"max":7,"minPk":0`, pkType: schemapb.DataType_Int64, min: NewInt64PrimaryKey(0), max: NewInt64PrimaryKey(7)},
		{name: "legacy int64 zero type and null override", fields: `"pkType":0,"min":-5,"max":7,"minPk":null,"maxPk":0`, pkType: schemapb.DataType_Int64, min: NewInt64PrimaryKey(-5), max: NewInt64PrimaryKey(0)},
		{name: "legacy int64 negative type with valid bounds", fields: `"pkType":-1,"min":-1,"max":0`, pkType: schemapb.DataType_Int64, min: NewInt64PrimaryKey(-1), max: NewInt64PrimaryKey(0)},
		{name: "legacy int64 missing deprecated min", fields: `"pkType":-1,"max":0`, wantErr: true},
		{name: "legacy int64 null deprecated max", fields: `"min":0,"max":null`, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			original := PrimaryKeyStats{
				FieldID: 2,
				PkType:  int64(schemapb.DataType_VarChar),
				MinPk:   NewVarCharPrimaryKey("old min"),
				MaxPk:   NewVarCharPrimaryKey("old max"),
			}
			stats := original
			err := json.Unmarshal([]byte(`{"fieldID":1,`+tt.fields+`}`), &stats)
			if tt.wantErr {
				require.Error(t, err)
				assert.Equal(t, original, stats)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, int64(tt.pkType), stats.PkType)
			assert.Equal(t, tt.min, stats.MinPk)
			assert.Equal(t, tt.max, stats.MaxPk)
		})
	}
}

func TestPrimaryKeyStatsReuse(t *testing.T) {
	for _, tt := range []struct {
		name    string
		fields  string
		wantErr bool
	}{
		{name: "absent fields", fields: `"fieldID":2,"pkType":21`},
		{name: "null fields", fields: `"fieldID":2,"pkType":21,"min":null,"max":null,"minPk":null,"maxPk":null,"bfType":null,"bf":null`},
		{name: "missing field ID", fields: `"pkType":5`, wantErr: true},
		{name: "null field ID", fields: `"fieldID":null,"pkType":5`, wantErr: true},
		{name: "invalid bloom filter type", fields: `"fieldID":2,"pkType":5,"min":3,"max":4,"minPk":3,"maxPk":4,"bfType":"bad"`, wantErr: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			original := PrimaryKeyStats{
				FieldID: 1,
				PkType:  int64(schemapb.DataType_Int64),
				Min:     -1,
				Max:     1,
				MinPk:   NewInt64PrimaryKey(-1),
				MaxPk:   NewInt64PrimaryKey(1),
				BFType:  bloomfilter.BlockedBF,
				BF:      bloomfilter.NewBloomFilterWithType(2, 0.01, bloomfilter.BlockBFName),
			}
			stats := original
			err := json.Unmarshal([]byte(`{`+tt.fields+`}`), &stats)
			if tt.wantErr {
				require.Error(t, err)
				assert.Equal(t, original, stats)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, PrimaryKeyStats{FieldID: 2, PkType: int64(schemapb.DataType_VarChar)}, stats)
		})
	}
}

func TestBM25Stats_Deserialize(t *testing.T) {
	payload := func(numRow, numToken int64, tail ...any) []byte {
		buf := new(bytes.Buffer)
		binary.Write(buf, common.Endian, int32(0)) // version
		binary.Write(buf, common.Endian, numRow)
		binary.Write(buf, common.Endian, numToken)
		for _, v := range tail {
			binary.Write(buf, common.Endian, v)
		}
		return buf.Bytes()
	}

	original := NewBM25Stats()
	for i := uint32(0); i < 50; i++ {
		original.Append(map[uint32]float32{i: 1})
	}
	wellFormed, err := original.Serialize()
	assert.NoError(t, err)

	cases := []struct {
		name    string
		data    []byte
		wantErr bool
		numRow  int64
	}{
		{"roundtrip", wellFormed, false, original.NumRow()},
		{"empty_tokens", payload(5, 0), false, 5},
		{"truncated_header", make([]byte, 10), true, 0},
		// The header counts a token whose entry is cut short. Dropping that
		// entry would leave numRow/numToken describing a token missing from
		// rowsWithToken, and BuildIDF scores a missing token at the formula
		// maximum rather than degrading it.
		{"truncated_value", payload(1, 1, uint32(42), int16(1)), true, 0},
		{"truncated_key", payload(1, 1, uint16(42)), true, 0},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stats := NewBM25Stats()
			err := stats.Deserialize(tc.data)
			if tc.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
				assert.Equal(t, tc.numRow, stats.NumRow())
			}

			// Both parsers read the same wire format, so they must agree.
			readerErr := NewBM25Stats().DeserializeFromReader(bytes.NewReader(tc.data))
			assert.Equal(t, readerErr != nil, err != nil,
				"Deserialize and DeserializeFromReader disagree on %d bytes: bytes=%v reader=%v",
				len(tc.data), err, readerErr)
		})
	}
}

func TestPrimaryKeyStatsCorruptFilterDisablesRange(t *testing.T) {
	for _, tc := range []struct {
		name    string
		payload string
		keys    []PrimaryKey
	}{
		{"legacy int64", `{"fieldID":100,"min":0,"max":10,"bf":"invalid"}`, []PrimaryKey{NewInt64PrimaryKey(-1), NewInt64PrimaryKey(11)}},
		{"int64", `{"fieldID":100,"min":0,"max":0,"minPk":1,"maxPk":10,"bf":"invalid"}`, []PrimaryKey{NewInt64PrimaryKey(0), NewInt64PrimaryKey(11)}},
		{"varchar", `{"fieldID":100,"pkType":21,"minPk":"b","maxPk":"y","bf":"invalid"}`, []PrimaryKey{NewVarCharPrimaryKey("a"), NewVarCharPrimaryKey("z")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var stats PrimaryKeyStats
			require.NoError(t, json.Unmarshal([]byte(tc.payload), &stats))
			require.Equal(t, bloomfilter.AlwaysTrueBF, stats.BF.Type())
			require.Nil(t, stats.MinPk)
			require.Nil(t, stats.MaxPk)

			filter := PkStatistics{PkFilter: stats.BF, MinPK: stats.MinPk, MaxPK: stats.MaxPk}
			for _, key := range tc.keys {
				require.True(t, filter.PkExist(key))
			}
			hits := filter.BatchPkExist(NewBatchLocationsCache(tc.keys), make([]bool, len(tc.keys)))
			require.Equal(t, []bool{true, true}, hits)
		})
	}
}
