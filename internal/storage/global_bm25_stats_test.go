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
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestGlobalBM25ValidateAppend(t *testing.T) {
	base, delta := NewBM25Stats(), NewBM25Stats()
	base.Append(map[uint32]float32{7: 1})
	delta.Append(map[uint32]float32{7: 1})
	require.NoError(t, base.ValidateAppend(delta))
	negative := NewBM25Stats()
	negative.Minus(delta)
	require.ErrorIs(t, base.ValidateAppend(negative), merr.ErrDataIntegrity)
	invalid := NewBM25Stats()
	invalid.rowsWithToken.add(8, 1)
	require.ErrorIs(t, base.ValidateAppend(invalid), merr.ErrDataIntegrity)
	base.numRow = math.MaxInt32
	base.rowsWithToken.add(7, math.MaxInt32-1)
	require.ErrorIs(t, base.ValidateAppend(delta), merr.ErrDataIntegrity)
	require.EqualValues(t, math.MaxInt32, base.DocumentFrequency(7))
	base.numToken = math.MaxInt64
	require.ErrorIs(t, base.ValidateAppend(delta), merr.ErrDataIntegrity)
}

func TestGlobalBM25MapCanonicalSignedEncoding(t *testing.T) {
	a, b := NewBM25Stats(), NewBM25Stats()
	a.Append(map[uint32]float32{7: 3, 2: 1}, map[uint32]float32{9: 2})
	b.Append(map[uint32]float32{9: 2}, map[uint32]float32{2: 1, 7: 3})
	require.Equal(t, a.SerializeGlobalMap(), b.SerializeGlobalMap())
	negative := NewBM25Stats()
	negative.Minus(a)
	recovered, err := DecodeBM25StatsMap(negative.SerializeGlobalMap())
	require.NoError(t, err)
	require.Equal(t, int64(-2), recovered.NumRow())
	a.Merge(recovered)
	require.Zero(t, a.NumRow())
	require.Zero(t, a.NumToken())
	for _, shard := range a.rowsWithToken {
		for _, count := range shard {
			require.Zero(t, count)
		}
	}
}

func TestGlobalBM25MapRejectsCorruptFiles(t *testing.T) {
	stats := NewBM25Stats()
	stats.Append(map[uint32]float32{1: 2})
	valid := stats.SerializeGlobalMap()
	badVersion := bytes.Clone(valid)
	common.Endian.PutUint32(badVersion, 99)
	duplicate := append(bytes.Clone(valid), valid[20:]...)
	for _, data := range [][]byte{nil, valid[:19], valid[:27], append(bytes.Clone(valid), 0), badVersion, duplicate} {
		_, err := DecodeBM25StatsMap(data)
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
	}
}

func TestBM25MainAndDiffWidths(t *testing.T) {
	const maxDF int64 = math.MaxInt32
	diff := &BM25Stats{numRow: maxDF, numToken: maxDF}
	diff.rowsWithToken.add(7, math.MaxInt32)
	narrow := diff.SerializeGlobalMap()
	require.Len(t, narrow, 28)
	require.Zero(t, common.Endian.Uint32(narrow))
	contribution, err := DecodeGlobalBM25Stats(narrow)
	require.NoError(t, err)
	require.IsType(t, (*BM25Stats)(nil), contribution)

	for _, subtract := range []bool{false, true} {
		var main BM25StatsSum
		main.Accumulate(contribution, subtract)
		main.Accumulate(contribution, subtract)
		data, err := main.SerializeMain()
		require.NoError(t, err)
		require.Len(t, data, 32)
		require.EqualValues(t, 1, common.Endian.Uint32(data))
		want := 2 * maxDF
		if subtract {
			want = -want
		}
		require.Equal(t, want, int64(common.Endian.Uint64(data[24:])))
		loaded, err := DecodeGlobalBM25Stats(data)
		require.NoError(t, err)
		require.IsType(t, (*BM25StatsSum)(nil), loaded)
		query := NewBM25QuerySum([]uint32{7, 7})
		query.AccumulateSelected(loaded, subtract)
		require.NoError(t, query.ValidateSnapshot())
		require.Equal(t, 2*maxDF, query.DocumentFrequency(7))
		require.Equal(t, 2*maxDF, query.NumRow())
		require.Equal(t, 1.0, query.GetAvgdl())
		row := typeutil.CreateSparseFloatRow([]uint32{7}, []float32{1})
		require.InDelta(t, math.Log1p(0.5/(float64(2*maxDF)+0.5)), typeutil.SparseFloatRowValueAt(query.BuildIDF(row), 0), 1e-16)
		_, err = main.SignedStats()
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
		_, err = DecodeBM25StatsMap(data)
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
		for _, bad := range [][]byte{narrow, data[:19], data[:31], append(bytes.Clone(data), data[20:]...)} {
			_, err = DecodeBM25Main(bad)
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
		}
	}
}

func TestBM25MainIDFNearInt64Limit(t *testing.T) {
	var main BM25StatsSum
	main.rows.SetInt64(math.MaxInt64)
	main.frequencies = map[uint32]int64{7: math.MaxInt64 - 1}
	row := typeutil.CreateSparseFloatRow([]uint32{7}, []float32{1})
	idf := typeutil.SparseFloatRowValueAt(main.BuildIDF(row), 0)
	require.Equal(t, float32(math.Log1p(1.5/float64(math.MaxInt64))), idf)
}

func TestGlobalBM25SignedConsolidation(t *testing.T) {
	added := NewBM25Stats()
	added.Append(map[uint32]float32{7: 2})
	removed := NewBM25Stats()
	removed.Minus(added)
	var sum BM25StatsSum
	sum.Accumulate(removed, false)
	signed, err := sum.SignedStats()
	require.NoError(t, err)
	require.Equal(t, removed.SerializeGlobalMap(), signed.SerializeGlobalMap())
	require.ErrorIs(t, sum.ValidateSnapshot(), merr.ErrDataIntegrity)
	sum.Accumulate(added, false)
	total, err := sum.SegmentStats()
	require.NoError(t, err)
	require.Zero(t, total.NumRow())
	require.Zero(t, total.NumToken())
	require.Empty(t, total.rowsWithToken[shardOf(7)])
	require.Len(t, total.SerializeGlobalMap(), 20)
}

func TestGlobalBM25AccumulateRowKeepsWideCounts(t *testing.T) {
	row := typeutil.CreateSparseFloatRow([]uint32{7, 9}, []float32{1 << 62, 1 << 62})
	for _, subtractFirst := range []bool{false, true} {
		var sum BM25StatsSum
		require.NoError(t, sum.AccumulateRow(row, subtractFirst))
		partial, err := sum.SignedStats()
		if subtractFirst {
			require.NoError(t, err)
			require.Equal(t, int64(math.MinInt64), partial.NumToken())
		} else {
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
		}
		require.ErrorIs(t, sum.AccumulateRow([]byte{1}, false), merr.ErrDataIntegrity)
		require.NoError(t, sum.AccumulateRow(row, !subtractFirst))
		diff, err := sum.SignedStats()
		require.NoError(t, err)
		require.True(t, diff.IsZero())
		require.Empty(t, sum.frequencies)
	}
}

func TestGlobalBM25SelectTerms(t *testing.T) {
	stats := NewBM25Stats()
	stats.Append(map[uint32]float32{1: 2, 7: 3}, map[uint32]float32{7: 1})
	sum := NewBM25QuerySum([]uint32{7, 7, 99})
	sum.AccumulateSelected(stats, false)
	selected, err := sum.SegmentStats()
	require.NoError(t, err)
	require.Equal(t, stats.NumRow(), selected.NumRow())
	require.Equal(t, stats.NumToken(), selected.NumToken())
	require.Equal(t, int32(2), selected.rowsWithToken[shardOf(7)][7])
	require.Equal(t, 1, selected.rowsWithToken.len())
	selected.Minus(oneTokenStatsForSelection())
	require.Equal(t, int32(2), stats.rowsWithToken[shardOf(7)][7], "selection must own its counts")
	negative := NewBM25QuerySum([]uint32{7})
	negative.AccumulateSelected(stats, true)
	diff, err := negative.SignedStats()
	require.NoError(t, err)
	require.Equal(t, int32(-2), diff.rowsWithToken[shardOf(7)][7])
}

func TestGlobalBM25RangeCheckedOnFinalSum(t *testing.T) {
	one := oneTokenStatsForSelection()
	maximum := &BM25Stats{numRow: math.MaxInt64, numToken: math.MaxInt64}
	maximum.rowsWithToken.add(7, math.MaxInt32)
	expected := maximum.SerializeGlobalMap()
	for _, subtractFirst := range []bool{false, true} {
		var sum BM25StatsSum
		sum.Accumulate(maximum, false)
		sum.Accumulate(one, subtractFirst)
		sum.Accumulate(one, !subtractFirst)
		for _, finish := range []func() (*BM25Stats, error){sum.SignedStats, sum.SegmentStats} {
			stats, err := finish()
			require.NoError(t, err)
			require.Equal(t, expected, stats.SerializeGlobalMap())
		}
	}
	require.Equal(t, expected, maximum.SerializeGlobalMap())
	for _, counts := range [][3]int64{{math.MinInt64, 0, 0}, {0, math.MinInt64, 0}, {0, 0, math.MinInt32}} {
		delta := &BM25Stats{numRow: counts[0], numToken: counts[1]}
		delta.rowsWithToken.add(7, int32(counts[2]))
		var sum BM25StatsSum
		sum.Accumulate(delta, true)
		_, err := sum.SignedStats()
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
		sum.Accumulate(delta, false)
		result, err := sum.SegmentStats()
		require.NoError(t, err)
		require.True(t, result.IsZero())
	}
	// 2*MaxInt32+3 would narrow to a plausible frequency of one.
	var sum BM25StatsSum
	maxDF := &BM25Stats{numRow: math.MaxInt32, numToken: math.MaxInt32}
	maxDF.rowsWithToken.add(7, math.MaxInt32)
	sum.Accumulate(maxDF, false)
	sum.Accumulate(maxDF, false)
	for range 3 {
		sum.Accumulate(one, false)
	}
	require.NoError(t, sum.ValidateSnapshot())
	require.EqualValues(t, 2*int64(math.MaxInt32)+3, sum.DocumentFrequency(7))
	_, err := sum.SignedStats()
	require.ErrorIs(t, err, merr.ErrDataIntegrity)

	// The same wraparound can make overflowing corpus counts look positive.
	var corpus BM25StatsSum
	maxCounts := &BM25Stats{numRow: math.MaxInt64, numToken: math.MaxInt64}
	corpus.Accumulate(maxCounts, false)
	corpus.Accumulate(maxCounts, false)
	corpus.Accumulate(&BM25Stats{numRow: 3, numToken: 3}, false)
	require.ErrorIs(t, corpus.ValidateSnapshot(), merr.ErrDataIntegrity)
	_, err = corpus.NormalizeForQuery()
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}

func oneTokenStatsForSelection() *BM25Stats {
	stats := NewBM25Stats()
	stats.Append(map[uint32]float32{7: 1})
	return stats
}

func TestGlobalBM25ObjectPaths(t *testing.T) {
	require.Equal(t, "/data/global_stats/1/Y2gvYQ/102/1/10", GlobalBM25MainPath("/data", 1, "ch/a", 102, 1, 10))
	require.Equal(t, "files/global_stats/1/Y2gvYQ/102/123", GlobalBM25DiffPath("files", 1, "ch/a", 102, 123))
	require.NotEqual(t, GlobalBM25DiffPath("files", 1, "ch/a", 102, 123), GlobalBM25DiffPath("files", 1, "ch/b", 102, 123))
	require.Equal(t, "files/global_stats/1/Y2gvYQ/102/1/123", GlobalBM25MainPath("files", 1, "ch/a", 102, 1, 123))
	require.NotEqual(t, GlobalBM25MainPath("files", 1, "ch/a", 102, 1, 123), GlobalBM25MainPath("files", 1, "ch/a", 103, 1, 123))
}

func TestGlobalBM25ZeroContribution(t *testing.T) {
	stats := NewBM25Stats()
	require.True(t, stats.IsZero())
	stats.rowsWithToken.add(7, 0)
	require.True(t, stats.IsZero(), "stored zero counts do not change statistics")
	stats.numRow = 1
	require.False(t, stats.IsZero(), "an empty document still changes row count")
	stats.numRow, stats.numToken = 0, 1
	require.False(t, stats.IsZero())
	stats.numToken = 0
	stats.rowsWithToken.add(7, 1)
	stats.rowsWithToken.add(8, -1)
	require.False(t, stats.IsZero(), "equal corpus totals can hide different term frequencies")
}
