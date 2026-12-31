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

func TestGlobalBM25ObjectPaths(t *testing.T) {
	require.Equal(t, "files/global_stats/1/Y2gvYQ/102/123", GlobalBM25DiffPath("files", 1, "ch/a", 102, 123))
	require.NotEqual(t, GlobalBM25DiffPath("files", 1, "ch/a", 102, 123), GlobalBM25DiffPath("files", 1, "ch/b", 102, 123))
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
