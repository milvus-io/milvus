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

package compaction

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/mock_storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/bloomfilter"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestLoadStatsFromPathsIdentity(t *testing.T) {
	paramtable.Init()
	for _, compound := range []bool{false, true} {
		w := &storage.StatsWriter{}
		path := "stats/100/0"
		if compound {
			st, err := storage.NewPrimaryKeyStats(100, int64(schemapb.DataType_Int64), 2)
			require.NoError(t, err)
			st.Update(storage.NewInt64PrimaryKey(10))
			require.NoError(t, w.GenerateList([]*storage.PrimaryKeyStats{st}))
			path = "stats/100/" + storage.CompoundStatsType.LogIdx()
		} else {
			require.NoError(t, w.GenerateByData(100, schemapb.DataType_Int64, &storage.Int64FieldData{Data: []int64{10}}))
		}
		for _, pk := range []*schemapb.FieldSchema{{FieldID: 101, DataType: schemapb.DataType_Int64}, {FieldID: 100, DataType: schemapb.DataType_VarChar}} {
			cm := mock_storage.NewMockChunkManager(t)
			cm.EXPECT().MultiRead(mock.Anything, []string{path}).Return([][]byte{w.GetBuffer()}, nil).Once()
			got, err := LoadStatsFromPaths(t.Context(), cm, 123, []string{path}, pk)
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
			require.Empty(t, got)
		}
	}
}

func TestLoadStatsFromPathsInvertedBounds(t *testing.T) {
	paramtable.Init()
	for _, typ := range []schemapb.DataType{schemapb.DataType_Int64, schemapb.DataType_VarChar} {
		minPK, maxPK := storage.PrimaryKey(storage.NewInt64PrimaryKey(10)), storage.PrimaryKey(storage.NewInt64PrimaryKey(20))
		if typ == schemapb.DataType_VarChar {
			minPK, maxPK = storage.NewVarCharPrimaryKey("a"), storage.NewVarCharPrimaryKey("z")
		}
		field := &schemapb.FieldSchema{FieldID: 100, DataType: typ}
		for _, compound := range []bool{false, true} {
			for _, inverted := range []bool{false, true} {
				st, err := storage.NewPrimaryKeyStats(100, int64(typ), 2)
				require.NoError(t, err)
				st.Update(minPK)
				if inverted {
					st.MinPk = maxPK
				}
				w := &storage.StatsWriter{}
				path := "stats/100/0"
				if compound {
					path = "stats/100/" + storage.CompoundStatsType.LogIdx()
					err = w.GenerateList([]*storage.PrimaryKeyStats{st})
				} else {
					err = w.Generate(st)
				}
				require.NoError(t, err)
				cm := mock_storage.NewMockChunkManager(t)
				cm.EXPECT().MultiRead(mock.Anything, []string{path}).Return([][]byte{w.GetBuffer()}, nil).Once()
				result, err := LoadStatsFromPaths(t.Context(), cm, 42, []string{path}, field)
				if inverted {
					require.ErrorIs(t, err, merr.ErrDataIntegrity)
					require.Empty(t, result)
				} else {
					require.NoError(t, err)
					require.Len(t, result, 1)
				}
			}
		}
	}
}

func TestLoadStatsFromPathsBasicBFBitsetSize(t *testing.T) {
	for _, n := range []uint{1, 10, 1003, 10000} {
		bf := bloomfilter.NewBloomFilterWithType(n, 0.01, bloomfilter.BasicBFName)
		bf.AddString("pk")
		data, err := json.Marshal(bf)
		require.NoError(t, err)
		got, err := bloomfilter.UnmarshalJSON(data, bloomfilter.BasicBF)
		require.NoError(t, err)
		require.True(t, got.TestString("pk"))
		var attr map[string]any
		require.NoError(t, json.Unmarshal(data, &attr))
		for _, cap := range []uint{bf.Cap() + 1, bf.Cap() - 1} {
			attr["m"] = cap
			raw, err := json.Marshal(attr)
			require.NoError(t, err)
			_, err = bloomfilter.UnmarshalJSON(raw, bloomfilter.BasicBF)
			require.Error(t, err)
			row, err := json.Marshal(map[string]any{"fieldID": 100, "min": 1, "max": 10, "bfType": bloomfilter.BasicBF, "bf": attr})
			require.NoError(t, err)
			var stats storage.PrimaryKeyStats
			require.NoError(t, json.Unmarshal(row, &stats))
			require.Equal(t, bloomfilter.AlwaysTrueBF, stats.BF.Type())
		}
	}
}

func TestLoadStatsFromPathsDecodeFallback(t *testing.T) {
	paramtable.Init()
	pk := &schemapb.FieldSchema{FieldID: 100, DataType: schemapb.DataType_Int64}
	for _, compound := range []bool{false, true} {
		for _, tc := range []string{"broken", "unknown", "missing", "inverted", "wrongField", "wrongType", "zeroHashes", "zeroCapacity"} {
			t.Run(tc, func(t *testing.T) {
				m := map[string]any{"fieldID": 100, "min": 10, "max": 100, "bf": "bad data", "bfType": bloomfilter.BasicBF}
				field := pk
				switch tc {
				case "unknown":
					m["bfType"] = 97
				case "missing":
					delete(m, "bf")
				case "inverted":
					m["min"] = 101
					m["bf"] = bloomfilter.NewBloomFilterWithType(10, 0.01, bloomfilter.BasicBFName)
				case "wrongField":
					m["fieldID"] = 101
				case "wrongType":
					field = &schemapb.FieldSchema{FieldID: 100, DataType: schemapb.DataType_VarChar}
				case "zeroHashes", "zeroCapacity":
					bf := bloomfilter.NewBloomFilterWithType(10, 0.01, bloomfilter.BasicBFName)
					buf, err := json.Marshal(bf)
					require.NoError(t, err)
					var payload map[string]any
					require.NoError(t, json.Unmarshal(buf, &payload))
					if tc == "zeroHashes" {
						payload["k"] = 0
					} else {
						payload["m"] = 0
					}
					m["bf"] = payload
				}
				var value any = m
				path := "stats/100/0"
				if compound {
					value = []any{m}
					path = "stats/100/" + storage.CompoundStatsType.LogIdx()
				}
				data, err := json.Marshal(value)
				require.NoError(t, err)
				cm := mock_storage.NewMockChunkManager(t)
				cm.EXPECT().MultiRead(mock.Anything, []string{path}).Return([][]byte{data}, nil).Once()
				got, err := LoadStatsFromPaths(t.Context(), cm, 314, []string{path}, field)
				if tc != "broken" && tc != "unknown" {
					require.ErrorIs(t, err, merr.ErrDataIntegrity)
					require.Empty(t, got)
					return
				}
				require.NoError(t, err)
				require.Len(t, got, 1)
				require.Equal(t, bloomfilter.AlwaysTrueBF, got[0].PkFilter.Type())
				var keys []storage.PrimaryKey
				for _, v := range []int64{9, 10, 50, 100, 200} {
					keys = append(keys, storage.NewInt64PrimaryKey(v))
				}
				hits := got[0].BatchPkExist(storage.NewBatchLocationsCache(keys), make([]bool, len(keys)))
				require.Equal(t, []bool{true, true, true, true, true}, hits)
			})
		}
	}
}

func TestLoadStatsFromPathsIncompleteRead(t *testing.T) {
	paramtable.Init()
	pk := &schemapb.FieldSchema{FieldID: 100, DataType: schemapb.DataType_Int64}
	for _, tc := range []struct {
		name   string
		path   string
		values [][]byte
	}{
		{"missing response", "stats/100/0", nil},
		{"empty file", "stats/100/0", [][]byte{nil}},
		{"empty compound list", "stats/100/" + storage.CompoundStatsType.LogIdx(), [][]byte{[]byte("[]")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cm := mock_storage.NewMockChunkManager(t)
			paths := []string{tc.path}
			cm.EXPECT().MultiRead(mock.Anything, paths).Return(tc.values, nil).Once()
			got, err := LoadStatsFromPaths(t.Context(), cm, 42, paths, pk)
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
			require.Empty(t, got)
		})
	}
}
