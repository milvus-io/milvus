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
	"math"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/util/bloomfilter"
	"github.com/milvus-io/milvus/pkg/v3/common"
)

func TestBatchLocationsCacheConcurrent(t *testing.T) {
	pks := []PrimaryKey{NewInt64PrimaryKey(42), NewVarCharPrimaryKey("abc")}
	cache := NewBatchLocationsCache(pks)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for worker := range 16 {
		wg.Go(func() {
			<-start
			for i := range 32 {
				k := uint((worker+i)%12 + 1)
				kind := bloomfilter.BasicBF
				if worker%2 == 0 {
					kind = bloomfilter.BlockedBF
				}
				got := cache.Locations(k, kind)
				assert.Equal(t, [][]uint64{Locations(pks[0], k, kind), Locations(pks[1], k, kind)}, got)
			}
		})
	}
	close(start)
	wg.Wait()

	for _, kind := range []bloomfilter.BFType{bloomfilter.BasicBF, bloomfilter.BlockedBF} {
		first := cache.Locations(12, kind)
		assert.Same(t, &first[0], &cache.Locations(12, kind)[0])
	}
}

func TestPkStatisticsPartialBounds(t *testing.T) {
	empty := NewVarCharPrimaryKey("")
	alice := NewVarCharPrimaryKey("alice")
	zoe := NewVarCharPrimaryKey("zoe")
	pks := []PrimaryKey{empty, alice, zoe}

	populated := bloomfilter.NewBloomFilterWithType(10, 0.01, bloomfilter.BasicBFName)
	for _, pk := range pks {
		populated.AddString(pk.GetValue().(string))
	}
	emptyBF := bloomfilter.NewBloomFilterWithType(10, 0.01, bloomfilter.BasicBFName)

	tests := []struct {
		name   string
		bf     bloomfilter.BloomFilterInterface
		min    PrimaryKey
		max    PrimaryKey
		expect []bool
	}{
		{"lower only", populated, alice, nil, []bool{false, true, true}},
		{"empty upper only", populated, nil, empty, []bool{true, false, false}},
		{"both inclusive", populated, alice, zoe, []bool{false, true, true}},
		{"no bounds with Bloom hits", populated, nil, nil, []bool{true, true, true}},
		{"no bounds with Bloom misses", emptyBF, nil, nil, []bool{false, false, false}},
		{"known bounds with Bloom misses", emptyBF, empty, zoe, []bool{false, false, false}},
		{"no Bloom filter", nil, nil, nil, []bool{false, false, false}},
		{"always true with known bounds", bloomfilter.AlwaysTrueBloomFilter, nil, empty, []bool{true, false, false}},
		{"always true with unknown bounds", bloomfilter.AlwaysTrueBloomFilter, nil, nil, []bool{true, true, true}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stats := PkStatistics{PkFilter: tt.bf, MinPK: tt.min, MaxPK: tt.max}
			for i, pk := range pks {
				assert.Equal(t, tt.expect[i], stats.PkExist(pk), "PkExist(%q)", pk.GetValue())
				assert.Equal(t, tt.expect[i], stats.TestLocationCache(NewLocationsCache(pk)), "TestLocationCache(%q)", pk.GetValue())
			}
			cache := NewBatchLocationsCache(pks)
			assert.Equal(t, tt.expect, stats.BatchPkExist(cache, make([]bool, len(pks))))
			priorHits := []bool{true, false, true}
			assert.Equal(t, []bool{true, tt.expect[1], true}, stats.BatchPkExist(cache, priorHits))
		})
	}
}

func TestBatchLocationsCacheFromPrimaryKeys(t *testing.T) {
	ints := NewInt64PrimaryKeys(5)
	ints.AppendRaw(math.MinInt64, -1, 0, 1, math.MaxInt64)
	strings := NewVarcharPrimaryKeys(5)
	strings.AppendRaw("", "a", "a\x00", "abc", "中文")
	for _, keys := range []PrimaryKeys{ints, strings} {
		t.Run(keys.Type().String(), func(t *testing.T) {
			raw := make([]PrimaryKey, keys.Len())
			for i := range raw {
				raw[i] = keys.Get(i)
			}
			for _, name := range []string{bloomfilter.BasicBFName, bloomfilter.BlockBFName, bloomfilter.AlwaysTrueBFName} {
				t.Run(name, func(t *testing.T) {
					var bf bloomfilter.BloomFilterInterface = bloomfilter.AlwaysTrueBloomFilter
					if name != bloomfilter.AlwaysTrueBFName {
						bf = bloomfilter.NewBloomFilterWithType(100, 0.001, name)
					}
					for i, pk := range raw {
						if i == 2 {
							continue // Exercise a Bloom miss between the bounds.
						}
						switch v := pk.(type) {
						case *Int64PrimaryKey:
							var buf [8]byte
							common.Endian.PutUint64(buf[:], uint64(v.Value))
							bf.Add(buf[:])
						case *VarCharPrimaryKey:
							bf.AddString(v.Value)
						}
					}
					legacy := NewBatchLocationsCache(raw)
					cache := NewBatchLocationsCacheFromPrimaryKeys(keys)
					require.Equal(t, legacy.Size(), cache.Size())
					for _, bounds := range [][2]PrimaryKey{
						{nil, nil}, {raw[1], nil}, {nil, raw[3]}, {raw[1], raw[3]}, {raw[0], raw[0]}, {raw[4], raw[4]},
					} {
						stats := PkStatistics{PkFilter: bf, MinPK: bounds[0], MaxPK: bounds[1]}
						want := stats.BatchPkExist(legacy, make([]bool, len(raw)))
						for i, pk := range raw {
							require.Equal(t, stats.PkExist(pk), want[i])
						}
						require.Equal(t, want, stats.BatchPkExist(cache, make([]bool, len(raw))))
						want[2] = true
						require.Equal(t, want, stats.BatchPkExist(cache, []bool{false, false, true, false, false}))
					}
					require.Nil(t, cache.pks)
					require.Nil(t, cache.blockLocations)
					if bf.Type() == bloomfilter.BlockedBF {
						require.Len(t, cache.blockHashes, len(raw))
					}
					for _, k := range []uint{1, 12, 3} {
						locs := cache.Locations(k, bf.Type())
						require.Equal(t, legacy.Locations(k, bf.Type()), locs)
						for i, loc := range locs {
							require.Equal(t, Locations(raw[i], k, bf.Type()), loc)
						}
					}
					require.Nil(t, cache.pks)
					require.Equal(t, raw, cache.PKs())
					require.Same(t, cache.PKs()[0], cache.PKs()[0])
				})
			}
		})
	}
}

func TestBatchLocationsCacheCompactConcurrent(t *testing.T) {
	ints := NewInt64PrimaryKeys(3)
	ints.AppendRaw(-1, 0, 1)
	strings := NewVarcharPrimaryKeys(3)
	strings.AppendRaw("", "a", "中")
	for _, keys := range []PrimaryKeys{ints, strings} {
		cache := NewBatchLocationsCacheFromPrimaryKeys(keys)
		raw := []PrimaryKey{keys.Get(0), keys.Get(1), keys.Get(2)}
		stats := PkStatistics{PkFilter: bloomfilter.NewBloomFilterWithType(10, 0.001, bloomfilter.BlockBFName)}
		start := make(chan struct{})
		var wg sync.WaitGroup
		for worker := range 16 {
			wg.Go(func() {
				<-start
				for i := range 16 {
					k := uint((i+worker)%10 + 1)
					switch (worker + i) % 4 {
					case 0:
						assert.Equal(t, raw, cache.PKs())
					case 1:
						assert.Equal(t, []bool{false, false, false}, stats.BatchPkExist(cache, make([]bool, cache.Size())))
					default:
						kind := bloomfilter.BasicBF
						if (worker+i)%4 == 3 {
							kind = bloomfilter.BlockedBF
						}
						for j, loc := range cache.Locations(k, kind) {
							assert.Equal(t, Locations(raw[j], k, kind), loc)
						}
					}
				}
			})
		}
		close(start)
		wg.Wait()
	}
}

func TestBatchLocationsCacheCompactFallback(t *testing.T) {
	type wrappedKeys struct{ PrimaryKeys }
	ints := NewInt64PrimaryKeys(2)
	ints.AppendRaw(-1, 5)
	wrapped := wrappedKeys{ints}
	cache := NewBatchLocationsCacheFromPrimaryKeys(wrapped)
	stats := PkStatistics{PkFilter: bloomfilter.AlwaysTrueBloomFilter, MinPK: ints.Get(1)}
	require.Equal(t, []bool{false, true}, stats.BatchPkExist(cache, make([]bool, 2)))
	require.Equal(t, Locations(ints.Get(1), 1, bloomfilter.BlockedBF), cache.Locations(1, bloomfilter.BlockedBF)[1])
	empty := NewBatchLocationsCacheFromPrimaryKeys(NewInt64PrimaryKeys(0))
	require.Zero(t, empty.Size())
	require.Empty(t, empty.PKs())
	require.Empty(t, empty.Locations(1, bloomfilter.BlockedBF))

	strings := NewVarcharPrimaryKeys(1)
	strings.AppendRaw("abc")
	for _, keys := range []PrimaryKeys{ints, wrapped, strings} {
		var dst PrimaryKeys = NewInt64PrimaryKeys(1)
		if keys == strings {
			dst = NewVarcharPrimaryKeys(1)
		}
		AppendPrimaryKeyAt(dst, keys, 0)
		require.Equal(t, keys.Get(0), dst.Get(0))
		require.Equal(t, 1, dst.Len())
	}
}

func TestBatchLocationsCacheBlockedAllocations(t *testing.T) {
	ints := NewInt64PrimaryKeys(1024)
	strings := NewVarcharPrimaryKeys(1024)
	for i := range 1024 {
		ints.AppendRaw(int64(i))
		strings.AppendRaw("abcdef")
	}
	for _, keys := range []PrimaryKeys{ints, strings} {
		stats := PkStatistics{
			PkFilter: bloomfilter.NewBloomFilterWithType(1024, 0.01, bloomfilter.BlockBFName),
			MinPK:    keys.Get(0), MaxPK: keys.Get(keys.Len() - 1),
		}
		// All keys hit so the measurement includes range checks.
		for i := range keys.Len() {
			if keys == ints {
				var buf [8]byte
				common.Endian.PutUint64(buf[:], uint64(i))
				stats.PkFilter.Add(buf[:])
			} else {
				stats.PkFilter.AddString("abcdef")
			}
		}
		hits := make([]bool, keys.Len())
		allocs := testing.AllocsPerRun(20, func() {
			clear(hits)
			stats.BatchPkExist(NewBatchLocationsCacheFromPrimaryKeys(keys), hits)
		})
		require.NotContains(t, hits, false)
		t.Logf("%s blocked checks for %d keys: %.0f allocations", keys.Type(), len(hits), allocs)
		// Only the cache and its flat hash array are allocated.
		require.LessOrEqual(t, allocs, 2.0)
	}
}
