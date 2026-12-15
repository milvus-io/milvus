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
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/milvus-io/milvus/internal/util/bloomfilter"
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
