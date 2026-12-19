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

package metacache

import (
	"context"
	"fmt"
	"runtime"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func setupBenchMetaCache(b *testing.B, numCollections int, numPartitions int) (*MetaCache, []string) {
	b.Helper()
	root := mocks.NewMockMixCoordClient(b)
	cache, err := NewMetaCache(root)
	require.NoError(b, err)
	b.Cleanup(cache.Close)

	names := make([]string, numCollections)
	for i := 0; i < numCollections; i++ {
		name := fmt.Sprintf("bench_coll_%d", i)
		names[i] = name
		id := typeutil.UniqueID(10000 + i)
		cache.SeedCollectionForTest("default", name, id)
		parts := make([]*PartitionInfo, numPartitions)
		for p := 0; p < numPartitions; p++ {
			parts[p] = &PartitionInfo{
				Name:        fmt.Sprintf("part_%d", p),
				PartitionID: id*100 + int64(p),
			}
		}
		cache.SeedPartitionCacheForTest(id, parts, false)
	}
	return cache, names
}

func BenchmarkMetaCache_GetCollectionInfo_Parallel64(b *testing.B) {
	cache, names := setupBenchMetaCache(b, 1024, 1)
	ctx := context.Background()
	var counter atomic.Uint64

	b.SetParallelism(64 / max(1, runtime.GOMAXPROCS(0)))
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			idx := counter.Add(1) % uint64(len(names))
			info, err := cache.GetCollectionInfo(ctx, "default", names[idx], 0)
			if err != nil || info == nil {
				b.Fatalf("unexpected miss: %v", err)
			}
		}
	})
}

func BenchmarkMetaCache_GetCollectionSchema_Parallel64(b *testing.B) {
	cache, names := setupBenchMetaCache(b, 1024, 1)
	ctx := context.Background()
	var counter atomic.Uint64

	b.SetParallelism(64 / max(1, runtime.GOMAXPROCS(0)))
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			idx := counter.Add(1) % uint64(len(names))
			schema, err := cache.GetCollectionSchema(ctx, "default", names[idx])
			if err != nil || schema == nil {
				b.Fatalf("unexpected miss: %v", err)
			}
		}
	})
}

func BenchmarkMetaCache_GetPartitionInfo_Parallel64(b *testing.B) {
	cache, names := setupBenchMetaCache(b, 1024, 4)
	ctx := context.Background()
	var counter atomic.Uint64

	b.SetParallelism(64 / max(1, runtime.GOMAXPROCS(0)))
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			idx := counter.Add(1) % uint64(len(names))
			info, err := cache.GetPartitionInfo(ctx, "default", names[idx], "part_2")
			if err != nil || info == nil {
				b.Fatalf("unexpected miss: %v", err)
			}
		}
	})
}

func BenchmarkMetaCache_GetPartitionInfo_64Partitions_Parallel64(b *testing.B) {
	cache, names := setupBenchMetaCache(b, 256, 64)
	ctx := context.Background()
	var counter atomic.Uint64

	b.SetParallelism(64 / max(1, runtime.GOMAXPROCS(0)))
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			idx := counter.Add(1) % uint64(len(names))
			info, err := cache.GetPartitionInfo(ctx, "default", names[idx], "part_42")
			if err != nil || info == nil {
				b.Fatalf("unexpected miss: %v", err)
			}
		}
	})
}

// TestMetaCache_MemoryFootprintComparison measures real Go heap usage per
// collection (typical 10-field/1-partition and wide 32-field/64-partition)
// alongside EstimateBytes() so regressions in slimming or estimation are visible.
func TestMetaCache_MemoryFootprintComparison(t *testing.T) {
	measure := func(label string, count, numFields, numPartitions int) {
		runtime.GC()
		runtime.GC()
		var before runtime.MemStats
		runtime.ReadMemStats(&before)

		colls := make([]*CollectionInfo, count)
		parts := make([]*PartitionInfos, count)
		var estCollTotal, estPartTotal int64

		for i := 0; i < count; i++ {
			fields := make([]*schemapb.FieldSchema, numFields)
			fields[0] = &schemapb.FieldSchema{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}
			fields[1] = &schemapb.FieldSchema{
				FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "128"}},
			}
			for f := 2; f < numFields; f++ {
				fields[f] = &schemapb.FieldSchema{
					FieldID: int64(100 + f), Name: fmt.Sprintf("field_%d", f), DataType: schemapb.DataType_VarChar,
					TypeParams: []*commonpb.KeyValuePair{{Key: "max_length", Value: "256"}},
				}
			}
			raw := &schemapb.CollectionSchema{
				Name:   fmt.Sprintf("coll_%d", i),
				DbName: "default",
				Fields: fields,
			}
			si, err := NewSchemaInfo(raw)
			require.NoError(t, err)
			ci := &CollectionInfo{
				CollID:    int64(i + 1),
				DBName:    "default",
				Schema:    si,
				VChannels: []string{fmt.Sprintf("dml_0_%dv0", i+1)},
				PChannels: []string{"dml_0"},
				ShardsNum: 1,
			}
			colls[i] = ci
			estCollTotal += estimateCollectionBytes(ci)

			pEntries := make([]PartitionInfo, numPartitions)
			for p := 0; p < numPartitions; p++ {
				pEntries[p] = PartitionInfo{
					Name:        fmt.Sprintf("_default_%d", p),
					PartitionID: int64(i*1000 + p + 1),
				}
			}
			pi := parsePartitionsValueInfo(pEntries, numPartitions > 1)
			parts[i] = pi
			estPartTotal += estimatePartitionsBytes(pi)
		}

		runtime.GC()
		runtime.GC()
		var after runtime.MemStats
		runtime.ReadMemStats(&after)

		runtime.KeepAlive(colls)
		runtime.KeepAlive(parts)

		liveDelta := int64(0)
		if after.HeapAlloc > before.HeapAlloc {
			liveDelta = int64(after.HeapAlloc - before.HeapAlloc)
		}
		actualPerColl := liveDelta / int64(count)
		estPerColl := (estCollTotal + estPartTotal) / int64(count)
		t.Logf("%s: actual_heap=%d B/coll, estimated=%d B/coll (coll=%d B, part=%d B), live_objects_delta=%d",
			label, actualPerColl, estPerColl, estCollTotal/int64(count), estPartTotal/int64(count),
			int64(after.HeapObjects)-int64(before.HeapObjects))
		require.Greater(t, estPerColl, int64(0))
	}

	measure("typical_10fields_1part", 500, 10, 1)
	measure("wide_32fields_64parts", 200, 32, 64)
}
