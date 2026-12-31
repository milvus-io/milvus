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
	"fmt"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/util/bloomfilter"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestPkStatsCollector(t *testing.T) {
	collectionID := int64(1)
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: common.RowIDField, DataType: schemapb.DataType_Int64},
			{FieldID: common.TimeStampField, DataType: schemapb.DataType_Int64},
			{
				FieldID:      100,
				Name:         "pk",
				DataType:     schemapb.DataType_Int64,
				IsPrimaryKey: true,
			},
		},
	}

	t.Run("collect and digest int64 pk", func(t *testing.T) {
		collector, err := NewPkStatsCollector(collectionID, schema, 100, nil)
		require.NoError(t, err)
		require.NotNil(t, collector)

		// Create test record
		fields := []arrow.Field{
			{Name: "pk", Type: arrow.PrimitiveTypes.Int64},
		}
		arrowSchema := arrow.NewSchema(fields, nil)
		builder := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
		defer builder.Release()

		pkBuilder := builder.Field(0).(*array.Int64Builder)
		for i := 0; i < 10; i++ {
			pkBuilder.Append(int64(i))
		}

		rec := builder.NewRecord()
		field2Col := map[FieldID]int{100: 0}
		record := NewSimpleArrowRecord(rec, field2Col)

		// Collect stats
		err = collector.Collect(record)
		assert.NoError(t, err)

		// Digest stats
		alloc := allocator.NewLocalAllocator(1, 100)
		writer := func(blobs []*Blob) error { return nil }

		resultMap, err := collector.Digest(collectionID, 1, 2, "/tmp", 10, alloc, writer)
		assert.NoError(t, err)
		assert.NotNil(t, resultMap)
		assert.Len(t, resultMap, 1)
	})

	t.Run("varchar pk", func(t *testing.T) {
		varcharSchema := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: common.RowIDField, DataType: schemapb.DataType_Int64},
				{FieldID: common.TimeStampField, DataType: schemapb.DataType_Int64},
				{
					FieldID:      100,
					Name:         "pk",
					DataType:     schemapb.DataType_VarChar,
					IsPrimaryKey: true,
				},
			},
		}

		collector, err := NewPkStatsCollector(collectionID, varcharSchema, 100, nil)
		require.NoError(t, err)

		// Create test record with varchar pk
		fields := []arrow.Field{
			{Name: "pk", Type: arrow.BinaryTypes.String},
		}
		arrowSchema := arrow.NewSchema(fields, nil)
		builder := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
		defer builder.Release()

		pkBuilder := builder.Field(0).(*array.StringBuilder)
		for i := 0; i < 10; i++ {
			pkBuilder.Append(fmt.Sprintf("key_%d", i))
		}

		rec := builder.NewRecord()
		field2Col := map[FieldID]int{100: 0}
		record := NewSimpleArrowRecord(rec, field2Col)

		err = collector.Collect(record)
		assert.NoError(t, err)
	})
}

func TestPkStatsCollectorUsesExplicitBloomConfig(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{
		FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true,
	}}}
	collector, err := NewPkStatsCollector(1, schema, 1, &PkStatsConfig{
		Capacity: 1024, BloomFilterType: bloomfilter.BasicBFName, MaxBloomFalsePositive: 0.25,
	})
	require.NoError(t, err)
	require.NotNil(t, collector.pkstats)
	assert.Equal(t, bloomfilter.BasicBF, collector.pkstats.BFType)
	expected := bloomfilter.NewBloomFilterWithType(1024, 0.25, bloomfilter.BasicBFName)
	assert.Equal(t, expected.Cap(), collector.pkstats.BF.Cap())
	assert.Equal(t, expected.K(), collector.pkstats.BF.K())
}

func TestBm25StatsCollector(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: common.RowIDField, DataType: schemapb.DataType_Int64},
			{FieldID: common.TimeStampField, DataType: schemapb.DataType_Int64},
			{
				FieldID:  100,
				Name:     "text",
				DataType: schemapb.DataType_VarChar,
			},
		},
		Functions: []*schemapb.FunctionSchema{
			{
				Name:             "bm25_function",
				Type:             schemapb.FunctionType_BM25,
				InputFieldIds:    []int64{100},
				OutputFieldIds:   []int64{101},
				OutputFieldNames: []string{"bm25_field"},
			},
		},
	}

	t.Run("collect bm25 stats", func(t *testing.T) {
		collector := NewBm25StatsCollector(schema)
		assert.NotNil(t, collector)
		assert.NotNil(t, collector.bm25Stats)
	})

	t.Run("digest with empty stats", func(t *testing.T) {
		collector := NewBm25StatsCollector(schema)

		alloc := allocator.NewLocalAllocator(1, 100)
		writer := func(blobs []*Blob) error { return nil }

		_, err := collector.Digest(1, 1, 2, "/tmp", 10, alloc, writer)
		assert.NoError(t, err)
	})
}

func TestNewPkStatsCollector_NoPkField(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: common.RowIDField, DataType: schemapb.DataType_Int64},
			{FieldID: common.TimeStampField, DataType: schemapb.DataType_Int64},
		},
	}

	collector, err := NewPkStatsCollector(1, schema, 100, nil)
	assert.Error(t, err)
	assert.Nil(t, collector)
}

func TestPkStatsCollector_DigestEndToEnd(t *testing.T) {
	collectionID := int64(1)
	partitionID := int64(2)
	segmentID := int64(3)
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{
				FieldID:      100,
				Name:         "pk",
				DataType:     schemapb.DataType_Int64,
				IsPrimaryKey: true,
			},
		},
	}

	collector, err := NewPkStatsCollector(collectionID, schema, 100, nil)
	require.NoError(t, err)

	// Create test record
	fields := []arrow.Field{
		{Name: "pk", Type: arrow.PrimitiveTypes.Int64},
	}
	arrowSchema := arrow.NewSchema(fields, nil)
	builder := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
	defer builder.Release()

	pkBuilder := builder.Field(0).(*array.Int64Builder)
	for i := 0; i < 10; i++ {
		pkBuilder.Append(int64(i))
	}

	rec := builder.NewRecord()
	field2Col := map[FieldID]int{100: 0}
	record := NewSimpleArrowRecord(rec, field2Col)

	err = collector.Collect(record)
	require.NoError(t, err)

	alloc := allocator.NewLocalAllocator(1, 100)
	var writtenBlobs []*Blob
	writer := func(blobs []*Blob) error {
		writtenBlobs = blobs
		return nil
	}

	// Test Digest which includes writing
	binlogMap, err := collector.Digest(collectionID, partitionID, segmentID,
		"/tmp", 10, alloc, writer)
	assert.NoError(t, err)
	assert.NotNil(t, binlogMap)
	assert.Len(t, binlogMap, 1)

	binlog := binlogMap[100]
	assert.NotNil(t, binlog)
	assert.Equal(t, int64(100), binlog.FieldID)
	assert.Len(t, binlog.Binlogs, 1)
	assert.Contains(t, binlog.Binlogs[0].LogPath, "stats_log")
	assert.NotNil(t, writtenBlobs)
	assert.Len(t, writtenBlobs, 1)
}

func TestBm25StatsCollector_DigestEndToEnd(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar},
		},
		Functions: []*schemapb.FunctionSchema{
			{
				Name:             "bm25_function",
				Type:             schemapb.FunctionType_BM25,
				InputFieldIds:    []int64{100},
				OutputFieldIds:   []int64{101},
				OutputFieldNames: []string{"bm25_field"},
			},
		},
	}

	collector := NewBm25StatsCollector(schema)

	alloc := allocator.NewLocalAllocator(1, 100)
	writer := func(blobs []*Blob) error { return nil }

	// Test with empty stats
	_, err := collector.Digest(1, 2, 3, "/tmp", 10, alloc, writer)
	assert.NoError(t, err)
}

func TestBM25CompactionSkipsOnlyGlobalFields(t *testing.T) {
	keep := &paramtable.Get().DataCoordCfg.KeepSegmentStats
	previous := keep.SwapTempValue("false")
	t.Cleanup(func() { keep.SwapTempValue(previous) })
	collector := &Bm25StatsCollector{bm25Stats: map[int64]*BM25Stats{101: NewBM25Stats(), 102: NewBM25Stats()}}
	opts := DefaultWriterOptions()
	WithCompactionBM25Stats([]*datapb.GlobalStatsDiffTarget{{FieldId: 101, Format: "map"}})(opts)
	collector.configure(opts)
	require.NotContains(t, collector.bm25Stats, int64(101))
	require.Contains(t, collector.bm25Stats, int64(102))
}

func TestBM25SegmentFilesFollowGlobalTargets(t *testing.T) {
	keep := &paramtable.Get().DataCoordCfg.KeepSegmentStats
	previous := keep.SwapTempValue("false")
	t.Cleanup(func() { keep.SwapTempValue(previous) })
	targets := []*datapb.GlobalStatsDiffTarget{{FieldId: 101, Format: "map"}}
	collector := &Bm25StatsCollector{
		bm25Stats: map[int64]*BM25Stats{101: NewBM25Stats(), 102: NewBM25Stats()},
	}
	opts := DefaultWriterOptions()
	WithImportBM25Stats(targets)(opts)
	collector.configure(opts)
	collector.bm25Stats[101].Append(map[uint32]float32{1: 2})
	// V3 uses the blobs directly. Import still consumes the full in-memory map.
	blobs, err := collector.SerializeBlobs()
	require.NoError(t, err)
	require.Len(t, blobs, 1)
	require.Contains(t, blobs, int64(102))
	require.EqualValues(t, 1, collector.bm25Stats[101].NumRow())

	alloc := allocator.NewLocalAllocator(20, 21)
	logs, err := collector.Digest(1, 2, 3, "/data", 1, alloc, func(blobs []*Blob) error {
		require.Len(t, blobs, 1)
		require.Regexp(t, "/102/20$", blobs[0].Key)
		return nil
	})
	require.NoError(t, err)
	require.Len(t, logs, 1)
	require.Contains(t, logs, int64(102))
	delete(collector.bm25Stats, 102)
	logs, err = collector.Digest(1, 2, 3, "/data", 1, alloc, nil)
	require.NoError(t, err)
	require.Empty(t, logs)
}

func TestPkStatsCollectorBuilderSelection(t *testing.T) {
	defaultConfig := DefaultPkStatsConfig(1024)
	for _, pkType := range []schemapb.DataType{schemapb.DataType_Int64, schemapb.DataType_VarChar} {
		t.Run(pkType.String(), func(t *testing.T) {
			schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{
				FieldID: 100, Name: "pk", DataType: pkType, IsPrimaryKey: true,
			}}}
			for _, tc := range []struct {
				name        string
				config      *PkStatsConfig
				wantBuilder bool
			}{
				{name: "nil config"},
				{name: "default config", config: &defaultConfig},
				{name: "blocked deferred", config: &PkStatsConfig{
					Capacity: 1024, BloomFilterType: bloomfilter.BlockBFName, MaxBloomFalsePositive: 0.01, UseDeferredBloomFilter: true,
				}, wantBuilder: true},
				{name: "blocked eager", config: &PkStatsConfig{
					Capacity: 1024, BloomFilterType: bloomfilter.BlockBFName, MaxBloomFalsePositive: 0.01,
				}},
				{name: "basic deferred flag", config: &PkStatsConfig{
					Capacity: 1024, BloomFilterType: bloomfilter.BasicBFName, MaxBloomFalsePositive: 0.01, UseDeferredBloomFilter: true,
				}},
				{name: "basic eager", config: &PkStatsConfig{
					Capacity: 1024, BloomFilterType: bloomfilter.BasicBFName, MaxBloomFalsePositive: 0.01,
				}},
			} {
				t.Run(tc.name, func(t *testing.T) {
					collector, err := NewPkStatsCollector(1, schema, 1024, tc.config)
					require.NoError(t, err)
					require.NotNil(t, collector.pkstats)
					if tc.wantBuilder {
						require.NotNil(t, collector.builder)
						require.Nil(t, collector.pkstats.BF)
					} else {
						require.Nil(t, collector.builder)
						require.NotNil(t, collector.pkstats.BF)
					}
				})
			}
		})
	}
}

func TestPkStatsCollectorWithDeferredBloomFilter(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{
		FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true,
	}}}
	collect := func(t *testing.T, collector *PkStatsCollector, n int) {
		arrowSchema := arrow.NewSchema([]arrow.Field{{Name: "pk", Type: arrow.PrimitiveTypes.Int64}}, nil)
		builder := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
		defer builder.Release()
		pkBuilder := builder.Field(0).(*array.Int64Builder)
		for i := 0; i < n; i++ {
			pkBuilder.Append(int64(i))
		}
		record := NewSimpleArrowRecord(builder.NewRecord(), map[FieldID]int{100: 0})
		defer record.Release()
		require.NoError(t, collector.Collect(record))
	}
	digest := func(t *testing.T, collector *PkStatsCollector, rowNum int64) *PrimaryKeyStats {
		serialized, fieldID, err := collector.SerializeBlob(rowNum)
		require.NoError(t, err)
		require.EqualValues(t, 100, fieldID)
		var blobs []*Blob
		writer := func(b []*Blob) error {
			blobs = append(blobs, b...)
			return nil
		}
		_, err = collector.Digest(1, 1, 2, "/tmp", rowNum, allocator.NewLocalAllocator(1, 100), writer)
		require.NoError(t, err)
		require.Len(t, blobs, 1)
		require.Equal(t, serialized.Value, blobs[0].Value)
		repeated, _, err := collector.SerializeBlob(rowNum)
		require.NoError(t, err)
		require.Equal(t, serialized.Value, repeated.Value)
		stats, err := DeserializeStats(blobs)
		require.NoError(t, err)
		require.Len(t, stats, 1)
		return stats[0]
	}
	int64Key := func(v int64) []byte {
		b := make([]byte, 8)
		common.Endian.PutUint64(b, uint64(v))
		return b
	}

	t.Run("blocked bloom filter is sized by collected rows", func(t *testing.T) {
		config := DefaultPkStatsConfig(100000)
		config.UseDeferredBloomFilter = true
		collector, err := NewPkStatsCollector(1, schema, 100000, &config)
		require.NoError(t, err)

		require.NotNil(t, collector.builder)
		require.Nil(t, collector.pkstats.BF)
		collect(t, collector, 10)
		stats := digest(t, collector, 10)

		require.Equal(t, bloomfilter.BlockedBF, stats.BFType)
		fp := config.MaxBloomFalsePositive
		require.Equal(t, bloomfilter.NewBloomFilterWithType(10, fp, bloomfilter.BlockBFName).Cap(), stats.BF.Cap())
		require.Less(t, stats.BF.Cap(), bloomfilter.NewBloomFilterWithType(100000, fp, bloomfilter.BlockBFName).Cap())
		for i := int64(0); i < 10; i++ {
			require.True(t, stats.BF.Test(int64Key(i)))
		}
		require.Equal(t, int64(0), stats.MinPk.GetValue())
		require.Equal(t, int64(9), stats.MaxPk.GetValue())
	})

	t.Run("varchar builder preserves bounds and membership", func(t *testing.T) {
		varcharSchema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{
			FieldID: 100, Name: "pk", DataType: schemapb.DataType_VarChar, IsPrimaryKey: true,
		}}}
		config := DefaultPkStatsConfig(100000)
		config.BloomFilterType = bloomfilter.BlockBFName
		config.UseDeferredBloomFilter = true
		collector, err := NewPkStatsCollector(1, varcharSchema, 100000, &config)
		require.NoError(t, err)
		require.NotNil(t, collector.builder)
		require.Nil(t, collector.pkstats.BF)
		builder := array.NewRecordBuilder(memory.DefaultAllocator,
			arrow.NewSchema([]arrow.Field{{Name: "pk", Type: arrow.BinaryTypes.String}}, nil))
		defer builder.Release()
		builder.Field(0).(*array.StringBuilder).AppendValues([]string{"z", "a", "middle"}, nil)
		record := NewSimpleArrowRecord(builder.NewRecord(), map[FieldID]int{100: 0})
		defer record.Release()
		require.NoError(t, collector.Collect(record))
		stats := digest(t, collector, 3)
		require.Equal(t, "a", stats.MinPk.GetValue())
		require.Equal(t, "z", stats.MaxPk.GetValue())
		require.Equal(t, bloomfilter.NewBloomFilterWithType(3, config.MaxBloomFalsePositive, bloomfilter.BlockBFName).Cap(), stats.BF.Cap())
		for _, pk := range []string{"z", "a", "middle"} {
			require.True(t, stats.BF.TestString(pk))
		}
	})

	t.Run("collect large batch with deferred bloom filter", func(t *testing.T) {
		config := DefaultPkStatsConfig(1000000)
		config.BloomFilterType = bloomfilter.BlockBFName
		config.UseDeferredBloomFilter = true
		collector, err := NewPkStatsCollector(1, schema, 1000000, &config)
		require.NoError(t, err)
		require.NotNil(t, collector.builder)
		require.Nil(t, collector.pkstats.BF)
		collect(t, collector, 100000)
		stats := digest(t, collector, 100000)
		require.Equal(t, bloomfilter.NewBloomFilterWithType(100000, config.MaxBloomFalsePositive, bloomfilter.BlockBFName).Cap(), stats.BF.Cap())
		for i := int64(0); i < 100000; i++ {
			require.True(t, stats.BF.Test(int64Key(i)))
		}
	})

	t.Run("basic bloom filter ignores the flag", func(t *testing.T) {
		collector, err := NewPkStatsCollector(1, schema, 1, &PkStatsConfig{
			Capacity: 1024, BloomFilterType: bloomfilter.BasicBFName, MaxBloomFalsePositive: 0.25,
			UseDeferredBloomFilter: true,
		})
		require.NoError(t, err)

		require.Nil(t, collector.builder)
		require.Equal(t, bloomfilter.BasicBF, collector.pkstats.BFType)
		require.Equal(t, bloomfilter.NewBloomFilterWithType(1024, 0.25, bloomfilter.BasicBFName).Cap(), collector.pkstats.BF.Cap())
	})

	t.Run("digest without rows fails", func(t *testing.T) {
		config := DefaultPkStatsConfig(100)
		config.UseDeferredBloomFilter = true
		collector, err := NewPkStatsCollector(1, schema, 100, &config)
		require.NoError(t, err)
		require.NotNil(t, collector.builder)
		require.Nil(t, collector.pkstats.BF)

		_, _, err = collector.SerializeBlob(0)
		require.Error(t, err)
		_, err = collector.Digest(1, 1, 2, "/tmp", 0, allocator.NewLocalAllocator(1, 100), func([]*Blob) error {
			t.Fatal("empty builder must not write a blob")
			return nil
		})
		require.Error(t, err)
	})
}

func TestDefaultPkStatsConfig(t *testing.T) {
	config := DefaultPkStatsConfig(100)

	require.Equal(t, int64(100), config.Capacity)
	require.Equal(t, paramtable.Get().CommonCfg.BloomFilterType.GetValue(), config.BloomFilterType)
	require.Equal(t, paramtable.Get().CommonCfg.MaxBloomFalsePositive.GetAsFloat(), config.MaxBloomFalsePositive)
	require.False(t, config.UseDeferredBloomFilter)
}
