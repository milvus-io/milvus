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

package index

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	globalTask "github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/datacoord/taskresource"
	"github.com/milvus-io/milvus/internal/metastore"
	catalogmocks "github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/indexparamcheck"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// fixtureIndexMeta adds an HNSW index on the fixture's vector field to mt.
func fixtureIndexMeta(t *testing.T, mt *meta.Meta) (*meta.Meta, *IndexMeta) {
	catalog := catalogmocks.NewGenericCatalog(t)
	catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType)).Return(nil).Maybe()
	im := createIndexMetaWithSegment(catalog, taskresource.FixtureCollectionID, taskresource.FixturePartitionID,
		taskresource.FixtureSegmentID, 4, 101, 5)
	mt.IndexCatalog = im
	return mt, im
}

func bigFixtureIndexTask(mt *meta.Meta, im *IndexMeta) *indexBuildTask {
	return NewIndexBuildTask(&model.SegmentIndex{
		CollectionID: 1, PartitionID: 2, SegmentID: 3, IndexID: 4, BuildID: 5, NumRows: taskresource.BigFixtureRows,
	}, 1, mt, im, nil, nil, nil)
}

func TestTaskResource_Index(t *testing.T) {
	paramtable.Init()
	mt, im := fixtureIndexMeta(t, taskresource.NewFixtureMeta(false))
	segIndex := &model.SegmentIndex{CollectionID: 1, PartitionID: 2, SegmentID: 3, IndexID: 4, BuildID: 5, NumRows: 1000}
	it := NewIndexBuildTask(segIndex, 1, mt, im, nil, nil, nil)
	// HNSW on a 128-dim float vector over 1000 rows with no binlogs: closed form.
	assert.Equal(t, taskresource.Index(1000*128*4, true), it.GetTaskResource())
	// Cached: the value the scheduler placed on is the value the request ships.
	assert.Equal(t, taskresource.Index(1000*128*4, true), it.GetTaskResource())

	// Segment gone: floor, not cached.
	orphan := NewIndexBuildTask(&model.SegmentIndex{CollectionID: 1, SegmentID: 999, IndexID: 4, BuildID: 6}, 1, mt, im, nil, nil, nil)
	assert.Equal(t, taskresource.Default(), orphan.GetTaskResource())
	assert.Equal(t, taskresource.Default(), orphan.GetTaskResource())
}

func TestTaskResource_IndexVarCharColumnGroup(t *testing.T) {
	paramtable.Init()
	mt, im := fixtureIndexMeta(t, taskresource.NewFixtureMeta(true))
	idx := im.Indexes[1][4]
	idx.FieldID = 102
	idx.IndexParams = []*commonpb.KeyValuePair{{Key: "index_type", Value: "INVERTED"}}
	segment := mt.Segments.GetSegment(3)
	segment.Stats.LoadResource = &datapb.LoadResourceStatistics{ColumnGroups: []*datapb.ColumnGroupStatistics{
		{GroupId: 0, FieldIds: []int64{101, 102}, MemorySize: 1 << 30},
	}}
	// The shared group's vector bytes must not dominate this varchar build.
	assert.EqualValues(t, taskresource.BigFixtureRows*68, taskresource.EstimateFieldSize(segment, taskresource.FixtureSchema(), 102))
	want := taskresource.Index(taskresource.BigFixtureRows*68, false)
	it := bigFixtureIndexTask(mt, im)
	assert.Equal(t, want, it.GetTaskResource())
	assert.Equal(t, want, it.GetTaskResource()) // Cached estimate keeps the same cap.
}

func TestTaskResource_IndexScalar(t *testing.T) {
	paramtable.Init()
	mt, im := fixtureIndexMeta(t, taskresource.NewFixtureMeta(false))
	// Repoint the index at the varchar field with an inverted (non-vector) index.
	idx := im.Indexes[1][4]
	idx.FieldID = 102
	idx.IndexParams = []*commonpb.KeyValuePair{{Key: "index_type", Value: "INVERTED"}}

	it := NewIndexBuildTask(&model.SegmentIndex{CollectionID: 1, PartitionID: 2, SegmentID: 3, IndexID: 4, BuildID: 5, NumRows: 1000}, 1, mt, im, nil, nil, nil)
	assert.Equal(t, taskresource.Index(taskresource.FixtureRows*68, false), it.GetTaskResource())
}

func TestTaskResource_ScalarSchemaCacheMiss(t *testing.T) {
	paramtable.Init()
	mt, im := fixtureIndexMeta(t, taskresource.NewFixtureMeta(false))
	idx := im.Indexes[1][4]
	idx.FieldID = 102
	idx.IndexParams = []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "INVERTED"}}
	taskresource.DropFixtureSchema(mt)
	it := NewIndexBuildTask(&model.SegmentIndex{CollectionID: 1, SegmentID: 3, IndexID: 4}, 1, mt, im, nil, nil, nil)
	assert.Equal(t, taskresource.Index(taskresource.FixtureSegmentSize, false), it.GetTaskResource())
	schema := taskresource.FixtureSchema()
	schema.Fields[2].DataType = schemapb.DataType_Int64
	schema.Fields[2].TypeParams = nil
	taskresource.PutFixtureSchema(mt, schema)
	assert.Equal(t, taskresource.Index(taskresource.FixtureRows*8, false), it.GetTaskResource())
}

func TestTaskResource_IndexFieldLogicalSize(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	require.NoError(t, params.Save(params.DataCoordCfg.TaskResourceIndexMemoryFactor.Key, "2"))
	require.NoError(t, params.Save(params.DataCoordCfg.TaskResourceMinTaskMemory.Key, "1MB"))
	require.NoError(t, params.Save(params.DataCoordCfg.TaskResourceDefaultCPU.Key, "1"))
	require.NoError(t, params.Save(params.DataCoordCfg.TaskResourceVectorIndexCPU.Key, "8"))
	t.Cleanup(func() {
		params.Reset(params.DataCoordCfg.TaskResourceIndexMemoryFactor.Key)
		params.Reset(params.DataCoordCfg.TaskResourceMinTaskMemory.Key)
		params.Reset(params.DataCoordCfg.TaskResourceDefaultCPU.Key)
		params.Reset(params.DataCoordCfg.TaskResourceVectorIndexCPU.Key)
	})

	for _, tc := range []struct {
		name         string
		indexType    string
		fieldType    schemapb.DataType
		payloadBytes uint64
		validityBits uint64
		wantCPU      int64
		wantMemory   int64
	}{
		{"ngram payload", "NGRAM", schemapb.DataType_Text, 1 << 30, 0, 4, 2 << 30},
		{"inverted payload", "INVERTED", schemapb.DataType_Text, 1 << 30, 0, 4, 2 << 30},
		{"json payload", "INVERTED", schemapb.DataType_JSON, 1 << 30, 0, 4, 2 << 30},
		{"integer payload", "INVERTED", schemapb.DataType_Int64, 8000000, 0, 4, 16000000},
		{"large varchar payload", "INVERTED", schemapb.DataType_VarChar, 800 << 20, 0, 4, 1600 << 20},
		{"large ngram payload", "NGRAM", schemapb.DataType_VarChar, 800 << 20, 0, 4, 1600 << 20},
		{"varchar payload", "INVERTED", schemapb.DataType_VarChar, 32000000, 0, 4, 64000000},
		// Half the million 128-dimensional vectors are null: 256 MB of values
		// plus a 125 KB validity bitmap, with the existing 2x index factor.
		{"nullable vector payload", "HNSW", schemapb.DataType_FloatVector, 256000000, 1000000, 8, 512250000},
		// With the default FM parameters, the suffix-array phase determines
		// these peaks for one million VARCHAR rows (including empty values).
		{"fmindex payload", indexparamcheck.IndexFMINDEX, schemapb.DataType_VarChar, 32000000, 0, 4, 389930884},
		{"ngram known zero", "NGRAM", schemapb.DataType_Text, 0, 0, 4, 2 << 20},
		{"inverted known zero", "INVERTED", schemapb.DataType_Text, 0, 0, 4, 2 << 20},
		{"fmindex known zero", indexparamcheck.IndexFMINDEX, schemapb.DataType_VarChar, 0, 0, 4, 80930884},
		{"empty sparse vectors", "SPARSE_INVERTED_INDEX", schemapb.DataType_SparseFloatVector, 0, 0, 8, 2 << 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mt, im := fixtureIndexMeta(t, taskresource.NewFixtureMeta(true))
			schema := taskresource.FixtureSchema()
			schema.Fields[2].DataType = tc.fieldType
			schema.Fields[2].TypeParams = nil
			schema.Fields[2].Nullable = tc.validityBits > 0
			switch tc.fieldType {
			case schemapb.DataType_VarChar:
				schema.Fields[2].TypeParams = []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "64"}}
			case schemapb.DataType_FloatVector:
				schema.Fields[2].TypeParams = []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}}
			}
			taskresource.PutFixtureSchema(mt, schema)
			idx := im.Indexes[1][4]
			idx.FieldID = 102
			idx.IndexParams = []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: tc.indexType}}
			taskresource.UpdateFixtureSegment(mt, func(seg *datapb.SegmentInfo) {
				seg.Level = datapb.SegmentLevel_L1
				seg.ManifestPath = packed.MarshalManifestPath("files/insert_log/1/2/3", 1)
				seg.FieldLogicalSizesManifest = seg.ManifestPath
				seg.Stats.FieldLogicalSizes = &datapb.FieldLogicalSizes{
					Version: 1, RowCount: taskresource.BigFixtureRows,
					Fields: map[int64]*datapb.FieldLogicalSize{102: {PayloadBytes: tc.payloadBytes, ValidityBits: tc.validityBits}},
				}
				if tc.fieldType == schemapb.DataType_FloatVector {
					seg.Stats.NullCounts = map[int64]int64{102: taskresource.BigFixtureRows / 2}
				}
				// Shared groups and TEXT references are not the field's logical size.
				seg.Stats.LoadResource = &datapb.LoadResourceStatistics{
					ColumnGroups: []*datapb.ColumnGroupStatistics{
						{GroupId: 0, FieldIds: []int64{101, 102}, MemorySize: 512 << 20},
					},
				}
				if tc.fieldType == schemapb.DataType_FloatVector {
					// Nullable vector storage also carries (rows+1) int32 offsets;
					// logical field bytes exclude that physical representation.
					seg.Stats.LoadResource.ColumnGroups = []*datapb.ColumnGroupStatistics{
						{GroupId: 102, FieldIds: []int64{102}, MemorySize: 260125004},
					}
					seg.Stats.InsertBinlogSize = 796125004
				}
			})

			it := bigFixtureIndexTask(mt, im)
			assert.Equal(t, taskcommon.Resource{CPU: tc.wantCPU, Memory: tc.wantMemory}, it.GetTaskResource())
		})
	}
}

func TestTaskResource_IndexUnknownText(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	require.NoError(t, params.Save(params.DataCoordCfg.TaskResourceIndexMemoryFactor.Key, "2"))
	require.NoError(t, params.Save(params.DataCoordCfg.TaskResourceMinTaskMemory.Key, "1MB"))
	require.NoError(t, params.Save(params.DataCoordCfg.TaskResourceDefaultCPU.Key, "1"))
	t.Cleanup(func() {
		params.Reset(params.DataCoordCfg.TaskResourceIndexMemoryFactor.Key)
		params.Reset(params.DataCoordCfg.TaskResourceMinTaskMemory.Key)
		params.Reset(params.DataCoordCfg.TaskResourceDefaultCPU.Key)
	})

	for _, indexType := range []string{"NGRAM", "INVERTED"} {
		for _, tc := range []struct {
			name       string
			recorded   int64
			wantMemory int64
		}{
			// 1000 rows at 64 KiB, then the 2x index factor: 131072000 bytes.
			{"reference group below fallback", 8 << 20, 131072000},
			{"large standalone input", 320 << 20, 640 << 20},
		} {
			t.Run(indexType+"/"+tc.name, func(t *testing.T) {
				mt, im := fixtureIndexMeta(t, taskresource.NewFixtureMeta(false))
				schema := taskresource.FixtureSchema()
				schema.Fields[2].DataType = schemapb.DataType_Text
				schema.Fields[2].TypeParams = nil
				taskresource.PutFixtureSchema(mt, schema)
				idx := im.Indexes[1][4]
				idx.FieldID = 102
				idx.IndexParams = []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: indexType}}
				taskresource.UpdateFixtureSegment(mt, func(seg *datapb.SegmentInfo) {
					seg.Level = datapb.SegmentLevel_L1
					seg.ManifestPath = packed.MarshalManifestPath("files/insert_log/1/2/3", 1)
					seg.Stats.InsertBinlogSize = tc.recorded + 536000
					seg.Stats.LoadResource = &datapb.LoadResourceStatistics{
						ColumnGroups: []*datapb.ColumnGroupStatistics{{GroupId: 102, FieldIds: []int64{102}, MemorySize: tc.recorded}},
					}
				})
				it := NewIndexBuildTask(&model.SegmentIndex{
					CollectionID: 1, PartitionID: 2, SegmentID: 3, IndexID: 4, BuildID: 5, NumRows: 1000,
				}, 1, mt, im, nil, nil, nil)
				assert.Equal(t, taskcommon.Resource{CPU: taskresource.ScalarIndexCPU(), Memory: tc.wantMemory}, it.GetTaskResource())
			})
		}
	}
}

// TestTaskResource_IndexFMIndex: an FM-index build is priced on its modeled
// peak -- the text, its suffix array and the sampling structures held at once --
// which is the same peak its scalar slot is derived from. The generic factor
// on the field size would under-price it several times over.
func TestTaskResource_IndexFMIndex(t *testing.T) {
	paramtable.Init()
	mt, im := fixtureIndexMeta(t, taskresource.NewFixtureMeta(true))
	// Repoint the index at the varchar field with an FM-index.
	idx := im.Indexes[1][4]
	idx.FieldID = 102
	idx.IndexParams = []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: indexparamcheck.IndexFMINDEX}}

	fieldSize := taskresource.EstimateFieldSize(mt.Segments.GetSegment(3), taskresource.FixtureSchema(), 102)
	assert.Positive(t, fieldSize)
	want := taskresource.FMIndex(EstimateFMIndexBuildPeakBytes(fieldSize, taskresource.BigFixtureRows, idx.IndexParams))
	assert.Equal(t, taskresource.ClampMemory(EstimateFMIndexBuildPeakBytes(fieldSize, taskresource.BigFixtureRows, idx.IndexParams)), want.Memory)

	it := bigFixtureIndexTask(mt, im)
	assert.Equal(t, want, it.GetTaskResource())
	assert.Greater(t, want.Memory, taskresource.Index(fieldSize, false).Memory,
		"the generic factor would under-price an FM-index build")
}

func TestTaskResource_TextFMIndex(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	minMemory := params.DataCoordCfg.TaskResourceMinTaskMemory.Key
	require.NoError(t, params.Save(minMemory, "1MB"))
	t.Cleanup(func() { params.Reset(minMemory) })

	const rows = taskresource.BigFixtureRows
	for _, tc := range []struct {
		name    string
		known   bool
		payload int64
	}{
		{"logical LOB payload", true, 16 << 30},
		{"all NULL", true, 0},
		{"unknown LOB payload", false, rows * 64 * 1024},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mt, im := fixtureIndexMeta(t, taskresource.NewFixtureMeta(true))
			schema := taskresource.FixtureSchema()
			schema.Fields[2] = &schemapb.FieldSchema{FieldID: 102, DataType: schemapb.DataType_Text, Nullable: true}
			taskresource.PutFixtureSchema(mt, schema)
			idx := im.Indexes[1][4]
			idx.FieldID = 102
			idx.IndexParams = []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: indexparamcheck.IndexFMINDEX}}
			taskresource.UpdateFixtureSegment(mt, func(seg *datapb.SegmentInfo) {
				seg.ManifestPath = packed.MarshalManifestPath("files/insert_log/1/2/3", 1)
				seg.Stats.LoadResource = &datapb.LoadResourceStatistics{ColumnGroups: []*datapb.ColumnGroupStatistics{
					{GroupId: 102, FieldIds: []int64{102}, MemorySize: rows * 24},
				}}
				if tc.known {
					seg.FieldLogicalSizesManifest = seg.ManifestPath
					seg.Stats.FieldLogicalSizes = &datapb.FieldLogicalSizes{
						Version: 1, RowCount: rows,
						Fields: map[int64]*datapb.FieldLogicalSize{102: {PayloadBytes: uint64(tc.payload), ValidityBits: uint64(rows)}},
					}
				}
			})
			want := taskresource.FMIndex(EstimateFMIndexBuildPeakBytes(tc.payload, rows, idx.IndexParams))
			got := bigFixtureIndexTask(mt, im).GetTaskResource()
			require.Equal(t, want, got)
			if tc.known {
				assert.Greater(t, got.Memory, taskresource.Default().Memory)
				assert.Less(t, got.Memory, EstimateFMIndexBuildPeakBytes(tc.payload+rows/8, rows, idx.IndexParams))
			}
			taskresource.DropFixtureSchema(mt)
			assert.Equal(t, want, bigFixtureIndexTask(mt, im).GetTaskResource())
		})
	}
}

// Without a schema even a VARCHAR field must be priced as possible TEXT until repriced.
func TestTaskResource_IndexFMIndexSchemaCacheMiss(t *testing.T) {
	paramtable.Init()
	mt, im := fixtureIndexMeta(t, taskresource.NewFixtureMeta(true))
	idx := im.Indexes[1][4]
	idx.FieldID = 102
	idx.IndexParams = []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: indexparamcheck.IndexFMINDEX}}
	taskresource.DropFixtureSchema(mt)

	segment := mt.Segments.GetSegment(3)
	bound := max(taskresource.EstimateFieldSize(segment, nil, 102), taskresource.BigFixtureRows*64*1024)
	want := taskresource.FMIndex(EstimateFMIndexBuildPeakBytes(bound, taskresource.BigFixtureRows, idx.IndexParams))

	it := bigFixtureIndexTask(mt, im)
	assert.Equal(t, want, it.GetTaskResource())
	assert.Greater(t, want.Memory, taskresource.Index(taskresource.EstimateSegmentSize(segment, nil), false).Memory,
		"the generic whole-segment fallback would under-price the FM-index build")

	// Once the schema arrives the exact FM-index price replaces the bound.
	taskresource.PutFixtureSchema(mt, taskresource.FixtureSchema())
	fieldSize := taskresource.EstimateFieldSize(segment, taskresource.FixtureSchema(), 102)
	assert.Equal(t, taskresource.FMIndex(EstimateFMIndexBuildPeakBytes(fieldSize, taskresource.BigFixtureRows, idx.IndexParams)),
		it.GetTaskResource())
}

// TestTaskResource_IndexSchemaCacheMiss is the case that must never be cached:
// a V3 segment (no per-field binlogs, Stats present) whose collection schema is
// not in the cache yet. Without a schema there is no way to tell the indexed
// field from the rest of the segment, so a cached answer here would freeze a
// whole-segment over-estimate on a one-field build for the task's lifetime.
//
// The answer is that whole-segment over-estimate, not the floor. The scheduler
// places the task on it, so it must bound the build from above.
func TestTaskResource_IndexSchemaCacheMiss(t *testing.T) {
	paramtable.Init()
	mt, im := fixtureIndexMeta(t, taskresource.NewFixtureMeta(true))
	// The segment keeps its V3 shape (Binlogs empty, Stats non-zero); only the
	// collection is missing, exactly as it is before the cache is warmed.
	taskresource.DropFixtureSchema(mt)
	assert.Greater(t, mt.Segments.GetSegment(3).GetSegmentSize(), int64(0))
	assert.Empty(t, mt.Segments.GetSegment(3).GetBinlogs())

	priced := taskresource.Index(taskresource.BigFixtureRows*128*4, true)
	// The index type is unknown too while the schema is missing, so the bound
	// takes the scalar CPU request. Only memory decides whether a worker fits.
	bound := taskresource.Index(taskresource.BigFixtureSegmentSize, false)
	assert.NotEqual(t, taskresource.Default(), bound, "the bug this test guards must be observable")

	it := bigFixtureIndexTask(mt, im)
	assert.Equal(t, bound, it.GetTaskResource())
	assert.Equal(t, bound, it.GetTaskResource())
	assert.Greater(t, bound.Memory, priced.Memory, "the fallback must err high, never low")

	// Not cached: once the schema arrives the very next call reprices from meta,
	// which proves the closure ran again instead of serving a frozen value.
	taskresource.PutFixtureSchema(mt, taskresource.FixtureSchema())
	assert.Equal(t, priced, it.GetTaskResource())
}

// TestTaskResource_IndexEmptyIndexParams covers an index whose params have not
// been read back yet: there is no index type, so "is this a vector index" has no
// answer and a vector build would otherwise be frozen at the scalar CPU request.
// Note GetIndexType answers the invalidIndex sentinel here, not "".
func TestTaskResource_IndexEmptyIndexParams(t *testing.T) {
	paramtable.Init()
	mt, im := fixtureIndexMeta(t, taskresource.NewFixtureMeta(true))
	idx := im.Indexes[1][4]
	idx.IndexParams = nil

	priced := taskresource.Index(taskresource.BigFixtureRows*128*4, true)
	misPriced := taskresource.Index(taskresource.BigFixtureRows*128*4, false)
	assert.NotEqual(t, taskresource.Default(), misPriced, "the bug this test guards must be observable")
	// The schema is known here, but the index type is not, so the price is the
	// whole segment at the scalar CPU request until the params are read back.
	bound := taskresource.Index(taskresource.BigFixtureSegmentSize, false)

	it := bigFixtureIndexTask(mt, im)
	assert.Equal(t, bound, it.GetTaskResource())
	assert.Equal(t, bound, it.GetTaskResource())
	assert.Greater(t, bound.Memory, priced.Memory, "the fallback must err high, never low")

	// Not cached: the params arriving repairs the price on the next call.
	idx.IndexParams = []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "HNSW"}}
	assert.Equal(t, priced, it.GetTaskResource())
}

// TestTaskResource_IndexFieldNotInSchema is the other side of the same coin: the
// schema IS known and the field is genuinely not in it. That is a real answer,
// not a transient miss, so the conservative whole-segment price is cached.
func TestTaskResource_IndexFieldNotInSchema(t *testing.T) {
	paramtable.Init()
	mt, im := fixtureIndexMeta(t, taskresource.NewFixtureMeta(false))
	idx := im.Indexes[1][4]
	idx.FieldID = 999

	it := NewIndexBuildTask(&model.SegmentIndex{CollectionID: 1, PartitionID: 2, SegmentID: 3, IndexID: 4, BuildID: 5, NumRows: 1000}, 1, mt, im, nil, nil, nil)
	assert.Equal(t, taskresource.Index(taskresource.FixtureSegmentSize, true), it.GetTaskResource())

	// Liveness is checked before the cache: a dropped target must not retain
	// the old whole-segment price.
	mt.Segments.DropSegment(3)
	assert.Equal(t, taskresource.Default(), it.GetTaskResource())
}

// TestTaskResource_IndexUnpriceableField covers a known schema whose field still
// sizes to nothing (an empty segment): the floor, and not cached.
func TestTaskResource_IndexUnpriceableField(t *testing.T) {
	paramtable.Init()
	mt, im := fixtureIndexMeta(t, taskresource.NewFixtureMeta(false))
	taskresource.UpdateFixtureSegment(mt, func(seg *datapb.SegmentInfo) {
		seg.Stats = nil
		seg.NumOfRows = 0
	})

	it := NewIndexBuildTask(&model.SegmentIndex{CollectionID: 1, SegmentID: 3, IndexID: 4, BuildID: 5, NumRows: 1000}, 1, mt, im, nil, nil, nil)
	assert.Equal(t, taskresource.Default(), it.GetTaskResource())
	assert.Equal(t, taskresource.Default(), it.GetTaskResource())

	idx := im.Indexes[1][4]
	idx.FieldID = 102
	idx.IndexParams = []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: indexparamcheck.IndexFMINDEX}}
	fm := NewIndexBuildTask(&model.SegmentIndex{CollectionID: 1, SegmentID: 3, IndexID: 4, BuildID: 6, NumRows: 1000}, 1, mt, im, nil, nil, nil)
	assert.Equal(t, taskresource.Default(), fm.GetTaskResource())
	taskresource.UpdateFixtureSegment(mt, func(seg *datapb.SegmentInfo) {
		seg.NumOfRows = taskresource.BigFixtureRows
		seg.Stats = &datapb.Statistics{
			InsertBinlogSize: taskresource.BigFixtureSegmentSize,
		}
	})
	fieldSize := taskresource.EstimateFieldSize(mt.Segments.GetSegment(3), taskresource.FixtureSchema(), 102)
	want := taskresource.FMIndex(EstimateFMIndexBuildPeakBytes(fieldSize, taskresource.BigFixtureRows, idx.IndexParams))
	assert.Equal(t, want, fm.GetTaskResource())
}

func TestTaskResource_DroppedIndexBypassesCachedPrice(t *testing.T) {
	paramtable.Init()
	mt, im := fixtureIndexMeta(t, taskresource.NewFixtureMeta(true))
	it := bigFixtureIndexTask(mt, im)
	assert.Greater(t, it.GetTaskResource().Memory, taskresource.Default().Memory)
	im.Indexes[1][4].IsDeleted = true
	assert.Equal(t, taskresource.Default(), it.GetTaskResource())
	// A reconstructed task after a coordinator restart must agree too.
	assert.Equal(t, taskresource.Default(), bigFixtureIndexTask(mt, im).GetTaskResource())
}

// Use real index metadata/pricing and the running global scheduler, rather than
// mocking a dropped task as already priced at the floor.
func TestIndexScheduler_CoordinatorOnlyTasksDoNotConsumeWorkerMemory(t *testing.T) {
	paramtable.Init()
	for _, name := range []string{"FLAT", "BIN_FLAT", "small", "nullable", "dropped-segment", "dropped-index", "dropped-index-reload"} {
		t.Run(name, func(t *testing.T) {
			mt, im := fixtureIndexMeta(t, taskresource.NewFixtureMeta(true))
			segIndex, ok := im.GetIndexJob(5)
			require.True(t, ok)
			segIndex.NumRows = taskresource.BigFixtureRows
			// The scheduler owns its task record; metadata keeps a separate copy,
			// as in the production inspector.
			im.SegmentBuildInfo.Add(model.CloneSegmentIndex(segIndex))
			handler := meta.NewNMockHandler(t)
			collectionInfo := mt.GetCollection(1)
			handler.EXPECT().GetCollection(mock.Anything, int64(1)).Return(collectionInfo, nil).Maybe()
			it := NewIndexBuildTask(segIndex, 128, mt, im, handler, nil, nil)
			const capacity = int64(64 << 20)
			require.Greater(t, it.GetTaskResource().Memory, capacity)
			wantState := commonpb.IndexState_Finished
			switch name {
			case "FLAT", "BIN_FLAT":
				im.Indexes[1][4].IndexParams = []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: name}}
			case "small":
				segIndex.NumRows = 1
				im.SegmentBuildInfo.Add(model.CloneSegmentIndex(segIndex))
			case "nullable":
				collectionInfo.Schema.Fields[1].Nullable = true
				taskresource.UpdateFixtureSegment(mt, func(seg *datapb.SegmentInfo) {
					seg.Stats.NullCounts = map[int64]int64{101: taskresource.BigFixtureRows}
				})
			case "dropped-segment":
				mt.Segments.DropSegment(3)
				wantState = commonpb.IndexState_Failed
			case "dropped-index", "dropped-index-reload":
				im.Indexes[1][4].IsDeleted = true
				wantState = commonpb.IndexState_Failed
				if name == "dropped-index-reload" {
					it = NewIndexBuildTask(segIndex, 128, mt, im, handler, nil, nil)
				}
			}
			cluster := session.NewMockCluster(t)
			cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{
				1: {NodeID: 1, TotalMemory: capacity, AvailableMemory: capacity},
			}).Maybe()
			scheduler := globalTask.NewGlobalTaskScheduler(context.Background(), cluster)
			var dispatched atomic.Bool
			follower := globalTask.NewMockTask(t)
			follower.EXPECT().GetTaskID().Return(int64(6)).Maybe()
			follower.EXPECT().GetTaskType().Return(taskcommon.Compaction).Maybe()
			follower.EXPECT().GetTaskSlot().Return(int64(128)).Maybe()
			follower.EXPECT().GetTaskResource().Return(taskcommon.Resource{CPU: 1, Memory: capacity}).Maybe()
			follower.EXPECT().GetTaskState().RunAndReturn(func() taskcommon.State {
				if dispatched.Load() {
					return taskcommon.Finished
				}
				return taskcommon.Init
			}).Maybe()
			follower.EXPECT().SetTaskTime(mock.Anything, mock.Anything).Return().Maybe()
			follower.EXPECT().CreateTaskOnWorker(int64(1), cluster, mock.Anything).Run(func(int64, session.Cluster, taskcommon.Resource) { dispatched.Store(true) }).Once()
			scheduler.Enqueue(it)
			scheduler.Enqueue(follower)
			scheduler.Start()
			// Join scheduler callbacks before the test and mock expectations finish.
			defer scheduler.Stop()
			require.Eventually(t, func() bool {
				persisted, ok := im.GetIndexJob(5)
				return ok && persisted.IndexState == wantState && dispatched.Load()
			}, 5*time.Second, 10*time.Millisecond)
			cluster.AssertNotCalled(t, "CreateIndex", mock.Anything, mock.Anything, mock.Anything)
		})
	}
}

func TestIndexCoordinatorCompletionDeadlineReachesCatalog(t *testing.T) {
	paramtable.Init()
	mt, im := fixtureIndexMeta(t, taskresource.NewFixtureMeta(true))
	job, _ := im.GetIndexJob(5)
	it := NewIndexBuildTask(job, 1, mt, im, nil, nil, nil)
	mt.Segments.DropSegment(it.SegmentID)
	require.True(t, it.CanCompleteOnCoordinator())
	catalog := catalogmocks.NewGenericCatalog(t)
	im.Catalog = catalog
	catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType)).RunAndReturn(
		func(ctx context.Context, _ ...metastore.UpdateAction) error {
			_, deadline := ctx.Deadline()
			require.True(t, deadline)
			<-ctx.Done()
			return ctx.Err()
		}).Once()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	it.CompleteOnCoordinator(ctx, nil)
	assert.Equal(t, taskcommon.Init, it.GetTaskState())
	assert.Zero(t, it.GetTaskVersion())
	persisted, ok := im.GetIndexJob(it.BuildID)
	require.True(t, ok)
	assert.Equal(t, commonpb.IndexState_Unissued, persisted.IndexState)
	catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType)).Return(nil).Once()
	it.CompleteOnCoordinator(context.Background(), nil)
	assert.Equal(t, taskcommon.Failed, it.GetTaskState())
	assert.Zero(t, it.GetTaskVersion())
	// Metadata removed between classification and persistence must stay absent.
	require.Error(t, im.UpdateIndexStateWithContext(context.Background(), 999, commonpb.IndexState_Failed, "removed"))
}

func TestIndexCoordinatorClassificationUsesCachedMetadata(t *testing.T) {
	paramtable.Init()
	for _, name := range []string{"normal", "missing schema", "missing field", "array", "nullable absent", "small", "no train", "missing task"} {
		t.Run(name, func(t *testing.T) {
			mt, im := fixtureIndexMeta(t, taskresource.NewFixtureMeta(true))
			segIndex, _ := im.GetIndexJob(5)
			segIndex.NumRows = taskresource.BigFixtureRows
			im.SegmentBuildInfo.Add(segIndex)
			handler := meta.NewNMockHandler(t) // No remote lookup is allowed.
			it := NewIndexBuildTask(segIndex, 1, mt, im, handler, nil, nil)
			want := false
			switch name {
			case "missing schema":
				taskresource.DropFixtureSchema(mt)
			case "missing field":
				im.Indexes[1][4].FieldID = 999
			case "array":
				mt.GetCollection(1).Schema.Fields[1].DataType = schemapb.DataType_ArrayOfVector
				segIndex.NumRows = 1
				im.SegmentBuildInfo.Add(segIndex)
			case "nullable absent":
				mt.GetCollection(1).Schema.Fields[1].Nullable = true
			case "small":
				segIndex.NumRows = 1
				im.SegmentBuildInfo.Add(segIndex)
				want = true
			case "no train":
				im.Indexes[1][4].IndexParams = []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "FLAT"}}
				want = true
			case "missing task":
				it.BuildID = 999
				want = true
			}
			assert.Equal(t, want, it.CanCompleteOnCoordinator())
		})
	}
}

func TestIndexCoordinatorReclassificationNeedsWorker(t *testing.T) {
	paramtable.Init()
	for _, nullable := range []bool{false, true} {
		t.Run(fmt.Sprint(nullable), func(t *testing.T) {
			mt, im := fixtureIndexMeta(t, taskresource.NewFixtureMeta(true))
			job, _ := im.GetIndexJob(5)
			job.NumRows = 50
			im.SegmentBuildInfo.Add(model.CloneSegmentIndex(job))
			key := Params.DataCoordCfg.MinSegmentNumRowsToEnableIndex.Key
			require.NoError(t, Params.Save(key, "100"))
			defer Params.Reset(key)
			collection := mt.GetCollection(job.CollectionID)
			collection.Schema.Fields[1].Nullable = nullable
			if nullable {
				taskresource.UpdateFixtureSegment(mt, func(seg *datapb.SegmentInfo) {
					seg.Stats.NullCounts = map[int64]int64{101: 20}
				})
			}
			handler := meta.NewNMockHandler(t)
			it := NewIndexBuildTask(job, 1, mt, im, handler, nil, nil)
			require.True(t, it.CanCompleteOnCoordinator())
			require.NoError(t, Params.Save(key, "10"))
			lookup := mockey.Mock((*meta.NMockHandler).GetCollection).Return(collection, nil).Build()
			defer lookup.UnPatch()
			assert.Equal(t, globalTask.LocalNeedsWorker, it.CompleteOnCoordinator(context.Background(), nil))
			assert.Equal(t, taskcommon.Init, it.GetTaskState())
			assert.False(t, it.CanCompleteOnCoordinator(), "the new threshold requires worker placement")
			assert.Zero(t, it.GetTaskVersion())
			mt.Segments.DropSegment(it.SegmentID)
			assert.True(t, it.CanCompleteOnCoordinator(), "a later drop still retires without a worker")
		})
	}
}

func TestIndexPreparationCollectionFailureRetries(t *testing.T) {
	paramtable.Init()
	for _, rows := range []int64{1, taskresource.BigFixtureRows} {
		t.Run(fmt.Sprint(rows), func(t *testing.T) {
			mt, im := fixtureIndexMeta(t, taskresource.NewFixtureMeta(true))
			job, _ := im.GetIndexJob(5)
			job.NumRows = rows
			im.SegmentBuildInfo.Add(model.CloneSegmentIndex(job))
			handler := meta.NewNMockHandler(t)
			it := NewIndexBuildTask(job, 1, mt, im, handler, nil, nil)
			lookup := mockey.Mock((*meta.NMockHandler).GetCollection).Return(nil, merr.ErrServiceUnavailable).Build()
			defer lookup.UnPatch()
			assert.Nil(t, it.prepareForWorker(context.Background()), "schema lookup failure must not prepare a worker build")
			assert.Equal(t, taskcommon.Init, it.GetTaskState(), "schema lookup failure must not fake-finish a small segment")
			persisted, _ := im.GetIndexJob(it.BuildID)
			assert.Equal(t, commonpb.IndexState_Unissued, persisted.IndexState)
			assert.Zero(t, it.GetTaskVersion())
		})
	}
}

// A recovered Retry can still belong to its previous worker. Only a
// successful drop and persisted reset to Unissued authorize another Create.
func TestIndexSchedulerRecoveredRetry(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	for _, item := range []*paramtable.ParamItem{&pt.DataCoordCfg.TaskScheduleInterval, &pt.DataCoordCfg.TaskRetryBackoffInterval, &pt.DataCoordCfg.MaxInProgressIndexTasks} {
		t.Cleanup(func() { pt.Reset(item.Key) })
	}
	require.NoError(t, pt.Save(pt.DataCoordCfg.TaskScheduleInterval.Key, "10"))
	require.NoError(t, pt.Save(pt.DataCoordCfg.TaskRetryBackoffInterval.Key, "0"))
	for _, limit := range []string{"0", "-1", "1"} {
		for _, scenario := range []string{"still running", "query and drop failed", "reset"} {
			t.Run(limit+"/"+scenario, func(t *testing.T) {
				require.NoError(t, pt.Save(pt.DataCoordCfg.MaxInProgressIndexTasks.Key, limit))
				const buildID, oldNode, newNode, version = int64(5), int64(1), int64(2), int64(7)
				mt, im := fixtureIndexMeta(t, taskresource.NewFixtureMeta(true))
				job, ok := im.SegmentBuildInfo.buildID2SegmentIndex.Get(buildID)
				require.True(t, ok)
				job.IndexState, job.NodeID, job.IndexVersion = commonpb.IndexState_Retry, oldNode, version
				job.NumRows = taskresource.BigFixtureRows
				handler := meta.NewNMockHandler(t)
				handler.EXPECT().GetCollection(mock.Anything, int64(1)).Return(mt.GetCollection(1), nil).Maybe()
				cm := mocks.NewChunkManager(t)
				cm.EXPECT().RootPath().Return("root").Maybe()
				cluster := session.NewMockCluster(t)
				running := &workerpb.IndexJobResults{Results: []*workerpb.IndexTaskInfo{{BuildID: buildID, State: commonpb.IndexState_InProgress}}}
				switch scenario {
				case "still running":
					cluster.EXPECT().QueryIndex(oldNode, mock.Anything).Return(running, nil).Once()
				case "query and drop failed":
					cluster.EXPECT().QueryIndex(oldNode, mock.Anything).Return(nil, merr.ErrServiceUnavailable).Once()
					cluster.EXPECT().DropIndex(oldNode, buildID).Return(merr.ErrServiceUnavailable).Once()
				case "reset":
					cluster.EXPECT().QueryIndex(oldNode, mock.Anything).Return(&workerpb.IndexJobResults{
						Results: []*workerpb.IndexTaskInfo{{BuildID: buildID, State: commonpb.IndexState_Retry}},
					}, nil).Once()
					cluster.EXPECT().DropIndex(oldNode, buildID).Return(nil).Once()
				}
				cluster.EXPECT().QueryIndex(newNode, mock.Anything).Return(running, nil).Maybe()
				cluster.EXPECT().CreateIndex(newNode, mock.Anything, mock.Anything).Return(nil).Maybe()
				var placements atomic.Int32
				cluster.EXPECT().QuerySlot().RunAndReturn(func() map[int64]*session.WorkerSlots {
					placements.Add(1)
					return map[int64]*session.WorkerSlots{newNode: {AvailableSlots: 1024}}
				})
				scheduler := globalTask.NewGlobalTaskScheduler(context.Background(), cluster)
				NewIndexInspector(context.Background(), nil, mt, im, scheduler, nil, handler, cm, NewIndexEngineVersionManager()).reloadFromMeta()
				if limit == "1" {
					occupied := globalTask.NewMockTask(t)
					occupied.EXPECT().GetTaskID().Return(6)
					occupied.EXPECT().GetTaskType().Return(taskcommon.Index)
					occupied.EXPECT().GetTaskState().Return(taskcommon.InProgress)
					occupied.EXPECT().SetTaskTime(mock.Anything, mock.Anything).Return()
					occupied.EXPECT().QueryTaskOnWorker(cluster).Return().Maybe()
					scheduler.Enqueue(occupied)
				}
				func() {
					scheduler.Start()
					defer scheduler.Stop()
					if limit == "1" {
						require.Eventually(t, func() bool { return scheduler.GetPendingTaskCount(taskcommon.Index) == 1 }, 3*time.Second, time.Millisecond)
						require.Never(t, func() bool { return placements.Load() > 0 }, 50*time.Millisecond, time.Millisecond)
						scheduler.RemoveTask(6)
					}
					// Stop joins the selected round, including the Create callback.
					require.Eventually(t, func() bool { return placements.Load() > 0 }, 3*time.Second, time.Millisecond)
				}()
				persisted, ok := im.GetIndexJob(buildID)
				require.True(t, ok)
				if scenario == "reset" {
					cluster.AssertNumberOfCalls(t, "CreateIndex", 1)
					assert.Equal(t, commonpb.IndexState_InProgress, persisted.IndexState)
					assert.Equal(t, newNode, persisted.NodeID)
					assert.Equal(t, version+1, persisted.IndexVersion)
				} else {
					cluster.AssertNumberOfCalls(t, "CreateIndex", 0)
					assert.Equal(t, commonpb.IndexState_Retry, persisted.IndexState)
					assert.Equal(t, oldNode, persisted.NodeID)
					assert.Equal(t, version, persisted.IndexVersion)
				}
			})
		}
	}
}
