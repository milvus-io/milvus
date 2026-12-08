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

package datacoord

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const readinessCollID int64 = 100

// readinessVectorSchema has a vector field only (no text / JSON-key
// requirement, so the stats term is exempted and the index term can be
// exercised in isolation).
func readinessVectorSchema() *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Name: "readiness_vector",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 1, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 2, Name: "vec", DataType: schemapb.DataType_FloatVector},
		},
	}
}

// readinessStatsSchema has a text field (enable_match) and a JSON field, so the
// stats term is active, with no vector field (index term exempt unless an index
// is explicitly added).
func readinessStatsSchema() *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Name: "readiness_stats",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 1, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID: 2, Name: "title", DataType: schemapb.DataType_VarChar,
				TypeParams: []*commonpb.KeyValuePair{{Key: "enable_match", Value: "true"}},
			},
			{FieldID: 3, Name: "meta", DataType: schemapb.DataType_JSON},
		},
	}
}

// readinessExternalSchema marks a scalar field with ExternalField so the
// collection is treated as external (sort term exempt; JSON-key stats only
// buildable on V3 manifest segments).
func readinessExternalSchema() *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Name: "readiness_external",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 1, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true, ExternalField: "pk"},
			{FieldID: 2, Name: "meta", DataType: schemapb.DataType_JSON, ExternalField: "meta"},
		},
	}
}

// newReadinessIndexMeta builds an indexMeta over the given per-field indexes and
// per-segment index states. Field indexes carry the given fieldID keyed by
// IndexID; segment indexes are keyed by SegmentID.
func newReadinessIndexMeta(collectionID int64, fieldIndexes map[int64]*model.Index, segIndexes map[int64][]*model.SegmentIndex) *index.IndexMeta {
	im := index.NewSegmentIndexMeta(datacoord.NewCatalog(meta.NewMetaMemoryKV(), ""))
	im.Indexes[collectionID] = fieldIndexes
	for segID, segs := range segIndexes {
		mm := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
		for _, s := range segs {
			mm.Insert(s.IndexID, s)
		}
		im.SegmentIndexes.Insert(segID, mm)
	}
	return im
}

// readinessMeta builds a meta whose collection cache holds the given collection
// and whose index catalog is the given index meta.
func readinessMeta(coll *meta.CollectionInfo, im *index.IndexMeta) *meta.Meta {
	mt := meta.NewEmptyTestMeta()
	mt.IndexCatalog = im
	mt.AddCollection(coll)
	return mt
}

func readinessCollection(id int64, schema *schemapb.CollectionSchema) *meta.CollectionInfo {
	return &meta.CollectionInfo{ID: id, Schema: schema}
}

func readyFlushedSegment(id int64) *meta.SegmentInfo {
	return &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:           id,
			CollectionID: readinessCollID,
			NumOfRows:    42,
			State:        commonpb.SegmentState_Flushed,
			Binlogs:      []*datapb.FieldBinlog{{FieldID: 2, Binlogs: []*datapb.Binlog{{LogID: 1}}}},
		},
	}
}

func vectorIndex(fieldID int64, indexID int64) *model.Index {
	return &model.Index{
		CollectionID: readinessCollID,
		FieldID:      fieldID,
		IndexID:      indexID,
		IndexName:    "readiness_index",
		IsDeleted:    false,
		CreateTime:   1,
		IndexParams:  []*commonpb.KeyValuePair{{Key: "index_type", Value: "HNSW"}},
		TypeParams:   []*commonpb.KeyValuePair{{Key: "dim", Value: "128"}},
	}
}

func segmentIndex(segID, indexID int64, state commonpb.IndexState) *model.SegmentIndex {
	row := &model.SegmentIndex{
		CollectionID: readinessCollID,
		SegmentID:    segID,
		IndexID:      indexID,
		IndexState:   state,
		IsDeleted:    false,
	}
	if indexID < 0 {
		row.IndexType = "STL_SORT"
		row.IndexFileKeys = []string{"file"}
	}
	return row
}

func TestSegmentReadiness_DataReady(t *testing.T) {
	coll := readinessCollection(readinessCollID, readinessVectorSchema())
	// No index on the collection: isolate the data term.
	r := readinessMeta(coll, newReadinessIndexMeta(readinessCollID, map[int64]*model.Index{}, nil)).PrepareReadiness(coll)
	require.NotNil(t, r)
	empty := readyFlushedSegment(99)
	empty.NumOfRows = 0
	require.False(t, r.DataReady(empty), "zero rows are no output, never a loadable member")

	cases := []struct {
		name    string
		segment *meta.SegmentInfo
		ready   bool
	}{
		{
			name: "growing not ready",
			segment: &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
				ID: 1, CollectionID: readinessCollID, NumOfRows: 42, State: commonpb.SegmentState_Growing, Binlogs: []*datapb.FieldBinlog{{FieldID: 2}},
			}},
			ready: false,
		},
		{
			name: "flushed with binlogs ready",
			segment: &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
				ID: 1, CollectionID: readinessCollID, NumOfRows: 42, State: commonpb.SegmentState_Flushed, Binlogs: []*datapb.FieldBinlog{{FieldID: 2, Binlogs: []*datapb.Binlog{{LogID: 1}}}},
			}},
			ready: true,
		},
		{
			name: "flushing with binlogs ready",
			segment: &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
				ID: 1, CollectionID: readinessCollID, NumOfRows: 42, State: commonpb.SegmentState_Flushing, Binlogs: []*datapb.FieldBinlog{{FieldID: 2, Binlogs: []*datapb.Binlog{{LogID: 1}}}},
			}},
			ready: true,
		},
		{
			name: "flushed with manifest ready",
			segment: &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
				ID: 1, CollectionID: readinessCollID, NumOfRows: 42, State: commonpb.SegmentState_Flushed, ManifestPath: "s3://segments/1/manifest",
			}},
			ready: true,
		},
		{
			name: "flushed with no footprint not ready",
			segment: &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
				ID: 1, CollectionID: readinessCollID, NumOfRows: 42, State: commonpb.SegmentState_Flushed,
			}},
			ready: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.ready, r.DataReady(tc.segment))
		})
	}
}

func TestSegmentReadiness_IndexTerm_NoIndexCollection(t *testing.T) {
	// The behavior fix: on a no-index collection a segment is index-ready as
	// soon as its data is complete, even with no segment-index record (design
	// §5.3 "skipNoIndexCollection=true" semantics).
	coll := readinessCollection(readinessCollID, readinessVectorSchema())
	im := newReadinessIndexMeta(readinessCollID, map[int64]*model.Index{}, nil)
	r := readinessMeta(coll, im).PrepareReadiness(coll)
	require.NotNil(t, r)
	require.False(t, r.HasIndex)

	seg := readyFlushedSegment(1)
	require.True(t, r.IndexReady(seg), "no-index collection must be index-ready without any index")
}

func TestSegmentReadiness_IndexTerm_VectorIndex(t *testing.T) {
	coll := readinessCollection(readinessCollID, readinessVectorSchema())
	const (
		fieldID = int64(2)
		indexID = int64(10)
	)
	im := newReadinessIndexMeta(readinessCollID,
		map[int64]*model.Index{indexID: vectorIndex(fieldID, indexID)},
		nil,
	)
	r := readinessMeta(coll, im).PrepareReadiness(coll)
	require.NotNil(t, r)
	require.True(t, r.HasIndex)

	t.Run("finished index ready", func(t *testing.T) {
		seg := readyFlushedSegment(1)
		im.SegmentIndexes.Insert(seg.GetID(), func() *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex] {
			mm := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
			mm.Insert(indexID, segmentIndex(seg.GetID(), indexID, commonpb.IndexState_Finished))
			return mm
		}())
		require.True(t, r.IndexReady(seg))
	})

	t.Run("unissued index not ready", func(t *testing.T) {
		seg := readyFlushedSegment(2)
		im.SegmentIndexes.Insert(seg.GetID(), func() *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex] {
			mm := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
			mm.Insert(indexID, segmentIndex(seg.GetID(), indexID, commonpb.IndexState_Unissued))
			return mm
		}())
		require.False(t, r.IndexReady(seg))
	})

	t.Run("in-progress index not ready", func(t *testing.T) {
		seg := readyFlushedSegment(3)
		im.SegmentIndexes.Insert(seg.GetID(), func() *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex] {
			mm := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
			mm.Insert(indexID, segmentIndex(seg.GetID(), indexID, commonpb.IndexState_InProgress))
			return mm
		}())
		require.False(t, r.IndexReady(seg))
	})

	t.Run("missing segment index record not ready", func(t *testing.T) {
		seg := readyFlushedSegment(4)
		require.False(t, r.IndexReady(seg))
	})

	t.Run("small sorted leaf exempt", func(t *testing.T) {
		seg := readyFlushedSegment(5)
		seg.NumOfRows = 100
		seg.IsSorted = true
		require.True(t, r.IndexReady(seg), "small sorted leaf below MinSegmentNumRowsToEnableIndex is exempt")

		large := readyFlushedSegment(6)
		large.NumOfRows = 5000
		large.IsSorted = true
		require.False(t, r.IndexReady(large), "large sorted segment is not exempt")
	})
}

// readinessStructVectorField is a struct whose element-nullable vector
// sub-field (FieldID 102) is a vector index target next to a scalar sub-field.
func readinessStructVectorField() *schemapb.StructArrayFieldSchema {
	return &schemapb.StructArrayFieldSchema{FieldID: 101, Name: "items", Fields: []*schemapb.FieldSchema{
		{FieldID: 102, Name: "items[vec]", DataType: schemapb.DataType_ArrayOfVector, ElementType: schemapb.DataType_FloatVector, ElementNullable: true},
		{FieldID: 103, Name: "items[ints]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64},
	}}
}

func readinessSegmentIndexes(segID int64, states map[int64]commonpb.IndexState) *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex] {
	mm := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
	for indexID, state := range states {
		mm.Insert(indexID, segmentIndex(segID, indexID, state))
	}
	return mm
}

// TestSegmentReadiness_IndexTerm_StructVectorSubField: the index term waits on
// struct vector sub-field indexes as well as top-level vector indexes, the same
// target set as FilterInIndexedSegments. Runs with forceAllIndexReady pinned
// off so the vector-only target set is exercised in isolation; with it on the
// same index-carrying vector fields repeat in TargetFieldIDs and scalar-indexed
// fields join the set (see TestSegmentReadiness_IndexTerm_DVForceAllIndexReady).
func TestSegmentReadiness_IndexTerm_StructVectorSubField(t *testing.T) {
	Params.Save(Params.DataCoordCfg.DVForceAllIndexReady.Key, "false")
	defer Params.Reset(Params.DataCoordCfg.DVForceAllIndexReady.Key)

	const (
		topVecFieldID = int64(2)
		subVecFieldID = int64(102)
		topVecIndexID = int64(10)
		subVecIndexID = int64(11)
	)
	coll := readinessCollection(readinessCollID, &schemapb.CollectionSchema{
		Name: "readiness_struct_vector",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 1, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: topVecFieldID, Name: "vec", DataType: schemapb.DataType_FloatVector},
		},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{readinessStructVectorField()},
	})
	im := newReadinessIndexMeta(readinessCollID,
		map[int64]*model.Index{
			topVecIndexID: vectorIndex(topVecFieldID, topVecIndexID),
			subVecIndexID: vectorIndex(subVecFieldID, subVecIndexID),
		},
		nil,
	)
	r := readinessMeta(coll, im).PrepareReadiness(coll)
	require.NotNil(t, r)
	require.True(t, r.HasIndex)
	require.ElementsMatch(t, []int64{topVecFieldID, subVecFieldID}, r.TargetFieldIDs)

	for _, state := range []commonpb.IndexState{commonpb.IndexState_Unissued, commonpb.IndexState_InProgress, commonpb.IndexState_Failed} {
		t.Run("sub-field index "+state.String()+" not ready", func(t *testing.T) {
			seg := readyFlushedSegment(int64(10 + state))
			im.SegmentIndexes.Insert(seg.GetID(), readinessSegmentIndexes(seg.GetID(), map[int64]commonpb.IndexState{
				topVecIndexID: commonpb.IndexState_Finished,
				subVecIndexID: state,
			}))
			require.False(t, r.IndexReady(seg), "a finished top-level index must not cover an unfinished sub-field index")
		})
	}

	t.Run("sub-field segment index missing not ready", func(t *testing.T) {
		seg := readyFlushedSegment(1)
		im.SegmentIndexes.Insert(seg.GetID(), readinessSegmentIndexes(seg.GetID(), map[int64]commonpb.IndexState{
			topVecIndexID: commonpb.IndexState_Finished,
		}))
		require.False(t, r.IndexReady(seg))
	})

	t.Run("top-level index unfinished not ready", func(t *testing.T) {
		seg := readyFlushedSegment(2)
		im.SegmentIndexes.Insert(seg.GetID(), readinessSegmentIndexes(seg.GetID(), map[int64]commonpb.IndexState{
			topVecIndexID: commonpb.IndexState_InProgress,
			subVecIndexID: commonpb.IndexState_Finished,
		}))
		require.False(t, r.IndexReady(seg))
	})

	t.Run("all vector indexes finished ready", func(t *testing.T) {
		seg := readyFlushedSegment(3)
		im.SegmentIndexes.Insert(seg.GetID(), readinessSegmentIndexes(seg.GetID(), map[int64]commonpb.IndexState{
			topVecIndexID: commonpb.IndexState_Finished,
			subVecIndexID: commonpb.IndexState_Finished,
		}))
		require.True(t, r.IndexReady(seg))
	})

	t.Run("sub-field without index never ready", func(t *testing.T) {
		// Like FilterInIndexedSegments: a vector field without an index makes
		// the target set unsatisfiable (load rejects such a collection too).
		topOnly := newReadinessIndexMeta(readinessCollID,
			map[int64]*model.Index{topVecIndexID: vectorIndex(topVecFieldID, topVecIndexID)},
			nil,
		)
		r := readinessMeta(coll, topOnly).PrepareReadiness(coll)
		require.ElementsMatch(t, []int64{topVecFieldID, subVecFieldID}, r.TargetFieldIDs)
		seg := readyFlushedSegment(4)
		topOnly.SegmentIndexes.Insert(seg.GetID(), readinessSegmentIndexes(seg.GetID(), map[int64]commonpb.IndexState{
			topVecIndexID: commonpb.IndexState_Finished,
		}))
		require.False(t, r.IndexReady(seg))
	})
}

// TestSegmentReadiness_IndexTerm_StructVectorSubFieldOnly: a collection whose
// only vector is a struct vector sub-field takes the normal vector path, not
// the pure-scalar degradation, so an unfinished scalar index does not block it.
// This scenario is forceAllIndexReady=false behavior, pinned explicitly here:
// with forceAllIndexReady=true (the default) the scalar index becomes a
// readiness target instead, so the expectation differs.
func TestSegmentReadiness_IndexTerm_StructVectorSubFieldOnly(t *testing.T) {
	Params.Save(Params.DataCoordCfg.DVForceAllIndexReady.Key, "false")
	defer Params.Reset(Params.DataCoordCfg.DVForceAllIndexReady.Key)

	const (
		scalarFieldID = int64(2)
		subVecFieldID = int64(102)
		scalarIndexID = int64(10)
		subVecIndexID = int64(11)
	)
	coll := readinessCollection(readinessCollID, &schemapb.CollectionSchema{
		Name: "readiness_struct_vector_only",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 1, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: scalarFieldID, Name: "title", DataType: schemapb.DataType_VarChar},
		},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{readinessStructVectorField()},
	})
	im := newReadinessIndexMeta(readinessCollID,
		map[int64]*model.Index{
			scalarIndexID: {CollectionID: readinessCollID, FieldID: scalarFieldID, IndexID: scalarIndexID, IndexName: "scalar_index"},
			subVecIndexID: vectorIndex(subVecFieldID, subVecIndexID),
		},
		nil,
	)
	r := readinessMeta(coll, im).PrepareReadiness(coll)
	require.NotNil(t, r)
	require.True(t, r.HasIndex)
	require.Equal(t, []int64{subVecFieldID}, r.TargetFieldIDs)

	t.Run("sub-field index unissued not ready", func(t *testing.T) {
		seg := readyFlushedSegment(1)
		im.SegmentIndexes.Insert(seg.GetID(), readinessSegmentIndexes(seg.GetID(), map[int64]commonpb.IndexState{
			scalarIndexID: commonpb.IndexState_Finished,
			subVecIndexID: commonpb.IndexState_Unissued,
		}))
		require.False(t, r.IndexReady(seg))
	})

	t.Run("sub-field index finished ready", func(t *testing.T) {
		seg := readyFlushedSegment(2)
		im.SegmentIndexes.Insert(seg.GetID(), readinessSegmentIndexes(seg.GetID(), map[int64]commonpb.IndexState{
			scalarIndexID: commonpb.IndexState_Unissued,
			subVecIndexID: commonpb.IndexState_Finished,
		}))
		require.True(t, r.IndexReady(seg))
	})
}

func TestSegmentReadiness_IndexTerm_PureScalarDegradation(t *testing.T) {
	// Pure-scalar collection: no vector field, so targetFieldIDs would be empty
	// and the term vacuously satisfied; the predicate must degrade to "every
	// scalar index Finished" instead (design §5.3, O3).
	coll := readinessCollection(readinessCollID, &schemapb.CollectionSchema{
		Name: "readiness_scalar",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 1, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 2, Name: "title", DataType: schemapb.DataType_VarChar},
		},
	})
	const (
		fieldID = int64(2)
		indexID = int64(10)
	)
	im := newReadinessIndexMeta(readinessCollID,
		map[int64]*model.Index{indexID: {CollectionID: readinessCollID, FieldID: fieldID, IndexID: indexID, IndexName: "scalar_index"}},
		nil,
	)
	r := readinessMeta(coll, im).PrepareReadiness(coll)
	require.NotNil(t, r)
	require.True(t, r.HasIndex)
	require.Equal(t, []int64{fieldID}, r.TargetFieldIDs)

	t.Run("scalar index finished ready", func(t *testing.T) {
		seg := readyFlushedSegment(1)
		mm := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
		mm.Insert(indexID, segmentIndex(seg.GetID(), indexID, commonpb.IndexState_Finished))
		im.SegmentIndexes.Insert(seg.GetID(), mm)
		require.True(t, r.IndexReady(seg))
	})

	t.Run("scalar index unissued not ready", func(t *testing.T) {
		seg := readyFlushedSegment(2)
		mm := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
		mm.Insert(indexID, segmentIndex(seg.GetID(), indexID, commonpb.IndexState_Unissued))
		im.SegmentIndexes.Insert(seg.GetID(), mm)
		require.False(t, r.IndexReady(seg))
	})
}

func TestSegmentReadiness_IndexTerm_DVForceAllIndexReady(t *testing.T) {
	Params.Save(Params.DataCoordCfg.DVForceAllIndexReady.Key, "true")
	defer Params.Reset(Params.DataCoordCfg.DVForceAllIndexReady.Key)

	coll := readinessCollection(readinessCollID, &schemapb.CollectionSchema{
		Name: "readiness_dv",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 1, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 2, Name: "vec", DataType: schemapb.DataType_FloatVector},
			{FieldID: 3, Name: "scalar", DataType: schemapb.DataType_VarChar},
		},
	})
	const (
		vecFieldID    = int64(2)
		scalarFieldID = int64(3)
		vecIndexID    = int64(10)
		scalarIndexID = int64(11)
	)
	im := newReadinessIndexMeta(readinessCollID,
		map[int64]*model.Index{
			vecIndexID:    vectorIndex(vecFieldID, vecIndexID),
			scalarIndexID: {CollectionID: readinessCollID, FieldID: scalarFieldID, IndexID: scalarIndexID, IndexName: "scalar_index"},
		},
		nil,
	)
	r := readinessMeta(coll, im).PrepareReadiness(coll)
	require.NotNil(t, r)
	require.Contains(t, r.TargetFieldIDs, vecFieldID)
	require.Contains(t, r.TargetFieldIDs, scalarFieldID)

	t.Run("vector only finished not ready", func(t *testing.T) {
		seg := readyFlushedSegment(1)
		mm := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
		mm.Insert(vecIndexID, segmentIndex(seg.GetID(), vecIndexID, commonpb.IndexState_Finished))
		im.SegmentIndexes.Insert(seg.GetID(), mm)
		require.False(t, r.IndexReady(seg), "scalar-indexed field must also be finished when DVForceAllIndexReady")
	})

	t.Run("all indexes finished ready", func(t *testing.T) {
		seg := readyFlushedSegment(2)
		mm := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
		mm.Insert(vecIndexID, segmentIndex(seg.GetID(), vecIndexID, commonpb.IndexState_Finished))
		mm.Insert(scalarIndexID, segmentIndex(seg.GetID(), scalarIndexID, commonpb.IndexState_Finished))
		im.SegmentIndexes.Insert(seg.GetID(), mm)
		require.True(t, r.IndexReady(seg))
	})
}

func TestJSONFlatPreparedReadinessWaitsForSchema(t *testing.T) {
	Params.Save(Params.DataCoordCfg.DVForceAllIndexReady.Key, "true")
	defer Params.Reset(Params.DataCoordCfg.DVForceAllIndexReady.Key)
	for _, fieldType := range []schemapb.DataType{schemapb.DataType_Int64, schemapb.DataType_JSON} {
		t.Run(fieldType.String(), func(t *testing.T) {
			coll := readinessCollection(readinessCollID, readinessVectorSchema())
			coll.Schema.Fields = append(coll.Schema.Fields, &schemapb.FieldSchema{FieldID: 3, Name: "candidate", DataType: fieldType})
			im := newReadinessIndexMeta(readinessCollID, map[int64]*model.Index{
				10: vectorIndex(2, 10),
				11: {
					CollectionID: readinessCollID, FieldID: 3, IndexID: 11,
					IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "INVERTED"}, {Key: common.JSONCastTypeKey, Value: "JSON"}},
				},
			}, map[int64][]*model.SegmentIndex{1: {segmentIndex(1, 10, commonpb.IndexState_Finished)}})
			mt := readinessMeta(coll, im)
			var cachedSchema *schemapb.CollectionSchema
			im.SetCollectionSchemaGetter(func(int64) *schemapb.CollectionSchema { return cachedSchema })
			r := mt.PrepareReadiness(coll)
			seg := readyFlushedSegment(1)
			require.False(t, r.IndexReady(seg))
			cachedSchema = coll.Schema
			// Reuse the prepared predicate: a warm cache must not silently drop
			// a physical index that could not be classified during preparation.
			require.Equal(t, fieldType == schemapb.DataType_JSON, r.IndexReady(seg))
			if fieldType == schemapb.DataType_Int64 {
				states, _ := im.SegmentIndexes.Get(seg.GetID())
				states.Insert(11, segmentIndex(seg.GetID(), 11, commonpb.IndexState_Finished))
				require.True(t, r.IndexReady(seg))
			}
		})
	}
}

func TestSegmentReadiness_PKLookupTerm(t *testing.T) {
	// EnableSortCompaction defaults to true; keep EnableCompaction at its
	// default true so enableSortCompaction() is true. The default PK-ready
	// policy (auto) resolves pk_indexed-preferred: sortCompaction.enable=true
	// -> either (decision 2026-12-03).
	coll := readinessCollection(readinessCollID, readinessVectorSchema())
	im := newReadinessIndexMeta(readinessCollID, map[int64]*model.Index{}, nil)
	r := readinessMeta(coll, im).PrepareReadiness(coll)
	require.NotNil(t, r)
	require.True(t, r.RequireSorted)

	seg := readyFlushedSegment(1)
	require.False(t, r.PKLookupReady(seg), "unsorted segment without an artifact is not PK-lookup-ready under the default policy")

	seg.IsSorted = true
	require.True(t, r.PKLookupReady(seg))
	seg.IsSorted = false
	seg.IsSortedByNamespace = true
	require.True(t, r.PKLookupReady(seg), "IsSortedByNamespace satisfies the sorted branch")
	seg.IsSortedByNamespace = false

	// PKLookupReady reads the pk_indexed fact from segment index meta: the
	// system PK lookup index row with IndexID = -(pkFieldID) (design R1/R2).
	// readinessVectorSchema has the PK at field 1, so the system row is -1.
	// pkIndexedMeta injects rows for segID: the system row at the given state
	// plus optional positive-ID user rows.
	pkFieldID := int64(1)
	systemPKIndex := -pkFieldID
	userPKIndex := int64(100)
	pkIndexedMeta := func(segID int64, state commonpb.IndexState, extra ...int64) *index.IndexMeta {
		rows := []*model.SegmentIndex{segmentIndex(segID, systemPKIndex, state)}
		for _, uid := range extra {
			rows = append(rows, segmentIndex(segID, uid, commonpb.IndexState_Finished))
		}
		return newReadinessIndexMeta(readinessCollID, map[int64]*model.Index{}, map[int64][]*model.SegmentIndex{segID: rows})
	}

	t.Run("auto policy resolves pk_indexed-preferred", func(t *testing.T) {
		ra := readinessMeta(coll, pkIndexedMeta(seg.GetID(), commonpb.IndexState_Finished)).PrepareReadiness(coll)
		require.True(t, ra.RequireSorted)
		require.True(t, ra.PKLookupReady(seg), "auto resolves to either: a persisted pk_indexed artifact satisfies the access path")

		notPersisted := readinessMeta(coll, pkIndexedMeta(seg.GetID(), commonpb.IndexState_InProgress)).PrepareReadiness(coll)
		require.False(t, notPersisted.PKLookupReady(seg), "pk_indexed without a persisted artifact is not ready under either")
	})

	t.Run("sorted policy rejects pk_indexed", func(t *testing.T) {
		Params.Save(Params.DataCoordCfg.SegmentPKReadyPolicy.Key, "sorted")
		defer Params.Reset(Params.DataCoordCfg.SegmentPKReadyPolicy.Key)
		rs := readinessMeta(coll, pkIndexedMeta(seg.GetID(), commonpb.IndexState_Finished)).PrepareReadiness(coll)
		require.True(t, rs.RequireSorted)
		require.False(t, rs.PKLookupReady(seg), "strict sorted: only physical PK order satisfies the access path")

		sorted := seg.Clone()
		sorted.IsSorted = true
		require.True(t, rs.PKLookupReady(sorted), "a sorted segment is ready even when it also carries a pk_indexed artifact")
	})

	t.Run("either policy accepts pk_indexed or sorted", func(t *testing.T) {
		Params.Save(Params.DataCoordCfg.SegmentPKReadyPolicy.Key, "either")
		defer Params.Reset(Params.DataCoordCfg.SegmentPKReadyPolicy.Key)

		notPersisted := readinessMeta(coll, pkIndexedMeta(seg.GetID(), commonpb.IndexState_InProgress)).PrepareReadiness(coll)
		require.False(t, notPersisted.PKLookupReady(seg), "pk_indexed but the artifact is not yet persisted (row not Finished)")

		persisted := readinessMeta(coll, pkIndexedMeta(seg.GetID(), commonpb.IndexState_Finished)).PrepareReadiness(coll)
		require.True(t, persisted.PKLookupReady(seg), "persisted pk_indexed artifact satisfies the access path")

		sorted := seg.Clone()
		sorted.IsSorted = true
		require.True(t, notPersisted.PKLookupReady(sorted), "data_sorted satisfies the access path under either")
	})

	t.Run("either policy grants nothing without a Finished system row", func(t *testing.T) {
		Params.Save(Params.DataCoordCfg.SegmentPKReadyPolicy.Key, "either")
		defer Params.Reset(Params.DataCoordCfg.SegmentPKReadyPolicy.Key)

		noRow := readinessMeta(coll, im).PrepareReadiness(coll)
		require.False(t, noRow.PKLookupReady(seg), "no system PK index row: the pk_indexed branch must not fall back")

		// A Finished positive-ID user index on the PK field is not the system
		// PK lookup index (design: negative IndexID -(pkFieldID) is the system
		// identity) and must not earn the exemption.
		userOnly := readinessMeta(coll, pkIndexedMeta(seg.GetID(), commonpb.IndexState_InProgress, userPKIndex)).PrepareReadiness(coll)
		require.False(t, userOnly.PKLookupReady(seg), "a user index on the PK field never satisfies pk_indexed")
	})

	t.Run("pk_indexed policy requires the artifact", func(t *testing.T) {
		Params.Save(Params.DataCoordCfg.SegmentPKReadyPolicy.Key, "pk_indexed")
		defer Params.Reset(Params.DataCoordCfg.SegmentPKReadyPolicy.Key)
		rp := readinessMeta(coll, im).PrepareReadiness(coll)
		require.True(t, rp.RequireSorted)

		sortedOnly := seg.Clone()
		sortedOnly.IsSorted = true
		require.False(t, rp.PKLookupReady(sortedOnly), "strict pk_indexed: a data_sorted segment without the artifact is not ready")

		notPersisted := readinessMeta(coll, pkIndexedMeta(seg.GetID(), commonpb.IndexState_InProgress)).PrepareReadiness(coll)
		require.False(t, notPersisted.PKLookupReady(seg), "pk_indexed but the artifact is not yet persisted")

		persisted := readinessMeta(coll, pkIndexedMeta(seg.GetID(), commonpb.IndexState_Finished)).PrepareReadiness(coll)
		require.True(t, persisted.PKLookupReady(seg), "persisted artifact satisfies the strict pk_indexed policy")
	})

	t.Run("none policy exempts all", func(t *testing.T) {
		Params.Save(Params.DataCoordCfg.SegmentPKReadyPolicy.Key, "none")
		defer Params.Reset(Params.DataCoordCfg.SegmentPKReadyPolicy.Key)
		rn := readinessMeta(coll, im).PrepareReadiness(coll)
		require.False(t, rn.RequireSorted)
		require.True(t, rn.PKLookupReady(readyFlushedSegment(2)))
	})

	t.Run("sort compaction disabled falls back to none", func(t *testing.T) {
		Params.Save(Params.DataCoordCfg.EnableSortCompaction.Key, "false")
		defer Params.Reset(Params.DataCoordCfg.EnableSortCompaction.Key)
		r2 := readinessMeta(coll, im).PrepareReadiness(coll)
		require.False(t, r2.RequireSorted)
		require.True(t, r2.PKLookupReady(readyFlushedSegment(2)))
	})

	t.Run("unknown policy degrades to the legacy fallback", func(t *testing.T) {
		Params.Save(Params.DataCoordCfg.SegmentPKReadyPolicy.Key, "typo")
		defer Params.Reset(Params.DataCoordCfg.SegmentPKReadyPolicy.Key)
		ru := readinessMeta(coll, pkIndexedMeta(seg.GetID(), commonpb.IndexState_Finished)).PrepareReadiness(coll)
		require.True(t, ru.RequireSorted)
		require.False(t, ru.PKLookupReady(seg), "a typo never over-permits readiness: unknown resolves to the legacy sorted policy, not either")

		sorted := seg.Clone()
		sorted.IsSorted = true
		require.True(t, ru.PKLookupReady(sorted), "a sorted segment is ready under the legacy fallback")
	})

	t.Run("external collection exempts", func(t *testing.T) {
		ext := readinessCollection(readinessCollID+1, readinessExternalSchema())
		require.True(t, ext.IsExternal())
		r2 := readinessMeta(ext, im).PrepareReadiness(ext)
		require.False(t, r2.RequireSorted)
		require.True(t, r2.PKLookupReady(readyFlushedSegment(3)))
	})
}

func TestSegmentReadiness_StatsTerm(t *testing.T) {
	// No vector field and no index on the collection: index and sort terms are
	// isolated; disable sort compaction so the sorted flag only gates the stats
	// needDo* predicates.
	Params.Save(Params.DataCoordCfg.EnableSortCompaction.Key, "false")
	defer Params.Reset(Params.DataCoordCfg.EnableSortCompaction.Key)

	coll := readinessCollection(readinessCollID, readinessStatsSchema())
	im := newReadinessIndexMeta(readinessCollID, map[int64]*model.Index{}, nil)
	r := readinessMeta(coll, im).PrepareReadiness(coll)
	require.NotNil(t, r)
	require.True(t, r.RequireTextStats)
	require.True(t, r.RequireJSONKeyStats)

	// Segments are marked sorted so the text/JSON-key needDo* predicates
	// actually evaluate the stats-presence branch.
	seg := readyFlushedSegment(1)
	seg.IsSorted = true

	t.Run("no stats written not ready", func(t *testing.T) {
		require.False(t, r.StatsReady(seg))
	})
	t.Run("unsorted still requires artifacts with sorting disabled", func(t *testing.T) {
		unsorted := seg.Clone()
		unsorted.IsSorted = false
		require.False(t, meta.NeedDoTextIndex(unsorted, []int64{2}, false), "scheduling eligibility alone says nothing about artifact readiness")
		require.False(t, r.Ready(unsorted))
		unsorted.TextStatsLogs = map[int64]*datapb.TextIndexStats{2: {}}
		require.False(t, r.Ready(unsorted), "JSON-key artifacts are still missing")
		unsorted.JsonKeyStats = map[int64]*datapb.JsonKeyStats{3: {JsonKeyStatsDataFormat: common.JSONStatsDataFormatVersion}}
		require.True(t, r.Ready(unsorted))
	})

	t.Run("text stats only not ready", func(t *testing.T) {
		withText := seg.Clone()
		withText.TextStatsLogs = map[int64]*datapb.TextIndexStats{2: {}}
		require.False(t, r.StatsReady(withText), "JSON-key stats still pending")
	})

	t.Run("both stats written ready", func(t *testing.T) {
		withStats := seg.Clone()
		withStats.TextStatsLogs = map[int64]*datapb.TextIndexStats{2: {}}
		withStats.JsonKeyStats = map[int64]*datapb.JsonKeyStats{3: {JsonKeyStatsDataFormat: common.JSONStatsDataFormatVersion}}
		require.True(t, r.StatsReady(withStats))
	})

	t.Run("stale json key format not ready", func(t *testing.T) {
		withStats := seg.Clone()
		withStats.TextStatsLogs = map[int64]*datapb.TextIndexStats{2: {}}
		withStats.JsonKeyStats = map[int64]*datapb.JsonKeyStats{3: {JsonKeyStatsDataFormat: common.JSONStatsDataFormatVersion - 1}}
		require.False(t, r.StatsReady(withStats), "an outdated JSON-key stats format must be rebuilt")
	})

	t.Run("external v2 segment json exempt", func(t *testing.T) {
		ext := readinessCollection(readinessCollID+1, readinessExternalSchema())
		r2 := readinessMeta(ext, im).PrepareReadiness(ext)
		require.True(t, r2.RequireJSONKeyStats)
		v2 := readyFlushedSegment(4)
		v2.StorageVersion = storage.StorageV1
		require.True(t, r2.StatsReady(v2), "external V2 segment can never build JSON-key stats and is exempt")
	})

	t.Run("no-raw-data external collection requires text and json stats until frozen", func(t *testing.T) {
		schema := readinessStatsSchema()
		schema.ExternalSource = "s3://bucket/prefix/"
		schema.ExternalSpec = `{"format":"parquet"}`
		schema.Properties = []*commonpb.KeyValuePair{
			{Key: common.ExternalCollectionNoRawDataModeKey, Value: "true"},
		}
		for _, field := range schema.Fields {
			field.ExternalField = field.Name
		}
		noRaw := readinessCollection(readinessCollID+2, schema)
		rNoRaw := readinessMeta(noRaw, im).PrepareReadiness(noRaw)
		require.True(t, rNoRaw.RequireTextStats)
		require.True(t, rNoRaw.RequireJSONKeyStats)
		v3 := readyFlushedSegment(5)
		v3.StorageVersion = storage.StorageV3
		v3.ManifestPath = "manifest.json"
		require.False(t, rNoRaw.StatsReady(v3))
		withText := v3.Clone()
		withText.TextStatsLogs = map[int64]*datapb.TextIndexStats{2: {}}
		require.False(t, rNoRaw.StatsReady(withText))
		withBoth := withText.Clone()
		withBoth.JsonKeyStats = map[int64]*datapb.JsonKeyStats{
			3: {JsonKeyStatsDataFormat: common.JSONStatsDataFormatVersion},
		}
		require.True(t, rNoRaw.StatsReady(withBoth))

		frozenSchema := proto.Clone(schema).(*schemapb.CollectionSchema)
		frozenSchema.Properties = append(frozenSchema.Properties, &commonpb.KeyValuePair{
			Key: common.ExternalCollectionNoRawDataFrozenKey, Value: "true",
		})
		frozen := readinessCollection(readinessCollID+3, frozenSchema)
		rFrozen := readinessMeta(frozen, im).PrepareReadiness(frozen)
		require.False(t, rFrozen.RequireJSONKeyStats)
	})
}

func TestSegmentReadiness_SchemaTerm(t *testing.T) {
	coll := readinessCollection(readinessCollID, readinessVectorSchema())
	coll.Schema.Version = 5
	im := newReadinessIndexMeta(readinessCollID, map[int64]*model.Index{}, nil)
	r := readinessMeta(coll, im).PrepareReadiness(coll)
	require.NotNil(t, r)
	require.Equal(t, int32(5), r.SchemaVersion)

	seg := readyFlushedSegment(1)
	require.False(t, r.SchemaReady(seg), "segment behind the collection schema version is not ready")

	seg.SchemaVersion = 5
	require.True(t, r.SchemaReady(seg))

	seg.SchemaVersion = 6
	require.True(t, r.SchemaReady(seg), "ahead-of-collection schema version is ready")
}

func TestSegmentReadiness_Ready(t *testing.T) {
	coll := readinessCollection(readinessCollID, readinessVectorSchema())
	const (
		fieldID = int64(2)
		indexID = int64(10)
	)
	im := newReadinessIndexMeta(readinessCollID, map[int64]*model.Index{indexID: vectorIndex(fieldID, indexID)}, nil)
	r := readinessMeta(coll, im).PrepareReadiness(coll)

	seg := readyFlushedSegment(1)
	seg.NumOfRows = 4096
	seg.IsSorted = true
	mm := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
	mm.Insert(indexID, segmentIndex(seg.GetID(), indexID, commonpb.IndexState_Finished))
	im.SegmentIndexes.Insert(seg.GetID(), mm)

	require.True(t, r.Ready(seg), "all terms satisfied")
	require.True(t, r.Predicate()(seg), "Predicate() must agree with Ready()")

	t.Run("nil segment never ready", func(t *testing.T) {
		require.False(t, r.Ready(nil))
	})

	t.Run("still invisible is ready", func(t *testing.T) {
		// Members stay IsInvisible=true through STAGED→READY; readiness must
		// not gate on visibility.
		seg.IsInvisible = true
		require.True(t, r.Ready(seg))
	})

	t.Run("index regression makes it not ready", func(t *testing.T) {
		mm := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
		mm.Insert(indexID, segmentIndex(seg.GetID(), indexID, commonpb.IndexState_Unissued))
		im.SegmentIndexes.Insert(seg.GetID(), mm)
		seg.IsInvisible = true
		require.False(t, r.Ready(seg))
	})
}

func TestPrepareReadiness_NilCollection(t *testing.T) {
	mt := meta.NewEmptyTestMeta()
	require.Nil(t, mt.PrepareReadiness(nil))
	require.Nil(t, mt.PrepareReadiness(&meta.CollectionInfo{ID: 1}))
}
