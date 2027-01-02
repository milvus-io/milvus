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
	"testing"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func buildBenchIndexMeta(numCollections, segsPerColl int, useSummaries bool) (*IndexMeta, [][]int64, []int64) {
	paramtable.Init()
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector},
		},
	}

	im := &IndexMeta{
		Indexes:        make(map[UniqueID]map[UniqueID]*model.Index, numCollections),
		SegmentIndexes: typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
	}
	im.SetCollectionSchemaGetter(func(UniqueID) *schemapb.CollectionSchema {
		return schema
	})

	var store metacache.MetaStore
	var segProtos []*datapb.SegmentInfo
	if useSummaries {
		store = metacache.NewMetaStore(nil)
		im.summarySource = store
		segProtos = make([]*datapb.SegmentInfo, 0, numCollections*segsPerColl)
	}

	segIDsByColl := make([][]int64, numCollections)
	segID := int64(1)
	buildID := int64(1)
	for c := 0; c < numCollections; c++ {
		collID := int64(c + 1)
		idxID := collID*10 + 1
		im.Indexes[collID] = map[UniqueID]*model.Index{
			idxID: {
				CollectionID: collID,
				FieldID:      101,
				IndexID:      idxID,
				IndexName:    "vec_idx",
			},
		}
		collSegIDs := make([]int64, segsPerColl)
		for s := 0; s < segsPerColl; s++ {
			collSegIDs[s] = segID
			if useSummaries {
				segProtos = append(segProtos, &datapb.SegmentInfo{
					ID:           segID,
					CollectionID: collID,
					State:        commonpb.SegmentState_Flushed,
					IndexSummaries: []*datapb.SegmentIndexSummary{
						{
							IndexId:             idxID,
							BuildId:             buildID,
							HasArtifact:         true,
							VectorEngineVersion: 20,
						},
					},
				})
			} else {
				m := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
				m.Insert(idxID, &model.SegmentIndex{
					SegmentID:           segID,
					CollectionID:        collID,
					IndexID:             idxID,
					BuildID:             buildID,
					IndexState:          commonpb.IndexState_Finished,
					IndexFileKeys:       []string{"f1", "f2"},
					CurrentIndexVersion: 20,
				})
				im.SegmentIndexes.Insert(segID, m)
			}
			segID++
			buildID++
		}
		segIDsByColl[c] = collSegIDs
	}
	if useSummaries {
		store.LoadSegments(segProtos)
	}
	return im, segIDsByColl, []int64{101}
}

func BenchmarkGetIndexedSegments(b *testing.B) {
	b.Run("SummaryMode_100KColls_500KSegs", func(b *testing.B) {
		const numCollections = 100000
		const segsPerColl = 5
		im, segIDsByColl, fieldIDs := buildBenchIndexMeta(numCollections, segsPerColl, true)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			total := 0
			for c := 0; c < numCollections; c++ {
				indexed := im.GetIndexedSegments(int64(c+1), segIDsByColl[c], fieldIDs)
				total += len(indexed)
			}
			if total != numCollections*segsPerColl {
				b.Fatalf("expected %d indexed segments, got %d", numCollections*segsPerColl, total)
			}
		}
	})

	b.Run("TaskMode_100KColls_500KSegs", func(b *testing.B) {
		const numCollections = 100000
		const segsPerColl = 5
		im, segIDsByColl, fieldIDs := buildBenchIndexMeta(numCollections, segsPerColl, false)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			total := 0
			for c := 0; c < numCollections; c++ {
				indexed := im.GetIndexedSegments(int64(c+1), segIDsByColl[c], fieldIDs)
				total += len(indexed)
			}
			if total != numCollections*segsPerColl {
				b.Fatalf("expected %d indexed segments, got %d", numCollections*segsPerColl, total)
			}
		}
	})
}

func buildMultiIndexBenchMeta(
	numSegs int,
	numFields int,
	indexesPerField int,
	missingOne bool,
	addUnrelatedSummary bool,
) (*IndexMeta, int64, []int64, []int64) {
	paramtable.Init()
	const collID int64 = 1
	fields := make([]*schemapb.FieldSchema, 0, numFields+1)
	fields = append(fields, &schemapb.FieldSchema{
		FieldID:      100,
		Name:         "pk",
		DataType:     schemapb.DataType_Int64,
		IsPrimaryKey: true,
	})
	fieldIDs := make([]int64, 0, numFields)
	for f := 0; f < numFields; f++ {
		fid := int64(101 + f)
		fieldIDs = append(fieldIDs, fid)
		dt := schemapb.DataType_VarChar
		if f == 0 && numFields > 1 {
			dt = schemapb.DataType_FloatVector
		}
		fields = append(fields, &schemapb.FieldSchema{
			FieldID:  fid,
			Name:     "f",
			DataType: dt,
		})
	}
	schema := &schemapb.CollectionSchema{Fields: fields}

	im := &IndexMeta{
		Indexes:        make(map[UniqueID]map[UniqueID]*model.Index, 1),
		SegmentIndexes: typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
	}
	im.SetCollectionSchemaGetter(func(UniqueID) *schemapb.CollectionSchema {
		return schema
	})

	totalIndexes := numFields * indexesPerField
	im.Indexes[collID] = make(map[UniqueID]*model.Index, totalIndexes)
	indexIDs := make([]int64, 0, totalIndexes)
	nextIdxID := int64(1000)
	for _, fid := range fieldIDs {
		for k := 0; k < indexesPerField; k++ {
			idxID := nextIdxID
			nextIdxID++
			im.Indexes[collID][idxID] = &model.Index{
				CollectionID: collID,
				FieldID:      fid,
				IndexID:      idxID,
				IndexName:    "idx",
			}
			indexIDs = append(indexIDs, idxID)
		}
	}

	store := metacache.NewMetaStore(nil)
	im.summarySource = store
	segProtos := make([]*datapb.SegmentInfo, 0, numSegs)
	segIDs := make([]int64, 0, numSegs)
	buildID := int64(1)
	for s := 0; s < numSegs; s++ {
		sid := int64(s + 1)
		segIDs = append(segIDs, sid)
		sumLimit := len(indexIDs)
		if missingOne && sumLimit > 0 {
			sumLimit--
		}
		summaries := make([]*datapb.SegmentIndexSummary, 0, sumLimit+1)
		for j := 0; j < sumLimit; j++ {
			summaries = append(summaries, &datapb.SegmentIndexSummary{
				IndexId:     indexIDs[j],
				BuildId:     buildID,
				HasArtifact: true,
			})
			buildID++
		}
		if addUnrelatedSummary {
			summaries = append(summaries, &datapb.SegmentIndexSummary{
				IndexId:     999999,
				BuildId:     buildID,
				HasArtifact: true,
			})
			buildID++
		}
		segProtos = append(segProtos, &datapb.SegmentInfo{
			ID:             sid,
			CollectionID:   collID,
			State:          commonpb.SegmentState_Flushed,
			IndexSummaries: summaries,
		})
	}
	store.LoadSegments(segProtos)
	return im, collID, segIDs, fieldIDs
}

func BenchmarkGetIndexedSegmentsMultiIndex(b *testing.B) {
	const numSegs = 64

	cases := []struct {
		name                string
		numFields           int
		indexesPerField     int
		missingOne          bool
		addUnrelatedSummary bool
		wantCount           int
	}{
		{
			name:            "SameField_4Indexes_AllReady",
			numFields:       1,
			indexesPerField: 4,
			wantCount:       numSegs,
		},
		{
			name:            "SameField_10Indexes_AllReady",
			numFields:       1,
			indexesPerField: 10,
			wantCount:       numSegs,
		},
		{
			name:            "SameField_10Indexes_MissingOne",
			numFields:       1,
			indexesPerField: 10,
			missingOne:      true,
			wantCount:       0,
		},
		{
			name:                "SameField_10Indexes_MissingOneWithExtraSummary",
			numFields:           1,
			indexesPerField:     10,
			missingOne:          true,
			addUnrelatedSummary: true,
			wantCount:           0,
		},
		{
			name:            "SameField_16Indexes_AllReady",
			numFields:       1,
			indexesPerField: 16,
			wantCount:       numSegs,
		},
		{
			name:            "WideTable_16Fields_32Indexes_AllReady",
			numFields:       16,
			indexesPerField: 2,
			wantCount:       numSegs,
		},
		{
			name:            "WideTable_32Fields_64Indexes_AllReady",
			numFields:       32,
			indexesPerField: 2,
			wantCount:       numSegs,
		},
		{
			name:                "WideTable_32Fields_64Indexes_MissingOneWithExtraSummary",
			numFields:           32,
			indexesPerField:     2,
			missingOne:          true,
			addUnrelatedSummary: true,
			wantCount:           0,
		},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			im, collID, segIDs, fieldIDs := buildMultiIndexBenchMeta(
				numSegs, tc.numFields, tc.indexesPerField, tc.missingOne, tc.addUnrelatedSummary,
			)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				got := im.GetIndexedSegments(collID, segIDs, fieldIDs)
				if len(got) != tc.wantCount {
					b.Fatalf("expected %d indexed segments, got %d", tc.wantCount, len(got))
				}
			}
		})
	}
}
