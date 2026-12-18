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
