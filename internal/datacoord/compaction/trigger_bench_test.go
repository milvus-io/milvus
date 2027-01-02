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
	"testing"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type benchVersionManager struct {
	index.IndexEngineVersionManager
	scalarVer int32
}

func (m *benchVersionManager) ResolveScalarIndexVersion() int32 {
	return m.scalarVer
}

func BenchmarkShouldRebuildSegmentIndex(b *testing.B) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().DataCoordCfg.AutoUpgradeSegmentIndex.Key, "false")
	paramtable.Get().Save(paramtable.Get().DataCoordCfg.ForceRebuildSegmentIndex.Key, "false")
	paramtable.Get().Save(paramtable.Get().DataCoordCfg.ForceRebuildScalarSegmentIndex.Key, "false")
	defer func() {
		paramtable.Get().Reset(paramtable.Get().DataCoordCfg.AutoUpgradeSegmentIndex.Key)
		paramtable.Get().Reset(paramtable.Get().DataCoordCfg.ForceRebuildSegmentIndex.Key)
		paramtable.Get().Reset(paramtable.Get().DataCoordCfg.ForceRebuildScalarSegmentIndex.Key)
	}()

	const numCollections = 100000
	const segsPerColl = 5
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector},
		},
	}

	im := &index.IndexMeta{
		Indexes:        make(map[UniqueID]map[UniqueID]*model.Index, numCollections),
		SegmentIndexes: typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
	}
	im.SetCollectionSchemaGetter(func(UniqueID) *schemapb.CollectionSchema {
		return schema
	})

	segments := make([]*meta.SegmentInfo, 0, numCollections*segsPerColl)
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
		for s := 0; s < segsPerColl; s++ {
			m := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
			m.Insert(idxID, &model.SegmentIndex{
				SegmentID:           segID,
				CollectionID:        collID,
				IndexID:             idxID,
				BuildID:             buildID,
				IndexState:          commonpb.IndexState_Finished,
				IndexFileKeys:       []string{"file_a", "file_b", "file_c"},
				LegacyRowDomain:     false,
				CurrentIndexVersion: 20,
			})
			im.SegmentIndexes.Insert(segID, m)
			segments = append(segments, &meta.SegmentInfo{
				SegmentInfo: &datapb.SegmentInfo{
					ID:           segID,
					CollectionID: collID,
					State:        commonpb.SegmentState_Flushed,
				},
			})
			segID++
			buildID++
		}
	}

	b.Run("ScalarVerGE4_100KColls_500KSegs", func(b *testing.B) {
		trigger := &compactionTrigger{
			indexMeta:                 im,
			indexEngineVersionManager: &benchVersionManager{scalarVer: 4},
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			for _, seg := range segments {
				if trigger.ShouldRebuildSegmentIndex(seg) {
					b.Fatal("unexpected rebuild")
				}
			}
		}
	})

	b.Run("ScalarVerLT4_100KColls_500KSegs", func(b *testing.B) {
		trigger := &compactionTrigger{
			indexMeta:                 im,
			indexEngineVersionManager: &benchVersionManager{scalarVer: 3},
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			for _, seg := range segments {
				if trigger.ShouldRebuildSegmentIndex(seg) {
					b.Fatal("unexpected rebuild")
				}
			}
		}
	})
}
