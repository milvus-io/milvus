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

package meta

import (
	"fmt"
	"testing"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func buildBenchMetaWithSegments(numCollections, segsPerColl, numL0 int) *Meta {
	paramtable.Init()
	store := metacache.NewMetaStore(nil)
	totalSegs := numCollections*segsPerColl + numL0
	protos := make([]*datapb.SegmentInfo, 0, totalSegs)
	segID := int64(1)
	for c := 0; c < numCollections; c++ {
		collID := int64(c + 1)
		partID := collID * 10
		channel := fmt.Sprintf("ch-%d", c%32)
		for s := 0; s < segsPerColl; s++ {
			protos = append(protos, &datapb.SegmentInfo{
				ID:             segID,
				CollectionID:   collID,
				PartitionID:    partID,
				InsertChannel:  channel,
				State:          commonpb.SegmentState_Flushed,
				Level:          datapb.SegmentLevel_L1,
				IsSorted:       true,
				StorageVersion: storage.StorageV3,
				NumOfRows:      1000,
			})
			segID++
		}
	}
	for i := 0; i < numL0; i++ {
		collID := int64(i%numCollections + 1)
		protos = append(protos, &datapb.SegmentInfo{
			ID:             segID,
			CollectionID:   collID,
			PartitionID:    collID * 10,
			InsertChannel:  fmt.Sprintf("ch-%d", i%32),
			State:          commonpb.SegmentState_Flushed,
			Level:          datapb.SegmentLevel_L0,
			StorageVersion: storage.StorageV3,
			NumOfRows:      10,
		})
		segID++
	}
	store.LoadSegments(protos)
	segs := NewSegmentsInfo(store)
	segs.RebuildFromStore()
	return &Meta{
		MetaStore: store,
		Segments:  segs,
	}
}

func BenchmarkGetCompactableSegmentGroupByCollection(b *testing.B) {
	b.Run("100KColls_500KSegs_0L0", func(b *testing.B) {
		mt := buildBenchMetaWithSegments(100000, 5, 0)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			got := mt.GetCompactableSegmentGroupByCollection()
			if len(got) > 100000 {
				b.Fatalf("unexpected len %d", len(got))
			}
		}
	})

	b.Run("100KColls_500KSegs_100L0", func(b *testing.B) {
		mt := buildBenchMetaWithSegments(100000, 5, 100)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			got := mt.GetCompactableSegmentGroupByCollection()
			totalL0 := 0
			for _, segs := range got {
				totalL0 += len(segs)
			}
			if totalL0 != 100 {
				b.Fatalf("expected 100 L0 segments, got %d", totalL0)
			}
		}
	})
}
