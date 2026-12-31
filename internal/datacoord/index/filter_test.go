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
	"strconv"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestFilterInIndexedSegmentsAddedVector(t *testing.T) {
	paramtable.Init()
	for _, forceAll := range []bool{false, true} {
		t.Run("forceAll="+strconv.FormatBool(forceAll), func(t *testing.T) {
			cfg := &Params.DataCoordCfg.DVForceAllIndexReady
			defer cfg.SwapTempValue(cfg.SwapTempValue(strconv.FormatBool(forceAll)))

			schema := &schemapb.CollectionSchema{Version: 1, Fields: []*schemapb.FieldSchema{
				{FieldID: 101, Name: "a", DataType: schemapb.DataType_FloatVector},
				{FieldID: 102, Name: "b", DataType: schemapb.DataType_FloatVector, Nullable: true},
			}}
			handler := meta.NewNMockHandler(t)
			handler.EXPECT().GetCollection(mock.Anything, int64(1)).Return(&meta.CollectionInfo{ID: 1, Schema: schema}, nil)
			im := NewSegmentIndexMeta(nil)
			im.SetCollectionSchemaGetter(func(int64) *schemapb.CollectionSchema { return schema })
			old := meta.NewSegmentInfo(&datapb.SegmentInfo{ID: 1, CollectionID: 1, State: commonpb.SegmentState_Flushed})
			current := meta.NewSegmentInfo(&datapb.SegmentInfo{ID: 2, CollectionID: 1, State: commonpb.SegmentState_Flushed, SchemaVersion: 1})
			check := func(want ...*meta.SegmentInfo) {
				t.Helper()
				for _, manual := range []bool{false, true} {
					got := FilterInIndexedSegments(context.Background(), handler, im, manual, old, current)
					require.ElementsMatch(t, want, got, "manual=%v", manual)
				}
			}
			setBuild := func(segmentID, indexID int64, state commonpb.IndexState) {
				im.updateSegmentIndex(&model.SegmentIndex{CollectionID: 1, SegmentID: segmentID, IndexID: indexID, BuildID: segmentID*100 + indexID, IndexState: state})
			}
			// With no definitions at all, both flushed segments are eligible.
			check(old, current)
			im.updateCollectionIndex(&model.Index{CollectionID: 1, FieldID: 101, IndexID: 10})
			setBuild(1, 10, commonpb.IndexState_Finished)
			check(old)
			setBuild(2, 10, commonpb.IndexState_Finished)
			check(old, current)

			// A definition for B immediately makes a missing or unfinished build blocking.
			im.updateCollectionIndex(&model.Index{CollectionID: 1, FieldID: 102, IndexID: 11})
			check()
			setBuild(1, 11, commonpb.IndexState_InProgress)
			setBuild(2, 11, commonpb.IndexState_Finished)
			check(current)
			setBuild(1, 11, commonpb.IndexState_Failed)
			check(current)
			im.updateCollectionIndex(&model.Index{CollectionID: 1, FieldID: 102, IndexID: 11, IsDeleted: true})
			check(old, current)
			im.updateCollectionIndex(&model.Index{CollectionID: 1, FieldID: 102, IndexID: 12})
			check()
		})
	}
}
