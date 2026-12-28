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

package stats

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/taskresource"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestTaskResource_TextFallback(t *testing.T) {
	paramtable.Init()
	for _, tc := range []struct {
		name                       string
		rows, recorded, wantMemory int64
	}{
		{"dictionary floor", 1_000, 8 << 20, 1 << 30},
		{"large recorded input", 1_000, 768 << 20, 1536 << 20},
		{"unmeasured LOB bodies", 100_000, 8 << 20, 13_107_200_000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mt := taskresource.NewFixtureMeta(false)
			schema := taskresource.FixtureSchema()
			field := typeutil.GetFieldByID(schema, 102)
			field.DataType = schemapb.DataType_Text
			field.TypeParams = []*commonpb.KeyValuePair{{Key: "enable_match", Value: "true"}, {Key: "enable_analyzer", Value: "true"}}
			taskresource.PutFixtureSchema(mt, schema)
			taskresource.UpdateFixtureSegment(mt, func(segment *datapb.SegmentInfo) {
				segment.StorageVersion = storage.StorageV3
				segment.NumOfRows = tc.rows
				segment.ManifestPath = "unread/manifest/1"
				segment.Stats = &datapb.Statistics{
					InsertBinlogSize: tc.recorded,
					LoadResource: &datapb.LoadResourceStatistics{ColumnGroups: []*datapb.ColumnGroupStatistics{
						{GroupId: 0, FieldIds: []int64{102}, MemorySize: tc.recorded},
					}},
				}
			})
			st := newStatsTask(&indexpb.StatsTask{
				CollectionID: 1, SegmentID: 3, TaskID: 7,
				SubJobType: indexpb.StatsSubJob_TextIndexJob,
			}, 1, mt, nil, nil, nil, nil)
			assert.Equal(t, tc.wantMemory, st.GetTaskResource().Memory)
			assert.Equal(t, tc.wantMemory, st.GetTaskResource().Memory) // cached
			_, readBasis := taskresource.StatsInputSizes(mt.Segments.GetSegment(3), schema, st.GetSubJobType())
			assert.Equal(t, tc.recorded, readBasis)
		})
	}
}
