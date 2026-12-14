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

	"github.com/stretchr/testify/assert"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/taskresource"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestTaskResource_TextFallback(t *testing.T) {
	paramtable.Init()
	for _, indexType := range []string{"NGRAM", "INVERTED"} {
		t.Run(indexType, func(t *testing.T) {
			mt, im := fixtureIndexMeta(t, taskresource.NewFixtureMeta(true))
			schema := taskresource.FixtureSchema()
			field := typeutil.GetFieldByID(schema, 102)
			field.DataType = schemapb.DataType_Text
			field.TypeParams = nil
			taskresource.PutFixtureSchema(mt, schema)
			idx := im.Indexes[1][4]
			idx.FieldID = 102
			idx.IndexParams = []*commonpb.KeyValuePair{{Key: "index_type", Value: indexType}}
			taskresource.UpdateFixtureSegment(mt, func(segment *datapb.SegmentInfo) {
				segment.StorageVersion = storage.StorageV3
				segment.NumOfRows = 100_000
				segment.ManifestPath = "unread/manifest/1"
				segment.Stats = &datapb.Statistics{
					InsertBinlogSize: 8 << 20,
					LoadResource: &datapb.LoadResourceStatistics{ColumnGroups: []*datapb.ColumnGroupStatistics{
						{GroupId: 0, FieldIds: []int64{102}, MemorySize: 8 << 20},
					}},
				}
			})
			it := bigFixtureIndexTask(mt, im)
			it.NumRows = 100_000
			// Placement needs cached metadata only; it must not schedule native
			// manifest/footer preparation before applying the TEXT fallback.
			assert.False(t, it.CanCompleteOnCoordinator())
			assert.EqualValues(t, 13_107_200_000, it.GetTaskResource().Memory)
			assert.EqualValues(t, 13_107_200_000, it.GetTaskResource().Memory)
		})
	}
}
