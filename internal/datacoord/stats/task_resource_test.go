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
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/taskresource"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestTaskResource_Stats(t *testing.T) {
	paramtable.Init()
	mt := taskresource.NewFixtureMeta(false)
	st := newStatsTask(&indexpb.StatsTask{CollectionID: 1, SegmentID: 3, TaskID: 7, SubJobType: indexpb.StatsSubJob_TextIndexJob}, 1, mt, nil, nil, nil, nil)
	assert.Equal(t, taskcommon.Resource{CPU: taskresource.StatsCPU(), Memory: 512 << 20}, st.GetTaskResource())
	assert.Equal(t, taskcommon.Resource{CPU: taskresource.StatsCPU(), Memory: 512 << 20}, st.GetTaskResource()) // cached

	orphan := newStatsTask(&indexpb.StatsTask{CollectionID: 1, SegmentID: 999, TaskID: 8}, 1, mt, nil, nil, nil, nil)
	assert.Equal(t, taskresource.Default(), orphan.GetTaskResource())
	assert.Equal(t, taskresource.Default(), orphan.GetTaskResource())
}

func TestTaskResource_JSONDictionaryFloor(t *testing.T) {
	paramtable.Init()
	mt := taskresource.NewFixtureMeta(false)
	schema := taskresource.FixtureSchema()
	for _, id := range []int64{101, 102} {
		field := typeutil.GetFieldByID(schema, id)
		field.DataType = schemapb.DataType_JSON
		field.TypeParams = nil
	}
	taskresource.PutFixtureSchema(mt, schema)
	require.Len(t, taskresource.StatsTargetFields(schema, indexpb.StatsSubJob_JsonKeyIndexJob), 2)
	st := newStatsTask(&indexpb.StatsTask{CollectionID: 1, SegmentID: 3, TaskID: 7, SubJobType: indexpb.StatsSubJob_JsonKeyIndexJob}, 1, mt, nil, nil, nil, nil)
	assert.Equal(t, taskcommon.Resource{CPU: taskresource.StatsCPU(), Memory: 512 << 20}, st.GetTaskResource())
}

func TestTaskResource_SortDictionary(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	key := params.CommonCfg.EnabledJSONKeyStats.Key
	defer params.Reset(key)
	require.NoError(t, params.Save(key, "true"))
	for _, tc := range []struct {
		name       string
		size, want int64
		isJSON     bool
	}{
		{"text small", 100, 1024, false},
		{"text large", 768, 1536, false},
		{"JSON small", 400, 1024, true},
		{"JSON large", 768, 1536, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mt := taskresource.NewFixtureMeta(false)
			schema := taskresource.FixtureSchema()
			field := typeutil.GetFieldByID(schema, 102)
			if tc.isJSON {
				field.DataType = schemapb.DataType_JSON
			} else {
				field.TypeParams = append(field.TypeParams,
					&commonpb.KeyValuePair{Key: "enable_match", Value: "true"},
					&commonpb.KeyValuePair{Key: "enable_analyzer", Value: "true"})
			}
			taskresource.PutFixtureSchema(mt, schema)
			taskresource.UpdateFixtureSegment(mt, func(seg *datapb.SegmentInfo) { seg.Stats.InsertBinlogSize = tc.size << 20 })
			st := newStatsTask(&indexpb.StatsTask{CollectionID: 1, SegmentID: 3, TaskID: 7, SubJobType: indexpb.StatsSubJob_Sort}, 1, mt, nil, nil, nil, nil)
			assert.Equal(t, tc.want<<20, st.GetTaskResource().Memory)
		})
	}
}

// TestTaskResource_StatsTargetsFields: a text-match stats task reads only the
// fields with enable_match, so it is priced on those, not on the vector that
// dominates the segment.
func TestTaskResource_StatsTargetsFields(t *testing.T) {
	paramtable.Init()
	// The whole segment exceeds the dictionary floor, the text column does not.
	mt := taskresource.NewFixtureMeta(true)
	schema := taskresource.FixtureSchema()
	str := typeutil.GetFieldByID(schema, 102)
	str.TypeParams = append(str.TypeParams,
		&commonpb.KeyValuePair{Key: "enable_match", Value: "true"},
		&commonpb.KeyValuePair{Key: "enable_analyzer", Value: "true"})
	taskresource.PutFixtureSchema(mt, schema)

	st := newStatsTask(&indexpb.StatsTask{CollectionID: 1, SegmentID: 3, TaskID: 7, SubJobType: indexpb.StatsSubJob_TextIndexJob}, 1, mt, nil, nil, nil, nil)
	// No binlogs in meta: the varchar's schema bound, max_length plus the
	// Arrow offset, 68 bytes a row. Admission applies the floor afterward.
	assert.EqualValues(t, taskresource.BigFixtureRows*68, taskresource.StatsInputSize(mt.Segments.GetSegment(3), schema, st.GetSubJobType()))
	assert.Equal(t, taskcommon.Resource{CPU: taskresource.StatsCPU(), Memory: 512 << 20}, st.GetTaskResource())
	assert.Equal(t, taskcommon.Resource{CPU: taskresource.StatsCPU(), Memory: 512 << 20}, st.GetTaskResource()) // cached
	assert.Less(t, st.GetTaskResource().Memory, taskresource.Stats(taskresource.BigFixtureRows*(taskresource.SystemFieldsBytesPerRow+8+512+64)).Memory)
}

func TestTaskResource_StatsUnknownText(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	require.NoError(t, params.Save(params.DataCoordCfg.TaskResourceStatsMemoryFactor.Key, "2"))
	require.NoError(t, params.Save(params.DataCoordCfg.TaskResourceMinTaskMemory.Key, "1MB"))
	require.NoError(t, params.Save(params.DataCoordCfg.TaskResourceDefaultCPU.Key, "1"))
	t.Cleanup(func() {
		params.Reset(params.DataCoordCfg.TaskResourceStatsMemoryFactor.Key)
		params.Reset(params.DataCoordCfg.TaskResourceMinTaskMemory.Key)
		params.Reset(params.DataCoordCfg.TaskResourceDefaultCPU.Key)
	})

	for _, tc := range []struct {
		name       string
		recorded   int64
		wantMemory int64
	}{
		// Unknown TEXT uses 1000 rows at 64 KiB before the 2x stats factor.
		// The group's reference bytes must not cap that input estimate.
		{"reference group below fallback", 8 << 20, 512 << 20},
		{"large standalone input", 320 << 20, 512 << 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mt := taskresource.NewFixtureMeta(false)
			schema := taskresource.FixtureSchema()
			field := typeutil.GetFieldByID(schema, 102)
			field.DataType = schemapb.DataType_Text
			field.TypeParams = []*commonpb.KeyValuePair{
				{Key: "enable_match", Value: "true"}, {Key: "enable_analyzer", Value: "true"},
			}
			taskresource.PutFixtureSchema(mt, schema)
			taskresource.UpdateFixtureSegment(mt, func(seg *datapb.SegmentInfo) {
				seg.Level = datapb.SegmentLevel_L1
				seg.ManifestPath = packed.MarshalManifestPath("files/insert_log/1/2/3", 1)
				seg.Stats.InsertBinlogSize = tc.recorded + 536000
				seg.Stats.LoadResource = &datapb.LoadResourceStatistics{
					ColumnGroups: []*datapb.ColumnGroupStatistics{{GroupId: 102, FieldIds: []int64{102}, MemorySize: tc.recorded}},
				}
			})
			st := newStatsTask(&indexpb.StatsTask{
				CollectionID: 1, SegmentID: 3, TaskID: 7, SubJobType: indexpb.StatsSubJob_TextIndexJob,
			}, 1, mt, nil, nil, nil, nil)
			assert.Equal(t, taskcommon.Resource{CPU: taskresource.StatsCPU(), Memory: tc.wantMemory}, st.GetTaskResource())
		})
	}
}

// Standalone text builds are independent of the cached schema and segment size.
func TestTaskResource_StatsSchemaCacheMiss(t *testing.T) {
	paramtable.Init()
	mt := taskresource.NewFixtureMeta(true)
	schema := taskresource.FixtureSchema()
	str := typeutil.GetFieldByID(schema, 102)
	str.TypeParams = append(str.TypeParams,
		&commonpb.KeyValuePair{Key: "enable_match", Value: "true"},
		&commonpb.KeyValuePair{Key: "enable_analyzer", Value: "true"})
	taskresource.DropFixtureSchema(mt)

	st := newStatsTask(&indexpb.StatsTask{CollectionID: 1, SegmentID: 3, TaskID: 7, SubJobType: indexpb.StatsSubJob_TextIndexJob}, 1, mt, nil, nil, nil, nil)
	assert.Equal(t, taskcommon.Resource{CPU: taskresource.StatsCPU(), Memory: 512 << 20}, st.GetTaskResource())
	assert.Equal(t, taskcommon.Resource{CPU: taskresource.StatsCPU(), Memory: 512 << 20}, st.GetTaskResource())

	taskresource.PutFixtureSchema(mt, schema)
	assert.Equal(t, taskcommon.Resource{CPU: taskresource.StatsCPU(), Memory: 512 << 20}, st.GetTaskResource())
}

// TestTaskResource_StatsUnsizedSegment covers a segment with neither Stats nor
// a cached schema: the floor, and not cached.
func TestTaskResource_StatsUnsizedSegment(t *testing.T) {
	paramtable.Init()
	mt := taskresource.NewFixtureMeta(false)
	taskresource.UpdateFixtureSegment(mt, func(seg *datapb.SegmentInfo) { seg.Stats = nil })
	taskresource.DropFixtureSchema(mt)

	st := newStatsTask(&indexpb.StatsTask{CollectionID: 1, SegmentID: 3, TaskID: 7}, 1, mt, nil, nil, nil, nil)
	assert.Equal(t, taskresource.Default(), st.GetTaskResource())
	assert.Equal(t, taskresource.Default(), st.GetTaskResource())
}
