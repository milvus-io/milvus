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
	assert.Equal(t, taskcommon.Resource{CPU: 2, Memory: 1 << 30}, st.GetTaskResource())
	assert.Equal(t, taskcommon.Resource{CPU: 2, Memory: 1 << 30}, st.GetTaskResource()) // cached

	orphan := newStatsTask(&indexpb.StatsTask{CollectionID: 1, SegmentID: 999, TaskID: 8}, 1, mt, nil, nil, nil, nil)
	assert.Equal(t, taskresource.Default(), orphan.GetTaskResource())
	assert.Equal(t, taskresource.Default(), orphan.GetTaskResource())
}

func TestTaskResource_JSONDictionary(t *testing.T) {
	paramtable.Init()
	schema := taskresource.FixtureSchema()
	for _, id := range []int64{101, 102} {
		field := typeutil.GetFieldByID(schema, id)
		field.DataType = schemapb.DataType_JSON
		field.TypeParams = nil
	}
	require.Len(t, taskresource.StatsTargetFields(schema, indexpb.StatsSubJob_JsonKeyIndexJob), 2)
	for _, tc := range []struct {
		fieldSize, wantMemory int64
	}{
		{128 << 20, 1 << 30},
		{384 << 20, 1536 << 20},
	} {
		mt := taskresource.NewFixtureMeta(false)
		taskresource.PutFixtureSchema(mt, schema)
		taskresource.UpdateFixtureSegment(mt, func(seg *datapb.SegmentInfo) {
			seg.Stats.InsertBinlogSize = 2 * tc.fieldSize
			seg.Stats.LoadResource = &datapb.LoadResourceStatistics{
				ColumnGroups: []*datapb.ColumnGroupStatistics{
					{GroupId: 101, MemorySize: tc.fieldSize},
					{GroupId: 102, MemorySize: tc.fieldSize},
				},
			}
		})
		st := newStatsTask(&indexpb.StatsTask{
			CollectionID: 1, SegmentID: 3, TaskID: 7, SubJobType: indexpb.StatsSubJob_JsonKeyIndexJob,
		}, 1, mt, nil, nil, nil, nil)
		assert.Equal(t, taskcommon.Resource{CPU: 8, Memory: tc.wantMemory}, st.GetTaskResource())
	}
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
			assert.Equal(t, taskcommon.Resource{CPU: 4, Memory: tc.want << 20}, st.GetTaskResource())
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
	input, readBasis := taskresource.StatsInputSizes(mt.Segments.GetSegment(3), schema, st.GetSubJobType())
	assert.EqualValues(t, taskresource.BigFixtureRows*68, input)
	assert.Equal(t, input, readBasis)
	assert.Equal(t, taskcommon.Resource{CPU: 2, Memory: 1 << 30}, st.GetTaskResource())
	assert.Equal(t, taskcommon.Resource{CPU: 2, Memory: 1 << 30}, st.GetTaskResource()) // cached
	assert.Less(t, st.GetTaskResource().Memory, 2*taskresource.BigFixtureSegmentSize)
}

func TestTaskResource_StatsTextRecordedGroupSize(t *testing.T) {
	paramtable.Init()
	for _, tc := range []struct {
		name       string
		recorded   int64
		wantMemory int64
	}{
		// Inputs below the 512 MiB dictionary floor reserve 1 GiB (2x floor);
		// larger recorded inputs scale directly by the 2x text stats factor.
		{"recorded group below dictionary floor", 8 << 20, 1 << 30},
		{"large standalone input", 768 << 20, 1536 << 20},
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
			assert.Equal(t, taskcommon.Resource{CPU: 2, Memory: tc.wantMemory}, st.GetTaskResource())
			input, readBasis := taskresource.StatsInputSizes(mt.Segments.GetSegment(3), schema, st.GetSubJobType())
			assert.Equal(t, tc.recorded, input)
			assert.Equal(t, tc.recorded, readBasis)
		})
	}
}

// Retry with the selected fields once the schema becomes available.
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
	assert.Equal(t, taskcommon.Resource{CPU: 2, Memory: 2 * taskresource.BigFixtureSegmentSize}, st.GetTaskResource())
	assert.Equal(t, taskcommon.Resource{CPU: 2, Memory: 2 * taskresource.BigFixtureSegmentSize}, st.GetTaskResource())

	taskresource.PutFixtureSchema(mt, schema)
	assert.Equal(t, taskcommon.Resource{CPU: 2, Memory: 1 << 30}, st.GetTaskResource())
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
