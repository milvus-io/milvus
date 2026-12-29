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

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

func TestStatsSummaryPublication(t *testing.T) {
	const base = "files/insert_log/1/2/3"
	const text = base + "/_stats/text_index.100/123/4/index.v3"
	const jsonFile = "shredding_data/1.parquet"
	opt := &Params.DataCoordCfg.WriteManifestStatsSummaries
	orig := opt.GetValue()
	t.Cleanup(func() { require.NoError(t, Params.Save(opt.Key, orig)) })
	source := &datapb.SegmentInfo{
		ID: 3, CollectionID: 1, PartitionID: 2, StorageVersion: storage.StorageV3, ManifestPath: packed.MarshalManifestPath(base, 5),
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, IsSorted: true,
		TextStatsLogs: map[int64]*datapb.TextIndexStats{100: {FieldID: 100, BuildID: 123, Version: 4, LogSize: 15, MemorySize: 22, CurrentScalarIndexVersion: 7, Files: []string{text}}},
		JsonKeyStats:  map[int64]*datapb.JsonKeyStats{101: {FieldID: 101, BuildID: 222, Version: 6, LogSize: 14, MemorySize: 27, JsonKeyStatsDataFormat: common.JSONStatsDataFormatVersion, Files: []string{jsonFile}}},
	}
	source.TextStatsLogs[100].ProtoReflect().SetUnknown([]byte{0xa0, 0x06, 1})
	original := proto.CloneOf(source)
	project := func(seg *datapb.SegmentInfo) *datapb.SegmentInfo {
		m := ManifestStatsMutation(seg, seg.TextStatsLogs, seg.JsonKeyStats)
		result := proto.CloneOf(seg)
		result.TextStatsLogs, result.JsonKeyStats = m.TextStats, m.JSONKeyStats
		return result
	}
	require.NoError(t, Params.Save(opt.Key, "false"))
	require.True(t, proto.Equal(original, project(source)))
	worker := proto.CloneOf(source)
	prepareCompactionStats(worker)
	require.True(t, proto.Equal(original, worker))
	require.NoError(t, Params.Save(opt.Key, "true"))
	for _, tc := range []struct {
		storage  int64
		manifest string
	}{
		{storage.StorageV2, source.ManifestPath},
		{storage.StorageV3, ""},
		{storage.StorageV3, "broken"},
		{storage.StorageV3, packed.MarshalManifestPath(base, 0)},
		{storage.StorageV3, packed.MarshalManifestPath(base+"/", 5)},
	} {
		s := proto.CloneOf(source)
		s.StorageVersion, s.ManifestPath = tc.storage, tc.manifest
		unchanged := proto.CloneOf(s)
		require.True(t, proto.Equal(unchanged, project(s)))
		prepareCompactionStats(s)
		require.True(t, proto.Equal(unchanged, s))
	}
	summarized := project(source)
	want := proto.CloneOf(source)
	want.TextStatsLogs[100].Files = nil
	want.JsonKeyStats[101].Files = nil
	require.True(t, proto.Equal(want, summarized))
	require.True(t, proto.Equal(original, source))

	// Wire round-trip and restart with the writer switched back off.
	data, err := metastore.SegmentType.Marshal(summarized)
	require.NoError(t, err)
	require.NoError(t, Params.Save(opt.Key, "false"))
	stored, err := metastore.SegmentType.Unmarshal(nil, data)
	require.NoError(t, err)
	restored := stored.(*datapb.SegmentInfo)
	require.True(t, proto.Equal(want, restored))
	seg := NewSegmentInfo(restored)
	require.False(t, NeedDoTextIndex(seg, []int64{100}, false))
	require.False(t, NeedDoJSONKeyIndex(seg, []int64{101}, false))
	require.True(t, NeedDoJSONKeyIndex(seg, []int64{102}, false))
	require.True(t, NeedDoTextIndex(seg, []int64{103}, false))
	restored.JsonKeyStats[101].JsonKeyStatsDataFormat--
	require.True(t, NeedDoJSONKeyIndex(seg, []int64{101}, false))

	// Compaction results use the existing worker schema. Only eligible
	// entries lose their files, even when several fields share a segment.
	require.NoError(t, Params.Save(opt.Key, "true"))
	worker.TextStatsLogs[102] = &datapb.TextIndexStats{FieldID: 102, BuildID: 45, Files: []string{"files/text_log/legacy"}}
	worker.TextStatsLogs[103] = &datapb.TextIndexStats{FieldID: 103, BuildID: 45, Files: []string{text}}
	worker.JsonKeyStats[102] = &datapb.JsonKeyStats{FieldID: 102, BuildID: 12, Files: []string{"../bad"}}
	worker.JsonKeyStats[103] = &datapb.JsonKeyStats{FieldID: 103, BuildID: 13, Files: []string{base + "/_stats/json_stats.103/data"}}
	worker.JsonKeyStats[104] = &datapb.JsonKeyStats{FieldID: 104, Files: []string{jsonFile}}
	worker.JsonKeyStats[105] = &datapb.JsonKeyStats{FieldID: 999, BuildID: 15, Files: []string{jsonFile}}
	workerText, workerJSON := worker.TextStatsLogs, worker.JsonKeyStats
	expected := proto.CloneOf(worker)
	expected.TextStatsLogs[100].Files = nil
	expected.JsonKeyStats[101].Files = nil
	prepareCompactionStats(worker)
	require.True(t, proto.Equal(expected, worker))
	require.Equal(t, []string{text}, workerText[100].Files)
	require.Equal(t, []string{jsonFile}, workerJSON[101].Files)
	require.NotSame(t, workerText[100], worker.TextStatsLogs[100])
	require.NotSame(t, workerJSON[101], worker.JsonKeyStats[101])
	require.Same(t, workerText[102], worker.TextStatsLogs[102])
	require.Same(t, workerJSON[102], worker.JsonKeyStats[102])
	prepareCompactionStats(worker)
	require.True(t, proto.Equal(expected, worker))
	require.True(t, proto.Equal(original, source))

	for i := 0; i < 100; i++ {
		source.TextStatsLogs[100].Files = append(source.TextStatsLogs[100].Files, fmt.Sprintf("%s/_stats/text_index.100/123/4/piece-%03d.idx", base, i))
		source.JsonKeyStats[101].Files = append(source.JsonKeyStats[101].Files, fmt.Sprintf("shredding_data/%03d.parquet", i))
	}
	full, err := metastore.SegmentType.Marshal(source)
	require.NoError(t, err)
	compact, err := metastore.SegmentType.Marshal(project(source))
	require.NoError(t, err)
	require.Equal(t, len(data), len(compact))
	require.Less(t, len(compact), len(full))
	t.Logf("Segment record with 101 files per field: full=%d summary=%d bytes", len(full), len(compact))
}
