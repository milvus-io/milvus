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
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

func TestStatsSummaryManifestRoundTrip(t *testing.T) {
	f := NewLocalPackedFixture(t, false)
	base, _, err := packed.UnmarshalManifestPath(f.PhysicalManifest)
	require.NoError(t, err)
	opt := &Params.DataCoordCfg.WriteManifestStatsSummaries
	original := opt.GetValue()
	t.Cleanup(func() { require.NoError(t, Params.Save(opt.Key, original)) })
	require.NoError(t, Params.Save(opt.Key, "true"))

	seg := proto.CloneOf(f.Segment)
	seg.ManifestPath = f.PhysicalManifest
	text := map[int64]*datapb.TextIndexStats{
		101: {FieldID: 101, BuildID: 9001, Version: 7, LogSize: 41, CurrentScalarIndexVersion: 4, Files: []string{base + "/_stats/text_index.101/9001/7/index.v3"}},
	}
	jsonStats := map[int64]*datapb.JsonKeyStats{
		102: {FieldID: 102, BuildID: 9002, Version: 8, MemorySize: 52, JsonKeyStatsDataFormat: 3, Files: []string{"shredding_data/data.parquet"}},
	}
	mutation := ManifestStatsMutation(seg, text, jsonStats)
	// The worker reports relative JSON paths but the manifest takes complete keys.
	entries := packed.JSONKeyStatEntries(jsonStats)
	entries[0].Files = []string{base + "/_stats/json_stats.102/" + jsonStats[102].Files[0]}
	entries = append(entries, packed.TextIndexStatEntries(text, text[101].CurrentScalarIndexVersion)...)
	seg.ManifestPath, err = packed.AddStatsToManifest(seg.ManifestPath, f.cfg, entries)
	require.NoError(t, err)
	applySegmentCatalogTypedFields(NewSegmentInfo(seg), mutation)
	data, err := metastore.SegmentType.Marshal(seg)
	require.NoError(t, err)

	require.NoError(t, Params.Save(opt.Key, "false"))
	record, err := metastore.SegmentType.Unmarshal(nil, data)
	require.NoError(t, err)
	restored := record.(*datapb.SegmentInfo)
	require.Empty(t, restored.TextStatsLogs[101].GetFiles())
	require.Empty(t, restored.JsonKeyStats[102].GetFiles())
	require.NoError(t, packed.ExpandManifestStats(t.Context(), restored, f.cfg))
	require.True(t, proto.Equal(text[101], restored.TextStatsLogs[101]))
	require.True(t, proto.Equal(jsonStats[102], restored.JsonKeyStats[102]))
}
