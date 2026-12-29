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

package packed

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestExpandManifestStats(t *testing.T) {
	const base = "files/insert_log/1/2/3"
	const textPath = base + "/_stats/text_index.100/9001/7/index.v3"
	const jsonDir = base + "/_stats/json_stats.101/"
	cfg := &indexpb.StorageConfig{}
	info := &datapb.SegmentInfo{
		ID: 3, StorageVersion: storagecommon.StorageV3, ManifestPath: MarshalManifestPath(base, 17),
		TextStatsLogs: map[int64]*datapb.TextIndexStats{
			100: {FieldID: 100, BuildID: 9001, Version: 7, LogSize: 123, CurrentScalarIndexVersion: 4},
			102: {FieldID: 102, Files: []string{"existing"}},
		},
		JsonKeyStats: map[int64]*datapb.JsonKeyStats{
			101: {FieldID: 101, BuildID: 9002, Version: 5, MemorySize: 234, JsonKeyStatsDataFormat: 3},
			103: {FieldID: 103},
			104: {FieldID: 104, Files: []string{"worker-result"}},
		},
	}
	stats := map[string]ManifestStat{
		"text_index.100": {Paths: []string{textPath}, Metadata: map[string]string{"build_id": "9001", "version": "7"}},
		"json_stats.101": {Paths: []string{jsonDir + "shared_key_index/a", jsonDir + "data/b"}, Metadata: map[string]string{"build_id": "9002", "version": "5"}},
		"json_stats.103": {Paths: []string{"ignored"}},
		"text_index.999": {Paths: []string{"retired"}},
	}
	calls := 0
	var readErr error
	patch := mockey.Mock(getManifestStats).To(func(_ context.Context, path string, config *indexpb.StorageConfig, _ ManifestReadOrigin, _ ...uint32) (map[string]ManifestStat, error) {
		calls++
		require.Equal(t, info.ManifestPath, path)
		require.Same(t, cfg, config)
		return stats, readErr
	}).Build()
	defer patch.UnPatch()

	t.Run("read once and preserve catalog fields", func(t *testing.T) {
		got, want := proto.CloneOf(info), proto.CloneOf(info)
		want.TextStatsLogs[100].Files = []string{textPath}
		want.JsonKeyStats[101].Files = []string{"shared_key_index/a", "data/b"}
		require.NoError(t, ExpandManifestStats(t.Context(), got, cfg))
		require.True(t, proto.Equal(want, got))
		require.False(t, HasManifestStatsSummaries(got))
		require.NoError(t, ExpandManifestStats(t.Context(), got, cfg))
		require.Equal(t, 1, calls)
	})

	t.Run("legacy records and complete lists need no manifest", func(t *testing.T) {
		before := calls
		v2 := proto.CloneOf(info)
		v2.StorageVersion = storagecommon.StorageV2
		noManifest := proto.CloneOf(info)
		noManifest.ManifestPath = ""
		full := proto.CloneOf(info)
		full.TextStatsLogs[100].Files = []string{"old-text-file"}
		full.JsonKeyStats[101].Files = []string{"old-json-file"}
		full.TextStatsLogs[105] = nil
		full.JsonKeyStats[106] = &datapb.JsonKeyStats{BuildID: 10}
		for _, legacy := range []*datapb.SegmentInfo{v2, noManifest, full} {
			original := proto.CloneOf(legacy)
			require.False(t, HasManifestStatsSummaries(legacy))
			require.NoError(t, ExpandManifestStats(t.Context(), legacy, nil))
			require.True(t, proto.Equal(original, legacy))
		}
		require.Equal(t, before, calls)
	})

	t.Run("inline text with version zero uses its manifest", func(t *testing.T) {
		got := proto.CloneOf(info)
		got.TextStatsLogs[100].Version = 0
		stats["text_index.100"].Metadata["version"] = "0"
		defer func() { stats["text_index.100"].Metadata["version"] = "7" }()
		require.NoError(t, ExpandManifestStats(t.Context(), got, cfg))
		require.Equal(t, []string{textPath}, got.TextStatsLogs[100].GetFiles())
	})

	t.Run("invalid and unpinned revisions fail before IO", func(t *testing.T) {
		before := calls
		for _, path := range []string{"invalid", MarshalManifestPath(base, ManifestLatest), MarshalManifestPath(base, ManifestEarliest)} {
			got := proto.CloneOf(info)
			got.ManifestPath = path
			require.ErrorIs(t, ExpandManifestStats(t.Context(), got, cfg), merr.ErrDataIntegrity)
		}
		require.Equal(t, before, calls)
	})

	t.Run("missing or inconsistent JSON cannot partially expand TEXT", func(t *testing.T) {
		original := stats["json_stats.101"]
		defer func() { stats["json_stats.101"] = original }()
		for _, broken := range []ManifestStat{
			{},
			{Metadata: original.Metadata},
			{Paths: original.Paths, Metadata: map[string]string{"build_id": "1", "version": "5"}},
			{Paths: original.Paths, Metadata: map[string]string{"build_id": "9002", "version": "6"}},
			{Paths: []string{base + "/_stats/json_stats.1010/other"}, Metadata: original.Metadata},
			{Paths: []string{jsonDir + "../outside"}, Metadata: original.Metadata},
		} {
			stats["json_stats.101"] = broken
			got := proto.CloneOf(info)
			require.ErrorIs(t, ExpandManifestStats(t.Context(), got, cfg), merr.ErrDataIntegrity)
			require.True(t, proto.Equal(info, got))
		}
	})

	t.Run("storage errors retain their code", func(t *testing.T) {
		readErr = merr.WrapErrStorageMsg("manifest unavailable")
		defer func() { readErr = nil }()
		require.ErrorIs(t, ExpandManifestStats(t.Context(), info, cfg), merr.ErrStorage)
	})
}
