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

package observation

import (
	"maps"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/storagev2"
)

func TestStatsMetadata(t *testing.T) {
	seg := &datapb.SegmentInfo{
		ID: 42, ManifestPath: storagev2.CommittedManifestPath("root", 1, 0, "local"),
		TextStatsLogs: map[int64]*datapb.TextIndexStats{
			105: {
				FieldID: 105, BuildID: 30, Version: 0, LogSize: 4, MemorySize: 42,
				Files: []string{"a"}, CurrentScalarIndexVersion: 5,
			},
		},
		JsonKeyStats: map[int64]*datapb.JsonKeyStats{
			106: {
				FieldID: 106, BuildID: 40, Version: 2, LogSize: 4, MemorySize: 42,
				Files: []string{"b", "sub/c"}, JsonKeyStatsDataFormat: 3,
			},
		},
	}
	for _, tc := range []struct {
		prefix   string
		field    int64
		metadata map[string]string
		paths    []string
	}{
		{
			prefix: "text_index", field: 105,
			metadata: map[string]string{
				"build_id": "30", "version": "0", "log_size": "4", "memory_size": "42",
				"current_scalar_index_version": "5",
			},
			paths: []string{"root/_stats/text_index.105/a"},
		},
		{
			prefix: "json_stats", field: 106,
			metadata: map[string]string{
				"build_id": "40", "version": "2", "log_size": "4", "memory_size": "42",
				"json_key_stats_data_format": "3",
			},
			paths: []string{"root/_stats/json_stats.106/sub/c", "root/_stats/json_stats.106/b"},
		},
	} {
		t.Run(tc.prefix, func(t *testing.T) {
			check := func(meta map[string]string, paths []string, size int64) error {
				return CheckStats(seg, tc.prefix, tc.field, meta, paths, size)
			}
			require.NoError(t, check(tc.metadata, tc.paths, 4))
			for k := range tc.metadata {
				bad := maps.Clone(tc.metadata)
				bad[k] = "999"
				require.ErrorContains(t, check(bad, tc.paths, 4), k)
				delete(bad, k)
				require.ErrorContains(t, check(bad, tc.paths, 4), k)
			}
			require.ErrorContains(t, check(tc.metadata, tc.paths, 0), "object bytes")
			if tc.prefix == "text_index" {
				require.ErrorContains(t, check(tc.metadata, tc.paths, 5), "object bytes")
			} else {
				require.NoError(t, check(tc.metadata, tc.paths, 3))
			}
			wrong := slices.Clone(tc.paths)
			wrong[0] = "other/" + wrong[0]
			require.ErrorContains(t, check(tc.metadata, wrong, 4), "files")
			wrong[0] = tc.paths[0] + ".wrong"
			require.ErrorContains(t, check(tc.metadata, wrong, 4), "files")
		})
	}
}

func TestStatsMetadata_CommittedV3EmptyCatalogFiles(t *testing.T) {
	base := &datapb.SegmentInfo{
		ID:             43,
		StorageVersion: storagecommon.StorageV3,
		ManifestPath:   storagev2.CommittedManifestPath("root", 2, 0, "local"),
		TextStatsLogs: map[int64]*datapb.TextIndexStats{
			105: {
				FieldID: 105, BuildID: 30, Version: 1, LogSize: 4, MemorySize: 42,
				CurrentScalarIndexVersion: 5,
			},
		},
		JsonKeyStats: map[int64]*datapb.JsonKeyStats{
			106: {
				FieldID: 106, BuildID: 40, Version: 2, LogSize: 4, MemorySize: 42,
				JsonKeyStatsDataFormat: 3,
			},
		},
	}

	cases := []struct {
		prefix   string
		field    int64
		metadata map[string]string
		paths    []string
	}{
		{
			prefix: "text_index", field: 105,
			metadata: map[string]string{
				"build_id": "30", "version": "1", "log_size": "4", "memory_size": "42",
				"current_scalar_index_version": "5",
			},
			paths: []string{"root/_stats/text_index.105/milvus_packed_inverted_index_0"},
		},
		{
			prefix: "json_stats", field: 106,
			metadata: map[string]string{
				"build_id": "40", "version": "2", "log_size": "4", "memory_size": "42",
				"json_key_stats_data_format": "3",
			},
			paths: []string{"root/_stats/json_stats.106/meta.json", "root/_stats/json_stats.106/shared_key_index/0"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.prefix, func(t *testing.T) {
			// Committed V3 segment with cleared catalog Files passes when manifest paths and metadata are valid.
			require.NoError(t, CheckStats(base, tc.prefix, tc.field, tc.metadata, tc.paths, 4))

			// Empty manifest paths or paths outside <basePath>/_stats/<key>/ are still rejected.
			require.ErrorContains(t, CheckStats(base, tc.prefix, tc.field, tc.metadata, nil, 4), "files")
			require.ErrorContains(t, CheckStats(base, tc.prefix, tc.field, tc.metadata, []string{"other/" + tc.paths[0]}, 4), "files")

			// Non-empty mismatched or external catalog Files on V3 are still rejected.
			withMismatch := &datapb.SegmentInfo{
				ID:             base.GetID(),
				StorageVersion: storagecommon.StorageV3,
				ManifestPath:   base.GetManifestPath(),
				TextStatsLogs: map[int64]*datapb.TextIndexStats{
					105: {
						FieldID: 105, BuildID: 30, Version: 1, LogSize: 4, MemorySize: 42,
						Files: []string{"files/text_log/30/1/1/2/43/105/a"}, CurrentScalarIndexVersion: 5,
					},
				},
				JsonKeyStats: map[int64]*datapb.JsonKeyStats{
					106: {
						FieldID: 106, BuildID: 40, Version: 2, LogSize: 4, MemorySize: 42,
						Files: []string{"files/json_stats/3/40/2/1/2/43/106/meta.json"}, JsonKeyStatsDataFormat: 3,
					},
				},
			}
			require.ErrorContains(t, CheckStats(withMismatch, tc.prefix, tc.field, tc.metadata, tc.paths, 4), "files")

			// Uncommitted V3 manifest (ver == ManifestEarliest) still requires catalog Files.
			uncommitted := &datapb.SegmentInfo{
				ID:             base.GetID(),
				StorageVersion: storagecommon.StorageV3,
				ManifestPath:   storagev2.MarshalManifestPath("root", storagev2.ManifestEarliest),
				TextStatsLogs:  base.GetTextStatsLogs(),
				JsonKeyStats:   base.GetJsonKeyStats(),
			}
			require.ErrorContains(t, CheckStats(uncommitted, tc.prefix, tc.field, tc.metadata, tc.paths, 4), "files")

			// Non-V3 segments (V2) still require catalog Files.
			v2Seg := &datapb.SegmentInfo{
				ID:             base.GetID(),
				StorageVersion: storagecommon.StorageV2,
				ManifestPath:   base.GetManifestPath(),
				TextStatsLogs:  base.GetTextStatsLogs(),
				JsonKeyStats:   base.GetJsonKeyStats(),
			}
			require.ErrorContains(t, CheckStats(v2Seg, tc.prefix, tc.field, tc.metadata, tc.paths, 4), "files")
		})
	}
}
