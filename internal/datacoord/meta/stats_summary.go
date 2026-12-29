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
	"io/fs"
	"maps"
	"strings"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/shallowcopy"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

// Summary eligibility is established by a new manifest publication. Never
// infer it from the presence of a manifest on a stored or restored segment.
func statsSummaryBase(segment *datapb.SegmentInfo) string {
	if segment.GetStorageVersion() != storage.StorageV3 || segment.GetManifestPath() == "" || !Params.DataCoordCfg.WriteManifestStatsSummaries.GetAsBool() {
		return ""
	}
	base, rev, err := packed.UnmarshalManifestPath(segment.GetManifestPath())
	// Object keys preserve repeated separators. Leave unusual roots intact.
	if err != nil || rev <= packed.ManifestEarliest || strings.HasSuffix(base, "/") {
		return ""
	}
	return base
}

// ManifestStatsMutation projects the same new stats used for a structured
// manifest update. Only the catalog copy may drop file names. The worker
// result is still needed for the transaction, retries and rejected-file GC.
func ManifestStatsMutation(segment *datapb.SegmentInfo, text map[int64]*datapb.TextIndexStats, jsonStats map[int64]*datapb.JsonKeyStats) SegmentCatalogMutation {
	base := statsSummaryBase(segment)
	return SegmentCatalogMutation{
		TextStats:    stripStatsFiles(base, text),
		JSONKeyStats: stripStatsFiles(base, jsonStats),
	}
}

// The compactor commits its stats to the manifest before returning a V3
// result. Project only the detached catalog segment, leaving the result intact.
func prepareCompactionStats(segment *datapb.SegmentInfo) {
	if len(segment.GetTextStatsLogs()) == 0 && len(segment.GetJsonKeyStats()) == 0 {
		return
	}
	mutation := ManifestStatsMutation(segment, segment.TextStatsLogs, segment.JsonKeyStats)
	segment.TextStatsLogs = mutation.TextStats
	segment.JsonKeyStats = mutation.JSONKeyStats
}

type fieldStats interface {
	proto.Message
	*datapb.TextIndexStats | *datapb.JsonKeyStats
	GetFieldID() int64
	GetBuildID() int64
	GetFiles() []string
}

func stripStatsFiles[T fieldStats](base string, stats map[int64]T) map[int64]T {
	if base == "" {
		return stats
	}
	var out map[int64]T
	for id, s := range stats {
		if s.GetFieldID() != id || s.GetBuildID() <= 0 || len(s.GetFiles()) == 0 {
			continue
		}
		if !validStatPaths(base, id, s) {
			continue
		}
		if out == nil {
			out = maps.Clone(stats)
		}
		summary := shallowcopy.Message(s)
		switch v := any(summary).(type) {
		case *datapb.TextIndexStats:
			v.Files = nil
		case *datapb.JsonKeyStats:
			v.Files = nil
		}
		out[id] = summary
	}
	if out == nil {
		return stats
	}
	return out
}

func validStatPaths[T fieldStats](base string, id int64, s T) bool {
	switch v := any(s).(type) {
	case *datapb.TextIndexStats:
		dir := fmt.Sprintf("%s/_stats/text_index.%d/", base, id)
		for _, file := range v.Files {
			if !packed.ValidManifestStatFile(dir, file) {
				return false
			}
		}
	case *datapb.JsonKeyStats:
		// The manifest writer joins these names to the field directory.
		for _, file := range v.Files {
			if file == "." || !fs.ValidPath(file) || metautil.IsJSONKeyStatsFullPath(file) {
				return false
			}
		}
	}
	return true
}
