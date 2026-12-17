// Copyright 2023 Zilliz
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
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
	"fmt"
	"math"
	"strings"

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
)

// FieldBinlogStatEntry builds a StatEntry from a FieldBinlog with the given key prefix.
// For example: FieldBinlogStatEntry("bloom_filter", stats.GetFieldID(), stats)
func FieldBinlogStatEntry(prefix string, fieldID int64, fb *datapb.FieldBinlog) StatEntry {
	var memorySize int64
	paths := make([]string, 0, len(fb.GetBinlogs()))
	for _, b := range fb.GetBinlogs() {
		paths = append(paths, b.GetLogPath())
		memorySize += b.GetMemorySize()
	}
	entry := StatEntry{
		Key:   fmt.Sprintf("%s.%d", prefix, fieldID),
		Files: paths,
	}
	if memorySize > 0 {
		entry.Metadata = map[string]string{"memory_size": fmt.Sprintf("%d", memorySize)}
	}
	return entry
}

// TextIndexStatEntries builds StatEntry slice from text index stats.
func TextIndexStatEntries(textStats map[int64]*datapb.TextIndexStats, scalarIndexVersion int32) []StatEntry {
	entries := make([]StatEntry, 0, len(textStats))
	for fieldID, ts := range textStats {
		entries = append(entries, StatEntry{
			Key:   fmt.Sprintf("text_index.%d", fieldID),
			Files: ts.GetFiles(),
			Metadata: map[string]string{
				"version":                      fmt.Sprintf("%d", ts.GetVersion()),
				"build_id":                     fmt.Sprintf("%d", ts.GetBuildID()),
				"log_size":                     fmt.Sprintf("%d", ts.GetLogSize()),
				"memory_size":                  fmt.Sprintf("%d", ts.GetMemorySize()),
				"current_scalar_index_version": fmt.Sprintf("%d", scalarIndexVersion),
			},
		})
	}
	return entries
}

// JSONKeyStatEntries builds StatEntry slice from JSON key stats.
func JSONKeyStatEntries(jsonStats map[int64]*datapb.JsonKeyStats) []StatEntry {
	entries := make([]StatEntry, 0, len(jsonStats))
	for fieldID, js := range jsonStats {
		entries = append(entries, StatEntry{
			Key:   fmt.Sprintf("json_stats.%d", fieldID),
			Files: js.GetFiles(),
			Metadata: map[string]string{
				"version":                    fmt.Sprintf("%d", js.GetVersion()),
				"build_id":                   fmt.Sprintf("%d", js.GetBuildID()),
				"log_size":                   fmt.Sprintf("%d", js.GetLogSize()),
				"memory_size":                fmt.Sprintf("%d", js.GetMemorySize()),
				"json_key_stats_data_format": fmt.Sprintf("%d", js.GetJsonKeyStatsDataFormat()),
			},
		})
		if s := js.GetSizes(); s != nil {
			m := entries[len(entries)-1].Metadata
			m["sizes_version"] = fmt.Sprint(int32(s.GetVersion()))
			m["metadata_bytes"] = fmt.Sprint(s.GetMetadataBytes())
			m["shredding_bytes"] = fmt.Sprint(s.GetShreddingBytes())
			m["shared_index_bytes"] = fmt.Sprint(s.GetSharedIndexBytes())
		}
	}
	return entries
}

// JSONStatsSizes preserves the aggregate-only format for unknown layouts.
func JSONStatsSizes(files map[string]int64) *indexpb.JsonStatsSizes {
	if files["meta.json"] <= 0 {
		return nil
	}
	sizes := &indexpb.JsonStatsSizes{Version: indexpb.JsonStatsSizes_V1}
	var total int64
	for name, n := range files {
		if n < 0 || n > math.MaxInt64-total {
			return nil
		}
		total += n
		switch {
		case name == "meta.json":
			sizes.MetadataBytes = n
		case strings.HasPrefix(name, "shredding_data/"):
			sizes.ShreddingBytes += n
		case strings.HasPrefix(name, "shared_key_index/"):
			sizes.SharedIndexBytes += n
		default:
			return nil
		}
	}
	return sizes
}
