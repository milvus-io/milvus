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
	"io/fs"
	"strconv"
	"strings"

	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// ValidManifestStatFile checks a complete key against its field directory
// (including the trailing slash). Preserve the literal storage root.
func ValidManifestStatFile(dir, file string) bool {
	rel, ok := strings.CutPrefix(file, dir)
	return ok && strings.HasSuffix(dir, "/") && rel != "." && fs.ValidPath(rel)
}

type manifestStatsSummary interface {
	GetFieldID() int64
	GetBuildID() int64
	GetVersion() int64
	GetFiles() []string
}

func needsManifestFiles(id int64, s manifestStatsSummary) bool {
	// Inline TEXT indexes may have version zero. A build ID distinguishes
	// a published build from an empty field placeholder.
	return s.GetBuildID() > 0 && s.GetFieldID() == id && len(s.GetFiles()) == 0
}

// HasManifestStatsSummaries reports whether a detached response needs file lists
// from storage. Older records and worker results can already contain the files.
func HasManifestStatsSummaries(info *datapb.SegmentInfo) bool {
	if info.GetStorageVersion() != storagecommon.StorageV3 || info.GetManifestPath() == "" {
		return false
	}
	for id, s := range info.GetTextStatsLogs() {
		if needsManifestFiles(id, s) {
			return true
		}
	}
	for id, s := range info.GetJsonKeyStats() {
		if needsManifestFiles(id, s) {
			return true
		}
	}
	return false
}

// ExpandManifestStats restores file lists for snapshots and explicit file requests.
// The caller owns info and its nested messages. The catalog selects the fields
// and owns their metadata. Validate both families against one pinned revision
// before changing any entries.
func ExpandManifestStats(ctx context.Context, info *datapb.SegmentInfo, cfg *indexpb.StorageConfig) error {
	if !HasManifestStatsSummaries(info) {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	base, version, err := UnmarshalManifestPath(info.GetManifestPath())
	if err != nil {
		return merr.WrapErrDataIntegrity(err, "invalid stats manifest path for segment %d", info.GetID())
	}
	if base == "" || version <= ManifestEarliest {
		return merr.WrapErrDataIntegrityMsg("segment %d has stats summaries without a committed V3 manifest", info.GetID())
	}
	if cfg == nil {
		cfg = CreateStorageConfig()
	}
	stats, err := getManifestStats(ctx, info.GetManifestPath(), cfg, ManifestReadOther)
	if err != nil {
		return merr.Wrapf(err, "read stats manifest for segment %d", info.GetID())
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	text, err := summaryFiles(info.GetTextStatsLogs(), stats, base, "text_index")
	if err != nil {
		return merr.Wrapf(err, "expand text stats for segment %d", info.GetID())
	}
	jsonFiles, err := summaryFiles(info.GetJsonKeyStats(), stats, base, "json_stats")
	if err != nil {
		return merr.Wrapf(err, "expand JSON stats for segment %d", info.GetID())
	}
	for id, files := range text {
		info.TextStatsLogs[id].Files = files
	}
	for id, files := range jsonFiles {
		info.JsonKeyStats[id].Files = files
	}
	return nil
}

func summaryFiles[T manifestStatsSummary](entries map[int64]T, stats map[string]ManifestStat, base, kind string) (map[int64][]string, error) {
	var out map[int64][]string
	for id, entry := range entries {
		if !needsManifestFiles(id, entry) {
			continue
		}
		key := kind + "." + strconv.FormatInt(id, 10)
		stat, ok := stats[key]
		if !ok || len(stat.Paths) == 0 {
			return nil, merr.WrapErrDataIntegrityMsg("missing files for manifest stat %s", key)
		}
		if stat.Metadata["build_id"] != strconv.FormatInt(entry.GetBuildID(), 10) ||
			stat.Metadata["version"] != strconv.FormatInt(entry.GetVersion(), 10) {
			return nil, merr.WrapErrDataIntegrityMsg("manifest stat %s does not match catalog build %d version %d", key, entry.GetBuildID(), entry.GetVersion())
		}
		// Loon resolves complete object keys. TEXT keeps the full attempt
		// directory, while JSON file names are relative to the field directory.
		prefix := base + "/_stats/" + key + "/"
		files := make([]string, len(stat.Paths))
		for i, file := range stat.Paths {
			if !ValidManifestStatFile(prefix, file) {
				return nil, merr.WrapErrDataIntegrityMsg("invalid file path for manifest stat %s", key)
			}
			if kind == "json_stats" {
				file = strings.TrimPrefix(file, prefix)
			}
			files[i] = file
		}
		if out == nil {
			out = make(map[int64][]string)
		}
		out[id] = files
	}
	return out, nil
}
