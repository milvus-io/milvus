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
	"fmt"
	"path"
	"slices"
	"strconv"
	"strings"

	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/storagev2"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type fieldStats interface {
	GetFieldID() int64
	GetBuildID() int64
	GetVersion() int64
	GetLogSize() int64
	GetMemorySize() int64
	GetFiles() []string
}

// CheckStats compares a newly published manifest entry to the independent
// SegmentInfo dual-write and the total size of its physical objects.
func CheckStats(seg *datapb.SegmentInfo, prefix string, field int64, metadata map[string]string, paths []string, size int64) error {
	key := fmt.Sprintf("%s.%d", prefix, field)
	var stat fieldStats
	want := make(map[string]int64)
	switch prefix {
	case "text_index":
		text := seg.GetTextStatsLogs()[field]
		stat = text
		want["current_scalar_index_version"] = int64(text.GetCurrentScalarIndexVersion())
	case "json_stats":
		js := seg.GetJsonKeyStats()[field]
		stat = js
		want["json_key_stats_data_format"] = js.GetJsonKeyStatsDataFormat()
	default:
		return merr.WrapErrServiceInternalMsg("unexpected stats key %s", key)
	}
	if stat.GetFieldID() != field || stat.GetBuildID() <= 0 || stat.GetVersion() < 0 || stat.GetMemorySize() < 0 || stat.GetLogSize() <= 0 {
		return merr.WrapErrServiceInternalMsg("segment %d invalid stats for %s: %v", seg.GetID(), key, stat)
	}
	want["build_id"] = stat.GetBuildID()
	want["version"] = stat.GetVersion()
	want["log_size"] = stat.GetLogSize()
	want["memory_size"] = stat.GetMemorySize()
	for name, v := range want {
		if metadata[name] != strconv.FormatInt(v, 10) {
			return merr.WrapErrServiceInternalMsg("segment %d %s %s: catalog=%d manifest=%q", seg.GetID(), key, name, v, metadata[name])
		}
	}
	// JsonStatsParquetWriter::UpdatePathSizeMap counts Arrow array bytes
	// for shredded columns. The compressed Parquet size is independent.
	if size <= 0 || (prefix == "text_index" && size != stat.GetLogSize()) {
		return merr.WrapErrServiceInternalMsg("segment %d %s log_size=%d object bytes=%d", seg.GetID(), key, stat.GetLogSize(), size)
	}
	// Segment persistence strips text filenames to basenames, but preserves
	// nested JSON paths relative to the field. Committed StorageV3 segments
	// clear manifest-owned catalog Files slices and rely on the manifest's
	// _stats/<key>/ paths as the source of truth. Check ownership before stripping.
	manifest, err := storagev2.ParseManifestPath(seg.GetManifestPath())
	if err != nil {
		return err
	}
	dir := manifest.BasePath + "/_stats/" + key + "/"
	files := make([]string, 0, len(paths))
	for _, file := range paths {
		rel, ok := strings.CutPrefix(file, dir)
		if !ok || rel == "" || path.Clean(file) != file {
			return merr.WrapErrServiceInternalMsg("segment %d %s files: expected path under %s, got %s", seg.GetID(), key, dir, file)
		}
		if prefix == "text_index" {
			rel = path.Base(rel)
		}
		files = append(files, rel)
	}
	if len(files) == 0 {
		return merr.WrapErrServiceInternalMsg("segment %d %s files: catalog=%v manifest=%v", seg.GetID(), key, stat.GetFiles(), paths)
	}
	if len(stat.GetFiles()) == 0 && seg.GetStorageVersion() == storagecommon.StorageV3 && storagev2.HasCommittedManifestPath(seg.GetManifestPath()) {
		return nil
	}
	slices.Sort(files)
	if !slices.Equal(files, slices.Sorted(slices.Values(stat.GetFiles()))) {
		return merr.WrapErrServiceInternalMsg("segment %d %s files: catalog=%v manifest=%v", seg.GetID(), key, stat.GetFiles(), paths)
	}
	return nil
}
