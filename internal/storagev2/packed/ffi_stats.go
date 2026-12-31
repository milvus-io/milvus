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

/*
#cgo pkg-config: milvus_core milvus-storage

#include <stdlib.h>
#include "milvus-storage/ffi_c.h"
*/
import "C"

import (
	"context"
	"strconv"
	"time"
	"unsafe"

	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const ExternalStructBindingsStatKey = "external.struct_bindings"

// ManifestStat represents a stat entry from the manifest.
type ManifestStat struct {
	Paths      []string
	FileSize   int64
	MemorySize int64
	Metadata   map[string]string
}

func hasMissingStructBindings(stats map[string]ManifestStat, expected map[string]string, hasAddedChild bool) bool {
	stat, ok := stats[ExternalStructBindingsStatKey]
	if !ok {
		// Legacy manifest without external.struct_bindings matches C++
		// IsOrdinaryExternalStructChildBound: original children are bound,
		// so only a schema with added Struct children requires a refresh.
		return hasAddedChild
	}
	for id, path := range expected {
		if stored, exists := stat.Metadata[id]; !exists || stored != path {
			return true
		}
	}
	return false
}

// StatsBinlogSizeFromManifest returns a StorageV3 segment's bloom-filter + BM25
// blob footprint recorded in the manifest — the StatsBinlogSize aggregate for a
// segment whose stats live in the manifest rather than statslog KV arrays.
// Text/JSON index stats are excluded: they are not part of the bloom+BM25
// stats-binlog footprint (mirrors the writer's per-sync statsBlobSize).
func StatsBinlogSizeFromManifest(manifestPath string, storageConfig *indexpb.StorageConfig) (int64, error) {
	stats, err := GetManifestStats(manifestPath, storageConfig)
	if err != nil {
		return 0, err
	}
	var total int64
	for key, stat := range stats {
		prefix, _, ok := ParseStatKey(key)
		if !ok || (prefix != "bloom_filter" && prefix != "bm25") {
			continue
		}
		memStr, ok := stat.Metadata["memory_size"]
		if !ok {
			continue
		}
		if n, err := strconv.ParseInt(memStr, 10, 64); err == nil {
			total += n
		}
	}
	return total, nil
}

// UpdateTransactionStat writes a stat entry to a manifest transaction.
func UpdateTransactionStat(handle C.LoonTransactionHandle, stat StatEntry) error {
	files, metadata := stat.Files, stat.Metadata
	cKey := C.CString(stat.Key)
	defer C.free(unsafe.Pointer(cKey))

	// Build files array
	// Loon requires a non-nil files pointer even for a metadata-only stat.
	cFiles := make([]*C.char, max(1, len(files)))
	for i, f := range files {
		cFiles[i] = C.CString(f)
	}
	defer func() {
		for _, p := range cFiles {
			C.free(unsafe.Pointer(p))
		}
	}()

	// Build metadata parallel arrays
	var cMetaKeys, cMetaValues []*C.char
	for k, v := range metadata {
		cMetaKeys = append(cMetaKeys, C.CString(k))
		cMetaValues = append(cMetaValues, C.CString(v))
	}
	defer func() {
		for _, p := range cMetaKeys {
			C.free(unsafe.Pointer(p))
		}
		for _, p := range cMetaValues {
			C.free(unsafe.Pointer(p))
		}
	}()

	var cMetaKeysPtr, cMetaValuesPtr **C.char
	if len(cMetaKeys) > 0 {
		cMetaKeysPtr = &cMetaKeys[0]
		cMetaValuesPtr = &cMetaValues[0]
	}

	result := C.loon_transaction_update_stat(
		handle,
		cKey,
		&cFiles[0],
		C.size_t(len(files)),
		C.int64_t(stat.FileSize), C.int64_t(stat.MemorySize),
		(**C.char)(unsafe.Pointer(cMetaKeysPtr)),
		(**C.char)(unsafe.Pointer(cMetaValuesPtr)),
		C.size_t(len(metadata)),
	)
	return HandleLoonFFIResult(result)
}

// SchemaDropManifest contains the parts of one revision needed to validate
// and commit an in-place field removal.
type SchemaDropManifest struct {
	Groups    []ColumnGroupEntry
	Stats     map[string]ManifestStat
	LOBFields map[int64]struct{}
}

func ReadSchemaDropManifest(path string, config *indexpb.StorageConfig) (*SchemaDropManifest, error) {
	manifest, err := GetManifestHandle(path, config)
	if err != nil {
		return nil, err
	}
	if manifest == nil {
		return nil, merr.WrapErrDataIntegrityMsg("nil manifest for %s", path)
	}
	defer C.loon_manifest_destroy(manifest)
	groups, err := columnGroupEntriesFromC(&manifest.column_groups)
	if err != nil {
		return nil, err
	}
	stats, err := decodeManifestStats(manifest, path)
	if err != nil {
		return nil, err
	}
	lobFields, err := manifestLOBFieldIDs(manifest)
	if err != nil {
		return nil, err
	}
	return &SchemaDropManifest{Groups: groups, Stats: stats, LOBFields: lobFields}, nil
}

// GetManifestStats reads all stats from a manifest.
// Returns map[statKey]ManifestStat with paths and metadata for each key.
func GetManifestStats(
	manifestPath string,
	storageConfig *indexpb.StorageConfig,
	talonStages ...uint32,
) (map[string]ManifestStat, error) {
	return getManifestStats(context.Background(), manifestPath, storageConfig, ManifestReadOther, talonStages...)
}

func getManifestStats(ctx context.Context, manifestPath string, storageConfig *indexpb.StorageConfig, origin ManifestReadOrigin, talonStages ...uint32) (_ map[string]ManifestStat, err error) {
	startedAt := time.Now()
	timing := manifestReadTiming{}
	defer func() {
		timing.durations[manifestReadTotal] = time.Since(startedAt)
		timing.observe(origin, err)
	}()
	cManifest, err := getManifestHandle(ctx, manifestPath, storageConfig, ExternalSpecContext{}, &timing, talonStages...)
	if err != nil {
		return nil, merr.Wrap(err, "failed to get manifest")
	}
	if cManifest == nil {
		return nil, merr.WrapErrDataIntegrityMsg("manifest %s returned a nil handle", manifestPath)
	}
	defer C.loon_manifest_destroy(cManifest)
	extractStartedAt := time.Now()
	defer func() { timing.durations[manifestReadExtract] = time.Since(extractStartedAt) }()
	return decodeManifestStats(cManifest, manifestPath)
}

func decodeManifestStats(cManifest *C.LoonManifest, manifestPath string) (map[string]ManifestStat, error) {
	numStats := int(cManifest.stats.num_stats)
	result := make(map[string]ManifestStat, numStats)

	if numStats == 0 {
		return result, nil
	}
	stats := &cManifest.stats
	// Every top-level array is indexed by num_stats. Validate all parallel
	// arrays before unsafe.Slice so a malformed manifest becomes a regular
	// data-integrity error instead of crashing the DataNode process.
	if stats.stat_keys == nil || stats.stat_files == nil || stats.stat_file_counts == nil ||
		stats.file_sizes == nil || stats.memory_sizes == nil ||
		stats.stat_metadata_keys == nil || stats.stat_metadata_values == nil || stats.stat_metadata_counts == nil {
		return nil, merr.WrapErrDataIntegrityMsg(
			"manifest %s has %d stats but incomplete top-level stat arrays",
			manifestPath,
			numStats,
		)
	}

	statKeys := unsafe.Slice(stats.stat_keys, numStats)
	statFiles := unsafe.Slice(stats.stat_files, numStats)
	statFileCounts := unsafe.Slice(stats.stat_file_counts, numStats)
	fileSizes := unsafe.Slice(stats.file_sizes, numStats)
	memorySizes := unsafe.Slice(stats.memory_sizes, numStats)
	statMetaKeys := unsafe.Slice(stats.stat_metadata_keys, numStats)
	statMetaValues := unsafe.Slice(stats.stat_metadata_values, numStats)
	statMetaCounts := unsafe.Slice(stats.stat_metadata_counts, numStats)

	for i := 0; i < numStats; i++ {
		if statKeys[i] == nil {
			return nil, merr.WrapErrDataIntegrityMsg("manifest %s stat %d has no key", manifestPath, i)
		}
		key := C.GoString(statKeys[i])

		// Read paths
		fileCount := int(statFileCounts[i])
		paths := make([]string, fileCount)
		if fileCount > 0 {
			if statFiles[i] == nil {
				return nil, merr.WrapErrDataIntegrityMsg(
					"manifest %s stat %s has %d files but no file array",
					manifestPath,
					key,
					fileCount,
				)
			}
			files := unsafe.Slice(statFiles[i], fileCount)
			for j := 0; j < fileCount; j++ {
				if files[j] == nil {
					return nil, merr.WrapErrDataIntegrityMsg(
						"manifest %s stat %s file %d has no path",
						manifestPath,
						key,
						j,
					)
				}
				paths[j] = C.GoString(files[j])
			}
		}

		// Read metadata
		metaCount := int(statMetaCounts[i])
		metadata := make(map[string]string, metaCount)
		if metaCount > 0 {
			if statMetaKeys[i] == nil || statMetaValues[i] == nil {
				return nil, merr.WrapErrDataIntegrityMsg(
					"manifest %s stat %s has %d metadata entries but incomplete metadata arrays",
					manifestPath,
					key,
					metaCount,
				)
			}
			mKeys := unsafe.Slice(statMetaKeys[i], metaCount)
			mValues := unsafe.Slice(statMetaValues[i], metaCount)
			for j := 0; j < metaCount; j++ {
				if mKeys[j] == nil || mValues[j] == nil {
					return nil, merr.WrapErrDataIntegrityMsg(
						"manifest %s stat %s metadata %d is incomplete",
						manifestPath,
						key,
						j,
					)
				}
				metadata[C.GoString(mKeys[j])] = C.GoString(mValues[j])
			}
		}

		// Loon can overwrite a stat but cannot erase its key. Schema drops
		// clear both files and metadata for retired field stats. Keep other
		// entries, including metadata-only external struct bindings.
		if fileCount == 0 && metaCount == 0 {
			prefix, _, ok := ParseStatKey(key)
			if ok && (prefix == "bm25" || prefix == "text_index" || prefix == "json_stats") {
				continue
			}
		}
		result[key] = ManifestStat{
			Paths:      paths,
			FileSize:   int64(fileSizes[i]),
			MemorySize: int64(memorySizes[i]),
			Metadata:   metadata,
		}
	}

	return result, nil
}
