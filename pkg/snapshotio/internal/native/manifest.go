// Copyright 2026 Zilliz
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

package native

/*
#cgo pkg-config: milvus-storage
#include "milvus-storage/ffi_c.h"
*/
import "C"

import (
	"math"
	"net/url"
	"path"
	"slices"
	"strconv"
	"strings"
	"unsafe"

	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
	storageffi "github.com/milvus-io/milvus/pkg/v3/storagev2/ffi"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// ManifestFiles contains resolved source paths, without selecting indexes or
// deciding destination layout. All Go values outlive the native manifest handle.
type ManifestFiles = format.NativeManifestFiles

func handleResult(result C.LoonFFIResult) error {
	defer C.loon_ffi_free_result(&result)
	if C.loon_ffi_is_success(&result) != 0 {
		return nil
	}
	message := C.GoString(C.loon_ffi_get_errmsg(&result))
	if C.loon_ffi_is_retryable_errcode(result.err_code) != 0 {
		return merr.Wrapf(objectstorage.ErrLoonTransient, "manifest operation failed (code=%d): %s", int(result.err_code), message)
	}
	return merr.Wrapf(objectstorage.ErrLoonPermanent, "manifest operation failed (code=%d): %s", int(result.err_code), message)
}

// ProjectManifestFiles projects a borrowed, non-nil LoonManifest from the same
// milvus-storage ABI into Go-owned inventory paths. The caller keeps it alive
// and immutable during this call and frees the handle after returning.
func ProjectManifestFiles(handle unsafe.Pointer, manifestPath string) (*ManifestFiles, error) {
	if handle == nil {
		return nil, merr.WrapErrDataIntegrityMsg("manifest inventory returned nil handle")
	}
	return inventory(manifestPath, (*C.LoonManifest)(handle))
}

// DecodeManifest uses the backup/restore-only codec. It borrows data for this
// synchronous call; the returned inventory owns its strings after native cleanup.
func DecodeManifest(data []byte, basePath string) (*ManifestFiles, error) {
	if len(data) == 0 || basePath == "" {
		return nil, merr.WrapErrDataIntegrityMsg("manifest bytes and base path are required")
	}
	var manifest *C.LoonManifest
	result := C.loon_manifest_deserialize((*C.uint8_t)(unsafe.Pointer(&data[0])), C.size_t(len(data)), &manifest)
	if err := handleResult(result); err != nil {
		return nil, merr.Wrap(err, "deserialize native manifest")
	}
	// A successful deserialize owns a non-nil handle; failures return above.
	defer C.loon_manifest_destroy(manifest)
	files, err := inventory(basePath, manifest)
	if err != nil {
		return nil, err
	}
	// Serde returns paths exactly as stored. Match Manifest::ToAbsolutePaths
	// (milvus-storage StorageUri::Parse with default include_address=true):
	// preserve URIs that carry a scheme, non-empty bucket segment, and slash
	// separating key path; preserve absolute local paths; expand relative
	// references using each native section's directory (LOBs live at partition level).
	isNativeStorageURI := func(value string) bool {
		uri, err := url.Parse(value)
		if err != nil || uri.Scheme == "" {
			return false
		}
		p := strings.TrimPrefix(uri.Path, "/")
		slashPos := strings.IndexByte(p, '/')
		return slashPos > 0
	}
	resolve := func(value, directory string) string {
		if isNativeStorageURI(value) {
			return value
		}
		if path.IsAbs(value) {
			return value
		}
		resolved := path.Join(basePath, directory, value)
		// std::filesystem::lexically_normal keeps a trailing directory separator.
		if resolved != "/" && resolved != "." && (value == "" || value[len(value)-1] == '/' || path.Base(value) == "." || path.Base(value) == "..") {
			resolved += "/"
		}
		return resolved
	}
	for _, group := range []struct {
		paths     []string
		directory string
	}{
		{files.ColumnFiles, "_data"}, {files.VoeFiles, "_voe"}, {files.DeltaFiles, "_delta"}, {files.StatsFiles, "_stats"},
	} {
		for i, value := range group.paths {
			group.paths[i] = resolve(value, group.directory)
		}
	}
	for i := range files.ColumnGroups {
		for j, value := range files.ColumnGroups[i].Files {
			files.ColumnGroups[i].Files[j] = resolve(value, "_data")
		}
	}
	for i := range files.LobFiles {
		files.LobFiles[i].Path = resolve(files.LobFiles[i].Path, "../lobs")
	}
	for i := range files.Indexes {
		files.Indexes[i].Path = resolve(files.Indexes[i].Path, "_index")
	}
	return files, nil
}

func inventory(manifestPath string, manifest *C.LoonManifest) (*ManifestFiles, error) {
	files := &ManifestFiles{}
	var err error
	groups := manifest.column_groups
	if groups.num_of_column_groups > 0 && groups.column_group_array == nil {
		return nil, merr.WrapErrDataIntegrityMsg("manifest has missing column groups")
	}
	for _, group := range unsafe.Slice(groups.column_group_array, int(groups.num_of_column_groups)) {
		if group.num_of_files > 0 && group.files == nil {
			return nil, merr.WrapErrDataIntegrityMsg("manifest has missing column files")
		}
		cgInfo := format.NativeColumnGroupInfo{}
		if group.format != nil {
			cgInfo.Format = strings.TrimSpace(C.GoString(group.format))
		}
		if group.num_of_columns > 0 && group.columns != nil {
			allNumeric := true
			fieldIDs := make([]int64, 0, int(group.num_of_columns))
			for _, col := range unsafe.Slice(group.columns, int(group.num_of_columns)) {
				if col == nil {
					allNumeric = false
					break
				}
				fieldID, parseErr := strconv.ParseInt(C.GoString(col), 10, 64)
				if parseErr != nil {
					allNumeric = false
					break
				}
				fieldIDs = append(fieldIDs, fieldID)
			}
			if allNumeric && len(fieldIDs) > 0 {
				slices.Sort(fieldIDs)
				cgInfo.FieldIDs = slices.Compact(fieldIDs)
			}
		}
		cgInfo.Files = make([]string, 0, int(group.num_of_files))
		for _, file := range unsafe.Slice(group.files, int(group.num_of_files)) {
			if file.path == nil || C.GoString(file.path) == "" {
				return nil, merr.WrapErrDataIntegrityMsg("manifest has empty column file path")
			}
			filePath := C.GoString(file.path)
			files.ColumnFiles = append(files.ColumnFiles, filePath)
			cgInfo.Files = append(cgInfo.Files, filePath)
		}
		files.ColumnGroups = append(files.ColumnGroups, cgInfo)
	}
	if manifest.num_voe_groups > 0 && manifest.voe_groups == nil {
		return nil, merr.WrapErrDataIntegrityMsg("manifest has missing VOE groups")
	}
	for _, group := range unsafe.Slice(manifest.voe_groups, manifest.num_voe_groups) {
		paths, err := manifestFilePaths(group.files, int(group.num_files))
		if err != nil {
			return nil, err
		}
		files.VoeFiles = append(files.VoeFiles, paths...)
	}
	numDeltaLogs := int(manifest.delta_logs.num_delta_logs)
	files.DeltaFiles, err = manifestFilePaths(manifest.delta_logs.delta_log_paths, numDeltaLogs)
	if err != nil {
		return nil, err
	}
	if numDeltaLogs > 0 && manifest.delta_logs.delta_log_num_entries != nil {
		for _, entryCount := range unsafe.Slice(manifest.delta_logs.delta_log_num_entries, numDeltaLogs) {
			n := int64(entryCount)
			if n <= 0 {
				continue
			}
			if n > math.MaxInt64-files.DeltaNumRows {
				files.DeltaNumRows = math.MaxInt64
				break
			}
			files.DeltaNumRows += n
		}
	}
	stats := manifest.stats
	if stats.num_stats > 0 && (stats.stat_files == nil || stats.stat_file_counts == nil || stats.stat_keys == nil) {
		return nil, merr.WrapErrDataIntegrityMsg("manifest has missing stats files")
	}
	numStats := int(stats.num_stats)
	counts := unsafe.Slice(stats.stat_file_counts, numStats)
	hasStatMetadata := numStats > 0 &&
		stats.stat_metadata_keys != nil &&
		stats.stat_metadata_values != nil &&
		stats.stat_metadata_counts != nil
	var statKeys []*C.char
	var rawMetaKeys, rawMetaValues []**C.char
	var rawMetaCounts []C.uint32_t
	if hasStatMetadata {
		statKeys = unsafe.Slice(stats.stat_keys, numStats)
		rawMetaKeys = unsafe.Slice(stats.stat_metadata_keys, numStats)
		rawMetaValues = unsafe.Slice(stats.stat_metadata_values, numStats)
		rawMetaCounts = unsafe.Slice(stats.stat_metadata_counts, numStats)
	}
	for i, paths := range unsafe.Slice(stats.stat_files, numStats) {
		values, err := manifestFilePaths(paths, int(counts[i]))
		if err != nil {
			return nil, err
		}
		files.StatsFiles = append(files.StatsFiles, values...)
		if hasStatMetadata && statKeys[i] != nil && isStatsBinlogKey(C.GoString(statKeys[i])) {
			mCount := int(rawMetaCounts[i])
			if mCount > 0 && rawMetaKeys[i] != nil && rawMetaValues[i] != nil {
				mKeys := unsafe.Slice(rawMetaKeys[i], mCount)
				mVals := unsafe.Slice(rawMetaValues[i], mCount)
				for j := range mKeys {
					if mKeys[j] != nil && mVals[j] != nil && C.GoString(mKeys[j]) == "memory_size" {
						if n, parseErr := strconv.ParseInt(C.GoString(mVals[j]), 10, 64); parseErr == nil && n > 0 {
							if n > math.MaxInt64-files.StatsBlobSize {
								files.StatsBlobSize = math.MaxInt64
							} else {
								files.StatsBlobSize += n
							}
						}
					}
				}
			}
		}
	}
	lobs := manifest.lob_files
	if lobs.num_files > 0 && lobs.files == nil {
		return nil, merr.WrapErrDataIntegrityMsg("manifest has missing LOB files")
	}
	for _, lob := range unsafe.Slice(lobs.files, int(lobs.num_files)) {
		if lob.path == nil || C.GoString(lob.path) == "" {
			return nil, merr.WrapErrDataIntegrityMsg("manifest has empty LOB path")
		}
		var props map[string]string
		if numProps := int(lob.num_properties); numProps > 0 && lob.property_keys != nil && lob.property_values != nil {
			cKeys := unsafe.Slice(lob.property_keys, numProps)
			cVals := unsafe.Slice(lob.property_values, numProps)
			props = make(map[string]string, numProps)
			for j := range cKeys {
				if cKeys[j] == nil || cVals[j] == nil {
					continue
				}
				props[C.GoString(cKeys[j])] = C.GoString(cVals[j])
			}
			if len(props) == 0 {
				props = nil
			}
		}
		files.LobFiles = append(files.LobFiles, LobFileInfo{
			Path:          C.GoString(lob.path),
			FieldID:       int64(lob.field_id),
			TotalRows:     int64(lob.total_rows),
			ValidRows:     int64(lob.valid_rows),
			FileSizeBytes: int64(lob.file_size_bytes),
			TotalBytes:    int64(lob.total_bytes),
			Properties:    props,
		})
	}
	files.Indexes, err = storageffi.ManifestIndexInfos(unsafe.Pointer(manifest), manifestPath)
	if err != nil {
		return nil, err
	}
	return files, nil
}

func manifestFilePaths(paths **C.char, count int) ([]string, error) {
	if count > 0 && paths == nil {
		return nil, merr.WrapErrDataIntegrityMsg("manifest has missing file paths")
	}
	result := make([]string, 0, count)
	for _, value := range unsafe.Slice(paths, count) {
		if value == nil || C.GoString(value) == "" {
			return nil, merr.WrapErrDataIntegrityMsg("manifest has empty file path")
		}
		result = append(result, C.GoString(value))
	}
	return result, nil
}

func isStatsBinlogKey(key string) bool {
	idx := strings.LastIndex(key, ".")
	if idx < 0 {
		return false
	}
	prefix := key[:idx]
	if prefix != "bloom_filter" && prefix != "bm25" {
		return false
	}
	_, err := strconv.ParseInt(key[idx+1:], 10, 64)
	return err == nil
}

type LobFileInfo = format.LobFileInfo
