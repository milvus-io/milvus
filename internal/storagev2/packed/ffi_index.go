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

package packed

/*
#cgo pkg-config: milvus_core milvus-storage

#include <stdlib.h>
#include "milvus-storage/ffi_c.h"
*/
import "C"

import (
	"io/fs"
	"sort"
	"strings"
	"unsafe"

	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	sharedstorage "github.com/milvus-io/milvus/pkg/v3/storagev2"
	storageffi "github.com/milvus-io/milvus/pkg/v3/storagev2/ffi"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// ManifestIndexDir is the manifest-relative directory index artifact paths are
// stored against. milvus-storage strips this prefix when it serializes an index
// entry and restores it on read, so a path built relative to
// <basePath>/<ManifestIndexDir> round-trips back to its absolute form.
const ManifestIndexDir = "_index"

// ManifestIndexRelativePath returns a path strictly inside this segment's
// _index directory. New entries must never reference legacy external layouts.
func ManifestIndexRelativePath(basePath, indexPrefix string) (string, error) {
	prefix := strings.TrimRight(basePath, "/") + "/" + ManifestIndexDir + "/"
	relative, ok := strings.CutPrefix(indexPrefix, prefix)
	if basePath == "" || !ok || relative == "." || !fs.ValidPath(relative) {
		return "", merr.WrapErrServiceInternalMsg("index artifact %s is outside segment index directory %s", indexPrefix, prefix)
	}
	return relative, nil
}

// ManifestIndexInfo identifies a completed index artifact registered in a
// StorageV3 manifest. Path is the artifact root, IndexFileKeys are relative to
// it. Properties preserves optional storage metadata from older manifests;
// Milvus publishers use it for artifact facts, never collection parameters.
//
// The index bytes must already exist before this metadata is published. A
// manifest transaction only makes the metadata visible atomically with a new
// manifest revision; it never writes, moves, or deletes index files.
//
// On write Path is relative to <basePath>/_index, without parent traversal.
// On read storage resolves it to a complete artifact key. Existing legacy
// entries can be read but cannot be added or updated with an external path.
type ManifestIndexInfo = sharedstorage.ManifestIndexInfo

// ManifestIndexFilePathInfo projects one manifest index entry into the load
// metadata QueryNode consumes. It returns false for an entry that cannot
// produce a safe file list, which the caller treats as "no manifest artifact".
func ManifestIndexFilePathInfo(segmentID int64, manifestIndex ManifestIndexInfo) (*indexpb.IndexFilePathInfo, bool) {
	return sharedstorage.ManifestIndexFilePathInfo(segmentID, manifestIndex)
}

// ManifestIndexFilePathInfoForSegment validates resolved reader paths against the
// owning segment and storage root. Writers use ManifestIndexFilePathInfo for
// staged relative paths, before milvus-storage resolves them.
func ManifestIndexFilePathInfoForSegment(rootPath string, manifestPath string, collectionID, partitionID, segmentID int64,
	entry ManifestIndexInfo,
) (*indexpb.IndexFilePathInfo, bool) {
	return sharedstorage.ManifestIndexFilePathInfoForSegment(rootPath, manifestPath, collectionID, partitionID, segmentID, entry)
}

// IndexEncryptionProperties records facts about this artifact, not collection configuration.
func IndexEncryptionProperties(state indexpb.IndexEncryptionState) map[string]string {
	return sharedstorage.IndexEncryptionProperties(state)
}

// DropIndexEntry removes one index's metadata from a manifest revision.
//
// milvus-storage drops every entry whose index_id matches, so a drop issued
// from stale metadata could delete a newer artifact published for the same
// user index by a rebuild. ExpectedBuildID closes that window: the drop is
// resolved against the exact revision the transaction is opened at, and is
// rejected when the manifest holds a different build for the index.
type DropIndexEntry struct {
	IndexID         int64
	ExpectedBuildID int64
}

// GetManifestIndexInfos returns all completed index artifacts recorded in a
// StorageV3 manifest.
func GetManifestIndexInfos(
	manifestPath string,
	storageConfig *indexpb.StorageConfig,
) ([]ManifestIndexInfo, error) {
	cManifest, err := GetManifestHandle(manifestPath, storageConfig)
	if err != nil {
		return nil, merr.Wrap(err, "failed to get manifest")
	}
	defer C.loon_manifest_destroy(cManifest)
	return manifestIndexInfos(cManifest, manifestPath)
}

// manifestIndexInfos projects the C index section of an already-open manifest
// handle. The caller owns cManifest.
func manifestIndexInfos(cManifest *C.LoonManifest, manifestPath string) ([]ManifestIndexInfo, error) {
	return storageffi.ManifestIndexInfos(unsafe.Pointer(cManifest), manifestPath)
}

// stageIndexInfo stages one completed index artifact onto a loon transaction.
// Every C allocation is released when this function returns, which is why the
// per-index staging lives in its own function instead of a loop body.
func stageIndexInfo(handle C.LoonTransactionHandle, index ManifestIndexInfo) error {
	if index.Path == "." || !fs.ValidPath(index.Path) {
		return merr.WrapErrServiceInternalMsg("manifest index %d requires a path inside _index: %s", index.IndexID, index.Path)
	}
	for _, key := range index.IndexFileKeys {
		if key == "." || !fs.ValidPath(key) || strings.Contains(key, "/") {
			return merr.WrapErrServiceInternalMsg("manifest index %d requires plain file names: %s", index.IndexID, key)
		}
	}
	cColumnName := C.CString(index.ColumnName)
	defer C.free(unsafe.Pointer(cColumnName))
	cIndexName := C.CString(index.IndexName)
	defer C.free(unsafe.Pointer(cIndexName))
	cIndexType := C.CString(index.IndexType)
	defer C.free(unsafe.Pointer(cIndexType))
	cPath := C.CString(index.Path)
	defer C.free(unsafe.Pointer(cPath))

	cIndexFileKeys, freeFileKeys := newCStringArray(index.IndexFileKeys)
	defer freeFileKeys()

	propertyNames := make([]string, 0, len(index.Properties))
	for key := range index.Properties {
		propertyNames = append(propertyNames, key)
	}
	// Stable ordering keeps a republished manifest byte-identical for the same
	// logical input, which makes the round-trip assertions in tests meaningful.
	sort.Strings(propertyNames)
	propertyValues := make([]string, 0, len(propertyNames))
	for _, key := range propertyNames {
		propertyValues = append(propertyValues, index.Properties[key])
	}
	cPropertyKeys, freePropertyKeys := newCStringArray(propertyNames)
	defer freePropertyKeys()
	cPropertyValues, freePropertyValues := newCStringArray(propertyValues)
	defer freePropertyValues()

	cIndex := C.LoonIndexInfo{
		column_name:                  cColumnName,
		index_name:                   cIndexName,
		index_type:                   cIndexType,
		path:                         cPath,
		field_id:                     C.int64_t(index.FieldID),
		index_id:                     C.int64_t(index.IndexID),
		build_id:                     C.int64_t(index.BuildID),
		index_version:                C.int64_t(index.IndexVersion),
		num_rows:                     C.int64_t(index.NumRows),
		serialized_size:              C.int64_t(index.SerializedSize),
		mem_size:                     C.int64_t(index.MemSize),
		current_index_version:        C.int32_t(index.CurrentIndexVersion),
		current_scalar_index_version: C.int32_t(index.CurrentScalarIndexVersion),
		index_store_path_version:     C.int32_t(index.IndexStorePathVersion),
		index_file_keys:              cIndexFileKeys,
		num_index_file_keys:          C.uint32_t(len(index.IndexFileKeys)),
		property_keys:                cPropertyKeys,
		property_values:              cPropertyValues,
		num_properties:               C.uint32_t(len(propertyNames)),
	}
	if err := HandleLoonFFIResult(C.loon_transaction_add_index_info(handle, &cIndex)); err != nil {
		return merr.WrapErrStorage(err, "commit manifest add_index_info")
	}
	return nil
}

// stageDropIndex stages metadata removal without touching artifact files.
// The lifecycle caller owns the ordering of file deletion and metadata retraction.
func stageDropIndex(handle C.LoonTransactionHandle, indexID int64) error {
	if err := HandleLoonFFIResult(C.loon_transaction_drop_index(handle, C.int64_t(indexID))); err != nil {
		return merr.WrapErrStorage(err, "commit manifest drop_index")
	}
	return nil
}

// newCStringArray copies values into a C array of C strings. The returned
// release function frees the array and every element; it is safe to call once.
func newCStringArray(values []string) (**C.char, func()) {
	if len(values) == 0 {
		return nil, func() {}
	}
	elements := make([]*C.char, 0, len(values))
	for _, value := range values {
		elements = append(elements, C.CString(value))
	}
	arraySize := C.size_t(len(elements)) * C.size_t(unsafe.Sizeof(uintptr(0)))
	array := (**C.char)(C.malloc(arraySize))
	copy(unsafe.Slice(array, len(elements)), elements)
	return array, func() {
		for _, element := range elements {
			C.free(unsafe.Pointer(element))
		}
		C.free(unsafe.Pointer(array))
	}
}
