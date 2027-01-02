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
#include <stdint.h>
#include <stdlib.h>
#include "milvus-storage/ffi_c.h"
#include "milvus-storage/ffi_internal/ffi_error_code.h"
#include "milvus-storage/ffi_exttable_c.h"
#include "arrow/c/abi.h"
#include "arrow/c/helpers.h"
#include "common/type_c.h"
CStatus ReadMilvusTableManifestFieldMapping(const LoonColumnGroups* groups, char** output);

LoonFFIResult loon_milvus_table_append_source_manifests(
    LoonTransactionHandle transaction,
    char** source_manifest_paths,
    const int64_t* source_row_counts,
    size_t num_source_manifests,
    char** target_columns,
    size_t num_target_columns,
    const char* external_source,
    const LoonProperties* properties,
    int has_external_primary_key,
    const char* field_id_mapping);
*/
import "C"

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"maps"
	"path"
	"sort"
	"strconv"
	"strings"
	"unsafe"

	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/storagev2"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const (
	// MilvusTableFieldIDMappingProperty binds target field IDs to physical source columns.
	MilvusTableFieldIDMappingProperty     = "milvus_table.field_id_mapping"
	milvusTableSourceManifestPathProperty = "milvus_table.source_manifest_path"
	milvusTableSourceRowCountProperty     = "milvus_table.source_row_count"
)

// Manifest revision layout, mirroring milvus-storage's kMetadataDir /
// kManifestFileNamePrefix / kManifestFileNameSuffix (cpp/common/layout.h).
const (
	// ManifestDir is the segment-base-relative directory holding every
	// manifest revision of that segment.
	ManifestDir            = storagev2.ManifestDir
	manifestFileNamePrefix = storagev2.ManifestFileNamePrefix
	manifestFileNameSuffix = storagev2.ManifestFileNameSuffix
)

// Fragment represents a data fragment from an external data source.
// A large file (e.g., 10M rows) can be split into multiple fragments.
type Fragment struct {
	FragmentID int64                 // Unique fragment identifier
	FilePath   string                // File path
	StartRow   int64                 // Start row index within the file (inclusive)
	EndRow     int64                 // End row index within the file (exclusive)
	RowCount   int64                 // Number of rows (EndRow - StartRow)
	Deltalogs  []*datapb.FieldBinlog // Source delete logs for milvus-table fragments
	Properties map[string]string     // Immutable file properties shared by splits of the same file
}

type manifestColumnGroup struct {
	Columns   []string
	Fragments []Fragment
	Format    string
}

// paimonFileMetadataProperty carries the opaque per-file descriptor attached
// by the milvus-storage explore pass; its JSON shape is owned by
// milvus-storage and only the routing fields below are interpreted here.
const (
	paimonFileMetadataProperty = "metadata"
	paimonMetadataVersion      = 1
)

type paimonRoutingMetadata struct {
	Version  int    `json:"version"`
	ReadPath string `json:"read_path"`
	Bucket   *int32 `json:"bucket"`
}

func parsePaimonRoutingMetadata(properties map[string]string) (string, paimonRoutingMetadata, error) {
	raw, found := properties[paimonFileMetadataProperty]
	if !found {
		return "", paimonRoutingMetadata{}, merr.WrapErrServiceInternalMsg("Paimon fragment has no metadata descriptor")
	}
	var metadata paimonRoutingMetadata
	if err := json.Unmarshal([]byte(raw), &metadata); err != nil {
		return "", paimonRoutingMetadata{}, merr.WrapErrServiceInternalMsg("invalid Paimon metadata descriptor: %v", err)
	}
	if metadata.Version != paimonMetadataVersion {
		return "", paimonRoutingMetadata{}, merr.WrapErrServiceInternalMsg(
			"unsupported Paimon metadata version %d, expected %d", metadata.Version, paimonMetadataVersion)
	}
	if metadata.ReadPath != "direct-file" && metadata.ReadPath != PaimonDataSplitReadPath {
		return "", paimonRoutingMetadata{}, merr.WrapErrServiceInternalMsg("invalid Paimon read_path %q", metadata.ReadPath)
	}
	return raw, metadata, nil
}

// PaimonRoutingMeta extracts the fields used for fragment splitting and
// segment packing. Paimon fragments must carry valid storage-owned metadata;
// silently treating a malformed DataSplit as a regular file would make it
// splittable and violate its snapshot boundary.
func PaimonRoutingMeta(properties map[string]string) (readPath string, bucket int32, err error) {
	_, metadata, err := parsePaimonRoutingMetadata(properties)
	if err != nil {
		return "", 0, err
	}
	if metadata.ReadPath == PaimonDataSplitReadPath && metadata.Bucket == nil {
		return "", 0, merr.WrapErrServiceInternalMsg("Paimon metadata descriptor has no bucket")
	}
	if metadata.Bucket == nil {
		return metadata.ReadPath, 0, nil
	}
	return metadata.ReadPath, *metadata.Bucket, nil
}

// paimonDirectFileIdentity excludes snapshot_id so an unchanged append-only
// file can retain its segment across refreshes. Every other current or future
// descriptor field remains part of the canonical property hash. DataSplits use
// the unmodified property hash because their descriptors pin a snapshot.
func paimonDirectFileIdentity(f Fragment, base, raw string, metadata paimonRoutingMetadata) (string, bool) {
	if metadata.ReadPath != "direct-file" {
		return "", false
	}

	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.UseNumber()
	var descriptor map[string]any
	if err := decoder.Decode(&descriptor); err != nil {
		return "", false
	}
	delete(descriptor, "snapshot_id")
	canonicalMetadata, err := json.Marshal(descriptor)
	if err != nil {
		return "", false
	}

	properties := maps.Clone(f.Properties)
	properties[paimonFileMetadataProperty] = string(canonicalMetadata)
	return "paimon-direct|" + fragmentIdentityWithProperties(base, properties), true
}

func fragmentIdentityWithProperties(base string, properties map[string]string) string {
	if len(properties) == 0 {
		return base
	}
	keys := make([]string, 0, len(properties))
	for key := range properties {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	var canonical strings.Builder
	for _, key := range keys {
		value := properties[key]
		canonical.WriteString(strconv.Itoa(len(key)))
		canonical.WriteString(":")
		canonical.WriteString(key)
		canonical.WriteString(strconv.Itoa(len(value)))
		canonical.WriteString(":")
		canonical.WriteString(value)
	}
	digest := sha256.Sum256([]byte(canonical.String()))
	return fmt.Sprintf("%s:%x", base, digest)
}

// deltaLakeMetadata identifies the snapshot descriptor emitted by milvus-storage.
// Keep the original properties for hashing so future descriptor fields participate
// in identity without needing to be interpreted here.
type deltaLakeMetadata struct {
	Version         int    `json:"version"`
	TableURI        string `json:"table_uri"`
	SnapshotVersion *int64 `json:"snapshot_version"`
}

func parseDeltaLakeMetadata(properties map[string]string) (deltaLakeMetadata, bool) {
	var metadata deltaLakeMetadata
	if err := json.Unmarshal([]byte(properties["metadata"]), &metadata); err != nil {
		return metadata, false
	}
	return metadata, metadata.Version == 1 && metadata.TableURI != "" &&
		metadata.SnapshotVersion != nil && *metadata.SnapshotVersion >= 0
}

// FragmentIdentity uses immutable file ranges for ordinary external files.
// Source manifests are matched by revision rather than JSON spelling.
// Delta and Paimon also include the descriptor because a deletion vector can change
// the rows in an unchanged physical file. Deltalogs remain outside this identity:
// milvus-table refreshes them in-place.
func FragmentIdentity(f Fragment) string {
	base := fmt.Sprintf("%s:%d:%d", ManifestPathKey(f.FilePath), f.StartRow, f.EndRow)
	if _, ok := parseDeltaLakeMetadata(f.Properties); ok {
		return "deltalake|" + fragmentIdentityWithProperties(base, f.Properties)
	}
	raw, metadata, err := parsePaimonRoutingMetadata(f.Properties)
	if err != nil {
		return base
	}
	if identity, ok := paimonDirectFileIdentity(f, base, raw, metadata); ok {
		return identity
	}
	return fragmentIdentityWithProperties(base, f.Properties)
}

func sameFragmentSet(a, b []Fragment) bool {
	if len(a) != len(b) {
		return false
	}

	seen := make(map[string]int, len(a))
	for _, fragment := range a {
		seen[FragmentIdentity(fragment)]++
	}
	for _, fragment := range b {
		identity := FragmentIdentity(fragment)
		if seen[identity] == 0 {
			return false
		}
		seen[identity]--
	}
	return true
}

func manifestColumnGroupsToFragments(groups []manifestColumnGroup) []Fragment {
	fragments := make([]Fragment, 0)
	seen := make(map[string]struct{})

	for _, group := range groups {
		for _, fragment := range group.Fragments {
			identity := FragmentIdentity(fragment)
			if _, ok := seen[identity]; ok {
				continue
			}
			fragment.FragmentID = int64(len(fragments))
			fragments = append(fragments, fragment)
			seen[identity] = struct{}{}
		}
	}

	return fragments
}

func columnsToAppend(existing []manifestColumnGroup, requested []string, fragments []Fragment) ([]string, error) {
	existingFragments := make(map[string][][]Fragment)
	for _, group := range existing {
		for _, column := range group.Columns {
			existingFragments[column] = append(existingFragments[column], group.Fragments)
		}
	}

	columns := make([]string, 0, len(requested))
	seenAppend := make(map[string]struct{}, len(requested))
	for _, column := range requested {
		if existingSets, ok := existingFragments[column]; ok {
			for _, existingSet := range existingSets {
				if !sameFragmentSet(existingSet, fragments) {
					return nil, merr.WrapErrServiceInternalMsg("column %s already exists with different fragments", column)
				}
			}
			continue
		}
		if _, ok := seenAppend[column]; ok {
			continue
		}
		columns = append(columns, column)
		seenAppend[column] = struct{}{}
	}

	return columns, nil
}

// CreateManifestForSegment creates a manifest file for a segment.
// It creates column groups from fragments and commits them using a transaction.
// Returns the manifest path string that can be stored in SegmentInfo.manifest_path.
func CreateManifestForSegment(
	basePath string,
	columns []string,
	format string,
	fragments []Fragment,
	storageConfig *indexpb.StorageConfig,
) (string, error) {
	return createManifestForSegment(context.Background(), basePath, columns, format, fragments, storageConfig, nil)
}

func createManifestForSegment(ctx context.Context, basePath string, columns []string, format string, fragments []Fragment,
	storageConfig *indexpb.StorageConfig, structBindings map[string]string,
) (string, error) {
	if len(fragments) == 0 {
		return "", merr.WrapErrServiceInternalMsg("fragments cannot be empty")
	}

	// Create column groups from fragments
	columnGroups, err := createColumnGroups(columns, format, fragments)
	if err != nil {
		return "", merr.Wrap(err, "failed to create column groups")
	}
	defer C.loon_column_groups_destroy(columnGroups)

	// Create properties from storage config
	cProperties, err := MakePropertiesFromStorageConfig(storageConfig, nil)
	if err != nil {
		return "", merr.Wrap(err, "failed to create properties")
	}
	defer C.loon_properties_free(cProperties)

	// Begin transaction at the earliest version
	transactionHandle, err := openTransaction(ctx, ManifestJSON{BasePath: basePath, ManifestVersion: ManifestEarliest}, cProperties,
		C.LOON_TRANSACTION_RESOLVE_OVERWRITE, getRetryLimit())
	if err != nil {
		if merr.IsCanceledOrTimeout(err) {
			return "", err
		}
		return "", merr.WrapErrStorage(err, "loon_transaction_open failed")
	}
	defer C.loon_transaction_destroy(transactionHandle)

	// Append files to transaction
	result := C.loon_transaction_append_files(transactionHandle, columnGroups)
	if err := HandleLoonFFIResult(result); err != nil {
		return "", merr.WrapErrStorage(err, "loon_transaction_append_files failed")
	}

	if len(structBindings) > 0 {
		if err := UpdateTransactionStat(transactionHandle, StatEntry{Key: ExternalStructBindingsStatKey, Metadata: structBindings}); err != nil {
			return "", merr.WrapErrStorage(err, "write external Struct bindings")
		}
	}
	manifestPath, err := commitTransaction(transactionHandle, basePath, storageConfig)
	if err != nil {
		return "", merr.WrapErrStorage(err, "loon_transaction_commit failed")
	}
	return manifestPath, nil
}

// CreateMilvusTableManifestFromSegmentManifests builds a target external
// segment manifest by importing source StorageV3 column groups from a Milvus
// snapshot. Real-PK milvus-table segments also import source segment deltas and
// bloom-filter stats; virtual-PK segments skip them because DataNode translates
// source-PK deletes into target virtual-PK deltalogs after manifest creation.
// The source manifests are carried in Fragment.FilePath.
func CreateMilvusTableManifestFromSegmentManifests(
	basePath string,
	columns []string,
	fragments []Fragment,
	storageConfig *indexpb.StorageConfig,
	extfs ExternalSpecContext,
) (string, error) {
	return createMilvusTableManifest(context.Background(), basePath, columns, fragments, storageConfig, extfs, nil)
}

// createMilvusTableManifest stages all target-owned artifacts before importing
// the source. Source bloom-filter stats therefore win duplicate keys, matching
// rebuild-then-carry, while source text/JSON stats are never imported.
func createMilvusTableManifest(
	ctx context.Context,
	basePath string,
	columns []string,
	fragments []Fragment,
	storageConfig *indexpb.StorageConfig,
	extfs ExternalSpecContext,
	updates *ManifestUpdates,
) (string, error) {
	if len(fragments) == 0 {
		return "", merr.WrapErrServiceInternalMsg("fragments cannot be empty")
	}
	if len(fragments) != 1 {
		return "", merr.WrapErrServiceInternalMsg("milvus-table requires exactly one source fragment per target segment, got %d", len(fragments))
	}
	if len(columns) == 0 {
		return "", merr.WrapErrServiceInternalMsg("columns cannot be empty")
	}
	for _, fragment := range fragments {
		if fragment.RowCount <= 0 {
			return "", merr.WrapErrServiceInternalMsg("milvus-table source fragment %s has non-positive row count %d", fragment.FilePath, fragment.RowCount)
		}
	}
	if updates != nil && len(updates.ColumnGroups) > 0 {
		return "", merr.WrapErrDataIntegrityMsg("milvus-table manifest does not support target-local column groups")
	}

	cProperties, err := MakePropertiesFromStorageConfig(storageConfig, nil)
	if err != nil {
		return "", merr.Wrap(err, "failed to create properties")
	}
	defer C.loon_properties_free(cProperties)
	if err := injectExternalSpecProperties(cProperties, extfs.CollectionID, extfs.Source, extfs.Spec); err != nil {
		return "", merr.Wrap(err, "inject extfs")
	}

	cBasePath := C.CString(basePath)
	defer C.free(unsafe.Pointer(cBasePath))
	cExternalSource := C.CString(extfs.Source)
	defer C.free(unsafe.Pointer(cExternalSource))

	cPaths := make([]*C.char, len(fragments))
	cRowCounts := make([]C.int64_t, len(fragments))
	for i, fragment := range fragments {
		cPaths[i] = C.CString(fragment.FilePath)
		cRowCounts[i] = C.int64_t(fragment.RowCount)
	}
	defer func() {
		for _, cPath := range cPaths {
			C.free(unsafe.Pointer(cPath))
		}
	}()

	var cPathsPtr **C.char
	if len(cPaths) > 0 {
		cPathsPtr = &cPaths[0]
	}
	var cRowCountsPtr *C.int64_t
	if len(cRowCounts) > 0 {
		cRowCountsPtr = &cRowCounts[0]
	}

	cColumns := make([]*C.char, len(columns))
	for i, column := range columns {
		cColumns[i] = C.CString(column)
	}
	defer func() {
		for _, cColumn := range cColumns {
			C.free(unsafe.Pointer(cColumn))
		}
	}()

	var cColumnsPtr **C.char
	if len(cColumns) > 0 {
		cColumnsPtr = &cColumns[0]
	}

	// Start from an empty snapshot in the SAME segment namespace. Delta-log
	// updates append, even with OVERWRITE; opening the old version would retain
	// its stale deletes. Version allocation still advances past existing files.
	var handle C.LoonTransactionHandle
	acquireManifestFFI(context.Background())
	err = HandleLoonFFIResult(C.loon_transaction_open(cBasePath, cProperties,
		C.int64_t(ManifestEarliest), C.int64_t(-1), C.LOON_TRANSACTION_RESOLVE_OVERWRITE,
		getRetryLimit(), &handle))
	releaseManifestFFI()
	if err != nil {
		return "", merr.WrapErrStorage(err, "begin milvus-table manifest")
	}
	defer C.loon_transaction_destroy(handle)
	if updates != nil {
		if err := applyManifestUpdates(handle, updates, nil); err != nil {
			return "", err
		}
	}
	hasExternalPrimaryKey := C.int(0)
	if extfs.MilvusTablePKMode.usesExternalPrimaryKey() {
		hasExternalPrimaryKey = C.int(1)
	}
	rawMapping := fragments[0].Properties[MilvusTableFieldIDMappingProperty]
	if strings.IndexByte(rawMapping, 0) >= 0 {
		return "", merr.WrapErrParameterInvalidMsg("milvus-table field mapping contains a NUL byte")
	}
	cFieldIDMapping := C.CString(rawMapping)
	defer C.free(unsafe.Pointer(cFieldIDMapping))
	// The call reads the source segment manifests and writes the new target
	// manifest, blocking this goroutine's OS thread; bound it process-wide.
	// Release before commitTransaction, which acquires its own slot: holding
	// this one through it would nest and deadlock a budget of one.
	acquireManifestFFI(context.Background())
	result := C.loon_milvus_table_append_source_manifests(
		handle,
		cPathsPtr,
		cRowCountsPtr,
		C.size_t(len(cPaths)),
		cColumnsPtr,
		C.size_t(len(cColumns)),
		cExternalSource,
		cProperties,
		hasExternalPrimaryKey,
		cFieldIDMapping,
	)
	releaseManifestFFI()
	unsupported := result.err_code == C.LOON_NOT_SUPPORT
	if err := HandleLoonFFIResult(result); err != nil {
		if unsupported {
			// Translate this import capability error at the milvus-table boundary,
			// retaining the FFI sentinel for existing retry guards.
			return "", merr.WrapErrOperationNotSupported(err, "import milvus-table source columns")
		}
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	// Preserve the committed object's size, as other manifest writers do, while
	// keeping source columns and retained artifacts in this single transaction.
	manifestPath, err := commitTransaction(handle, basePath, storageConfig)
	if err != nil {
		return "", merr.WrapErrStorage(err, "commit milvus-table manifest")
	}
	return manifestPath, nil
}

// createColumnGroups creates storage-owned column groups, including all file properties.
func createColumnGroups(
	columns []string,
	format string,
	fragments []Fragment,
) (*C.LoonColumnGroups, error) {
	// Create C string array for columns
	cColumns := make([]*C.char, len(columns))
	for i, col := range columns {
		cColumns[i] = C.CString(col)
	}
	defer func() {
		for _, c := range cColumns {
			C.free(unsafe.Pointer(c))
		}
	}()

	// Create C string for format
	cFormat := C.CString(format)
	defer C.free(unsafe.Pointer(cFormat))

	// Create C arrays for paths, start indices, and end indices
	cPaths := make([]*C.char, len(fragments))
	cStartIndices := make([]C.int64_t, len(fragments))
	cEndIndices := make([]C.int64_t, len(fragments))
	cFileProperties := make([]C.LoonProperties, len(fragments))
	defer func() {
		for i := range cFileProperties {
			C.loon_properties_free(&cFileProperties[i])
		}
	}()

	for i, f := range fragments {
		cPaths[i] = C.CString(f.FilePath)
		cStartIndices[i] = C.int64_t(f.StartRow)
		cEndIndices[i] = C.int64_t(f.EndRow)
	}
	defer func() {
		for _, p := range cPaths {
			C.free(unsafe.Pointer(p))
		}
	}()

	// Storage copies the per-file properties and owns the resulting column groups.
	for i, fragment := range fragments {
		if len(fragment.Properties) == 0 {
			continue
		}
		cKeys := make([]*C.char, 0, len(fragment.Properties))
		cValues := make([]*C.char, 0, len(fragment.Properties))
		for key, value := range fragment.Properties {
			cKeys = append(cKeys, C.CString(key))
			cValues = append(cValues, C.CString(value))
		}
		result := C.loon_properties_create(&cKeys[0], &cValues[0], C.size_t(len(cKeys)), &cFileProperties[i])
		for j := range cKeys {
			C.free(unsafe.Pointer(cKeys[j]))
			C.free(unsafe.Pointer(cValues[j]))
		}
		if err := HandleLoonFFIResult(result); err != nil {
			return nil, merr.WrapErrStorage(err, "loon_properties_create for fragment failed")
		}
	}

	var outColumnGroups *C.LoonColumnGroups
	var cColumnsPtr **C.char
	var cPathsPtr **C.char
	var cStartIndicesPtr *C.int64_t
	var cEndIndicesPtr *C.int64_t
	var cFilePropertiesPtr *C.LoonProperties

	if len(cColumns) > 0 {
		cColumnsPtr = &cColumns[0]
	}
	if len(cPaths) > 0 {
		cPathsPtr = &cPaths[0]
	}
	if len(fragments) > 0 {
		cStartIndicesPtr = &cStartIndices[0]
		cEndIndicesPtr = &cEndIndices[0]
		cFilePropertiesPtr = &cFileProperties[0]
	}

	result := C.loon_column_groups_create(
		cColumnsPtr,
		C.size_t(len(columns)),
		cFormat,
		cPathsPtr,
		cStartIndicesPtr,
		cEndIndicesPtr,
		cFilePropertiesPtr,
		C.size_t(len(fragments)),
		&outColumnGroups,
	)

	if err := HandleLoonFFIResult(result); err != nil {
		return nil, merr.WrapErrStorage(err, "loon_column_groups_create failed")
	}

	return outColumnGroups, nil
}

// GetManifestFieldIDs reads numeric field IDs stored as column names in a
// StorageV3 manifest.
func GetManifestFieldIDs(manifestPath string, storageConfig *indexpb.StorageConfig) (map[int64]struct{}, error) {
	manifest, err := GetManifestHandle(manifestPath, storageConfig)
	if err != nil {
		return nil, err
	}
	defer C.loon_manifest_destroy(manifest)
	return manifestFieldIDsFromColumnGroups(manifestPath, &manifest.column_groups)
}

// GetSchemaBumpFields reads physical columns and external TEXT owners from
// the same revision. The target schema no longer identifies a dropped TEXT
// field, and inline-only TEXT has no LOB references to retire.
func GetSchemaBumpFields(path string, config *indexpb.StorageConfig) (columns, lobFields map[int64]struct{}, err error) {
	manifest, err := GetManifestHandle(path, config)
	if err != nil {
		return nil, nil, err
	}
	if manifest == nil {
		return nil, nil, merr.WrapErrDataIntegrityMsg("nil manifest for %s", path)
	}
	defer C.loon_manifest_destroy(manifest)
	columns, err = manifestFieldIDsFromColumnGroups(path, &manifest.column_groups)
	if err != nil {
		return nil, nil, err
	}
	lobFields, err = manifestLOBFieldIDs(manifest)
	return columns, lobFields, err
}

func manifestLOBFieldIDs(manifest *C.LoonManifest) (map[int64]struct{}, error) {
	files := &manifest.lob_files
	if files.num_files == 0 {
		return nil, nil
	}
	if files.files == nil {
		return nil, merr.WrapErrDataIntegrityMsg("manifest LOB array missing for %d files", files.num_files)
	}
	fields := make(map[int64]struct{})
	for _, file := range unsafe.Slice(files.files, int(files.num_files)) {
		fields[int64(file.field_id)] = struct{}{}
	}
	return fields, nil
}

func manifestFieldIDsFromColumnGroups(manifestPath string, cgroups *C.LoonColumnGroups) (map[int64]struct{}, error) {
	fields := make(map[int64]struct{})
	err := visitManifestColumnNames(manifestPath, cgroups, func(columnName string) error {
		fieldID, err := strconv.ParseInt(columnName, 10, 64)
		if err != nil {
			return merr.WrapErrStorage(err, "invalid manifest column name %q", columnName)
		}
		fields[fieldID] = struct{}{}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return fields, nil
}

func visitManifestColumnNames(manifestPath string, cgroups *C.LoonColumnGroups, visit func(string) error) error {
	if cgroups.column_group_array == nil && cgroups.num_of_column_groups > 0 {
		return merr.WrapErrServiceInternalMsg("column_group_array is nil but num_of_column_groups is %d", cgroups.num_of_column_groups)
	}

	cgArray := unsafe.Slice(cgroups.column_group_array, int(cgroups.num_of_column_groups))
	for i := range cgArray {
		cg := &cgArray[i]
		if cg.num_of_columns == 0 {
			mlog.RatedWarn(context.TODO(), 1, "manifest contains an empty column group",
				mlog.String("manifestPath", manifestPath),
				mlog.Int("columnGroupIndex", i))
			continue
		}
		if cg.columns == nil {
			return merr.WrapErrServiceInternalMsg(
				"columns array is nil but num_of_columns is %d in column group %d", cg.num_of_columns, i)
		}
		columns := unsafe.Slice(cg.columns, int(cg.num_of_columns))
		for j, column := range columns {
			if column == nil {
				return merr.WrapErrServiceInternalMsg(
					"nil column name in column group %d at index %d", i, j)
			}
			if err := visit(C.GoString(column)); err != nil {
				return err
			}
		}
	}
	return nil
}

// ReadFragmentsFromManifest reads fragment info from a manifest path.
// This function wraps the C exttable_read_column_groups call.
//
// The manifestPath is a JSON string like {"ver":1,"base_path":"external/.../segments/..."}.
// The actual manifest file is at: base_path/_metadata/manifest-{ver}.avro
// When columns is non-empty, only column groups containing at least one of the
// requested columns are considered.
func ReadFragmentsFromManifest(
	manifestPath string,
	storageConfig *indexpb.StorageConfig,
	columns []string,
) ([]Fragment, error) {
	groups, err := readColumnGroupsFromManifest(manifestPath, storageConfig)
	if err != nil {
		return nil, err
	}
	return projectManifestFragments(groups, columns), nil
}

func projectManifestFragments(groups []manifestColumnGroup, columns []string) []Fragment {
	if len(columns) > 0 {
		columnSet := make(map[string]struct{}, len(columns))
		for _, column := range columns {
			columnSet[column] = struct{}{}
		}

		filtered := make([]manifestColumnGroup, 0, len(groups))
		for _, group := range groups {
			if manifestColumnGroupHasAnyColumn(group, columnSet) {
				filtered = append(filtered, group)
			}
		}
		groups = filtered
	}
	return manifestColumnGroupsToFragments(groups)
}

// ManifestHasColumns returns true when the manifest contains every requested
// column in any column group.
func ManifestHasColumns(
	manifestPath string,
	storageConfig *indexpb.StorageConfig,
	columns []string,
) (bool, error) {
	missing, err := ManifestMissingColumns(manifestPath, storageConfig, columns)
	return err == nil && len(missing) == 0, err
}

// ManifestMissingColumns returns requested columns absent from every column
// group, in request order. Read failures are not evidence that columns are absent.
func ManifestMissingColumns(
	manifestPath string,
	storageConfig *indexpb.StorageConfig,
	columns []string,
) ([]string, error) {
	if len(columns) == 0 {
		return nil, nil
	}
	groups, err := readColumnGroupsFromManifest(manifestPath, storageConfig)
	if err != nil {
		return nil, err
	}
	return missingColumnsInGroups(groups, columns), nil
}

// ManifestMissingColumnsAndStructBindings inspects one manifest revision for
// both absent physical columns and missing ordinary external Struct bindings.
func ManifestMissingColumnsAndStructBindings(
	ctx context.Context,
	manifestPath string,
	storageConfig *indexpb.StorageConfig,
	columns []string,
	expectedBindings map[string]string,
	hasAddedStructChild bool,
) ([]string, bool, error) {
	if len(columns) == 0 && len(expectedBindings) == 0 {
		return nil, false, nil
	}
	manifest, err := getManifestHandle(ctx, manifestPath, storageConfig, ExternalSpecContext{}, nil)
	if err != nil {
		return nil, false, err
	}
	if manifest == nil {
		return nil, false, merr.WrapErrServiceInternalMsg("reading manifest %s returned nil", manifestPath)
	}
	defer C.loon_manifest_destroy(manifest)

	var missing []string
	if len(columns) > 0 {
		groups, err := decodeManifestColumnGroups(manifestPath, manifest)
		if err != nil {
			return nil, false, err
		}
		missing = missingColumnsInGroups(groups, columns)
	}
	var missingBindings bool
	if len(expectedBindings) > 0 {
		stats, err := decodeManifestStats(manifest, manifestPath)
		if err != nil {
			return nil, false, err
		}
		missingBindings = hasMissingStructBindings(stats, expectedBindings, hasAddedStructChild)
	}
	return missing, missingBindings, nil
}

// readOrdinaryExternalRefreshFragments opens one manifest revision once to
// extract its fragments, missing physical columns, and whether ordinary
// external Struct bindings need patching, avoiding a second manifest open per
// retained segment even after DataCoord restart strips fake binlogs.
func readOrdinaryExternalRefreshFragments(
	ctx context.Context,
	manifestPath string,
	config *indexpb.StorageConfig,
	columns []string,
	expectedBindings map[string]string,
	hasAddedStructChild bool,
) ([]Fragment, []string, bool, error) {
	manifest, err := getManifestHandle(ctx, manifestPath, config, ExternalSpecContext{}, nil)
	if err != nil {
		return nil, nil, false, err
	}
	if manifest == nil {
		return nil, nil, false, merr.WrapErrServiceInternalMsg("reading manifest %s returned nil", manifestPath)
	}
	defer C.loon_manifest_destroy(manifest)

	groups, err := decodeManifestColumnGroups(manifestPath, manifest)
	if err != nil {
		return nil, nil, false, err
	}
	stats, err := decodeManifestStats(manifest, manifestPath)
	if err != nil {
		return nil, nil, false, err
	}
	return projectManifestFragments(groups, columns),
		missingColumnsInGroups(groups, columns),
		hasMissingStructBindings(stats, expectedBindings, hasAddedStructChild),
		nil
}

func missingColumnsInGroups(groups []manifestColumnGroup, columns []string) []string {
	required := make(map[string]struct{}, len(columns))
	for _, column := range columns {
		required[column] = struct{}{}
	}
	for _, group := range groups {
		for _, column := range group.Columns {
			delete(required, column)
		}
	}
	var missing []string
	for _, column := range columns {
		if _, ok := required[column]; ok {
			missing = append(missing, column)
			delete(required, column)
		}
	}
	return missing
}

// readMilvusTableRefreshFragments uses the same revision for fragment identity
// and logical binding validation, before the caller decides whether to reuse it.
func readMilvusTableRefreshFragments(manifestPath string, config *indexpb.StorageConfig, columns []string, expected map[string]string) ([]Fragment, []string, error) {
	manifest, err := GetManifestHandle(manifestPath, config)
	if err != nil {
		return nil, nil, err
	}
	if manifest == nil {
		return nil, nil, merr.WrapErrDataIntegrityMsg("nil milvus-table manifest")
	}
	defer C.loon_manifest_destroy(manifest)
	groups, err := decodeManifestColumnGroups(manifestPath, manifest)
	if err != nil {
		return nil, nil, err
	}
	var encoded *C.char
	status := C.ReadMilvusTableManifestFieldMapping(&manifest.column_groups, &encoded)
	if err := ConsumeCStatusIntoError(&status); err != nil {
		return nil, nil, err
	}
	defer C.free(unsafe.Pointer(encoded))
	// The native resolver validates both explicit bindings and legacy identity.
	var previous map[string]string
	if err := json.Unmarshal([]byte(C.GoString(encoded)), &previous); err != nil {
		return nil, nil, merr.Wrap(err, "decode validated manifest mapping")
	}
	var missing []string
	for target, physical := range expected {
		old, exists := previous[target]
		if !exists {
			missing = append(missing, target)
			continue
		}
		if old != physical {
			return nil, nil, merr.WrapErrParameterInvalidMsg("milvus-table source Field ID changed for target field %s: previous=%s, snapshot=%s", target, old, physical)
		}
	}
	sort.Strings(missing)
	return projectManifestFragments(groups, columns), missing, nil
}

// readManifestColumnGroupEntries copies selected column-group metadata into
// Go-owned descriptors. Unlike Fragment, ColumnGroupEntry preserves all file
// properties (including file_size and footer_size), so the native manifest can
// be released here without losing metadata needed by Parquet/Vortex readers.
// Mixed groups are rejected: changing their column lists would not project the
// underlying files.
func readManifestColumnGroupEntries(
	manifestPath string,
	storageConfig *indexpb.StorageConfig,
	columns []string,
) ([]ColumnGroupEntry, error) {
	manifest, err := GetManifestHandle(manifestPath, storageConfig)
	if err != nil {
		return nil, merr.Wrap(err, "read source manifest column groups")
	}
	if manifest == nil {
		return nil, merr.WrapErrDataIntegrityMsg("source manifest %s is nil", manifestPath)
	}
	defer C.loon_manifest_destroy(manifest)
	groups, err := columnGroupEntriesFromC(&manifest.column_groups)
	if err != nil {
		// The shared decoder also handles writer output. At this boundary its
		// shape errors describe corrupt persisted metadata, not a writer failure.
		return nil, merr.WrapErrDataIntegrity(err, "decode column groups from manifest %s", manifestPath)
	}

	required := make(map[string]struct{}, len(columns))
	for _, column := range columns {
		required[column] = struct{}{}
	}
	missing := make(map[string]struct{}, len(required))
	for column := range required {
		missing[column] = struct{}{}
	}

	var selected []ColumnGroupEntry
	for index, group := range groups {
		matched := false
		hasUnexpectedColumn := false
		for _, column := range group.Columns {
			if _, ok := required[column]; ok {
				matched = true
				delete(missing, column)
				continue
			}
			hasUnexpectedColumn = true
		}
		if !matched {
			continue
		}
		if hasUnexpectedColumn {
			return nil, merr.WrapErrDataIntegrityMsg(
				"manifest %s mixes requested columns with unrelated columns in column group %d",
				manifestPath,
				index,
			)
		}
		if len(group.Files) == 0 {
			return nil, merr.WrapErrDataIntegrityMsg("manifest %s column group %d has no files", manifestPath, index)
		}
		if group.Format == "" {
			return nil, merr.WrapErrDataIntegrityMsg("manifest %s column group %d has files but no format", manifestPath, index)
		}
		selected = append(selected, group)
	}

	if len(missing) > 0 {
		missingColumns := make([]string, 0, len(missing))
		for column := range missing {
			missingColumns = append(missingColumns, column)
		}
		sort.Strings(missingColumns)
		return nil, merr.WrapErrDataIntegrityMsg(
			"manifest %s is missing columns %v",
			manifestPath,
			missingColumns,
		)
	}
	return selected, nil
}

// MilvusTableRefreshResult contains the manifest committed by a column or delete
// refresh and its scheduling metadata. An error always returns an empty result.
type MilvusTableRefreshResult struct {
	ManifestPath  string
	TextStatsLogs map[int64]*datapb.TextIndexStats
	JSONKeyStats  map[int64]*datapb.JsonKeyStats
}

// RefreshMilvusTableManifest rebuilds source columns, the complete new delete
// set, and retained target-local stats/indexes in one transaction. Callers must
// prove that L1 rows/order are unchanged. deltaLogs contains L0 overlays in
// real-PK mode, or ALL translated deletes in virtual-PK mode; only real-PK mode
// additionally imports deletes from the source manifests.
func RefreshMilvusTableManifest(
	ctx context.Context,
	oldManifestPath string,
	columns []string,
	fragments []Fragment,
	storageConfig *indexpb.StorageConfig,
	extfs ExternalSpecContext,
	deltaLogs []DeltaLogEntry,
) (MilvusTableRefreshResult, error) {
	basePath, _, err := UnmarshalManifestPath(oldManifestPath)
	if err != nil {
		return MilvusTableRefreshResult{}, merr.WrapErrDataIntegrity(err, "parse refresh manifest path")
	}
	if err := ctx.Err(); err != nil {
		return MilvusTableRefreshResult{}, err
	}
	updates := &ManifestUpdates{DeltaLogs: deltaLogs}
	stats, err := GetManifestStats(oldManifestPath, storageConfig)
	if err != nil {
		return MilvusTableRefreshResult{}, merr.Wrap(err, "read retained manifest stats")
	}
	keys := make([]string, 0, len(stats))
	for key := range stats {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		stat := stats[key]
		updates.Stats = append(updates.Stats, StatEntry{
			Key: key, Files: stat.Paths, Metadata: stat.Metadata,
			FileSize: stat.FileSize, MemorySize: stat.MemorySize,
		})
	}
	updates.Indexes, err = GetManifestIndexInfos(oldManifestPath, storageConfig)
	if err != nil {
		return MilvusTableRefreshResult{}, merr.Wrap(err, "read retained manifest indexes")
	}
	// Completed indexes may live only in the manifest, with no Finished task
	// record in etcd. Preserve them as well as stats so DataCoord can recover
	// them after restart. Rows and the segment namespace are unchanged here.
	for i := range updates.Indexes {
		// Readers resolve index paths to complete keys, but writers require a
		// path relative to <base>/_index. Re-encode it without moving artifacts;
		// writing the resolved key directly would root remote keys twice.
		updates.Indexes[i].Path, err = ManifestIndexRelativePath(basePath, updates.Indexes[i].Path)
		if err != nil {
			return MilvusTableRefreshResult{}, merr.Wrap(err, "prepare retained manifest index path")
		}
	}

	// The source importer only replaces bloom-filter stats. All text/JSON entries
	// in the final transaction are exactly the retained entries above, so their
	// placeholders can be resolved before committing, without a fallible reread
	// of the newly written manifest. Never copy the old SegmentInfo placeholders:
	// they may already be missing even though the manifest contains usable stats.
	textStats, jsonStats := resolveManifestStatsPlaceholders(oldManifestPath, stats)
	manifestPath, err := createMilvusTableManifest(ctx, basePath, columns, fragments, storageConfig, extfs, updates)
	if err != nil {
		return MilvusTableRefreshResult{}, err
	}
	// TODO: Reconcile concurrent stats updates in a follow-up. OVERWRITE uses the
	// dispatched snapshot; propagate BaseManifest to DataCoord, reject stale
	// refresh results, and retry on version drift before publishing this result.
	return MilvusTableRefreshResult{
		ManifestPath:  manifestPath,
		TextStatsLogs: textStats,
		JSONKeyStats:  jsonStats,
	}, nil
}

// ResolveManifestSingleWriterFormat returns the single-policy writer format
// constrained by an existing manifest. When no committed manifest column group
// overlaps columns, fallbackFormat is returned.
func ResolveManifestSingleWriterFormat(
	manifestPath string,
	storageConfig *indexpb.StorageConfig,
	columns []string,
	fallbackFormat string,
) (string, error) {
	if manifestPath == "" {
		return fallbackFormat, nil
	}
	_, version, err := UnmarshalManifestPath(manifestPath)
	if err != nil {
		return "", err
	}
	if version == ManifestEarliest {
		return fallbackFormat, nil
	}

	columnSet := make(map[string]struct{}, len(columns))
	for _, column := range columns {
		columnSet[column] = struct{}{}
	}

	groups, err := readColumnGroupsFromManifest(manifestPath, storageConfig)
	if err != nil {
		return "", err
	}

	formats := make(map[string]struct{})
	for _, group := range groups {
		if len(group.Fragments) == 0 {
			continue
		}
		if len(columnSet) > 0 && !manifestColumnGroupHasAnyColumn(group, columnSet) {
			continue
		}
		formats[group.Format] = struct{}{}
	}
	if len(formats) == 0 {
		return fallbackFormat, nil
	}
	if len(formats) > 1 {
		return "", merr.WrapErrDataIntegrityMsg("mixed writer formats: single writer columns %v overlap mixed formats in manifest %s: %s",
			columns, manifestPath, formatSetString(formats))
	}
	for format := range formats {
		return format, nil
	}
	return fallbackFormat, nil
}

func manifestColumnGroupHasAnyColumn(group manifestColumnGroup, columns map[string]struct{}) bool {
	for _, column := range group.Columns {
		if _, ok := columns[column]; ok {
			return true
		}
	}
	return false
}

// ManifestFilePath returns the object-storage path of the manifest file a
// marshaled manifest pointer refers to. Callers that need to ask storage
// whether a revision still exists use it instead of re-deriving the layout.
func ManifestFilePath(manifestPath string) (string, error) {
	basePath, version, err := UnmarshalManifestPath(manifestPath)
	if err != nil {
		return "", merr.Wrap(err, "failed to parse manifest path")
	}
	if basePath == "" {
		return "", merr.WrapErrServiceInternalMsg("manifest path %s has an empty base path", manifestPath)
	}
	return storagev2.ManifestObjectPath(basePath, version), nil
}

// IsManifestRevisionObject reports whether an object path names a manifest
// revision file inside a segment's manifest directory.
//
// A caller that copies a segment directory wholesale needs this to tell the
// revision files apart from the data it is copying: milvus-storage discovers
// the current version by listing ManifestDir and taking the highest revision
// number it finds to allocate the next revision number. OVERWRITE applies the
// updates to the explicitly selected input revision, which determines contents.
func IsManifestRevisionObject(objectPath string) bool {
	dir, name := path.Split(objectPath)
	if path.Base(path.Clean(dir)) != ManifestDir {
		return false
	}
	return strings.HasPrefix(name, manifestFileNamePrefix) &&
		strings.HasSuffix(name, manifestFileNameSuffix)
}

func readColumnGroupsFromManifest(
	manifestPath string,
	storageConfig *indexpb.StorageConfig,
) ([]manifestColumnGroup, error) {
	manifest, err := GetManifestHandle(manifestPath, storageConfig)
	if err != nil {
		return nil, merr.Wrap(err, "failed to read manifest")
	}
	if manifest == nil {
		return nil, merr.WrapErrServiceInternalMsg("reading manifest %s returned nil", manifestPath)
	}
	defer C.loon_manifest_destroy(manifest)

	return decodeManifestColumnGroups(manifestPath, manifest)
}

func decodeManifestColumnGroups(manifestPath string, manifest *C.LoonManifest) ([]manifestColumnGroup, error) {
	cgroups := &manifest.column_groups
	manifestDeltalogs, err := deltaLogsFromManifest(manifestPath, manifest)
	if err != nil {
		return nil, merr.Wrapf(err, "read delta logs from manifest %s", manifestPath)
	}
	if cgroups.column_group_array == nil && cgroups.num_of_column_groups > 0 {
		return nil, merr.WrapErrServiceInternalMsg("column_group_array is nil but num_of_column_groups is %d", cgroups.num_of_column_groups)
	}
	if cgroups.column_group_array == nil {
		return nil, nil
	}

	groups := make([]manifestColumnGroup, 0, int(cgroups.num_of_column_groups))
	cgArray := unsafe.Slice(cgroups.column_group_array, int(cgroups.num_of_column_groups))
	for i := range cgArray {
		cg := &cgArray[i]
		group := manifestColumnGroup{}

		if cg.columns == nil && cg.num_of_columns > 0 {
			return nil, merr.WrapErrServiceInternalMsg("columns array is nil but num_of_columns is %d in column group %d", cg.num_of_columns, i)
		}
		if cg.columns != nil {
			columnArray := unsafe.Slice(cg.columns, int(cg.num_of_columns))
			group.Columns = make([]string, 0, len(columnArray))
			for j, cColumn := range columnArray {
				if cColumn == nil {
					mlog.Warn(context.TODO(), "column name is nil in readColumnGroupsFromManifest",
						mlog.Int("columnGroupIndex", i),
						mlog.Int("columnIndex", j))
					continue
				}
				group.Columns = append(group.Columns, C.GoString(cColumn))
			}
		}

		if cg.files == nil && cg.num_of_files > 0 {
			return nil, merr.WrapErrServiceInternalMsg("files array is nil but num_of_files is %d in column group %d", cg.num_of_files, i)
		}
		if cg.num_of_files > 0 {
			if cg.format == nil {
				return nil, merr.WrapErrDataIntegrityMsg("manifest column group %d has files but nil format", i)
			}
			group.Format = C.GoString(cg.format)
			if group.Format == "" {
				return nil, merr.WrapErrDataIntegrityMsg("manifest column group %d has files but empty format", i)
			}
		}
		if cg.files != nil {
			fileArray := unsafe.Slice(cg.files, int(cg.num_of_files))
			group.Fragments = make([]Fragment, 0, len(fileArray))
			for j := range fileArray {
				file := &fileArray[j]

				if file.path == nil {
					mlog.Warn(context.TODO(), "file path is nil in readColumnGroupsFromManifest",
						mlog.Int("columnGroupIndex", i),
						mlog.Int("fileIndex", j))
					continue
				}

				filePath := C.GoString(file.path)
				startRow := int64(file.start_index)
				endRow := int64(file.end_index)

				sourceManifestPath := columnGroupFileProperty(file, milvusTableSourceManifestPathProperty)
				if sourceManifestPath != "" {
					rowCountText := columnGroupFileProperty(file, milvusTableSourceRowCountProperty)
					rowCount, err := strconv.ParseInt(rowCountText, 10, 64)
					if err != nil || rowCount <= 0 {
						return nil, merr.WrapErrServiceInternalMsg("invalid milvus-table source row count %q for %s", rowCountText, sourceManifestPath)
					}
					group.Fragments = append(group.Fragments, Fragment{
						FragmentID: int64(len(group.Fragments)),
						FilePath:   sourceManifestPath,
						StartRow:   0,
						EndRow:     rowCount,
						RowCount:   rowCount,
						Deltalogs:  manifestDeltalogs,
					})
					continue
				}

				properties, err := columnGroupFileProperties(file)
				if err != nil {
					return nil, merr.Wrapf(err, "column group %d file %d", i, j)
				}
				group.Fragments = append(group.Fragments, Fragment{
					FragmentID: int64(len(group.Fragments)),
					FilePath:   filePath,
					StartRow:   startRow,
					EndRow:     endRow,
					RowCount:   endRow - startRow,
					Properties: properties,
				})
			}
		}

		groups = append(groups, group)
	}

	return groups, nil
}

// ReadManifestColumnGroups returns the serializable column-group descriptors
// of the manifest revision pointed to by manifestPath. It is the exported
// counterpart of readColumnGroupsFromManifest, used for pre-commit descriptor
// comparison — e.g. detecting an already-applied backfill delta before a
// replay would re-add a column that milvus-storage rejects on existing columns.
func ReadManifestColumnGroups(manifestPath string, storageConfig *indexpb.StorageConfig) ([]ColumnGroupEntry, error) {
	groups, err := readColumnGroupsFromManifest(manifestPath, storageConfig)
	if err != nil {
		return nil, err
	}
	out := make([]ColumnGroupEntry, 0, len(groups))
	for _, g := range groups {
		files := make([]ColumnGroupFileEntry, 0, len(g.Fragments))
		for _, f := range g.Fragments {
			files = append(files, ColumnGroupFileEntry{
				Path:       f.FilePath,
				StartIndex: f.StartRow,
				EndIndex:   f.EndRow,
				Properties: f.Properties,
			})
		}
		out = append(out, ColumnGroupEntry{Columns: g.Columns, Format: g.Format, Files: files})
	}
	return out, nil
}

func deltaLogsFromManifest(manifestPath string, manifest *C.LoonManifest) ([]*datapb.FieldBinlog, error) {
	if manifest == nil {
		return nil, nil
	}
	numDeltaLogs := int(manifest.delta_logs.num_delta_logs)
	if numDeltaLogs == 0 {
		return nil, nil
	}
	if manifest.delta_logs.delta_log_paths == nil || manifest.delta_logs.delta_log_num_entries == nil ||
		manifest.delta_logs.file_sizes == nil || manifest.delta_logs.memory_sizes == nil {
		return nil, merr.WrapErrDataIntegrityMsg(
			"manifest %s has %d delta logs but is missing delta log paths, entry counts or sizes",
			manifestPath,
			numDeltaLogs,
		)
	}
	cPaths := unsafe.Slice(manifest.delta_logs.delta_log_paths, numDeltaLogs)
	cNumEntries := unsafe.Slice(manifest.delta_logs.delta_log_num_entries, numDeltaLogs)
	fileSizes := unsafe.Slice(manifest.delta_logs.file_sizes, numDeltaLogs)
	memorySizes := unsafe.Slice(manifest.delta_logs.memory_sizes, numDeltaLogs)
	binlogs := make([]*datapb.Binlog, 0, numDeltaLogs)
	for i, cPath := range cPaths {
		entriesNum := int64(cNumEntries[i])
		path := ""
		if cPath != nil {
			path = C.GoString(cPath)
		}
		if err := validateDeltaLogMetadata(manifestPath, path, entriesNum); err != nil {
			return nil, err
		}
		if strings.TrimSpace(path) == "" {
			continue
		}
		binlogs = append(binlogs, &datapb.Binlog{
			LogPath:    path,
			EntriesNum: entriesNum,
			LogSize:    int64(fileSizes[i]),
			MemorySize: int64(memorySizes[i]),
		})
	}
	if len(binlogs) == 0 {
		return nil, nil
	}
	return []*datapb.FieldBinlog{{Binlogs: binlogs}}, nil
}

func columnGroupFileProperty(file *C.LoonColumnGroupFile, key string) string {
	if file == nil || file.num_properties == 0 || file.property_keys == nil || file.property_values == nil {
		return ""
	}
	keys := unsafe.Slice(file.property_keys, int(file.num_properties))
	values := unsafe.Slice(file.property_values, int(file.num_properties))
	for i, cKey := range keys {
		if cKey == nil || C.GoString(cKey) != key || values[i] == nil {
			continue
		}
		return C.GoString(values[i])
	}
	return ""
}

func AppendSegmentManifestColumns(
	ctx context.Context,
	oldManifestPath string,
	format string,
	columns []string,
	fragments []Fragment,
	storageConfig *indexpb.StorageConfig,
) (string, error) {
	return PatchExternalSegmentManifest(ctx, oldManifestPath, format, columns, fragments, nil, storageConfig)
}

func PatchExternalSegmentManifest(ctx context.Context, oldManifestPath, format string, columns []string,
	fragments []Fragment, structBindings map[string]string, storageConfig *indexpb.StorageConfig,
) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	updates := &ManifestUpdates{}
	if len(structBindings) > 0 {
		updates.Stats = []StatEntry{{Key: ExternalStructBindingsStatKey, Metadata: structBindings}}
	}
	if len(columns) > 0 {
		groups, err := missingColumnGroups(oldManifestPath, format, columns, fragments, storageConfig)
		if err != nil {
			return "", err
		}
		if groups != nil {
			defer groups.Destroy()
			updates.NewFiles = groups
		}
	}
	// Use OVERWRITE from the catalog-authoritative base revision so unpublished
	// orphan revisions in object storage never block refresh; DataCoord enforces
	// exact base-manifest CAS before publishing the patched segment to catalog.
	return CommitManifestUpdates(oldManifestPath, storageConfig, updates)
}

func missingColumnGroups(oldManifestPath, format string, columns []string, fragments []Fragment, storageConfig *indexpb.StorageConfig) (*ColumnGroups, error) {
	if len(fragments) == 0 {
		return nil, merr.WrapErrServiceInternalMsg("fragments cannot be empty")
	}

	existingGroups, err := readColumnGroupsFromManifest(oldManifestPath, storageConfig)
	if err != nil {
		return nil, merr.Wrap(err, "failed to read manifest column groups")
	}

	columns, err = columnsToAppend(existingGroups, columns, fragments)
	if err != nil {
		return nil, err
	}
	if len(columns) == 0 {
		return nil, nil
	}

	columnGroups, err := createColumnGroups(columns, format, fragments)
	if err != nil {
		return nil, merr.Wrap(err, "failed to create column groups")
	}
	if columnGroups == nil {
		return nil, merr.WrapErrServiceInternalMsg("loon_column_groups_create returned nil column groups")
	}

	newFiles := &ColumnGroups{
		cColumnGroups:      columnGroups,
		addNewColumnGroups: true,
	}

	if columnGroups.column_group_array == nil && columnGroups.num_of_column_groups > 0 {
		count := columnGroups.num_of_column_groups
		newFiles.Destroy()
		return nil, merr.WrapErrServiceInternalMsg("column_group_array is nil but num_of_column_groups is %d", count)
	}

	return newFiles, nil
}

func formatSetString(formats map[string]struct{}) string {
	values := make([]string, 0, len(formats))
	for format := range formats {
		values = append(values, format)
	}
	sort.Strings(values)
	return strings.Join(values, ",")
}
