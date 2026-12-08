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
#include "milvus-storage/ffi_exttable_c.h"
#include "milvus-storage/ffi_filesystem_c.h"
#include "storage/loon_ffi/external_spec_c.h"
#include "arrow/c/abi.h"
#include "arrow/c/helpers.h"
*/
import "C"

import (
	"context"
	"net/url"
	"path"
	"sort"
	"strings"
	"unsafe"

	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	snapshotio "github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec/specutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// formatExtensions maps format names to their expected file extensions.
// lance-table is directory-based and not included (no extension filtering needed).
var formatExtensions = map[string]string{
	"parquet": ".parquet",
	"vortex":  ".vortex",
}

// filterFileInfosByFormat filters out files that don't match the expected format extension.
// Returns the filtered list and the count of skipped files.
func filterFileInfosByFormat(fileInfos []FileInfo, format string) ([]FileInfo, int) {
	ext, ok := formatExtensions[format]
	if !ok {
		return fileInfos, 0
	}
	filtered := make([]FileInfo, 0, len(fileInfos))
	for _, fi := range fileInfos {
		if strings.HasSuffix(strings.ToLower(fi.FilePath), ext) {
			filtered = append(filtered, fi)
		}
	}
	return filtered, len(fileInfos) - len(filtered)
}

// NormalizeFileInfos returns the manifest file list as it must be seen by
// every consumer of the explore manifest: sorted lexicographically by
// FilePath, then filtered to the requested format. Sorting is mandatory
// because the underlying arrow filesystem GetFileInfo gives no ordering
// guarantee — without it, DataCoord and DataNode would slice the same
// fileIndex range against different orderings and pick different files
// (leading to silent data loss or "Invalid parquet magic" task failures
// when stray Spark `_SUCCESS`/`.crc`/README files land in the picked
// window). Both DataCoord (when splitting tasks) and DataNode (when
// resolving fileIndexBegin/End) MUST apply this transform on top of
// ReadFileInfosFromManifestPath so they observe the same indexed view.
func NormalizeFileInfos(fileInfos []FileInfo, format string) ([]FileInfo, int) {
	// Sort by path first so lex order is stable across processes.
	sort.Slice(fileInfos, func(i, j int) bool {
		return fileInfos[i].FilePath < fileInfos[j].FilePath
	})
	return filterFileInfosByFormat(fileInfos, format)
}

func normalizeExploreFileInfos(fileInfos []FileInfo, format string, noRawDataMode bool) ([]FileInfo, int, error) {
	if noRawDataMode && format == specutil.FormatParquet {
		filtered, skipped := filterFileInfosByFormat(fileInfos, format)
		for i := range filtered {
			// PlainFormat::explore appends the raw listed key to the resolved
			// authority and bucket. Isolate it before parsing any URI text.
			scheme, hostPath, _ := strings.Cut(filtered[i].FilePath, "://")
			authority, rawPath, _ := strings.Cut(hostPath, "/")
			bucket, key, _ := strings.Cut(rawPath, "/")
			prefix := scheme + "://" + authority
			if bucket == "" || key == "" || strings.ContainsAny(authority, "?#") || externalspec.ValidateExternalSource(prefix) != nil {
				return nil, 0, merr.WrapErrDataIntegrityMsg("invalid physical URI in Parquet explore manifest at file index %d", i)
			}
			filtered[i].FilePath = prefix + (&url.URL{Path: "/" + rawPath}).EscapedPath()
		}
		sort.Slice(filtered, func(i, j int) bool {
			return filtered[i].FilePath < filtered[j].FilePath
		})
		return filtered, skipped, nil
	}
	normalized, skipped := NormalizeFileInfos(fileInfos, format)
	return normalized, skipped, nil
}

// FileInfo represents information about an external file.
//
// WARNING: When produced by ExploreFiles (which calls loon_exttable_explore),
// NumRows is the Loon end_index sentinel (-1 for parquet via PlainFormat::explore)
// rather than a real row count. Do NOT compare NumRows against 0 or treat it as
// a row total at this layer. Real row counts are only available after manifest
// construction where Fragment.RowCount = endRow - startRow.
type FileInfo struct {
	FilePath        string
	NumRows         int64
	SourceSegmentID int64
	Deltalogs       []*datapb.FieldBinlog
	Properties      map[string]string `json:"properties,omitempty"`
}

// ExploreFiles scans an external directory and returns file information.
// It internally calls exttable_explore to find files, then reads the manifest
// GetFileInfo retrieves row count information for a single external file.
// This is used to determine how to split large files into multiple fragments.
func GetFileInfo(
	format string,
	filePath string,
	storageConfig *indexpb.StorageConfig,
	extfs ExternalSpecContext,
) (*FileInfo, error) {
	cFormat := C.CString(format)
	defer C.free(unsafe.Pointer(cFormat))

	cProperties, err := MakePropertiesFromStorageConfig(storageConfig, nil)
	if err != nil {
		return nil, merr.Wrap(err, "failed to create properties")
	}
	defer C.loon_properties_free(cProperties)
	if err := injectExternalSpecProperties(cProperties, extfs.CollectionID, extfs.Source, extfs.Spec); err != nil {
		return nil, merr.Wrap(err, "inject extfs")
	}

	normalizedFilePath, err := normalizeExternalResolvedPath(filePath, cProperties, extfs)
	if err != nil {
		return nil, merr.WrapErrStorage(err, "normalize external file path")
	}
	cFilePath := C.CString(normalizedFilePath)
	defer C.free(unsafe.Pointer(cFilePath))

	var numRows C.uint64_t

	// GetFileInfo stats an external object; blocking storage I/O on this
	// goroutine's OS thread, bounded process-wide like the other FFI calls.
	acquireManifestFFI(context.Background())
	result := C.loon_exttable_get_file_info(cFormat, cFilePath, cProperties, &numRows)
	releaseManifestFFI()
	if err := HandleLoonFFIResult(result); err != nil {
		return nil, merr.WrapErrStorage(err, "loon_exttable_get_file_info failed")
	}

	return &FileInfo{
		FilePath: filePath,
		NumRows:  int64(numRows),
	}, nil
}

func normalizeExternalSourcePath(path string, properties *C.LoonProperties, extfs ExternalSpecContext) (string, error) {
	return normalizeExternalPath(path, properties, extfs, externalPathSource)
}

func normalizeExternalResolvedPath(path string, properties *C.LoonProperties, extfs ExternalSpecContext) (string, error) {
	return normalizeExternalPath(path, properties, extfs, externalPathResolved)
}

type externalPathForm uint8

const (
	// externalPathSource comes from the schema or source snapshot metadata;
	// its URI format depends on whether endpoint_url is configured.
	externalPathSource externalPathForm = iota
	// externalPathResolved has already passed through source resolution or
	// Loon exploration. Never infer this state from a bucket-like key prefix:
	// source and resolved URIs can look identical when endpoint host == bucket.
	externalPathResolved
)

func normalizeExternalPath(
	path string,
	properties *C.LoonProperties,
	extfs ExternalSpecContext,
	pathForm externalPathForm,
) (string, error) {
	if extfs.Source == "" || path == "" || properties == nil {
		return path, nil
	}

	u, err := url.Parse(path)
	if err != nil {
		return "", err
	}
	if u.Scheme == "" || u.Host == "" {
		return path, nil
	}

	prefix := ExtfsPrefixForCollection(extfs.CollectionID)
	address := loonPropertyString(properties, prefix+"address")
	bucketName := loonPropertyString(properties, prefix+"bucket_name")
	if address == "" || bucketName == "" || bucketName != u.Host {
		return path, nil
	}

	addressHost, err := propertyAddressHost(address)
	if err != nil {
		return "", err
	}
	if addressHost == "" {
		return path, nil
	}
	if addressHost == u.Host {
		hasExplicitEndpoint, err := externalSpecHasEndpointURL(extfs.Spec)
		if err != nil {
			return "", err
		}
		if !hasExplicitEndpoint || pathForm == externalPathResolved {
			return path, nil
		}
	}

	// Keep the bucket/key separator even when the key is empty.
	u.Path = "/" + bucketName + "/" + strings.TrimPrefix(u.Path, "/")
	u.RawPath = ""
	u.Host = addressHost
	return u.String(), nil
}

func externalSpecHasEndpointURL(specJSON string) (bool, error) {
	spec, err := specutil.ParseExternalSpec(specJSON)
	if err != nil {
		return false, merr.WrapErrServiceInternalErr(err, "invalid persisted external spec")
	}
	_, ok := spec.Extfs[specutil.ExtfsKeyEndpointURL]
	return ok, nil
}

func resolveExternalSourcePath(sourcePath string, properties *C.LoonProperties, extfs ExternalSpecContext) (string, error) {
	return resolveExternalRelativePath(sourcePath, properties, extfs, externalPathSource)
}

func resolveExternalResolvedPath(sourcePath string, properties *C.LoonProperties, extfs ExternalSpecContext) (string, error) {
	return resolveExternalRelativePath(sourcePath, properties, extfs, externalPathResolved)
}

func resolveExternalRelativePath(
	sourcePath string,
	properties *C.LoonProperties,
	extfs ExternalSpecContext,
	pathForm externalPathForm,
) (string, error) {
	if sourcePath == "" || extfs.Source == "" || properties == nil {
		return sourcePath, nil
	}
	if isAbsoluteExternalPath(sourcePath) {
		return normalizeExternalPath(sourcePath, properties, extfs, pathForm)
	}

	sourceURI, err := url.Parse(extfs.Source)
	if err != nil {
		return "", err
	}
	if sourceURI.Scheme == "" || sourceURI.Host == "" {
		return sourcePath, nil
	}

	prefix := ExtfsPrefixForCollection(extfs.CollectionID)
	bucketName := loonPropertyString(properties, prefix+"bucket_name")
	if bucketName == "" {
		return "", merr.WrapErrServiceInternalMsg("resolve external source relative path: missing bucket_name for %s", extfs.Source)
	}
	address := loonPropertyString(properties, prefix+"address")
	addressHost, err := propertyAddressHost(address)
	if err != nil {
		return "", err
	}

	resolved := &url.URL{
		Scheme: sourceURI.Scheme,
		Host:   sourceURI.Host,
	}
	relativePath := strings.TrimPrefix(sourcePath, "/")
	if addressHost != "" {
		resolved.Host = addressHost
		resolved.Path = "/" + path.Join(bucketName, relativePath)
	} else if sourceURI.Host == bucketName {
		resolved.Path = "/" + relativePath
	} else if firstPathSegment(sourceURI.Path) == bucketName {
		resolved.Path = "/" + path.Join(bucketName, relativePath)
	} else {
		resolved.Path = "/" + relativePath
	}
	return normalizeExternalResolvedPath(resolved.String(), properties, extfs)
}

func isAbsoluteExternalPath(filePath string) bool {
	u, err := url.Parse(filePath)
	if err != nil {
		return false
	}
	return u.Scheme != "" || path.IsAbs(filePath)
}

func firstPathSegment(filePath string) string {
	trimmed := strings.Trim(filePath, "/")
	if trimmed == "" {
		return ""
	}
	if idx := strings.Index(trimmed, "/"); idx >= 0 {
		return trimmed[:idx]
	}
	return trimmed
}

func loonPropertyString(properties *C.LoonProperties, key string) string {
	cKey := C.CString(key)
	defer C.free(unsafe.Pointer(cKey))
	cValue := C.loon_properties_get(properties, cKey)
	if cValue == nil {
		return ""
	}
	return C.GoString(cValue)
}

func propertyAddressHost(address string) (string, error) {
	if !strings.Contains(address, "://") {
		return address, nil
	}
	u, err := url.Parse(address)
	if err != nil {
		return "", err
	}
	return u.Host, nil
}

func newMilvusTableSnapshotRootRebaserWithProperties(
	metadataBytes []byte,
	metadataPath string,
	properties *C.LoonProperties,
	extfs ExternalSpecContext,
) (*milvusTableSnapshotRootRebaser, error) {
	metadata, err := snapshotio.ParseSnapshotMetadata(metadataBytes)
	if err != nil {
		return nil, merr.Wrap(err, "parse milvus snapshot metadata")
	}
	if metadata.GetLayout() != datapb.SnapshotLayout_SnapshotLayoutSelfContained {
		return nil, nil
	}
	key, identity, hasURI, err := resolveMilvusTableMetadataLocation(metadataPath, properties, extfs)
	if err != nil {
		return nil, err
	}
	return newMilvusTableSnapshotRootRebaserForMetadata(metadata, key, identity, hasURI)
}

// resolveMilvusTableMetadataLocation derives the current bundle's object key
// and storage identity using the same external-filesystem rules that read
// metadataPath (including extfs.endpoint_url bucket-in-host URIs such as
// minio://bucket/bundle/... and all external_source schemes). Falls back to
// parseMilvusTableObjectPath when no external filesystem properties apply.
func resolveMilvusTableMetadataLocation(
	metadataPath string,
	properties *C.LoonProperties,
	extfs ExternalSpecContext,
) (string, milvusTableURIIdentity, bool, error) {
	if properties == nil || extfs.Source == "" {
		return parseMilvusTableObjectPath(metadataPath)
	}
	_, normalizedKey, err := normalizeExternalPathForFilesystemForm(metadataPath, properties, extfs, externalPathSource)
	if err != nil {
		return "", milvusTableURIIdentity{}, false, merr.WrapErrDataIntegrityMsg("invalid snapshot object path")
	}
	if strings.Contains(normalizedKey, "://") {
		return parseMilvusTableObjectPath(metadataPath)
	}
	if err := snapshotio.ValidateObjectKey(normalizedKey); err != nil {
		return "", milvusTableURIIdentity{}, false, merr.WrapErrDataIntegrityMsg("invalid snapshot object path")
	}
	u, err := url.Parse(metadataPath)
	if err != nil {
		return "", milvusTableURIIdentity{}, false, merr.WrapErrDataIntegrityMsg("invalid snapshot object path")
	}
	if u.Scheme == "" || u.Host == "" {
		return normalizedKey, milvusTableURIIdentity{}, false, nil
	}
	prefix := ExtfsPrefixForCollection(extfs.CollectionID)
	bucketName := loonPropertyString(properties, prefix+"bucket_name")
	address := loonPropertyString(properties, prefix+"address")
	addressHost, err := propertyAddressHost(address)
	if err != nil {
		return "", milvusTableURIIdentity{}, false, merr.WrapErrDataIntegrityMsg("invalid snapshot object path")
	}
	scheme := canonicalMilvusTableScheme(u.Scheme)
	endpoint := ""
	switch scheme {
	case "minio", "azure", "http", "https":
		endpoint = strings.ToLower(addressHost)
	default:
		if addressHost != "" && strings.EqualFold(u.Host, addressHost) && !strings.EqualFold(u.Host, bucketName) {
			endpoint = strings.ToLower(addressHost)
		}
	}
	return normalizedKey, milvusTableURIIdentity{
		scheme:   scheme,
		bucket:   bucketName,
		endpoint: endpoint,
	}, true, nil
}

// ExploreFilesReturnManifestPath is like ExploreFiles but also returns the manifest path
// written by loon_exttable_explore. The caller can pass this path to other nodes so they
// can read the file list via ReadFileInfosFromManifestPath without re-exploring.
// NOTE: The temp dir created here is reclaimed by the datacoord refresh manager via
// ChunkManager once the refresh job reaches a terminal state — see
// externalCollectionRefreshManager.cleanupExploreTempForJob.
func ExploreFilesReturnManifestPath(
	columns []string,
	format string,
	baseDir string,
	exploreDir string,
	storageConfig *indexpb.StorageConfig,
	extfs ExternalSpecContext,
) ([]FileInfo, string, error) {
	if isMilvusTableFormat(format) {
		metadataPath, err := resolveMilvusTableSnapshotMetadataPath(exploreDir, extfs.Spec)
		if err != nil {
			return nil, "", err
		}
		metadataBytes, err := readExternalSourceFile(storageConfig, metadataPath, extfs)
		if err != nil {
			return nil, "", merr.Wrap(err, "read milvus snapshot metadata")
		}
		cProperties, err := MakePropertiesFromStorageConfig(storageConfig, nil)
		if err != nil {
			return nil, "", merr.Wrap(err, "failed to create properties")
		}
		defer C.loon_properties_free(cProperties)
		if err := injectExternalSpecProperties(cProperties, extfs.CollectionID, extfs.Source, extfs.Spec); err != nil {
			return nil, "", merr.Wrap(err, "inject extfs")
		}
		rebaser, err := newMilvusTableSnapshotRootRebaserWithProperties(metadataBytes, metadataPath, cProperties, extfs)
		if err != nil {
			return nil, "", err
		}
		resolveSourcePath := func(sourcePath string) (string, error) {
			rebased, err := rebaser.rebasePath(sourcePath)
			if err != nil {
				return "", err
			}
			return resolveExternalSourcePath(rebased, cProperties, extfs)
		}
		fileInfos, err := buildMilvusTableFileInfosFromSnapshotMetadata(
			metadataBytes,
			func(manifestPath string, formatVersion int32) (*datapb.SegmentDescription, error) {
				resolvedManifestPath, err := resolveSourcePath(manifestPath)
				if err != nil {
					return nil, err
				}
				segment, err := readMilvusSnapshotSegmentManifest(resolvedManifestPath, formatVersion, func(path string) ([]byte, error) {
					return ReadFileWithExternalSpec(storageConfig, path, extfs)
				})
				if err != nil {
					return nil, err
				}
				if err := resolveMilvusTableSegmentDeltalogPaths(segment, resolveSourcePath); err != nil {
					return nil, err
				}
				return segment, nil
			},
			func(manifestPath string) (string, error) {
				return resolveMilvusTableSourceManifestPath(manifestPath, resolveSourcePath)
			},
		)
		if err != nil {
			return nil, "", err
		}
		manifestPath, err := writeMilvusTableExploreManifest(baseDir, fileInfos, storageConfig)
		if err != nil {
			return nil, "", err
		}
		return fileInfos, manifestPath, nil
	}

	cColumns := make([]*C.char, len(columns))
	for i, col := range columns {
		cColumns[i] = C.CString(col)
	}
	defer func() {
		for _, c := range cColumns {
			C.free(unsafe.Pointer(c))
		}
	}()

	cFormat := C.CString(format)
	defer C.free(unsafe.Pointer(cFormat))
	cBaseDir := C.CString(baseDir)
	defer C.free(unsafe.Pointer(cBaseDir))

	cProperties, err := MakePropertiesFromStorageConfig(storageConfig, nil)
	if err != nil {
		return nil, "", merr.Wrap(err, "failed to create properties")
	}
	defer C.loon_properties_free(cProperties)
	if err := injectExternalSpecProperties(cProperties, extfs.CollectionID, extfs.Source, extfs.Spec); err != nil {
		return nil, "", merr.Wrap(err, "inject extfs")
	}

	normalizedExploreDir, err := normalizeExternalSourcePath(exploreDir, cProperties, extfs)
	if err != nil {
		return nil, "", merr.WrapErrStorage(err, "normalize external explore path")
	}
	cExploreDir := C.CString(normalizedExploreDir)
	defer C.free(unsafe.Pointer(cExploreDir))

	var numFiles C.uint64_t
	var outColumnGroupsPath *C.char

	var cColumnsPtr **C.char
	if len(cColumns) > 0 {
		cColumnsPtr = &cColumns[0]
	}

	// Explore lists/reads the external source and writes an explore manifest;
	// blocking storage I/O bounded process-wide like the other FFI calls.
	acquireManifestFFI(context.Background())
	result := C.loon_exttable_explore(
		cColumnsPtr, C.size_t(len(columns)),
		cFormat, cBaseDir, cExploreDir, cProperties,
		&numFiles, &outColumnGroupsPath,
	)
	releaseManifestFFI()
	if err := HandleLoonFFIResult(result); err != nil {
		return nil, "", merr.WrapErrStorage(err, "loon_exttable_explore failed")
	}
	if outColumnGroupsPath == nil {
		return nil, "", merr.WrapErrServiceInternalMsg("loon_exttable_explore returned nil column groups path")
	}
	manifestPath := C.GoString(outColumnGroupsPath)
	C.loon_free_cstr(outColumnGroupsPath)

	// Read manifest to get file infos
	fileInfos, err := ReadFileInfosFromManifestPath(manifestPath, storageConfig, extfs.NoRawDataMode && format == specutil.FormatParquet)
	if err != nil {
		return nil, "", err
	}

	fileInfos, skipped, err := normalizeExploreFileInfos(fileInfos, format, extfs.NoRawDataMode)
	if err != nil {
		return nil, "", err
	}
	if skipped > 0 {
		mlog.Info(context.TODO(), "Skipped files with non-matching format during explore",
			mlog.Int("skippedCount", skipped),
			mlog.String("format", format))
	}

	return fileInfos, manifestPath, nil
}

// ReadFileInfosFromManifestPath reads the explore manifest and returns file infos.
// This allows DataNode to skip ExploreFiles and directly read the file list.
func ReadFileInfosFromManifestPath(
	manifestPath string,
	storageConfig *indexpb.StorageConfig,
	preservePaths ...bool,
) ([]FileInfo, error) {
	var manifest *C.LoonManifest
	if len(preservePaths) > 0 && preservePaths[0] {
		// Loon's generic manifest reader resolves paths before returning them.
		// Raw explore keys containing spaces or Unicode may fail URI parsing
		// there and be rewritten as relative paths. Decode without resolution;
		// normalizeExploreFileInfos validates and escapes them afterward.
		data, err := ReadFile(storageConfig, manifestPath)
		if err != nil {
			return nil, merr.Wrap(err, "read external explore manifest")
		}
		if len(data) == 0 {
			return nil, merr.WrapErrDataIntegrityMsg("empty external explore manifest")
		}
		acquireManifestFFI(context.Background())
		status := C.DeserializeExternalExploreManifest((*C.uint8_t)(unsafe.Pointer(&data[0])), C.uint64_t(len(data)), &manifest)
		releaseManifestFFI()
		if err := ConsumeCStatusIntoError(&status); err != nil {
			return nil, merr.Wrap(err, "decode external explore manifest")
		}
	} else {
		var err error
		manifest, err = readResolvedExploreManifest(manifestPath, storageConfig)
		if err != nil {
			return nil, err
		}
	}
	defer C.loon_manifest_destroy(manifest)
	return fileInfosFromManifest(manifest)
}

func readResolvedExploreManifest(manifestPath string, storageConfig *indexpb.StorageConfig) (*C.LoonManifest, error) {
	cManifestPath := C.CString(manifestPath)
	defer C.free(unsafe.Pointer(cManifestPath))

	cProperties, err := MakePropertiesFromStorageConfig(storageConfig, nil)
	if err != nil {
		return nil, merr.Wrap(err, "failed to create properties")
	}
	defer C.loon_properties_free(cProperties)

	var manifest *C.LoonManifest
	acquireManifestFFI(context.Background())
	result := C.loon_exttable_read_manifest(cManifestPath, cProperties, &manifest)
	releaseManifestFFI()
	if err := HandleLoonFFIResult(result); err != nil {
		return nil, merr.WrapErrStorage(err, "loon_exttable_read_manifest failed")
	}
	return manifest, nil
}

func fileInfosFromManifest(manifest *C.LoonManifest) ([]FileInfo, error) {
	var fileInfos []FileInfo
	cgroups := &manifest.column_groups
	if cgroups.column_group_array == nil && cgroups.num_of_column_groups > 0 {
		return nil, merr.WrapErrServiceInternalMsg("column_group_array is nil but num_of_column_groups is %d", cgroups.num_of_column_groups)
	}

	cgArray := unsafe.Slice(cgroups.column_group_array, int(cgroups.num_of_column_groups))
	for i := range cgArray {
		cg := &cgArray[i]
		if cg.files == nil {
			continue
		}
		fileArray := unsafe.Slice(cg.files, int(cg.num_of_files))
		for j := range fileArray {
			if fileArray[j].path == nil {
				return nil, merr.WrapErrServiceInternalMsg("file path is nil in column group %d, file %d", i, j)
			}
			properties, err := columnGroupFileProperties(&fileArray[j])
			if err != nil {
				return nil, merr.Wrapf(err, "column group %d file %d", i, j)
			}
			fileInfos = append(fileInfos, FileInfo{
				FilePath:   C.GoString(fileArray[j].path),
				NumRows:    int64(fileArray[j].end_index),
				Properties: properties,
			})
		}
	}

	return fileInfos, nil
}
