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
#include "milvus-storage/ffi_c.h"
*/
import "C"

import (
	"context"
	"math"
	"strconv"
	"sync"
	"unsafe"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const columnGroupFileSizeProperty = "file_size"

// LoadManifest owns the manifest and its Go projections for a physical load.
// It is shared only by operations using one segment's primary storage.
type LoadManifest struct {
	path       string
	native     *C.LoonManifest
	stats      map[string]ManifestStat
	deltaPaths []string
	indexOnce  sync.Once
	indexes    []ManifestIndexInfo
	indexErr   error
}

func OpenLoadManifest(ctx context.Context, path string, config *indexpb.StorageConfig) (*LoadManifest, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	native, err := getManifestHandle(ctx, path, config, ExternalSpecContext{}, nil, common.TalonStageManifest)
	if err != nil {
		return nil, merr.Wrap(err, "open segment load manifest")
	}
	if native == nil {
		return nil, merr.WrapErrDataIntegrityMsg("manifest %s returned a nil handle", path)
	}
	manifest := &LoadManifest{path: path, native: native}
	if err := manifest.decode(ctx); err != nil {
		manifest.Close()
		return nil, err
	}
	return manifest, nil
}

func (m *LoadManifest) decode(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	stats, err := decodeManifestStats(m.native, m.path)
	if err != nil {
		return err
	}
	deltas, err := deltaLogsFromManifest(m.path, m.native)
	if err != nil {
		return err
	}
	m.stats = stats
	m.deltaPaths = deltaLogPaths(deltas)
	return ctx.Err()
}

func (m *LoadManifest) Close() {
	if m != nil {
		C.loon_manifest_destroy(m.native)
		m.native = nil
	}
}

// Native is borrowed by segcore while importing native column groups.
func (m *LoadManifest) Native() unsafe.Pointer {
	if m == nil {
		return nil
	}
	return unsafe.Pointer(m.native)
}

// Indexes projects the index section of the already-open revision on demand.
func (m *LoadManifest) Indexes() ([]ManifestIndexInfo, error) {
	m.indexOnce.Do(func() {
		m.indexes, m.indexErr = manifestIndexInfos(m.native, m.path)
	})
	return m.indexes, m.indexErr
}

// FieldUncompressedSizes returns the covered Arrow buffer bytes by field ID,
// including external LOB total_bytes for TEXT columns.
// The second result is true when a managed manifest covers every physical
// column. That coverage proves absent schema-synthesized fields have zero
// stored bytes. The map remains valid after the manifest closes.
func (m *LoadManifest) FieldUncompressedSizes(schema *schemapb.CollectionSchema, numRows int64) (map[int64]uint64, bool) {
	if m == nil || m.native == nil || schema == nil || numRows <= 0 {
		return nil, false
	}
	groups, err := columnGroupEntriesFromC(&m.native.column_groups)
	if err != nil {
		return nil, false
	}
	lobEntries, ok := lobFileSizeEntriesFromC(&m.native.lob_files)
	if !ok {
		return nil, false
	}
	return fieldUncompressedSizes(schema, groups, lobEntries, numRows)
}

// PhysicalFileSize returns the deduplicated on-disk byte size of the manifest's
// column-group data files ("file_size" property) and external LOB files
// (file_size_bytes). It reads only the already-open native manifest without
// issuing object-storage I/O.
func (m *LoadManifest) PhysicalFileSize() int64 {
	if m == nil || m.native == nil {
		return 0
	}
	seen := make(map[string]int64)
	var total int64
	if m.native.column_groups.num_of_column_groups > 0 && m.native.column_groups.column_group_array != nil {
		cgArray := unsafe.Slice(m.native.column_groups.column_group_array, int(m.native.column_groups.num_of_column_groups))
		for i := range cgArray {
			cg := &cgArray[i]
			if cg.num_of_files == 0 || cg.files == nil {
				continue
			}
			fileArray := unsafe.Slice(cg.files, int(cg.num_of_files))
			for j := range fileArray {
				file := &fileArray[j]
				raw := columnGroupFileProperty(file, columnGroupFileSizeProperty)
				if raw == "" {
					continue
				}
				size, err := strconv.ParseInt(raw, 10, 64)
				if err != nil || size <= 0 {
					continue
				}
				var filePath string
				if file.path != nil {
					filePath = C.GoString(file.path)
				}
				if filePath == "" {
					total = addSaturatedInt64(total, size)
					continue
				}
				// Multiple slices can reference the same physical file; match
				// segcore's per-path max accounting to avoid double counting.
				if prev, ok := seen[filePath]; !ok || size > prev {
					seen[filePath] = size
				}
			}
		}
	}
	if lobEntries, ok := lobFileSizeEntriesFromC(&m.native.lob_files); ok {
		for _, entry := range lobEntries {
			if entry.FileSizeBytes <= 0 {
				continue
			}
			if entry.Path == "" {
				total = addSaturatedInt64(total, entry.FileSizeBytes)
				continue
			}
			if prev, exists := seen[entry.Path]; !exists || entry.FileSizeBytes > prev {
				seen[entry.Path] = entry.FileSizeBytes
			}
		}
	}
	for _, size := range seen {
		total = addSaturatedInt64(total, size)
	}
	return total
}

func addSaturatedInt64(a, b int64) int64 {
	if b <= 0 {
		return a
	}
	if a > math.MaxInt64-b {
		return math.MaxInt64
	}
	return a + b
}

func lobFileSizeEntriesFromC(cLobFiles *C.LoonLobFiles) ([]lobFileSizeEntry, bool) {
	if cLobFiles == nil || cLobFiles.num_files == 0 {
		return nil, true
	}
	if cLobFiles.files == nil {
		return nil, false
	}
	numFiles := int(cLobFiles.num_files)
	cFiles := unsafe.Slice(cLobFiles.files, numFiles)
	entries := make([]lobFileSizeEntry, numFiles)
	for i := range cFiles {
		cFile := &cFiles[i]
		var filePath string
		if cFile.path != nil {
			filePath = C.GoString(cFile.path)
		}
		entries[i] = lobFileSizeEntry{
			Path:          filePath,
			FieldID:       int64(cFile.field_id),
			TotalRows:     int64(cFile.total_rows),
			ValidRows:     int64(cFile.valid_rows),
			FileSizeBytes: int64(cFile.file_size_bytes),
			TotalBytes:    int64(cFile.total_bytes),
		}
	}
	return entries, true
}

func (m *LoadManifest) DeltaPaths() []string {
	return m.deltaPaths
}

func (m *LoadManifest) Matches(path string) bool {
	return m != nil && m.native != nil && SameManifestPath(m.path, path)
}

type loadManifestKey struct{}

func WithLoadManifest(ctx context.Context, manifest *LoadManifest) context.Context {
	return context.WithValue(ctx, loadManifestKey{}, manifest)
}

func LoadManifestFromContext(ctx context.Context, path string) *LoadManifest {
	manifest, _ := ctx.Value(loadManifestKey{}).(*LoadManifest)
	if manifest.Matches(path) {
		return manifest
	}
	return nil
}
