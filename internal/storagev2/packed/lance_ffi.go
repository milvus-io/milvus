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

/*
#cgo pkg-config: milvus_core milvus-storage
#include <stdlib.h>
#include "milvus-storage/ffi_c.h"
#include "milvus-storage/ffi_exttable_c.h"
*/
import "C"

import (
	"context"
	"math"
	"strconv"
	"unsafe"

	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec/specutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const (
	// propertyExttableSnapshotID is milvus-storage's
	// PROPERTY_READER_EXTTABLE_SNAPSHOT_ID. For lance-table it selects the
	// dataset version that explore opens.
	propertyExttableSnapshotID = "reader.exttable.snapshot_id"
	// lanceDatasetVersionProperty is milvus-storage's
	// lance::kDatasetVersionProperty. Explore records the opened version on
	// every fragment, and the fragment reader opens exactly that version.
	lanceDatasetVersionProperty = "dataset_version"
)

// ExploreLanceDataset lists the fragments of the Lance dataset at datasetPath,
// pinned to the given dataset version. It returns the live row count of every
// fragment and the path of the manifest that lists them: ReadLanceFragments finds
// any range of the version's rows in it, on any node. Without an external source
// the dataset is read with the credentials of storageConfig, the storage the
// import files live in. With one (extfs.Source), datasetPath is ignored: the
// dataset is extfs.Source, read through the extfs.* properties its spec
// describes, the way an external collection reads its source.
//
// milvus-storage writes the manifest under baseDir; the caller owns baseDir and
// must remove it.
//
// A call into milvus-storage cannot be interrupted, and a source that accepts a
// connection but never answers holds it for minutes. When ctx ends first,
// ExploreLanceDataset returns at once and the call finishes in the background.
// It may still write its manifest then.
func ExploreLanceDataset(
	ctx context.Context,
	columns []string,
	datasetPath string,
	version uint64,
	baseDir string,
	storageConfig *indexpb.StorageConfig,
	extfs ExternalSpecContext,
) ([]int64, string, error) {
	if len(columns) == 0 {
		return nil, "", merr.WrapErrServiceInternalMsg("explore lance dataset: no columns to read")
	}
	if version == 0 || version > math.MaxInt64 {
		return nil, "", merr.WrapErrImportFailedMsg("invalid lance version: %d", version)
	}
	var (
		rows         []int64
		manifestPath string
		err          error
	)
	done := make(chan struct{})
	go func() {
		defer close(done)
		manifestPath, err = exploreLanceDataset(ctx, columns, datasetPath, version, baseDir, storageConfig, extfs)
		if err != nil {
			return
		}
		var files []FileInfo
		files, err = readLanceManifest(manifestPath, version, storageConfig)
		for _, file := range files {
			rows = append(rows, file.NumRows)
		}
	}()
	select {
	case <-ctx.Done():
		return nil, "", ctx.Err()
	case <-done:
		return rows, manifestPath, err
	}
}

// exploreLanceDataset returns the path of the manifest that lists the fragments.
func exploreLanceDataset(
	ctx context.Context,
	columns []string,
	datasetPath string,
	version uint64,
	baseDir string,
	storageConfig *indexpb.StorageConfig,
	extfs ExternalSpecContext,
) (string, error) {
	versionStr := strconv.FormatUint(version, 10)

	cProperties, err := MakePropertiesFromStorageConfig(storageConfig, map[string]string{
		propertyExttableSnapshotID: versionStr,
	})
	if err != nil {
		return "", merr.Wrap(err, "failed to create properties")
	}
	defer C.loon_properties_free(cProperties)
	if extfs.Source != "" {
		if err := injectExternalSpecProperties(cProperties, extfs.CollectionID, extfs.Source, extfs.Spec); err != nil {
			return "", merr.Wrap(err, "inject extfs")
		}
		datasetPath, err = normalizeExternalSourcePath(extfs.Source, cProperties, extfs)
		if err != nil {
			return "", merr.Wrap(err, "normalize external lance dataset path")
		}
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
	cFormat := C.CString(specutil.FormatLanceTable)
	defer C.free(unsafe.Pointer(cFormat))
	cBaseDir := C.CString(baseDir)
	defer C.free(unsafe.Pointer(cBaseDir))
	cDatasetPath := C.CString(datasetPath)
	defer C.free(unsafe.Pointer(cDatasetPath))

	var numFiles C.uint64_t
	var outManifestPath *C.char
	// Explore does blocking storage I/O, so it is bounded process-wide like
	// the other manifest FFI calls.
	if err := acquireManifestFFI(ctx); err != nil {
		return "", err
	}
	result := C.loon_exttable_explore(
		&cColumns[0], C.size_t(len(columns)),
		cFormat, cBaseDir, cDatasetPath, cProperties,
		&numFiles, &outManifestPath,
	)
	releaseManifestFFI()
	if err := HandleLoonFFIResult(result); err != nil {
		// Wrapf keeps the loon classification, so a permanent error such as a
		// missing version or path is not turned into a retriable one.
		return "", merr.Wrapf(err, "explore lance dataset %s at version %d", datasetPath, version)
	}
	if outManifestPath == nil {
		return "", merr.WrapErrServiceInternalMsg("loon_exttable_explore returned nil manifest path")
	}
	manifestPath := C.GoString(outManifestPath)
	C.loon_free_cstr(outManifestPath)

	return manifestPath, nil
}

// RowRange is the rows [Begin, End) of a dataset version, without its deleted
// rows, numbered through the fragments of its explore manifest.
type RowRange struct {
	Begin int64
	End   int64
}

// ReadLanceFragments returns the fragments, or the parts of them, that hold the
// rows r of the given version, from the manifest ExploreLanceDataset wrote. Each
// carries the version in its properties, so reading it never falls back to the
// latest one. The Lance fragment reader numbers the rows of a fragment without
// its deleted rows as well.
func ReadLanceFragments(
	manifestPath string,
	r RowRange,
	version uint64,
	storageConfig *indexpb.StorageConfig,
) ([]Fragment, error) {
	files, err := readLanceManifest(manifestPath, version, storageConfig)
	if err != nil {
		return nil, err
	}
	var fragments []Fragment
	first, found := int64(0), int64(0) // the number of the fragment's first row, and the rows of r
	for i, file := range files {
		begin, end := max(r.Begin-first, 0), min(r.End-first, file.NumRows)
		if begin < end {
			fragments = append(fragments, Fragment{
				FragmentID: int64(i),
				FilePath:   file.FilePath,
				StartRow:   begin,
				EndRow:     end,
				RowCount:   end - begin,
				Properties: file.Properties,
			})
			found += end - begin
		}
		first += file.NumRows
	}
	if found != r.End-r.Begin {
		return nil, merr.WrapErrServiceInternalMsg(
			"lance explore manifest %s has %d rows, not the rows [%d, %d)", manifestPath, first, r.Begin, r.End)
	}
	return fragments, nil
}

// readLanceManifest returns the fragments of the given version that an explore
// manifest lists, in the order in which their rows are numbered. Whoever splits
// the rows and whoever reads a range of them must agree on it, and so must the
// clusters of a CDC topology, which explore the dataset independently.
func readLanceManifest(manifestPath string, version uint64, storageConfig *indexpb.StorageConfig) ([]FileInfo, error) {
	files, err := ReadFileInfosFromManifestPath(manifestPath, storageConfig)
	if err != nil {
		return nil, err
	}
	// Every listed file is a fragment, so this only sorts them.
	files, _ = NormalizeFileInfos(files, specutil.FormatLanceTable)
	versionStr := strconv.FormatUint(version, 10)
	for _, file := range files {
		if got := file.Properties[lanceDatasetVersionProperty]; got != versionStr {
			return nil, merr.WrapErrServiceInternalMsg(
				"lance fragment %s opened at version %q, expected %s", file.FilePath, got, versionStr)
		}
		if file.NumRows < 0 {
			return nil, merr.WrapErrServiceInternalMsg(
				"lance fragment %s has invalid row count %d", file.FilePath, file.NumRows)
		}
	}
	return files, nil
}
