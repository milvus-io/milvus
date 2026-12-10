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
// pinned to the given dataset version. Without an external source the dataset
// is read with the credentials of storageConfig, the storage the import files
// live in. With one (extfs.Source), datasetPath is ignored: the dataset is
// extfs.Source, read through the extfs.* properties its spec describes, the
// way an external collection reads its source.
//
// milvus-storage writes an explore manifest under baseDir; the caller owns
// baseDir and must remove it. Each returned Fragment is one Lance fragment and
// carries the pinned version in its properties, so reading it never falls
// back to the latest version. Row counts exclude deleted rows, and the Lance
// fragment reader skips deleted rows.
func ExploreLanceDataset(
	ctx context.Context,
	columns []string,
	datasetPath string,
	version uint64,
	baseDir string,
	storageConfig *indexpb.StorageConfig,
	extfs ExternalSpecContext,
) ([]Fragment, error) {
	if len(columns) == 0 {
		return nil, merr.WrapErrServiceInternalMsg("explore lance dataset: no columns to read")
	}
	if version == 0 || version > math.MaxInt64 {
		return nil, merr.WrapErrImportFailedMsg("invalid lance version: %d", version)
	}
	versionStr := strconv.FormatUint(version, 10)

	cProperties, err := MakePropertiesFromStorageConfig(storageConfig, map[string]string{
		propertyExttableSnapshotID: versionStr,
	})
	if err != nil {
		return nil, merr.Wrap(err, "failed to create properties")
	}
	defer C.loon_properties_free(cProperties)
	if extfs.Source != "" {
		if err := injectExternalSpecProperties(cProperties, extfs.CollectionID, extfs.Source, extfs.Spec); err != nil {
			return nil, merr.Wrap(err, "inject extfs")
		}
		datasetPath, err = normalizeExternalSourcePath(extfs.Source, cProperties, extfs)
		if err != nil {
			return nil, merr.Wrap(err, "normalize external lance dataset path")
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
		return nil, err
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
		return nil, merr.Wrapf(err, "explore lance dataset %s at version %d", datasetPath, version)
	}
	if outManifestPath == nil {
		return nil, merr.WrapErrServiceInternalMsg("loon_exttable_explore returned nil manifest path")
	}
	manifestPath := C.GoString(outManifestPath)
	C.loon_free_cstr(outManifestPath)

	fileInfos, err := ReadFileInfosFromManifestPath(manifestPath, storageConfig)
	if err != nil {
		return nil, err
	}

	fragments := make([]Fragment, 0, len(fileInfos))
	for i, fi := range fileInfos {
		if got := fi.Properties[lanceDatasetVersionProperty]; got != versionStr {
			return nil, merr.WrapErrServiceInternalMsg(
				"lance fragment %s opened at version %q, expected %s", fi.FilePath, got, versionStr)
		}
		if fi.NumRows < 0 {
			return nil, merr.WrapErrServiceInternalMsg(
				"lance fragment %s has invalid row count %d", fi.FilePath, fi.NumRows)
		}
		if fi.NumRows == 0 {
			// Every row of this fragment is deleted at the pinned version.
			continue
		}
		fragments = append(fragments, Fragment{
			FragmentID: int64(i),
			FilePath:   fi.FilePath,
			StartRow:   0,
			EndRow:     fi.NumRows,
			RowCount:   fi.NumRows,
			Properties: fi.Properties,
		})
	}
	return fragments, nil
}
