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
#cgo pkg-config: milvus-storage

#include <stdlib.h>
#include "milvus-storage/ffi_c.h"
#include "arrow/c/abi.h"
*/
import "C"

import (
	"runtime"
	"unsafe"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/cdata"

	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// FFITakeReader opens a milvus-storage Loon Reader over a StorageV3 manifest and
// supports random-access row extraction via loon_take without scanning full segments.
type FFITakeReader struct {
	handle C.LoonReaderHandle
	schema *arrow.Schema
}

// NewFFITakeReader opens a Loon Reader for point-lookup Take queries on a manifest.
func NewFFITakeReader(
	manifestPath string,
	schema *arrow.Schema,
	neededColumns []string,
	storageConfig *indexpb.StorageConfig,
	extfs ExternalSpecContext,
) (*FFITakeReader, error) {
	if storageConfig == nil {
		return nil, merr.WrapErrStorageMsg("storageConfig is required for FFITakeReader")
	}
	if manifestPath == "" {
		return nil, merr.WrapErrStorageMsg("manifestPath is required for FFITakeReader")
	}
	if schema == nil {
		return nil, merr.WrapErrStorageMsg("schema is required for FFITakeReader")
	}

	cManifest, err := GetManifestHandleWithExtfs(manifestPath, storageConfig, extfs)
	if err != nil {
		return nil, merr.Wrap(err, "failed to load manifest for FFITakeReader")
	}
	defer C.loon_manifest_destroy(cManifest)

	cProps, err := MakePropertiesFromStorageConfig(storageConfig, nil)
	if err != nil {
		return nil, err
	}
	defer C.loon_properties_free(cProps)
	if extfs.Source != "" {
		if err := injectExternalSpecProperties(cProps, extfs.CollectionID, extfs.Source, extfs.Spec); err != nil {
			return nil, err
		}
	}

	var cas cdata.CArrowSchema
	cdata.ExportArrowSchema(schema, &cas)
	cSchema := (*C.struct_ArrowSchema)(unsafe.Pointer(&cas))
	defer cdata.ReleaseCArrowSchema(&cas)

	var cCols **C.char
	var numCols C.size_t
	var cleanupCols func()
	if len(neededColumns) > 0 {
		ptrArray := (**C.char)(C.calloc(C.size_t(len(neededColumns)), C.size_t(unsafe.Sizeof((*C.char)(nil)))))
		colSlice := unsafe.Slice(ptrArray, len(neededColumns))
		for i, col := range neededColumns {
			colSlice[i] = C.CString(col)
		}
		cCols = ptrArray
		numCols = C.size_t(len(neededColumns))
		cleanupCols = func() {
			for i := range colSlice {
				C.free(unsafe.Pointer(colSlice[i]))
			}
			C.free(unsafe.Pointer(ptrArray))
		}
	} else {
		cleanupCols = func() {}
	}
	defer cleanupCols()

	var handle C.LoonReaderHandle
	res := C.loon_reader_new(
		&cManifest.column_groups,
		cSchema,
		cCols,
		numCols,
		cProps,
		&handle,
	)
	if err := HandleLoonFFIResult(res); err != nil {
		return nil, merr.WrapErrStorage(err, "failed to create Loon reader for Take")
	}

	return &FFITakeReader{
		handle: handle,
		schema: schema,
	}, nil
}

// Take extracts rows at the sorted, unique global rowIndices using Loon's lazy
// column-group reader, reading only the required files/row-groups and columns.
// The caller must call Release() on every returned arrow.Record.
func (r *FFITakeReader) Take(rowIndices []int64, parallelism int) ([]arrow.Record, error) {
	if r == nil || r.handle == 0 {
		return nil, merr.WrapErrStorageMsg("FFITakeReader is closed")
	}
	if len(rowIndices) == 0 {
		return nil, nil
	}
	if parallelism <= 0 {
		parallelism = 1
	}

	var outArrays *C.struct_ArrowArray
	var numArrays C.size_t
	var outSchema C.struct_ArrowSchema

	res := C.loon_take(
		r.handle,
		(*C.int64_t)(unsafe.Pointer(&rowIndices[0])),
		C.size_t(len(rowIndices)),
		C.size_t(parallelism),
		nil,
		0,
		&outArrays,
		&numArrays,
		&outSchema,
	)
	runtime.KeepAlive(rowIndices)
	if err := HandleLoonFFIResult(res); err != nil {
		return nil, merr.WrapErrStorage(err, "loon_take failed")
	}
	defer C.loon_free_chunk_arrays(outArrays, numArrays)

	if numArrays == 0 || outArrays == nil {
		if outSchema.release != nil {
			cdata.ReleaseCArrowSchema((*cdata.CArrowSchema)(unsafe.Pointer(&outSchema)))
		}
		return nil, nil
	}

	importedSchema, err := cdata.ImportCArrowSchema((*cdata.CArrowSchema)(unsafe.Pointer(&outSchema)))
	if err != nil {
		if outSchema.release != nil {
			cdata.ReleaseCArrowSchema((*cdata.CArrowSchema)(unsafe.Pointer(&outSchema)))
		}
		return nil, merr.WrapErrStorage(err, "failed to import loon_take schema")
	}

	arrSlice := unsafe.Slice(outArrays, int(numArrays))
	records := make([]arrow.Record, 0, int(numArrays))
	for i := range arrSlice {
		rec, err := cdata.ImportCRecordBatchWithSchema(
			(*cdata.CArrowArray)(unsafe.Pointer(&arrSlice[i])),
			importedSchema,
		)
		if err != nil {
			for _, prev := range records {
				prev.Release()
			}
			return nil, merr.WrapErrStorage(err, "failed to import loon_take record batch")
		}
		records = append(records, rec)
	}
	return records, nil
}

// Close destroys the underlying Loon Reader handle.
func (r *FFITakeReader) Close() error {
	if r == nil || r.handle == 0 {
		return nil
	}
	C.loon_reader_destroy(r.handle)
	r.handle = 0
	return nil
}
