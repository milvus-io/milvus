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
#include "storage/loon_ffi/ffi_segment_c.h"
#include "arrow/c/abi.h"
*/
import "C"

import (
	"io"
	"unsafe"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/cdata"

	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// FFISegmentReader resolves TEXT LOB references through the partition paths in
// textColumns and returns logical UTF8 columns. Compaction uses it when source
// and output manifests belong to different partition namespaces.
type FFISegmentReader struct {
	handle      C.CFFISegmentReader
	batchSchema *arrow.Schema
	schema      *arrow.Schema
	current     arrow.Record
}

func NewFFISegmentReader(
	manifestPath string,
	schema *arrow.Schema,
	neededColumns []string,
	bufferSize int64,
	storageConfig *indexpb.StorageConfig,
	textColumns []TextColumnConfig,
	storagePluginContext *indexcgopb.StoragePluginContext,
) (*FFISegmentReader, error) {
	if storageConfig == nil {
		return nil, merr.WrapErrStorageMsg("storageConfig must not be nil")
	}
	manifest, err := ParseManifestPath(manifestPath)
	if err != nil {
		return nil, err
	}

	var cas cdata.CArrowSchema
	cdata.ExportArrowSchema(schema, &cas)
	cSchema := (*C.struct_ArrowSchema)(unsafe.Pointer(&cas))
	defer cdata.ReleaseCArrowSchema(&cas)

	cProperties, err := MakePropertiesFromStorageConfig(storageConfig, nil)
	if err != nil {
		return nil, err
	}
	defer C.loon_properties_free(cProperties)

	pluginContextPtr, cleanupPluginContext := newCPluginContext(storagePluginContext)
	defer cleanupPluginContext()

	cConfig, cleanupConfig := buildCSegmentReaderConfig(textColumns, bufferSize)
	defer cleanupConfig()
	cNeededColumns, numColumns, cleanupColumns := buildCSegmentReaderColumns(neededColumns)
	defer cleanupColumns()
	cBasePath := C.CString(manifest.BasePath)
	defer C.free(unsafe.Pointer(cBasePath))

	var handle C.CFFISegmentReader
	result := C.OpenFFISegmentReader(
		cBasePath,
		C.int64_t(manifest.ManifestVersion),
		C.int64_t(manifest.Size),
		cSchema,
		cNeededColumns,
		numColumns,
		cConfig,
		cProperties,
		pluginContextPtr,
		&handle,
	)
	if err := handleSegmentFFIResult(result, "open TEXT-decoding segment reader"); err != nil {
		return nil, err
	}

	var outSchema cdata.CArrowSchema
	result = C.GetFFISegmentReaderSchema(handle, (*C.struct_ArrowSchema)(unsafe.Pointer(&outSchema)))
	if err := handleSegmentFFIResult(result, "export TEXT-decoding segment reader schema"); err != nil {
		C.CloseFFISegmentReader(handle)
		return nil, err
	}
	batchSchema, err := cdata.ImportCArrowSchema(&outSchema)
	if err != nil {
		C.CloseFFISegmentReader(handle)
		return nil, merr.WrapErrStorage(err, "failed to import TEXT-decoding segment reader schema")
	}

	return &FFISegmentReader{handle: handle, batchSchema: batchSchema, schema: schema}, nil
}

func buildCSegmentReaderConfig(textColumns []TextColumnConfig, bufferSize int64) (*C.LoonSegmentReaderConfig, func()) {
	cConfig := (*C.LoonSegmentReaderConfig)(C.calloc(1, C.sizeof_LoonSegmentReaderConfig))
	cConfig.read_buffer_size = C.int64_t(bufferSize)
	cConfig.num_lob_columns = C.size_t(len(textColumns))
	if len(textColumns) == 0 {
		cConfig.lob_columns = nil
		return cConfig, func() { C.free(unsafe.Pointer(cConfig)) }
	}

	cColumns := (*C.LoonLobColumnConfig)(C.calloc(C.size_t(len(textColumns)), C.sizeof_LoonLobColumnConfig))
	columnSlice := unsafe.Slice(cColumns, len(textColumns))
	for i, column := range textColumns {
		columnSlice[i].field_id = C.int64_t(column.FieldID)
		columnSlice[i].lob_base_path = C.CString(column.LobBasePath)
	}
	cConfig.lob_columns = cColumns
	return cConfig, func() {
		for i := range columnSlice {
			C.free(unsafe.Pointer(columnSlice[i].lob_base_path))
		}
		C.free(unsafe.Pointer(cColumns))
		C.free(unsafe.Pointer(cConfig))
	}
}

func buildCSegmentReaderColumns(columns []string) (**C.char, C.int64_t, func()) {
	cColumns := make([]*C.char, len(columns))
	for i, column := range columns {
		cColumns[i] = C.CString(column)
	}
	cleanup := func() {
		for _, column := range cColumns {
			C.free(unsafe.Pointer(column))
		}
	}
	if len(cColumns) == 0 {
		return nil, 0, cleanup
	}
	return (**C.char)(unsafe.Pointer(&cColumns[0])), C.int64_t(len(cColumns)), cleanup
}

func (r *FFISegmentReader) releaseCurrent() {
	if r.current != nil {
		r.current.Release()
		r.current = nil
	}
}

// ReadNext lends a batch until the next ReadNext or Close. Retain it to keep it longer.
func (r *FFISegmentReader) ReadNext() (arrow.Record, error) {
	if r.handle == nil {
		return nil, io.EOF
	}
	r.releaseCurrent()
	var batch C.struct_ArrowArray
	var eof C.bool
	result := C.ReadNextFFISegmentReader(r.handle, &batch, &eof)
	if err := handleSegmentFFIResult(result, "read TEXT-decoded segment batch"); err != nil {
		return nil, err
	}
	if bool(eof) {
		return nil, io.EOF
	}
	arr := (*cdata.CArrowArray)(unsafe.Pointer(&batch))
	defer cdata.ReleaseCArrowArray(arr)
	var err error
	r.current, err = cdata.ImportCRecordBatchWithSchema(arr, r.batchSchema)
	if err != nil {
		return nil, merr.WrapErrStorage(err, "failed to import TEXT-decoded segment batch")
	}
	return r.current, nil
}

func (r *FFISegmentReader) Close() error {
	if r.handle == nil {
		return nil
	}
	r.releaseCurrent()
	C.CloseFFISegmentReader(r.handle)
	r.handle = nil
	return nil
}

func (r *FFISegmentReader) Schema() *arrow.Schema {
	return r.schema
}
