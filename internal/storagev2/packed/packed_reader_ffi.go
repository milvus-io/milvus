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
#cgo pkg-config: milvus_core

#include <stdlib.h>
#include "storage/loon_ffi/ffi_reader_c.h"
#include "arrow/c/abi.h"
#include "arrow/c/helpers.h"

static int streamSchema(struct ArrowArrayStream* stream, struct ArrowSchema* out) {
    return stream->get_schema(stream, out);
}

static int streamNext(struct ArrowArrayStream* stream, struct ArrowArray* out) {
    return stream->get_next(stream, out);
}

static const char* streamError(struct ArrowArrayStream* stream) {
    return stream->get_last_error ? stream->get_last_error(stream) : NULL;
}
*/
import "C"

import (
	"context"
	"io"
	"slices"
	"strings"
	"syscall"
	"time"
	"unsafe"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/cdata"

	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	sharedsnapshot "github.com/milvus-io/milvus/pkg/v3/snapshotio"
	snapshotformat "github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
	"github.com/milvus-io/milvus/pkg/v3/storagev2"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec/specutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// ExternalReaderContext carries per-collection context needed by the FFI
// reader to resolve extfs aliases for external collections. Zero value is
// safe for non-external collections.
type ExternalReaderContext = ExternalSpecContext

// NewFFIPackedReader opens a StorageV3 manifest reader with optional external
// reader context.
func NewFFIPackedReader(manifestPath string, schema *arrow.Schema, neededColumns []string, bufferSize int64, storageConfig *indexpb.StorageConfig, storagePluginContext *indexcgopb.StoragePluginContext, ext ExternalReaderContext) (*FFIPackedReader, error) {
	return NewFFIPackedReaderWithExtfs(
		manifestPath,
		schema,
		neededColumns,
		bufferSize,
		storageConfig,
		storagePluginContext,
		ext,
	)
}

// NewFFIPackedReaderWithExtfs opens a StorageV3 manifest after injecting
// external filesystem properties for source manifests referenced by
// milvus-table external collections.
func NewFFIPackedReaderWithExtfs(
	manifestPath string,
	schema *arrow.Schema,
	neededColumns []string,
	bufferSize int64,
	storageConfig *indexpb.StorageConfig,
	storagePluginContext *indexcgopb.StoragePluginContext,
	extfs ExternalSpecContext,
) (*FFIPackedReader, error) {
	cLoonManifest, err := GetManifestHandleWithExtfs(manifestPath, storageConfig, extfs)
	if err != nil {
		return nil, merr.Wrap(err, "failed to get manifest")
	}
	defer C.loon_manifest_destroy(cLoonManifest)

	return openFFIPackedReader(schema, neededColumns, bufferSize, storageConfig, storagePluginContext, extfs,
		func(cSchema *C.struct_ArrowSchema,
			cNeededColumnArray **C.char,
			cNumColumns C.int64_t,
			cPackedReader *C.CFFIPackedReader,
			cStorageConfig C.CStorageConfig,
			pluginContextPtr *C.CPluginContext,
			collectionID C.int64_t,
			cExternalSource *C.char,
			cExternalSpec *C.char,
			cBufferSize C.int64_t,
		) C.CStatus {
			return C.NewPackedFFIReaderWithManifest(
				cLoonManifest,
				cSchema,
				cNeededColumnArray,
				cNumColumns,
				cPackedReader,
				cStorageConfig,
				pluginContextPtr,
				collectionID,
				cExternalSource,
				cExternalSpec,
				cBufferSize,
			)
		})
}

// NewFFIPackedReaderWithFragments opens a packed reader from explicit physical
// fragments. It is used for StorageV3 deltalogs where the manifest already
// provides each file's EntriesNum and the caller must preserve those row
// boundaries when constructing column groups.
func NewFFIPackedReaderWithFragments(
	columns []string,
	format string,
	fragments []Fragment,
	schema *arrow.Schema,
	neededColumns []string,
	bufferSize int64,
	storageConfig *indexpb.StorageConfig,
	storagePluginContext *indexcgopb.StoragePluginContext,
	extfs ExternalSpecContext,
) (*FFIPackedReader, error) {
	readerFragments, err := resolveFFIReaderFragments(fragments, storageConfig, extfs)
	if err != nil {
		return nil, err
	}
	cColumnGroups, err := createColumnGroups(columns, format, readerFragments)
	if err != nil {
		return nil, err
	}
	defer C.loon_column_groups_destroy(cColumnGroups)

	return openFFIPackedReader(schema, neededColumns, bufferSize, storageConfig, storagePluginContext, extfs,
		func(cSchema *C.struct_ArrowSchema,
			cNeededColumnArray **C.char,
			cNumColumns C.int64_t,
			cPackedReader *C.CFFIPackedReader,
			cStorageConfig C.CStorageConfig,
			pluginContextPtr *C.CPluginContext,
			collectionID C.int64_t,
			cExternalSource *C.char,
			cExternalSpec *C.char,
			cBufferSize C.int64_t,
		) C.CStatus {
			return C.NewPackedFFIReaderWithColumnGroups(
				cColumnGroups,
				cSchema,
				cNeededColumnArray,
				cNumColumns,
				cPackedReader,
				cStorageConfig,
				pluginContextPtr,
				collectionID,
				cExternalSource,
				cExternalSpec,
				cBufferSize,
			)
		})
}

// FindFragmentColumns returns which of columns the fragment's file has, as a
// set of names. It opens the file's own schema and reads no data. A reader
// opened with a column the file lacks fails, so a caller whose columns are
// optional asks here first.
func FindFragmentColumns(
	ctx context.Context,
	columns []string,
	format string,
	fragment Fragment,
	storageConfig *indexpb.StorageConfig,
	extfs ExternalSpecContext,
) (typeutil.Set[string], error) {
	found := typeutil.NewSet[string]()
	if len(columns) == 0 {
		return found, nil
	}
	if storageConfig == nil {
		return nil, merr.WrapErrServiceInternalMsg("storageConfig is required")
	}
	readerFragments, err := resolveFFIReaderFragments([]Fragment{fragment}, storageConfig, extfs)
	if err != nil {
		return nil, err
	}
	cColumnGroups, err := createColumnGroups(columns, format, readerFragments)
	if err != nil {
		return nil, err
	}
	defer C.loon_column_groups_destroy(cColumnGroups)
	cStorageConfig, cleanupStorageConfig := newCStorageConfig(storageConfig)
	defer cleanupStorageConfig()
	cExternalSource, cExternalSpec, cleanupExternalContext, err := newCExternalContext(extfs.Source, extfs.Spec)
	if err != nil {
		return nil, err
	}
	defer cleanupExternalContext()

	exists := make([]C.bool, len(columns))
	// Opening the file blocks on storage, so it shares the budget of the other
	// blocking metadata calls.
	if err := acquireManifestFFI(ctx); err != nil {
		return nil, err
	}
	status := C.FindFFIFileColumns(cColumnGroups, cStorageConfig, C.int64_t(extfs.CollectionID),
		cExternalSource, cExternalSpec, &exists[0])
	releaseManifestFFI()
	if err := ConsumeCStatusIntoError(&status); err != nil {
		return nil, merr.Wrapf(err, "find the columns of %s", fragment.FilePath)
	}
	for i, column := range columns {
		if exists[i] {
			found.Insert(column)
		}
	}
	return found, nil
}

type ffiReaderOpenFunc func(
	cSchema *C.struct_ArrowSchema,
	cNeededColumnArray **C.char,
	cNumColumns C.int64_t,
	cPackedReader *C.CFFIPackedReader,
	cStorageConfig C.CStorageConfig,
	pluginContextPtr *C.CPluginContext,
	collectionID C.int64_t,
	cExternalSource *C.char,
	cExternalSpec *C.char,
	cBufferSize C.int64_t,
) C.CStatus

func openFFIPackedReader(
	schema *arrow.Schema,
	neededColumns []string,
	bufferSize int64,
	storageConfig *indexpb.StorageConfig,
	storagePluginContext *indexcgopb.StoragePluginContext,
	extfs ExternalSpecContext,
	open ffiReaderOpenFunc,
) (*FFIPackedReader, error) {
	// A nil schema makes milvus-storage take each column's type from the source
	// format, and the stream below then reports those native types.
	var cSchema *C.struct_ArrowSchema
	if schema != nil {
		var cas cdata.CArrowSchema
		cdata.ExportArrowSchema(schema, &cas)
		cSchema = (*C.struct_ArrowSchema)(unsafe.Pointer(&cas))
		defer cdata.ReleaseCArrowSchema(&cas)
	}

	var cPackedReader C.CFFIPackedReader

	pluginContextPtr, cleanupPluginContext := newCPluginContext(storagePluginContext)
	defer cleanupPluginContext()

	if storageConfig == nil {
		return nil, merr.WrapErrServiceInternalMsg("storageConfig is required")
	}
	cStorageConfig, cleanupStorageConfig := newCStorageConfig(storageConfig)
	defer cleanupStorageConfig()

	cNeededColumnArray, cNumColumns, cleanupNeededColumns := newCNeededColumns(neededColumns)
	defer cleanupNeededColumns()

	cExternalSource, cExternalSpec, cleanupExternalContext, err := newCExternalContext(extfs.Source, extfs.Spec)
	if err != nil {
		return nil, err
	}
	defer cleanupExternalContext()

	status := open(
		cSchema,
		cNeededColumnArray,
		cNumColumns,
		&cPackedReader,
		cStorageConfig,
		pluginContextPtr,
		C.int64_t(extfs.CollectionID),
		cExternalSource,
		cExternalSpec,
		C.int64_t(bufferSize),
	)
	if err := ConsumeCStatusIntoError(&status); err != nil {
		return nil, err
	}

	// Get the ArrowArrayStream
	var cStream cdata.CArrowArrayStream
	status = C.GetFFIReaderStream(cPackedReader, (*C.struct_ArrowArrayStream)(unsafe.Pointer(&cStream)))
	if err := ConsumeCStatusIntoError(&status); err != nil {
		C.CloseFFIReader(cPackedReader)
		return nil, merr.WrapErrStorage(err, "failed to get reader stream")
	}

	// Import the stream as a RecordReader
	recordReader, err := newArrowStreamReader(&cStream)
	if err != nil {
		C.CloseFFIReader(cPackedReader)
		return nil, merr.WrapErrStorage(err, "failed to import record reader")
	}

	if schema == nil {
		// Without a requested schema, the stream's own schema describes the
		// records, so Schema() stays non-nil.
		schema = recordReader.schema
	}
	return &FFIPackedReader{
		cPackedReader: cPackedReader,
		recordReader:  recordReader,
		schema:        schema,
	}, nil
}

func newCPluginContext(storagePluginContext *indexcgopb.StoragePluginContext) (*C.CPluginContext, func()) {
	if storagePluginContext == nil {
		return nil, func() {}
	}
	ckey := C.CString(storagePluginContext.EncryptionKey)
	pluginContext := &C.CPluginContext{
		ez_id:         C.int64_t(storagePluginContext.EncryptionZoneId),
		collection_id: C.int64_t(storagePluginContext.CollectionId),
		key:           ckey,
	}
	return pluginContext, func() {
		C.free(unsafe.Pointer(ckey))
	}
}

func newCStorageConfig(storageConfig *indexpb.StorageConfig) (C.CStorageConfig, func()) {
	cStorageConfig := C.CStorageConfig{
		address:                         C.CString(storageConfig.GetAddress()),
		bucket_name:                     C.CString(storageConfig.GetBucketName()),
		access_key_id:                   C.CString(storageConfig.GetAccessKeyID()),
		access_key_value:                C.CString(storageConfig.GetSecretAccessKey()),
		root_path:                       C.CString(storageConfig.GetRootPath()),
		storage_type:                    C.CString(storageConfig.GetStorageType()),
		cloud_provider:                  C.CString(storageConfig.GetCloudProvider()),
		iam_endpoint:                    C.CString(storageConfig.GetIAMEndpoint()),
		log_level:                       C.CString("warn"),
		useSSL:                          C.bool(storageConfig.GetUseSSL()),
		sslCACert:                       C.CString(storageConfig.GetSslCACert()),
		useIAM:                          C.bool(storageConfig.GetUseIAM()),
		region:                          C.CString(storageConfig.GetRegion()),
		useVirtualHost:                  C.bool(storageConfig.GetUseVirtualHost()),
		requestTimeoutMs:                C.int64_t(storageConfig.GetRequestTimeoutMs()),
		gcp_credential_json:             C.CString(storageConfig.GetGcpCredentialJSON()),
		use_custom_part_upload:          true,
		max_connections:                 C.uint32_t(storageConfig.GetMaxConnections()),
		tls_min_version:                 C.CString(tlsMinVersionForStorage(storageConfig.GetSslTlsMinVersion())),
		use_crc32c_checksum:             C.bool(storageConfig.GetUseCrc32CChecksum()),
		talon_mode:                      C.uint32_t(storageConfig.GetTalonMode()),
		talon_enabled_stages:            C.uint32_t(storageConfig.GetTalonEnabledStages()),
		talon_small_read_threshold:      C.uint32_t(storageConfig.GetTalonSmallReadThreshold()),
		talon_coordinator:               C.CString(storageConfig.GetTalonCoordinator()),
		talon_namespace:                 C.CString(storageConfig.GetTalonNamespace()),
		talon_block_size:                C.uint32_t(storageConfig.GetTalonBlockSize()),
		talon_max_idle_per_addr:         C.uint32_t(storageConfig.GetTalonMaxIdlePerAddr()),
		talon_enable_for_external_table: C.bool(storageConfig.GetTalonEnableForExternalTable()),
	}
	return cStorageConfig, func() {
		C.free(unsafe.Pointer(cStorageConfig.address))
		C.free(unsafe.Pointer(cStorageConfig.bucket_name))
		C.free(unsafe.Pointer(cStorageConfig.access_key_id))
		C.free(unsafe.Pointer(cStorageConfig.access_key_value))
		C.free(unsafe.Pointer(cStorageConfig.root_path))
		C.free(unsafe.Pointer(cStorageConfig.storage_type))
		C.free(unsafe.Pointer(cStorageConfig.cloud_provider))
		C.free(unsafe.Pointer(cStorageConfig.iam_endpoint))
		C.free(unsafe.Pointer(cStorageConfig.log_level))
		C.free(unsafe.Pointer(cStorageConfig.sslCACert))
		C.free(unsafe.Pointer(cStorageConfig.region))
		C.free(unsafe.Pointer(cStorageConfig.gcp_credential_json))
		C.free(unsafe.Pointer(cStorageConfig.tls_min_version))
		C.free(unsafe.Pointer(cStorageConfig.talon_coordinator))
		C.free(unsafe.Pointer(cStorageConfig.talon_namespace))
	}
}

func newCNeededColumns(neededColumns []string) (**C.char, C.int64_t, func()) {
	cNeededColumn := make([]*C.char, len(neededColumns))
	for i, columnName := range neededColumns {
		cNeededColumn[i] = C.CString(columnName)
	}
	cleanup := func() {
		for _, columnName := range cNeededColumn {
			C.free(unsafe.Pointer(columnName))
		}
	}
	if len(cNeededColumn) == 0 {
		return nil, 0, cleanup
	}
	return (**C.char)(unsafe.Pointer(&cNeededColumn[0])), C.int64_t(len(cNeededColumn)), cleanup
}

func newCExternalContext(externalSource, externalSpec string) (*C.char, *C.char, func(), error) {
	if externalSource == "" {
		return nil, nil, func() {}, nil
	}
	normalizedSpec, err := specutil.NormalizeExternalSpec(externalSpec)
	if err != nil {
		return nil, nil, nil, err
	}
	cExternalSource := C.CString(externalSource)
	var cExternalSpec *C.char
	if externalSpec != "" {
		cExternalSpec = C.CString(normalizedSpec)
	}
	return cExternalSource, cExternalSpec, func() {
		C.free(unsafe.Pointer(cExternalSource))
		if cExternalSpec != nil {
			C.free(unsafe.Pointer(cExternalSpec))
		}
	}, nil
}

func resolveFFIReaderFragments(
	fragments []Fragment,
	storageConfig *indexpb.StorageConfig,
	extfs ExternalSpecContext,
) ([]Fragment, error) {
	if extfs.Source == "" {
		return fragments, nil
	}
	cProperties, err := MakePropertiesFromStorageConfig(storageConfig, nil)
	if err != nil {
		return nil, merr.Wrap(err, "failed to create properties")
	}
	defer C.loon_properties_free(cProperties)
	if err := injectExternalSpecProperties(cProperties, extfs.CollectionID, extfs.Source, extfs.Spec); err != nil {
		return nil, merr.Wrap(err, "inject extfs")
	}

	resolvedFragments := make([]Fragment, len(fragments))
	copy(resolvedFragments, fragments)
	for i := range resolvedFragments {
		resolvedPath, err := resolveExternalResolvedPath(resolvedFragments[i].FilePath, cProperties, extfs)
		if err != nil {
			return nil, err
		}
		resolvedFragments[i].FilePath = resolvedPath
	}
	return resolvedFragments, nil
}

// Arrow Go v17's imported reader only releases the stream in a finalizer.
// Own the stream here so an early Close also releases the last borrowed batch.
type arrowStreamReader struct {
	stream  *C.struct_ArrowArrayStream
	schema  *arrow.Schema
	current arrow.Record
}

// newArrowStreamReader takes ownership on both success and failure. The
// exported schema can be a projection of the schema requested by the caller.
func newArrowStreamReader(stream *cdata.CArrowArrayStream) (*arrowStreamReader, error) {
	r := &arrowStreamReader{stream: (*C.struct_ArrowArrayStream)(unsafe.Pointer(stream))}
	var schema C.struct_ArrowSchema
	if code := C.streamSchema(r.stream, &schema); code != 0 {
		err := r.streamError(code)
		r.close()
		return nil, err
	}
	var err error
	r.schema, err = importArrowSchema(&schema)
	if err != nil {
		r.close()
		return nil, err
	}
	return r, nil
}

// importArrowSchema takes ownership of schema. Arrow Go panics on a type that it cannot
// build, such as a fixed-size list of size 0, which a dataset of another system can have.
func importArrowSchema(schema *C.struct_ArrowSchema) (imported *arrow.Schema, err error) {
	defer func() {
		if v := recover(); v != nil {
			imported, err = nil, merr.WrapErrStorageMsg("unsupported Arrow schema: %v", v)
		}
	}()
	return cdata.ImportCArrowSchema((*cdata.CArrowSchema)(unsafe.Pointer(schema)))
}

func (r *arrowStreamReader) streamError(code C.int) error {
	return streamErr(syscall.Errno(code), C.GoString(C.streamError(r.stream)))
}

// storageFailures are the names of errors of milvus-storage (ExtendStatusCode) that mean
// the storage failed during a read. The first stands for all it counts as transient, such
// as StorageTransientThrottling. The second is what it makes of a lost or refused
// connection and of an HTTP 500, 502 or 504, which can pass as well. A read that is
// answered with 403 or 404 has this name too: the next run finds the reason when it opens
// the file.
var storageFailures = []string{"StorageTransient", "AwsErrorNonRetryable"}

// streamErr marks an error as transient when the storage failed during a read, so that
// import V3 runs the task again. The Arrow C interface passes on only an errno and the
// text of the error, so the text has to tell. When the outage lasts, the next run meets it
// before it reads, where the class of the error is known.
func streamErr(errno syscall.Errno, text string) error {
	err := merr.Wrapf(errno, "Arrow stream: %s", text)
	if slices.ContainsFunc(storageFailures, func(name string) bool { return strings.Contains(text, name) }) {
		return merr.Mark(err, ErrLoonTransient)
	}
	return err
}

func (r *arrowStreamReader) releaseCurrent() {
	if r.current != nil {
		r.current.Release()
		r.current = nil
	}
}

func (r *arrowStreamReader) Read() (arrow.Record, error) {
	r.releaseCurrent()
	var batch C.struct_ArrowArray
	if code := C.streamNext(r.stream, &batch); code != 0 {
		return nil, r.streamError(code)
	}
	if batch.release == nil {
		return nil, io.EOF
	}
	arr := (*cdata.CArrowArray)(unsafe.Pointer(&batch))
	defer cdata.ReleaseCArrowArray(arr)
	var err error
	r.current, err = cdata.ImportCRecordBatchWithSchema(arr, r.schema)
	return r.current, err
}

func (r *arrowStreamReader) close() {
	r.releaseCurrent()
	C.ArrowArrayStreamRelease(r.stream)
	r.stream = nil
}

// ReadNext lends a batch until the next ReadNext or Close. Retain it to keep it longer.
func (r *FFIPackedReader) ReadNext() (rec arrow.Record, err error) {
	if r.recordReader == nil {
		return nil, io.EOF
	}

	rec, err = r.recordReader.Read()
	if err != nil {
		if err == io.EOF {
			return nil, io.EOF
		}
		return nil, merr.WrapErrStorage(err, "failed to read next record")
	}

	return rec, nil
}

// Close closes the FFI reader
func (r *FFIPackedReader) Close() error {
	if r.recordReader != nil {
		r.recordReader.close()
		r.recordReader = nil
	}
	if r.cPackedReader == nil {
		return nil
	}

	status := C.CloseFFIReader(r.cPackedReader)
	r.cPackedReader = nil
	return ConsumeCStatusIntoError(&status)
}

// Schema returns the schema of the reader
func (r *FFIPackedReader) Schema() *arrow.Schema {
	return r.schema
}

// Retain increases the reference count
func (r *FFIPackedReader) Retain() {
}

// Release decreases the reference count
func (r *FFIPackedReader) Release() {
	r.Close()
}

func GetManifestHandle(manifestPath string, storageConfig *indexpb.StorageConfig, talonStages ...uint32) (loonManifestHandle *C.LoonManifest, err error) {
	return GetManifestHandleWithExtfs(manifestPath, storageConfig, ExternalSpecContext{}, talonStages...)
}

// GetManifestHandleWithExtfs opens a StorageV3 manifest with optional extfs
// properties so external source manifests can be resolved with their own
// storage credentials and endpoint aliases.
func GetManifestHandleWithExtfs(
	manifestPath string,
	storageConfig *indexpb.StorageConfig,
	extfs ExternalSpecContext,
	talonStages ...uint32,
) (loonManifestHandle *C.LoonManifest, err error) {
	return getManifestHandle(context.Background(), manifestPath, storageConfig, extfs, nil, talonStages...)
}

func getManifestHandle(
	ctx context.Context,
	manifestPath string,
	storageConfig *indexpb.StorageConfig,
	extfs ExternalSpecContext,
	timing *manifestReadTiming,
	talonStages ...uint32,
) (loonManifestHandle *C.LoonManifest, err error) {
	totalTimer := manifestTotal.Begin()
	defer totalTimer.EndError(&err)
	manifest, err := ParseManifestPath(manifestPath)
	if err != nil {
		return nil, merr.Wrap(err, "failed to parse manifest path")
	}
	mlog.Debug(ctx, "GetManifest", mlog.String("manifestPath", manifestPath), mlog.String("basePath", manifest.BasePath), mlog.Int64("version", manifest.ManifestVersion))

	propertiesTimer := manifestProperties.Begin()
	propertiesStartedAt := time.Now()
	cProperties, err := MakePropertiesFromStorageConfig(storageConfig, nil, talonStages...)
	if timing != nil {
		timing.durations[manifestReadProperties] = time.Since(propertiesStartedAt)
	}
	propertiesTimer.End(err)
	if err != nil {
		return nil, err
	}
	defer C.loon_properties_free(cProperties)
	if err := injectExternalSpecProperties(cProperties, extfs.CollectionID, extfs.Source, extfs.Spec); err != nil {
		return nil, merr.Wrap(err, "inject extfs")
	}
	return openManifest(ctx, manifest, cProperties, timing)
}

// ReadManifestFiles opens the pinned StorageV3 manifest revision through the
// server transaction path (retaining process-wide manifestFFI CGO limits,
// stage-aware Talon properties, recorded manifest size, and read metrics) and
// projects its paths into Go-owned inventory before freeing the native handle.
func ReadManifestFiles(ctx context.Context, manifestPath string, config *indexpb.StorageConfig) (*snapshotformat.NativeManifestFiles, error) {
	return readManifestFiles(ctx, manifestPath, config, false)
}

// ReadManifestFilesWithStats reads the pinned StorageV3 manifest revision once
// and additionally decodes inline Text/JSON stats metadata for portable V6
// snapshot export.
func ReadManifestFilesWithStats(ctx context.Context, manifestPath string, config *indexpb.StorageConfig) (*snapshotformat.NativeManifestFiles, error) {
	return readManifestFiles(ctx, manifestPath, config, true)
}

func readManifestFiles(ctx context.Context, manifestPath string, config *indexpb.StorageConfig, includeStats bool) (*snapshotformat.NativeManifestFiles, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	base, version, err := UnmarshalManifestPath(manifestPath)
	if err != nil {
		return nil, merr.WrapErrDataIntegrity(err, "invalid manifest descriptor")
	}
	if base == "" || version < 0 {
		return nil, merr.WrapErrDataIntegrityMsg("manifest inventory requires a base and pinned revision")
	}
	if version == ManifestEarliest {
		return &snapshotformat.NativeManifestFiles{}, nil
	}
	manifest, err := getManifestHandle(ctx, manifestPath, config, ExternalSpecContext{}, nil)
	if err != nil {
		return nil, err
	}
	if manifest == nil {
		return nil, merr.WrapErrDataIntegrityMsg("manifest inventory returned nil handle")
	}
	defer C.loon_manifest_destroy(manifest)
	files, err := sharedsnapshot.ProjectNativeManifestFiles(unsafe.Pointer(manifest), manifestPath)
	if err != nil {
		return nil, err
	}
	if includeStats {
		files.TextIndexStats, files.JSONKeyStats, err = snapshotManifestStats(manifest, manifestPath)
		if err != nil {
			return nil, err
		}
	}
	files.ManifestFile = storagev2.ManifestObjectPath(base, version)
	return files, nil
}

// Ensure FFIPackedReader implements array.RecordReader interface
// var _ array.RecordReader = (*FFIPackedReader)(nil)

var (
	manifestTotal      = stage.New("storage", "manifest", "total")
	manifestProperties = stage.New("storage", "manifest", "properties")
	manifestBegin      = stage.New("storage", "manifest", "transaction_begin")
	manifestGet        = stage.New("storage", "manifest", "get_manifest")
)
