package packed

/*
#cgo pkg-config: milvus_core milvus-storage
#include <stdlib.h>
#include "milvus-storage/ffi_c.h"
#include "storage/storage_c.h"
#include "storage/loon_ffi/ffi_writer_c.h"
#include "storage/loon_ffi/external_spec_c.h"
#include "arrow/c/abi.h"
#include "arrow/c/helpers.h"
*/
import "C"

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
	"unsafe"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/storagev2"
	_ "github.com/milvus-io/milvus/internal/util/cgo"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	snapshotformat "github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
	sharedstoragev2 "github.com/milvus-io/milvus/pkg/v3/storagev2"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec/specutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// Preserve sentinel identity for existing retry guards after snapshot extraction.
var (
	ErrLoonTransient = objectstorage.ErrLoonTransient
	ErrLoonPermanent = objectstorage.ErrLoonPermanent
)

// ErrLoonCommitRetryable marks a native transaction commit failure eligible
// for the StorageV3 manifest retry policy.
var ErrLoonCommitRetryable = errors.New("loon transaction commit retryable")

var loonErrCodeAwsNoSuchUpload = int32(C.loon_errcode_aws_no_such_upload)

type noSuchUploadError struct {
	err error
}

func (e noSuchUploadError) Error() string { return e.err.Error() }
func (e noSuchUploadError) Unwrap() error { return e.err }

// IsNoSuchUpload reports whether err wraps an AwsErrorNoSuchUpload (code 101)
// failure where the remote multipart upload ID is already gone (completed,
// aborted, or expired), so rebuilding under a fresh path cannot multiply
// unfinished multipart uploads.
func IsNoSuchUpload(err error) bool {
	var target noSuchUploadError
	return errors.As(err, &target)
}

// Property keys exported by milvus-storage/ffi_c.h.
var (
	PropertyFSAddress             = C.GoString(C.loon_properties_fs_address)
	PropertyFSBucketName          = C.GoString(C.loon_properties_fs_bucket_name)
	PropertyFSAccessKeyID         = C.GoString(C.loon_properties_fs_access_key_id)
	PropertyFSAccessKeyValue      = C.GoString(C.loon_properties_fs_access_key_value)
	PropertyFSRootPath            = C.GoString(C.loon_properties_fs_root_path)
	PropertyFSStorageType         = C.GoString(C.loon_properties_fs_storage_type)
	PropertyFSCloudProvider       = C.GoString(C.loon_properties_fs_cloud_provider)
	PropertyFSIAMEndpoint         = C.GoString(C.loon_properties_fs_iam_endpoint)
	PropertyFSLogLevel            = C.GoString(C.loon_properties_fs_log_level)
	PropertyFSRegion              = C.GoString(C.loon_properties_fs_region)
	PropertyFSUseSSL              = C.GoString(C.loon_properties_fs_use_ssl)
	PropertyFSSSLCACert           = C.GoString(C.loon_properties_fs_ssl_ca_cert)
	PropertyFSUseIAM              = C.GoString(C.loon_properties_fs_use_iam)
	PropertyFSUseVirtualHost      = C.GoString(C.loon_properties_fs_use_virtual_host)
	PropertyFSRequestTimeoutMS    = C.GoString(C.loon_properties_fs_request_timeout_ms)
	PropertyFSGCPCredentialJSON   = C.GoString(C.loon_properties_fs_gcp_credential_json)
	PropertyFSUseCustomPartUpload = C.GoString(C.loon_properties_fs_use_custom_part_upload)
	PropertyFSMaxConnections      = C.GoString(C.loon_properties_fs_max_connections)
	PropertyFSS3UseCRT            = C.GoString(C.loon_properties_fs_s3_use_crt)
	PropertyFSTLSMinVersion       = C.GoString(C.loon_properties_fs_tls_min_version)
	PropertyFSUseCRC32CChecksum   = C.GoString(C.loon_properties_fs_use_crc32c_checksum)

	PropertyFSAzureForceFlatNamespace = C.GoString(C.loon_properties_fs_azure_force_flat_namespace)

	PropertySegmentFooterBundleEnable = C.GoString(C.loon_properties_segment_footer_bundle_enable)
	PropertyReaderFooterBundleEnable  = C.GoString(C.loon_properties_reader_footer_bundle_enable)

	PropertyWriterPolicy             = C.GoString(C.loon_properties_writer_policy)
	PropertyWriterBufferSize         = C.GoString(C.loon_properties_writer_buffer_size)
	PropertyWriterFormat             = C.GoString(C.loon_properties_writer_format)
	PropertyWriterSchemaBasedPattern = C.GoString(C.loon_properties_writer_schema_base_patterns)
	PropertyWriterSchemaBasedFormats = "writer.split.schema_based.formats"
	PropertyReaderParquetBackend     = C.GoString(C.loon_properties_reader_parquet_backend)

	// CMEK (Customer Managed Encryption Keys) writer properties
	PropertyWriterEncEnable = C.GoString(C.loon_properties_writer_enc_enable)    // Enable encryption for written data
	PropertyWriterEncKey    = C.GoString(C.loon_properties_writer_enc_key)       // Base64-encoded encryption key for the FFI writer
	PropertyWriterEncMeta   = C.GoString(C.loon_properties_writer_enc_meta)      // Encoded metadata containing zone ID, collection ID, and key version
	PropertyWriterEncAlgo   = C.GoString(C.loon_properties_writer_enc_algorithm) // Encryption algorithm (e.g., "AES_GCM_V1")
)

func writerEncryptionProperties(storagePluginContext *indexcgopb.StoragePluginContext) (map[string]string, error) {
	if storagePluginContext == nil {
		return nil, nil
	}

	var cKey *C.char
	var cMeta *C.char
	encKey := C.CString(storagePluginContext.EncryptionKey)
	defer C.free(unsafe.Pointer(encKey))

	pluginContext := C.CPluginContext{
		ez_id:         C.int64_t(storagePluginContext.EncryptionZoneId),
		collection_id: C.int64_t(storagePluginContext.CollectionId),
		key:           encKey,
	}
	status := C.GetEncParams(&pluginContext, &cKey, &cMeta)
	if err := ConsumeCStatusIntoError(&status); err != nil {
		return nil, err
	}
	defer C.free(unsafe.Pointer(cKey))
	defer C.free(unsafe.Pointer(cMeta))

	return map[string]string{
		PropertyWriterEncEnable: "true",
		PropertyWriterEncKey:    C.GoString(cKey),
		PropertyWriterEncMeta:   C.GoString(cMeta),
		PropertyWriterEncAlgo:   "AES_GCM_V1",
	}, nil
}

// ExtfsPrefixForCollection returns the per-collection extfs property prefix.
func ExtfsPrefixForCollection(collectionID int64) string {
	return fmt.Sprintf("extfs.%d.", collectionID)
}

// Publish the server-owned policy for Go FFI readers.
func initCredentialBrokerPolicy(params *paramtable.ComponentParam) error {
	policy := params.CommonCfg.CredentialBrokerPolicy()
	policyJSON, err := json.Marshal(policy.Endpoints())
	if err != nil {
		return merr.WrapErrServiceInternalErr(err, "encode credential broker policy")
	}
	cPolicy := C.CString(string(policyJSON))
	defer C.free(unsafe.Pointer(cPolicy))
	policyStatus := C.InitCredentialBrokerPolicy(cPolicy)
	if policyStatus.error_code != 0 {
		defer C.free(unsafe.Pointer(policyStatus.error_msg))
		return merr.WrapErrServiceInternalMsg("credential broker policy initialization failed")
	}
	identityStatus := C.InitExternalServerIdentityPolicy(C.bool(policy.AllowsServerIdentity()))
	if identityStatus.error_code != 0 {
		defer C.free(unsafe.Pointer(identityStatus.error_msg))
		return merr.WrapErrServiceInternalMsg("external server identity policy initialization failed")
	}
	return nil
}

// MakePropertiesFromStorageConfig creates a Properties object from StorageConfig.
// All configuration fields are mapped to corresponding property key-value pairs,
// with the local filesystem root normalized separately from the key prefix.
// Optional stage bits select a private filesystem policy for that operation;
// callers must not reuse manifest properties for data or index reads.
func MakePropertiesFromStorageConfig(storageConfig *indexpb.StorageConfig, extraKVs map[string]string, talonStages ...uint32) (*C.LoonProperties, error) {
	return makePropertiesFromStorageConfig(storageConfig, extraKVs, false, talonStages...)
}

// makeReadProperties creates LoonProperties for a read path and binds both the
// reader backend and external filesystem from the same ExternalSpecContext.
func makeReadProperties(storageConfig *indexpb.StorageConfig, extfs ExternalSpecContext) (*C.LoonProperties, error) {
	properties, err := makePropertiesFromStorageConfig(storageConfig, nil, extfs.Source != "")
	if err != nil {
		return nil, merr.Wrap(err, "failed to create properties")
	}
	if err := injectExternalSpecProperties(properties, extfs.CollectionID, extfs.Source, extfs.Spec); err != nil {
		FreeProperties(properties)
		return nil, merr.Wrap(err, "inject extfs")
	}
	return properties, nil
}

func makePropertiesFromStorageConfig(storageConfig *indexpb.StorageConfig, extraKVs map[string]string, external bool, talonStages ...uint32) (*C.LoonProperties, error) {
	if storageConfig == nil {
		return nil, merr.WrapErrStorageMsg("storageConfig is required")
	}

	// Prepare key-value pairs from StorageConfig
	var keys []string
	var values []string

	// Add non-empty string fields
	if storageConfig.GetAddress() != "" {
		keys = append(keys, PropertyFSAddress)
		values = append(values, storageConfig.GetAddress())
	}
	if storageConfig.GetBucketName() != "" {
		keys = append(keys, PropertyFSBucketName)
		values = append(values, storageConfig.GetBucketName())
	}
	if storageConfig.GetAccessKeyID() != "" {
		keys = append(keys, PropertyFSAccessKeyID)
		values = append(values, storageConfig.GetAccessKeyID())
	}
	if storageConfig.GetSecretAccessKey() != "" {
		keys = append(keys, PropertyFSAccessKeyValue)
		values = append(values, storageConfig.GetSecretAccessKey())
	}
	if fsRoot := storagev2.LoonFSRootPath(storageConfig); fsRoot != "" {
		keys = append(keys, PropertyFSRootPath)
		values = append(values, fsRoot)
	}
	if storageConfig.GetStorageType() != "" {
		keys = append(keys, PropertyFSStorageType)
		values = append(values, storageConfig.GetStorageType())
	}
	if storageConfig.GetCloudProvider() != "" {
		keys = append(keys, PropertyFSCloudProvider)
		values = append(values, storageConfig.GetCloudProvider())
	}
	if storageConfig.GetIAMEndpoint() != "" {
		keys = append(keys, PropertyFSIAMEndpoint)
		values = append(values, storageConfig.GetIAMEndpoint())
	}
	keys = append(keys, PropertyFSLogLevel)
	values = append(values, "warn")

	if storageConfig.GetRegion() != "" {
		keys = append(keys, PropertyFSRegion)
		values = append(values, storageConfig.GetRegion())
	}
	if storageConfig.GetSslCACert() != "" {
		keys = append(keys, PropertyFSSSLCACert)
		values = append(values, storageConfig.GetSslCACert())
	}
	if storageConfig.GetGcpCredentialJSON() != "" {
		keys = append(keys, PropertyFSGCPCredentialJSON)
		values = append(values, storageConfig.GetGcpCredentialJSON())
	}

	// Add boolean fields
	keys = append(keys, PropertyFSUseSSL)
	if storageConfig.GetUseSSL() {
		values = append(values, "true")
	} else {
		values = append(values, "false")
	}

	keys = append(keys, PropertyFSUseIAM)
	if storageConfig.GetUseIAM() {
		values = append(values, "true")
	} else {
		values = append(values, "false")
	}

	keys = append(keys, PropertyFSUseVirtualHost)
	if storageConfig.GetUseVirtualHost() {
		values = append(values, "true")
	} else {
		values = append(values, "false")
	}

	keys = append(keys, PropertyFSUseCustomPartUpload)
	values = append(values, "true") // hardcoded to true as in the original code

	// Add integer fields
	keys = append(keys, PropertyFSRequestTimeoutMS)
	values = append(values, strconv.FormatInt(storageConfig.GetRequestTimeoutMs(), 10))
	if maxConns := storageConfig.GetMaxConnections(); maxConns > 0 {
		keys = append(keys, PropertyFSMaxConnections)
		values = append(values, strconv.FormatUint(uint64(maxConns), 10))
	}
	if queueSizes := initcore.S3CRTQueueSizes(); queueSizes > 0 {
		keys = append(keys, storagev2.PropertyFSS3CRTQueueSizes)
		values = append(values, strconv.FormatUint(uint64(queueSizes), 10))
	}

	// Add TLS min version (skip "default" — consistent with C++ layer filtering)
	if v := storageConfig.GetSslTlsMinVersion(); v != "" && v != "default" {
		keys = append(keys, PropertyFSTLSMinVersion)
		values = append(values, v)
	}

	// Add CRC32C checksum
	keys = append(keys, PropertyFSUseCRC32CChecksum)
	if storageConfig.GetUseCrc32CChecksum() {
		values = append(values, "true")
	} else {
		values = append(values, "false")
	}

	keys = append(keys, PropertyFSAzureForceFlatNamespace)
	values = append(values, strconv.FormatBool(paramtable.Get().MinioCfg.AzureForceFlatNamespace.GetAsBool()))

	keys = append(keys, PropertyWriterFormat)
	values = append(values, paramtable.Get().DataNodeCfg.StorageFormat.GetValue())

	internalReader, externalReader, err := paramtable.Get().CommonCfg.ParquetReaderBackends()
	if err != nil {
		return nil, err
	}
	readerBackend := internalReader
	if external {
		readerBackend = externalReader
	}
	keys = append(keys, PropertyReaderParquetBackend)
	values = append(values, readerBackend)

	keys = append(keys, PropertyReaderFooterBundleEnable)
	values = append(values, strconv.FormatBool(paramtable.Get().CommonCfg.FooterBundleReadEnabled.GetAsBool()))

	// Store the External Table mode in the same properties map; it is consumed
	// by InjectExternalSpecProperties once the collection is known.
	// Unscoped callers only enable Talon under the unrestricted policy.
	var stage uint32
	for _, requested := range talonStages {
		stage |= requested
	}
	mask := storageConfig.GetTalonEnabledStages()
	if mask == 0 {
		mask = common.TalonStagesAll // Legacy StorageConfig without stage bits.
	}
	var talonMode uint32
	if mask == common.TalonStagesAll || mask&stage != 0 {
		talonMode = storageConfig.GetTalonMode()
	}
	keys = append(keys, "fs.talon.open_only")
	values = append(values, strconv.FormatBool(talonMode != 0 && mask != common.TalonStagesAll && mask&stage&common.TalonStageLoadOpen != 0))
	externalMode := uint32(0)
	if storageConfig.GetTalonEnableForExternalTable() {
		externalMode = talonMode
	}
	keys = append(keys, "milvus.talon.external_mode")
	values = append(values, strconv.FormatUint(uint64(externalMode), 10))
	for _, property := range []struct {
		key   string
		value uint32
	}{
		{"fs.talon.mode", talonMode},
		{"fs.talon.small_read_threshold", storageConfig.GetTalonSmallReadThreshold()},
		{"fs.talon.block_size", storageConfig.GetTalonBlockSize()},
		{"fs.talon.max_idle_per_addr", storageConfig.GetTalonMaxIdlePerAddr()},
	} {
		isMode := property.key == "fs.talon.mode"
		if !isMode && property.value == 0 {
			continue // Older StorageConfig messages use the storage defaults.
		}
		value := property.value
		if isMode && storageConfig.GetStorageType() == "local" {
			value = 0
		}
		keys = append(keys, property.key)
		values = append(values, strconv.FormatUint(uint64(value), 10))
	}
	if coordinator := storageConfig.GetTalonCoordinator(); coordinator != "" {
		keys = append(keys, "fs.talon.coordinator")
		values = append(values, coordinator)
	}
	if namespace := storageConfig.GetTalonNamespace(); namespace != "" {
		keys = append(keys, "fs.talon.namespace")
		values = append(values, namespace)
	}

	// Add extra kvs (override existing keys if present)
	for k, v := range extraKVs {
		if k == PropertyReaderParquetBackend {
			return nil, merr.WrapErrParameterInvalidMsg(
				"%s is configured via %s and cannot be overridden via extraKVs",
				PropertyReaderParquetBackend,
				paramtable.Get().CommonCfg.StorageParquetReaderBackend.Key)
		}
		found := false
		for i, existingKey := range keys {
			if existingKey == k {
				values[i] = v
				found = true
				break
			}
		}
		if !found {
			keys = append(keys, k)
			values = append(values, v)
		}
	}

	// Convert to C arrays
	cKeys := make([]*C.char, len(keys))
	cValues := make([]*C.char, len(values))
	for i := range keys {
		cKeys[i] = C.CString(keys[i])
		cValues[i] = C.CString(values[i])
	}
	// Defer cleanup of all C strings
	defer func() {
		for i := range cKeys {
			C.free(unsafe.Pointer(cKeys[i]))
			C.free(unsafe.Pointer(cValues[i]))
		}
	}()

	// Create Properties using FFI
	properties := &C.LoonProperties{}
	var cKeysPtr **C.char
	var cValuesPtr **C.char
	if len(cKeys) > 0 {
		cKeysPtr = &cKeys[0]
		cValuesPtr = &cValues[0]
	}

	result := C.loon_properties_create(
		(**C.char)(unsafe.Pointer(cKeysPtr)),
		(**C.char)(unsafe.Pointer(cValuesPtr)),
		C.size_t(len(keys)),
		properties,
	)

	if err := HandleLoonFFIResult(result); err != nil {
		return nil, merr.WrapErrStorage(err, "loon properties_create failed")
	}
	return properties, nil
}

// FreeProperties releases a C-allocated LoonProperties object.
func FreeProperties(props *C.LoonProperties) {
	if props != nil {
		C.loon_properties_free(props)
	}
}

// MilvusTablePrimaryKeyMode describes whether a milvus-table target segment
// keeps source primary keys or uses target-generated virtual primary keys.
type MilvusTablePrimaryKeyMode int

const (
	// MilvusTablePrimaryKeyModeUnspecified keeps the legacy real-PK behavior for
	// callers that do not know the collection schema.
	MilvusTablePrimaryKeyModeUnspecified MilvusTablePrimaryKeyMode = iota
	// MilvusTablePrimaryKeyModeExternal means source primary keys are preserved.
	MilvusTablePrimaryKeyModeExternal
	// MilvusTablePrimaryKeyModeVirtual means DataNode generates virtual PKs.
	MilvusTablePrimaryKeyModeVirtual
)

func (m MilvusTablePrimaryKeyMode) usesExternalPrimaryKey() bool {
	return m != MilvusTablePrimaryKeyModeVirtual
}

// ExternalSpecContext carries the raw external-table inputs that C++
// InjectExternalSpecProperties needs to derive both extfs.{collectionID}.*
// (storage layer) and format-layer properties (e.g. reader.exttable.snapshot_id)
// from a single external_spec JSON. Zero value (CollectionID=0, Source="")
// signals an internal (non-external) collection — injectExternalSpecProperties
// treats it as a no-op.
type ExternalSpecContext struct {
	CollectionID int64
	Source       string
	Spec         string // raw JSON; C++ InjectExternalSpecProperties parses

	// MilvusTablePKMode is only used by the milvus-table format. The zero
	// value keeps the legacy real-PK behavior for direct storage helpers; callers
	// with a collection schema should set this explicitly.
	MilvusTablePKMode MilvusTablePrimaryKeyMode
	StructBindings    map[string]string
}

// injectExternalSpecProperties appends External Table filesystem and
// format-layer properties onto an existing LoonProperties via the C++
// InjectExternalSpecProperties pipeline. The process-local IOPS policy is
// applied only to the extfs.<collectionID> namespace. No-op when
// externalSource is empty.
func injectExternalSpecProperties(properties *C.LoonProperties, collectionID int64,
	externalSource, externalSpec string,
) error {
	if properties == nil {
		return merr.WrapErrStorageMsg("injectExternalSpecProperties: properties is nil")
	}
	if externalSource == "" {
		return nil
	}
	normalizedSpec, err := specutil.NormalizeExternalSpec(externalSpec)
	if err != nil {
		return err
	}
	params := paramtable.Get()
	if err := initCredentialBrokerPolicy(params); err != nil {
		return err
	}
	cSource := C.CString(externalSource)
	defer C.free(unsafe.Pointer(cSource))
	var cSpec *C.char
	if externalSpec != "" {
		cSpec = C.CString(normalizedSpec)
		defer C.free(unsafe.Pointer(cSpec))
	}
	result := C.loon_properties_inject_external_spec(
		properties,
		C.int64_t(collectionID),
		cSource,
		cSpec,
		C.uint32_t(params.CommonCfg.StorageIopsInitialRate.GetAsUint32()),
		C.uint32_t(params.CommonCfg.StorageIopsMaxRate.GetAsUint32()),
	)
	if err := HandleLoonFFIResult(result); err != nil {
		return merr.WrapErrStorage(err, "loon inject_external_spec failed")
	}
	return nil
}

func HandleLoonFFIResult(ffiResult C.LoonFFIResult) error {
	defer C.loon_ffi_free_result(&ffiResult)
	if C.loon_ffi_is_success(&ffiResult) == 0 {
		errMsg := C.loon_ffi_get_errmsg(&ffiResult)
		errStr := "Unknown error"
		if errMsg != nil {
			errStr = C.GoString(errMsg)
		}
		return classifyLoonFFIError(int32(ffiResult.err_code), errStr)
	}
	return nil
}

func classifyLoonFFIError(code int32, errStr string) error {
	// Classify by the err_code the FFI already carries instead of
	// flattening every failure to transient: the producer's own
	// loon_ffi_is_retryable_errcode decides, so a 404/access-denied/
	// corrupt-data failure stops retry loops instead of spinning them.
	if C.loon_ffi_is_retryable_errcode(C.int(code)) != 0 {
		err := merr.Wrapf(ErrLoonTransient,
			"FFI operation failed (code=%d): %s", code, errStr)
		if code == loonErrCodeAwsNoSuchUpload {
			return noSuchUploadError{err: err}
		}
		return err
	}
	return merr.Wrapf(ErrLoonPermanent,
		"FFI operation failed (code=%d): %s", code, errStr)
}

type ManifestJSON = sharedstoragev2.ManifestJSON

func MarshalManifestPath(basePath string, version int64) string {
	return sharedstoragev2.MarshalManifestPath(basePath, version)
}

func marshalManifestPath(manifest ManifestJSON) string {
	// Marshaling a struct of a string and integers cannot fail.
	bs, _ := json.Marshal(manifest)
	return string(bs)
}

func UnmarshalManifestPath(manifestPath string) (string, int64, error) {
	return sharedstoragev2.UnmarshalManifestPath(manifestPath)
}

// ParseManifestPath decodes a manifest path together with the manifest size it
// may record.
func ParseManifestPath(manifestPath string) (ManifestJSON, error) {
	return sharedstoragev2.ParseManifestPath(manifestPath)
}

// CommittedManifestPath returns the manifest path of a committed revision,
// recording size, the byte size of its manifest object, so later reads can skip
// asking storage for it. Local storage records no size: a local read learns it
// at no cost.
func CommittedManifestPath(basePath string, version, size int64, storageType string) string {
	return sharedstoragev2.CommittedManifestPath(basePath, version, size, storageType)
}

// openTransaction opens a loon transaction on the revision manifest names. A
// recorded manifest size lets loon read the manifest without first asking
// storage for its size. loon reads exactly that many bytes, so a size that does
// not match the manifest object fails the read.
func openTransaction(ctx context.Context, manifest ManifestJSON, cProperties *C.LoonProperties, resolveID C.int32_t, retryLimit C.uint32_t) (C.LoonTransactionHandle, error) {
	cBasePath := C.CString(manifest.BasePath)
	defer C.free(unsafe.Pointer(cBasePath))
	var handle C.LoonTransactionHandle
	// The open reads the manifest revision from storage and blocks the calling
	// goroutine's OS thread; bound it process-wide like every other blocking
	// manifest FFI call so concurrent commits cannot explode thread count.
	if err := acquireManifestFFI(ctx); err != nil {
		return 0, err
	}
	defer releaseManifestFFI()
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	result := C.loon_transaction_open(cBasePath, cProperties, C.int64_t(manifest.ManifestVersion),
		C.int64_t(manifest.Size), resolveID, retryLimit, &handle)
	return handle, HandleLoonFFIResult(result)
}

// openManifest reads the manifest of the revision manifest names.
func openManifest(ctx context.Context, manifest ManifestJSON, cProperties *C.LoonProperties, timing *manifestReadTiming) (*C.LoonManifest, error) {
	beginTimer := manifestBegin.Begin()
	beginStartedAt := time.Now()
	handle, err := openTransaction(ctx, manifest, cProperties, C.LOON_TRANSACTION_RESOLVE_FAIL, C.uint32_t(1) /* retry_limit */)
	if timing != nil {
		timing.durations[manifestReadBegin] = time.Since(beginStartedAt)
	}
	beginTimer.End(err)
	if err != nil {
		return nil, err
	}
	defer C.loon_transaction_destroy(handle)
	var cManifest *C.LoonManifest
	getTimer := manifestGet.Begin()
	getStartedAt := time.Now()
	err = HandleLoonFFIResult(C.loon_transaction_get_manifest(handle, &cManifest))
	if timing != nil {
		timing.durations[manifestReadGet] = time.Since(getStartedAt)
	}
	getTimer.End(err)
	if err != nil {
		return nil, err
	}
	return cManifest, nil
}

// commitTransaction commits handle and returns the manifest path of the
// revision it wrote on basePath, recording the size of the manifest object.
func commitTransaction(handle C.LoonTransactionHandle, basePath string, storageConfig *indexpb.StorageConfig) (string, error) {
	return commitTransactionWithContext(context.Background(), handle, basePath, storageConfig)
}

func commitTransactionWithContext(ctx context.Context, handle C.LoonTransactionHandle, basePath string, storageConfig *indexpb.StorageConfig) (string, error) {
	var version, size C.int64_t
	// The commit writes the manifest revision and blocks the calling
	// goroutine's OS thread; bound it process-wide like openTransaction.
	if err := acquireManifestFFI(ctx); err != nil {
		return "", err
	}
	defer releaseManifestFFI()
	if err := ctx.Err(); err != nil {
		return "", err
	}
	result := C.loon_transaction_commit(handle, &version, &size)
	if err := HandleLoonFFIResult(result); err != nil {
		return "", markLoonCommitRetryable(int32(result.err_code), err)
	}
	return CommittedManifestPath(basePath, int64(version), int64(size), storageConfig.GetStorageType()), nil
}

func markLoonCommitRetryable(code int32, err error) error {
	// Replaying the same updates cannot resolve a resolver rejection.
	if code == int32(C.loon_errcode_txn_resolution_failed) {
		return err
	}
	return merr.Mark(err, ErrLoonCommitRetryable)
}

// CompareManifestPath compares two manifest paths by their version.
func CompareManifestPath(a, b string) (int, error) {
	if a == b {
		return 0, nil
	}

	aBase, aVer, aErr := UnmarshalManifestPath(a)
	bBase, bVer, bErr := UnmarshalManifestPath(b)

	if aErr != nil {
		return 0, merr.WrapErrStorage(aErr, "failed to parse manifest path %q", a)
	}
	if bErr != nil {
		return 0, merr.WrapErrStorage(bErr, "failed to parse manifest path %q", b)
	}

	if aBase != bBase {
		return 0, merr.WrapErrServiceInternalMsg("manifest paths have different base paths: %q vs %q", aBase, bBase)
	}

	switch {
	case aVer < bVer:
		return -1, nil
	case aVer > bVer:
		return 1, nil
	default:
		return 0, nil
	}
}

// ManifestPathKey returns the identity of a manifest path: its base path and
// version. Spellings of the same revision (JSON key order, optional fields)
// share one key, so compare and index manifest paths by this key rather than
// by their text. A value that is not a manifest path, such as an external
// table file path, is returned unchanged.
func ManifestPathKey(path string) string {
	// UnmarshalManifestPath accepts leading whitespace too.
	if !strings.HasPrefix(strings.TrimSpace(path), "{") {
		return path
	}
	basePath, version, err := UnmarshalManifestPath(path)
	if err != nil || basePath == "" {
		return path
	}
	return MarshalManifestPath(basePath, version)
}

// SameManifestPath reports whether two manifest paths name the same revision.
func SameManifestPath(a, b string) bool {
	return a == b || ManifestPathKey(a) == ManifestPathKey(b)
}

// LobFileInfo represents metadata for a LOB (Large Object) file.
// used for TEXT column compaction strategy decision (hole ratio calculation)
type LobFileInfo = snapshotformat.LobFileInfo

// AddLobFilesToTransaction adds multiple LOB files to the manifest at
// manifestPath in a single commit and returns the manifest path of the new
// revision. This is used during compaction REUSE_ALL mode to merge LOB file
// references.
func AddLobFilesToTransaction(manifestPath string, storageConfig *indexpb.StorageConfig, lobFiles []LobFileInfo) (string, error) {
	if len(lobFiles) == 0 {
		return manifestPath, nil
	}
	manifest, err := ParseManifestPath(manifestPath)
	if err != nil {
		return "", merr.WrapErrStorage(err, "failed to parse manifest path")
	}

	cProperties, err := MakePropertiesFromStorageConfig(storageConfig, nil)
	if err != nil {
		return "", merr.Wrap(err, "failed to make properties")
	}
	defer C.loon_properties_free(cProperties)

	cTransactionHandle, err := openTransaction(context.Background(), manifest, cProperties, C.LOON_TRANSACTION_RESOLVE_FAIL, C.uint32_t(1) /* retry_limit */)
	if err != nil {
		return "", merr.WrapErrStorage(err, "failed to begin transaction")
	}
	defer C.loon_transaction_destroy(cTransactionHandle)

	// add all LOB files
	for _, lobFile := range lobFiles {
		if err := addLobFileToTransaction(cTransactionHandle, lobFile); err != nil {
			return "", err
		}
	}

	newManifestPath, err := commitTransaction(cTransactionHandle, manifest.BasePath, storageConfig)
	if err != nil {
		return "", merr.WrapErrStorage(err, "failed to commit transaction")
	}
	return newManifestPath, nil
}

func addLobFileToTransaction(handle C.LoonTransactionHandle, lobFile LobFileInfo) error {
	var frees []unsafe.Pointer
	defer func() {
		for _, p := range frees {
			C.free(p)
		}
	}()

	cstr := func(s string) *C.char {
		p := C.CString(s)
		frees = append(frees, unsafe.Pointer(p))
		return p
	}

	cLobFile := C.LoonLobFileInfo{
		path:            cstr(lobFile.Path),
		field_id:        C.int64_t(lobFile.FieldID),
		total_rows:      C.int64_t(lobFile.TotalRows),
		valid_rows:      C.int64_t(lobFile.ValidRows),
		file_size_bytes: C.int64_t(lobFile.FileSizeBytes),
		total_bytes:     C.int64_t(lobFile.TotalBytes),
	}

	if numProps := len(lobFile.Properties); numProps > 0 {
		keys := make([]string, 0, numProps)
		for k := range lobFile.Properties {
			keys = append(keys, k)
		}
		slices.Sort(keys)

		cKeysPtr := C.calloc(C.size_t(numProps), C.size_t(unsafe.Sizeof((*C.char)(nil))))
		frees = append(frees, cKeysPtr)
		cValsPtr := C.calloc(C.size_t(numProps), C.size_t(unsafe.Sizeof((*C.char)(nil))))
		frees = append(frees, cValsPtr)

		cKeys := unsafe.Slice((**C.char)(cKeysPtr), numProps)
		cVals := unsafe.Slice((**C.char)(cValsPtr), numProps)
		for i, k := range keys {
			cKeys[i] = cstr(k)
			cVals[i] = cstr(lobFile.Properties[k])
		}
		cLobFile.property_keys = (**C.char)(cKeysPtr)
		cLobFile.property_values = (**C.char)(cValsPtr)
		cLobFile.num_properties = C.uint32_t(numProps)
	}

	result := C.loon_transaction_add_lob_file(handle, &cLobFile)
	if err := HandleLoonFFIResult(result); err != nil {
		return merr.WrapErrStorage(err, "failed to add LOB file %s", lobFile.Path)
	}
	return nil
}

// GetManifestLobFiles retrieves LOB file information from a manifest.
// this is used by compaction to calculate hole ratios for TEXT columns.
func GetManifestLobFiles(manifestPath string, storageConfig *indexpb.StorageConfig) ([]LobFileInfo, error) {
	cManifest, err := GetManifestHandle(manifestPath, storageConfig)
	if err != nil {
		return nil, merr.WrapErrStorage(err, "failed to read manifest")
	}
	defer C.loon_manifest_destroy(cManifest)

	return manifestLobFiles(cManifest), nil
}

func manifestLobFiles(cManifest *C.LoonManifest) []LobFileInfo {
	// extract LOB files from manifest
	numFiles := int(cManifest.lob_files.num_files)
	lobFiles := make([]LobFileInfo, 0, numFiles)

	if numFiles > 0 && cManifest.lob_files.files != nil {
		// convert C array to Go slice
		cFiles := unsafe.Slice(cManifest.lob_files.files, numFiles)
		for i := range cFiles {
			cFile := &cFiles[i]
			var filePath string
			if cFile.path != nil {
				filePath = C.GoString(cFile.path)
			}
			var props map[string]string
			if numProps := int(cFile.num_properties); numProps > 0 && cFile.property_keys != nil && cFile.property_values != nil {
				cKeys := unsafe.Slice(cFile.property_keys, numProps)
				cVals := unsafe.Slice(cFile.property_values, numProps)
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
			lobFiles = append(lobFiles, LobFileInfo{
				Path:          filePath,
				FieldID:       int64(cFile.field_id),
				TotalRows:     int64(cFile.total_rows),
				ValidRows:     int64(cFile.valid_rows),
				FileSizeBytes: int64(cFile.file_size_bytes),
				TotalBytes:    int64(cFile.total_bytes),
				Properties:    props,
			})
		}
	}

	return lobFiles
}
