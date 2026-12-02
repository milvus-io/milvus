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

package initcore

/*
#cgo pkg-config: milvus_core

#include <stdlib.h>
#include <stdint.h>
#include "common/init_c.h"
#include "segcore/segcore_init_c.h"
#include "storage/storage_c.h"
#include "segcore/arrow_fs_c.h"
#include "exec/expression/function/init_c.h"
*/
import "C"

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"math"
	"strconv"
	"strings"
	"sync"
	"time"
	"unsafe"

	_ "github.com/milvus-io/milvus/internal/util/cgo"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/internal/util/pathutil"
	"github.com/milvus-io/milvus/pkg/v3/config"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func InitExecExpressionFunctionFactory() {
	C.InitExecExpressionFunctionFactory()
}

func InitLocalChunkManager(path string) error {
	CLocalRootPath := C.CString(path)
	defer C.free(unsafe.Pointer(CLocalRootPath))
	status := C.InitLocalChunkManagerSingleton(CLocalRootPath)
	return HandleCStatus(&status, "InitLocalChunkManagerSingleton failed")
}

func InitTraceConfig(params *paramtable.ComponentParam) {
	sampleFraction := C.float(params.TraceCfg.SampleFraction.GetAsFloat())
	nodeID := C.int(paramtable.GetNodeID())
	exporter := C.CString(params.TraceCfg.Exporter.GetValue())
	jaegerURL := C.CString(params.TraceCfg.JaegerURL.GetValue())
	otlpMethod := C.CString(params.TraceCfg.OtlpMethod.GetValue())
	endpoint := C.CString(params.TraceCfg.OtlpEndpoint.GetValue())
	otlpSecure := params.TraceCfg.OtlpSecure.GetAsBool()
	otlpHeaders := C.CString(serializeHeaders(params.TraceCfg.OtlpHeaders.GetValue()))
	defer C.free(unsafe.Pointer(exporter))
	defer C.free(unsafe.Pointer(jaegerURL))
	defer C.free(unsafe.Pointer(endpoint))
	defer C.free(unsafe.Pointer(otlpMethod))
	defer C.free(unsafe.Pointer(otlpHeaders))

	config := C.CTraceConfig{
		exporter:       exporter,
		sampleFraction: sampleFraction,
		jaegerURL:      jaegerURL,
		otlpEndpoint:   endpoint,
		otlpMethod:     otlpMethod,
		otlpHeaders:    otlpHeaders,
		oltpSecure:     C.bool(otlpSecure),
		nodeID:         nodeID,
	}
	// oltp grpc may hangs forever, add timeout logic at go side
	timeout := params.TraceCfg.InitTimeoutSeconds.GetAsDuration(time.Second)
	callWithTimeout(func() {
		C.InitTrace(&config)
	}, func() {
		panic("init segcore tracing timeout, See issue #33483")
	}, timeout)
}

func ResetTraceConfig(params *paramtable.ComponentParam) {
	sampleFraction := C.float(params.TraceCfg.SampleFraction.GetAsFloat())
	nodeID := C.int(paramtable.GetNodeID())
	exporter := C.CString(params.TraceCfg.Exporter.GetValue())
	jaegerURL := C.CString(params.TraceCfg.JaegerURL.GetValue())
	endpoint := C.CString(params.TraceCfg.OtlpEndpoint.GetValue())
	otlpMethod := C.CString(params.TraceCfg.OtlpMethod.GetValue())
	otlpSecure := params.TraceCfg.OtlpSecure.GetAsBool()
	otlpHeaders := C.CString(serializeHeaders(params.TraceCfg.OtlpHeaders.GetValue()))
	defer C.free(unsafe.Pointer(exporter))
	defer C.free(unsafe.Pointer(jaegerURL))
	defer C.free(unsafe.Pointer(endpoint))
	defer C.free(unsafe.Pointer(otlpMethod))
	defer C.free(unsafe.Pointer(otlpHeaders))

	config := C.CTraceConfig{
		exporter:       exporter,
		sampleFraction: sampleFraction,
		jaegerURL:      jaegerURL,
		otlpEndpoint:   endpoint,
		otlpMethod:     otlpMethod,
		otlpHeaders:    otlpHeaders,
		oltpSecure:     C.bool(otlpSecure),
		nodeID:         nodeID,
	}

	// oltp grpc may hangs forever, add timeout logic at go side
	timeout := params.TraceCfg.InitTimeoutSeconds.GetAsDuration(time.Second)
	callWithTimeout(func() {
		C.SetTrace(&config)
	}, func() {
		panic("set segcore tracing timeout, See issue #33483")
	}, timeout)
}

func callWithTimeout(fn func(), timeoutHandler func(), timeout time.Duration) {
	if timeout > 0 {
		ch := make(chan struct{})
		go func() {
			defer close(ch)
			fn()
		}()
		select {
		case <-ch:
		case <-time.After(timeout):
			timeoutHandler()
		}
	} else {
		fn()
	}
}

// InitS3CrtQueueSizes publishes node-local tuning for per-job storage configurations.
func InitS3CrtQueueSizes(params *paramtable.ComponentParam) error {
	status := C.InitS3CrtQueueSizes(C.uint32_t(params.MinioCfg.CRTQueueSizes.GetAsUint32()))
	return HandleCStatus(&status, "InitS3CrtQueueSizes failed")
}

// InitStorageV2FileSystem preserves QueryNode's Talon mode and stage mask for
// reader-open metadata. The native filesystem routes ordinary IO separately.
func InitStorageV2FileSystem(params *paramtable.ComponentParam) error {
	if err := InitCredentialBrokerPolicy(params); err != nil {
		return err
	}
	if params.CommonCfg.StorageType.GetValue() == "local" {
		return initLocalArrowFileSystem(params.LocalStorageCfg.Path.GetValue(), params)
	}
	return InitRemoteArrowFileSystem(params)
}

// InitExternalIopsConfig publishes the process-local policy used only when
// External Table filesystem properties are injected.
func InitExternalIopsConfig(params *paramtable.ComponentParam) error {
	status := C.InitExternalIopsConfig(
		C.uint32_t(params.CommonCfg.StorageIopsInitialRate.GetAsUint32()),
		C.uint32_t(params.CommonCfg.StorageIopsMaxRate.GetAsUint32()),
	)
	return HandleCStatus(&status, "InitExternalIopsConfig failed")
}

func InitLocalArrowFileSystem(path string) error {
	return initLocalArrowFileSystem(path, paramtable.Get())
}

func initLocalArrowFileSystem(path string, params *paramtable.ComponentParam) error {
	cRootPath := C.CString(path)
	cStorageType := C.CString("local")
	cTalonCoordinator := C.CString(params.CommonCfg.StorageTalonCoordinator.GetValue())
	defer C.free(unsafe.Pointer(cTalonCoordinator))
	cTalonNamespace := C.CString(params.CommonCfg.TalonNamespace())
	defer C.free(unsafe.Pointer(cTalonNamespace))
	defer C.free(unsafe.Pointer(cRootPath))
	defer C.free(unsafe.Pointer(cStorageType))
	storageConfig := C.CStorageConfig{
		root_path:                       cRootPath,
		storage_type:                    cStorageType,
		talon_mode:                      C.uint32_t(params.CommonCfg.StorageTalonMode.GetAsUint32()),
		talon_enabled_stages:            C.uint32_t(params.CommonCfg.StorageTalonEnabledStages.GetAsUint32()),
		talon_small_read_threshold:      C.uint32_t(params.CommonCfg.StorageTalonSmallReadThreshold.GetAsUint32()),
		talon_coordinator:               cTalonCoordinator,
		talon_namespace:                 cTalonNamespace,
		talon_block_size:                C.uint32_t(params.CommonCfg.StorageTalonBlockSize.GetAsUint32()),
		talon_max_idle_per_addr:         C.uint32_t(params.CommonCfg.StorageTalonMaxIdlePerAddr.GetAsUint32()),
		talon_enable_for_external_table: C.bool(params.CommonCfg.StorageTalonEnableForExternalTable.GetAsBool()),
		crt_queue_sizes:                 C.uint32_t(params.MinioCfg.CRTQueueSizes.GetAsUint32()),
	}
	status := C.InitArrowFileSystem(storageConfig)
	return HandleCStatus(&status, "InitArrowFileSystem failed")
}

func InitRemoteArrowFileSystem(params *paramtable.ComponentParam) error {
	cAddress := C.CString(params.MinioCfg.Address.GetValue())
	cBucketName := C.CString(params.MinioCfg.BucketName.GetValue())
	cAccessKey := C.CString(params.MinioCfg.AccessKeyID.GetValue())
	cAccessValue := C.CString(params.MinioCfg.SecretAccessKey.GetValue())
	cRootPath := C.CString(params.MinioCfg.RootPath.GetValue())
	cStorageType := C.CString(params.CommonCfg.StorageType.GetValue())
	cIamEndPoint := C.CString(params.MinioCfg.IAMEndpoint.GetValue())
	cCloudProvider := C.CString(params.MinioCfg.CloudProvider.GetValue())
	cLogLevel := C.CString(params.MinioCfg.LogLevel.GetValue())
	cRegion := C.CString(params.MinioCfg.Region.GetValue())
	cSslCACert := C.CString(params.MinioCfg.SslCACert.GetValue())
	cGcpCredentialJSON := C.CString(params.MinioCfg.GcpCredentialJSON.GetValue())
	cTLSMinVersion := C.CString(tlsMinVersionForStorage(params.MinioCfg.SslTLSMinVersion.GetValue()))
	cTalonCoordinator := C.CString(params.CommonCfg.StorageTalonCoordinator.GetValue())
	defer C.free(unsafe.Pointer(cTalonCoordinator))
	cTalonNamespace := C.CString(params.CommonCfg.TalonNamespace())
	defer C.free(unsafe.Pointer(cTalonNamespace))
	defer C.free(unsafe.Pointer(cAddress))
	defer C.free(unsafe.Pointer(cBucketName))
	defer C.free(unsafe.Pointer(cAccessKey))
	defer C.free(unsafe.Pointer(cAccessValue))
	defer C.free(unsafe.Pointer(cRootPath))
	defer C.free(unsafe.Pointer(cStorageType))
	defer C.free(unsafe.Pointer(cIamEndPoint))
	defer C.free(unsafe.Pointer(cLogLevel))
	defer C.free(unsafe.Pointer(cRegion))
	defer C.free(unsafe.Pointer(cCloudProvider))
	defer C.free(unsafe.Pointer(cSslCACert))
	defer C.free(unsafe.Pointer(cGcpCredentialJSON))
	defer C.free(unsafe.Pointer(cTLSMinVersion))
	storageConfig := C.CStorageConfig{
		address:                         cAddress,
		bucket_name:                     cBucketName,
		access_key_id:                   cAccessKey,
		access_key_value:                cAccessValue,
		root_path:                       cRootPath,
		storage_type:                    cStorageType,
		iam_endpoint:                    cIamEndPoint,
		cloud_provider:                  cCloudProvider,
		useSSL:                          C.bool(params.MinioCfg.UseSSL.GetAsBool()),
		sslCACert:                       cSslCACert,
		useIAM:                          C.bool(params.MinioCfg.UseIAM.GetAsBool()),
		log_level:                       cLogLevel,
		region:                          cRegion,
		useVirtualHost:                  C.bool(params.MinioCfg.UseVirtualHost.GetAsBool()),
		requestTimeoutMs:                C.int64_t(params.MinioCfg.RequestTimeoutMs.GetAsInt64()),
		gcp_credential_json:             cGcpCredentialJSON,
		use_custom_part_upload:          true,
		max_connections:                 C.uint32_t(params.MinioCfg.MaxConnections.GetAsInt()),
		tls_min_version:                 cTLSMinVersion,
		use_crc32c_checksum:             C.bool(params.MinioCfg.UseCRC32C.GetAsBool()),
		talon_mode:                      C.uint32_t(params.CommonCfg.StorageTalonMode.GetAsUint32()),
		talon_enabled_stages:            C.uint32_t(params.CommonCfg.StorageTalonEnabledStages.GetAsUint32()),
		talon_small_read_threshold:      C.uint32_t(params.CommonCfg.StorageTalonSmallReadThreshold.GetAsUint32()),
		talon_coordinator:               cTalonCoordinator,
		talon_namespace:                 cTalonNamespace,
		talon_block_size:                C.uint32_t(params.CommonCfg.StorageTalonBlockSize.GetAsUint32()),
		talon_max_idle_per_addr:         C.uint32_t(params.CommonCfg.StorageTalonMaxIdlePerAddr.GetAsUint32()),
		talon_enable_for_external_table: C.bool(params.CommonCfg.StorageTalonEnableForExternalTable.GetAsBool()),
		crt_queue_sizes:                 C.uint32_t(params.MinioCfg.CRTQueueSizes.GetAsUint32()),
	}

	status := C.InitArrowFileSystem(storageConfig)
	return HandleCStatus(&status, "InitArrowFileSystem failed")
}

// InitRemoteChunkManager initializes the singleton used for ordinary QueryNode IO.
func InitRemoteChunkManager(params *paramtable.ComponentParam) error {
	cAddress := C.CString(params.MinioCfg.Address.GetValue())
	cBucketName := C.CString(params.MinioCfg.BucketName.GetValue())
	cAccessKey := C.CString(params.MinioCfg.AccessKeyID.GetValue())
	cAccessValue := C.CString(params.MinioCfg.SecretAccessKey.GetValue())
	var cRootPath *C.char
	if params.CommonCfg.StorageType.GetValue() == "local" {
		cRootPath = C.CString(params.LocalStorageCfg.Path.GetValue())
	} else {
		cRootPath = C.CString(params.MinioCfg.RootPath.GetValue())
	}
	cStorageType := C.CString(params.CommonCfg.StorageType.GetValue())
	cIamEndPoint := C.CString(params.MinioCfg.IAMEndpoint.GetValue())
	cCloudProvider := C.CString(params.MinioCfg.CloudProvider.GetValue())
	cLogLevel := C.CString(params.MinioCfg.LogLevel.GetValue())
	cRegion := C.CString(params.MinioCfg.Region.GetValue())
	cSslCACert := C.CString(params.MinioCfg.SslCACert.GetValue())
	cGcpCredentialJSON := C.CString(params.MinioCfg.GcpCredentialJSON.GetValue())
	cTLSMinVersion := C.CString(tlsMinVersionForStorage(params.MinioCfg.SslTLSMinVersion.GetValue()))
	cTalonCoordinator := C.CString(params.CommonCfg.StorageTalonCoordinator.GetValue())
	defer C.free(unsafe.Pointer(cTalonCoordinator))
	cTalonNamespace := C.CString(params.CommonCfg.TalonNamespace())
	defer C.free(unsafe.Pointer(cTalonNamespace))
	defer C.free(unsafe.Pointer(cAddress))
	defer C.free(unsafe.Pointer(cBucketName))
	defer C.free(unsafe.Pointer(cAccessKey))
	defer C.free(unsafe.Pointer(cAccessValue))
	defer C.free(unsafe.Pointer(cRootPath))
	defer C.free(unsafe.Pointer(cStorageType))
	defer C.free(unsafe.Pointer(cIamEndPoint))
	defer C.free(unsafe.Pointer(cLogLevel))
	defer C.free(unsafe.Pointer(cRegion))
	defer C.free(unsafe.Pointer(cCloudProvider))
	defer C.free(unsafe.Pointer(cSslCACert))
	defer C.free(unsafe.Pointer(cGcpCredentialJSON))
	defer C.free(unsafe.Pointer(cTLSMinVersion))
	storageConfig := C.CStorageConfig{
		address:                         cAddress,
		bucket_name:                     cBucketName,
		access_key_id:                   cAccessKey,
		access_key_value:                cAccessValue,
		root_path:                       cRootPath,
		storage_type:                    cStorageType,
		iam_endpoint:                    cIamEndPoint,
		cloud_provider:                  cCloudProvider,
		useSSL:                          C.bool(params.MinioCfg.UseSSL.GetAsBool()),
		sslCACert:                       cSslCACert,
		useIAM:                          C.bool(params.MinioCfg.UseIAM.GetAsBool()),
		log_level:                       cLogLevel,
		region:                          cRegion,
		useVirtualHost:                  C.bool(params.MinioCfg.UseVirtualHost.GetAsBool()),
		requestTimeoutMs:                C.int64_t(params.MinioCfg.RequestTimeoutMs.GetAsInt64()),
		gcp_credential_json:             cGcpCredentialJSON,
		max_connections:                 C.uint32_t(params.MinioCfg.MaxConnections.GetAsInt()),
		tls_min_version:                 cTLSMinVersion,
		use_crc32c_checksum:             C.bool(params.MinioCfg.UseCRC32C.GetAsBool()),
		talon_mode:                      C.uint32_t(params.CommonCfg.StorageTalonMode.GetAsUint32()),
		talon_enabled_stages:            C.uint32_t(params.CommonCfg.StorageTalonEnabledStages.GetAsUint32()),
		talon_small_read_threshold:      C.uint32_t(params.CommonCfg.StorageTalonSmallReadThreshold.GetAsUint32()),
		talon_coordinator:               cTalonCoordinator,
		talon_namespace:                 cTalonNamespace,
		talon_block_size:                C.uint32_t(params.CommonCfg.StorageTalonBlockSize.GetAsUint32()),
		talon_max_idle_per_addr:         C.uint32_t(params.CommonCfg.StorageTalonMaxIdlePerAddr.GetAsUint32()),
		talon_enable_for_external_table: C.bool(params.CommonCfg.StorageTalonEnableForExternalTable.GetAsBool()),
		crt_queue_sizes:                 C.uint32_t(params.MinioCfg.CRTQueueSizes.GetAsUint32()),
	}

	status := C.InitRemoteChunkManagerSingleton(storageConfig)
	return HandleCStatus(&status, "InitRemoteChunkManagerSingleton failed")
}

func InitMmapManager(params *paramtable.ComponentParam, nodeID int64) error {
	growingMMapDir := pathutil.GetPath(pathutil.GrowingMMapPath, nodeID)
	cGrowingMMapDir := C.CString(growingMMapDir)
	cCacheReadAheadPolicy := C.CString(params.QueryNodeCfg.ReadAheadPolicy.GetValue())
	cJSONStatsMmapPath := C.CString(params.QueryNodeCfg.MmapDirPath.GetValue())
	defer C.free(unsafe.Pointer(cGrowingMMapDir))
	defer C.free(unsafe.Pointer(cCacheReadAheadPolicy))
	defer C.free(unsafe.Pointer(cJSONStatsMmapPath))
	diskCapacity := params.QueryNodeCfg.DiskCapacityLimit.GetAsUint64()
	diskLimit := uint64(float64(params.QueryNodeCfg.MaxMmapDiskPercentageForMmapManager.GetAsUint64()*diskCapacity) * 0.01)
	mmapFileSize := params.QueryNodeCfg.FixedFileSizeForMmapManager.GetAsFloat() * 1024 * 1024
	mmapConfig := C.CMmapConfig{
		cache_read_ahead_policy:  cCacheReadAheadPolicy,
		mmap_path:                cGrowingMMapDir,
		disk_limit:               C.uint64_t(diskLimit),
		fix_file_size:            C.uint64_t(mmapFileSize),
		growing_enable_mmap:      C.bool(params.QueryNodeCfg.GrowingMmapEnabled.GetAsBool()),
		scalar_index_enable_mmap: C.bool(params.QueryNodeCfg.MmapScalarIndex.GetAsBool()),
		scalar_field_enable_mmap: C.bool(params.QueryNodeCfg.MmapScalarField.GetAsBool()),
		vector_index_enable_mmap: C.bool(params.QueryNodeCfg.MmapVectorIndex.GetAsBool()),
		vector_field_enable_mmap: C.bool(params.QueryNodeCfg.MmapVectorField.GetAsBool()),
		mmap_populate:            C.bool(params.QueryNodeCfg.MmapPopulate.GetAsBool()),
		mmap_writeback:           C.bool(params.QueryNodeCfg.MmapWriteback.GetAsBool()),
		json_stats_enable_mmap:   C.bool(params.QueryNodeCfg.MmapJSONStats.GetAsBool()),
		json_stats_mmap_path:     cJSONStatsMmapPath,
	}
	status := C.InitMmapManager(mmapConfig)
	return HandleCStatus(&status, "InitMmapManager failed")
}

func ConvertCacheWarmupPolicy(policy string) (C.CacheWarmupPolicy, error) {
	switch policy {
	case "sync":
		return C.CacheWarmupPolicy_Sync, nil
	case "async":
		return C.CacheWarmupPolicy_Async, nil
	case "disable":
		return C.CacheWarmupPolicy_Disable, nil
	default:
		return C.CacheWarmupPolicy_Disable, merr.WrapErrParameterInvalidMsg("invalid Tiered Storage cache warmup policy: %s", policy)
	}
}

func InitTieredStorage(params *paramtable.ComponentParam) error {
	// init tiered storage
	scalarFieldCacheWarmupPolicy, err := ConvertCacheWarmupPolicy(params.QueryNodeCfg.TieredWarmupScalarField.GetValue())
	if err != nil {
		return err
	}
	vectorFieldCacheWarmupPolicy, err := ConvertCacheWarmupPolicy(params.QueryNodeCfg.TieredWarmupVectorField.GetValue())
	if err != nil {
		return err
	}
	deprecatedCacheWarmupPolicy := params.QueryNodeCfg.ChunkCacheWarmingUp.GetValue()
	switch deprecatedCacheWarmupPolicy {
	case "sync":
		mlog.Warn(context.TODO(), "queryNode.cache.warmup is being deprecated, use queryNode.segcore.tieredStorage.warmup.vectorField instead.")
		mlog.Warn(context.TODO(), "for now, if queryNode.cache.warmup is set to sync, it will override queryNode.segcore.tieredStorage.warmup.vectorField to sync.")
		mlog.Warn(context.TODO(), "otherwise, queryNode.cache.warmup will be ignored")
		vectorFieldCacheWarmupPolicy = C.CacheWarmupPolicy_Sync
	case "async":
		mlog.Warn(context.TODO(), "queryNode.cache.warmup is being deprecated and ignored, use queryNode.segcore.tieredStorage.warmup.vectorField instead.")
	}
	scalarIndexCacheWarmupPolicy, err := ConvertCacheWarmupPolicy(params.QueryNodeCfg.TieredWarmupScalarIndex.GetValue())
	if err != nil {
		return err
	}
	vectorIndexCacheWarmupPolicy, err := ConvertCacheWarmupPolicy(params.QueryNodeCfg.TieredWarmupVectorIndex.GetValue())
	if err != nil {
		return err
	}
	osMemBytes := hardware.GetMemoryCount()
	osDiskBytes := params.QueryNodeCfg.DiskCapacityLimit.GetAsInt64()

	memoryLowWatermarkRatio := params.QueryNodeCfg.TieredMemoryLowWatermarkRatio.GetAsFloat()
	memoryHighWatermarkRatio := params.QueryNodeCfg.TieredMemoryHighWatermarkRatio.GetAsFloat()
	memoryMaxRatio := params.QueryNodeCfg.OverloadedMemoryThresholdPercentage.GetAsFloat()
	diskLowWatermarkRatio := params.QueryNodeCfg.TieredDiskLowWatermarkRatio.GetAsFloat()
	diskHighWatermarkRatio := params.QueryNodeCfg.TieredDiskHighWatermarkRatio.GetAsFloat()
	diskMaxRatio := params.QueryNodeCfg.MaxDiskUsagePercentage.GetAsFloat()

	if memoryLowWatermarkRatio > memoryHighWatermarkRatio {
		return merr.WrapErrParameterInvalidMsg("memoryLowWatermarkRatio should not be greater than memoryHighWatermarkRatio")
	}
	if memoryHighWatermarkRatio > memoryMaxRatio {
		return merr.WrapErrParameterInvalidMsg("memoryHighWatermarkRatio should not be greater than memoryMaxRatio")
	}
	if memoryMaxRatio >= 1 {
		return merr.WrapErrParameterInvalidMsg("memoryMaxRatio should not be greater than 1")
	}

	if diskLowWatermarkRatio > diskHighWatermarkRatio {
		return merr.WrapErrParameterInvalidMsg("diskLowWatermarkRatio should not be greater than diskHighWatermarkRatio")
	}
	if diskHighWatermarkRatio > diskMaxRatio {
		return merr.WrapErrParameterInvalidMsg("diskHighWatermarkRatio should not be greater than diskMaxRatio")
	}
	if diskMaxRatio >= 1 {
		return merr.WrapErrParameterInvalidMsg("diskMaxRatio should not be greater than 1")
	}

	memoryLowWatermarkBytes := C.int64_t(memoryLowWatermarkRatio * float64(osMemBytes))
	memoryHighWatermarkBytes := C.int64_t(memoryHighWatermarkRatio * float64(osMemBytes))
	memoryMaxBytes := C.int64_t(memoryMaxRatio * float64(osMemBytes))

	diskLowWatermarkBytes := C.int64_t(diskLowWatermarkRatio * float64(osDiskBytes))
	diskHighWatermarkBytes := C.int64_t(diskHighWatermarkRatio * float64(osDiskBytes))
	diskMaxBytes := C.int64_t(diskMaxRatio * float64(osDiskBytes))

	C.SegcoreSetLazyIndexSlotEnabled(C.bool(params.QueryNodeCfg.TieredLazyIndexSlotEnabled.GetAsBool()))
	storageUsageTrackingEnabled := C.bool(params.QueryNodeCfg.StorageUsageTrackingEnabled.GetAsBool())
	lazyColumnGroupEnabled := C.bool(params.QueryNodeCfg.TieredLazyColumnGroupEnabled.GetAsBool())
	evictionEnabled := C.bool(params.QueryNodeCfg.TieredEvictionEnabled.GetAsBool())
	cacheTouchWindowMs := C.int64_t(params.QueryNodeCfg.TieredCacheTouchWindowMs.GetAsInt64())
	backgroundEvictionEnabled := C.bool(params.QueryNodeCfg.TieredBackgroundEvictionEnabled.GetAsBool())
	evictionIntervalMs := C.int64_t(params.QueryNodeCfg.TieredEvictionIntervalMs.GetAsInt64())
	cacheCellUnaccessedSurvivalTime := C.int64_t(params.QueryNodeCfg.CacheCellUnaccessedSurvivalTime.GetAsInt64())
	loadingResourceFactor := C.float(params.QueryNodeCfg.TieredLoadingResourceFactor.GetAsFloat())
	loadingTimeoutMs := C.int64_t(params.QueryNodeCfg.TieredLoadingTimeoutMs.GetAsInt64())
	warmupLoadingTimeoutMs := C.int64_t(params.QueryNodeCfg.TieredWarmupLoadingTimeoutMs.GetAsInt64())
	rejectRemoteVectorOutput := C.bool(params.QueryNodeCfg.TieredRejectRemoteVectorOutput.GetAsBool())
	overloadedMemoryThresholdPercentage := C.float(memoryMaxRatio)
	maxDiskUsagePercentage := C.float(diskMaxRatio)

	prefetchPoolThreads := C.uint32_t(hardware.GetCPUNum() * params.CommonCfg.LowPriorityThreadCoreCoefficient.GetAsInt())

	C.SegcoreSetLazyColumnGroupEnabled(lazyColumnGroupEnabled)
	C.ConfigureTieredStorage(scalarFieldCacheWarmupPolicy,
		vectorFieldCacheWarmupPolicy,
		scalarIndexCacheWarmupPolicy,
		vectorIndexCacheWarmupPolicy,
		memoryLowWatermarkBytes, memoryHighWatermarkBytes, memoryMaxBytes,
		diskLowWatermarkBytes, diskHighWatermarkBytes, diskMaxBytes,
		storageUsageTrackingEnabled,
		evictionEnabled, cacheTouchWindowMs,
		backgroundEvictionEnabled, evictionIntervalMs, cacheCellUnaccessedSurvivalTime,
		overloadedMemoryThresholdPercentage, loadingResourceFactor, maxDiskUsagePercentage,
		loadingTimeoutMs, warmupLoadingTimeoutMs, rejectRemoteVectorOutput, prefetchPoolThreads)

	tieredEvictableMemoryCacheRatio := params.QueryNodeCfg.TieredEvictableMemoryCacheRatio.GetAsFloat()
	tieredEvictableDiskCacheRatio := params.QueryNodeCfg.TieredEvictableDiskCacheRatio.GetAsFloat()

	mlog.Info(context.TODO(), "tiered storage eviction cache ratio configured",
		mlog.Float64("tieredEvictableMemoryCacheRatio", tieredEvictableMemoryCacheRatio),
		mlog.Float64("tieredEvictableDiskCacheRatio", tieredEvictableDiskCacheRatio),
	)

	return nil
}

func getLazyColumnGroupEnabled() bool {
	return bool(C.SegcoreGetLazyColumnGroupEnabled())
}

func UpdateTieredStorageConfig(params *paramtable.ComponentParam) error {
	scalarFieldCacheWarmupPolicy, err := ConvertCacheWarmupPolicy(params.QueryNodeCfg.TieredWarmupScalarField.GetValue())
	if err != nil {
		return err
	}
	vectorFieldCacheWarmupPolicy, err := ConvertCacheWarmupPolicy(params.QueryNodeCfg.TieredWarmupVectorField.GetValue())
	if err != nil {
		return err
	}
	deprecatedCacheWarmupPolicy := params.QueryNodeCfg.ChunkCacheWarmingUp.GetValue()
	switch deprecatedCacheWarmupPolicy {
	case "sync":
		mlog.Warn(context.TODO(), "queryNode.cache.warmup is being deprecated, use queryNode.segcore.tieredStorage.warmup.vectorField instead.")
		mlog.Warn(context.TODO(), "for now, if queryNode.cache.warmup is set to sync, it will override queryNode.segcore.tieredStorage.warmup.vectorField to sync.")
		mlog.Warn(context.TODO(), "otherwise, queryNode.cache.warmup will be ignored")
		vectorFieldCacheWarmupPolicy = C.CacheWarmupPolicy_Sync
	case "async":
		mlog.Warn(context.TODO(), "queryNode.cache.warmup is being deprecated and ignored, use queryNode.segcore.tieredStorage.warmup.vectorField instead.")
	}
	scalarIndexCacheWarmupPolicy, err := ConvertCacheWarmupPolicy(params.QueryNodeCfg.TieredWarmupScalarIndex.GetValue())
	if err != nil {
		return err
	}
	vectorIndexCacheWarmupPolicy, err := ConvertCacheWarmupPolicy(params.QueryNodeCfg.TieredWarmupVectorIndex.GetValue())
	if err != nil {
		return err
	}

	loadingTimeoutMs := C.int64_t(params.QueryNodeCfg.TieredLoadingTimeoutMs.GetAsInt64())
	warmupLoadingTimeoutMs := C.int64_t(params.QueryNodeCfg.TieredWarmupLoadingTimeoutMs.GetAsInt64())
	C.SegcoreSetLazyIndexSlotEnabled(C.bool(params.QueryNodeCfg.TieredLazyIndexSlotEnabled.GetAsBool()))
	storageUsageTrackingEnabled := C.bool(params.QueryNodeCfg.StorageUsageTrackingEnabled.GetAsBool())
	lazyColumnGroupEnabled := C.bool(params.QueryNodeCfg.TieredLazyColumnGroupEnabled.GetAsBool())
	rejectRemoteVectorOutput := C.bool(params.QueryNodeCfg.TieredRejectRemoteVectorOutput.GetAsBool())

	C.SegcoreSetLazyColumnGroupEnabled(lazyColumnGroupEnabled)
	C.UpdateTieredStorageConfig(
		loadingTimeoutMs,
		warmupLoadingTimeoutMs,
		storageUsageTrackingEnabled,
		rejectRemoteVectorOutput,
		scalarFieldCacheWarmupPolicy,
		vectorFieldCacheWarmupPolicy,
		scalarIndexCacheWarmupPolicy,
		vectorIndexCacheWarmupPolicy)

	return nil
}

func InitDiskFileWriterConfig(params *paramtable.ComponentParam) error {
	mode := params.CommonCfg.DiskWriteMode.GetValue()
	bufferSize := params.CommonCfg.DiskWriteBufferSizeKb.GetAsUint64()
	numThreads := params.CommonCfg.DiskWriteNumThreads.GetAsInt()
	refillPeriodUs := params.CommonCfg.DiskWriteRateLimiterRefillPeriodUs.GetAsInt64()
	maxBurstKBps := params.CommonCfg.DiskWriteRateLimiterMaxBurstKBps.GetAsInt64()
	avgKBps := params.CommonCfg.DiskWriteRateLimiterAvgKBps.GetAsInt64()
	highPriorityRatio := params.CommonCfg.DiskWriteRateLimiterHighPriorityRatio.GetAsInt()
	middlePriorityRatio := params.CommonCfg.DiskWriteRateLimiterMiddlePriorityRatio.GetAsInt()
	lowPriorityRatio := params.CommonCfg.DiskWriteRateLimiterLowPriorityRatio.GetAsInt()
	cMode := C.CString(mode)
	cBufferSize := C.uint64_t(bufferSize)
	cNumThreads := C.int(numThreads)
	defer C.free(unsafe.Pointer(cMode))
	diskWriteRateLimiterConfig := C.CDiskWriteRateLimiterConfig{
		refill_period_us:      C.int64_t(refillPeriodUs),
		avg_bps:               C.int64_t(avgKBps * 1024),
		max_burst_bps:         C.int64_t(maxBurstKBps * 1024),
		high_priority_ratio:   C.int32_t(highPriorityRatio),
		middle_priority_ratio: C.int32_t(middlePriorityRatio),
		low_priority_ratio:    C.int32_t(lowPriorityRatio),
	}
	diskWriteConfig := C.CDiskWriteConfig{
		mode:                cMode,
		buffer_size_kb:      cBufferSize,
		nr_threads:          cNumThreads,
		rate_limiter_config: diskWriteRateLimiterConfig,
	}
	status := C.InitDiskFileWriterConfig(diskWriteConfig)
	return HandleCStatus(&status, "InitDiskFileWriterConfig failed")
}

// maxStorageReaderThreadPoolSize bounds common.storage.readerThreadPoolSize.
// The value is operational sanity far above any useful pool (reads are
// network-bound); its real job is to reject values that would wrap when
// narrowed to int32 (e.g. 4294967296 -> 0, silently disabling the pool).
const maxStorageReaderThreadPoolSize = 1024

// maxIndexBuildReadWindowBytes mirrors the limit enforced by
// InitIndexBuildReadWindow in storage_c.cpp (milvus-storage validates
// reader.record_batch_max_size in [1, 4GB]). It is duplicated here so both
// values can be checked before either one is applied; the C side stays
// authoritative for callers that bypass this function.
const maxIndexBuildReadWindowBytes = 4 << 30

// loonReaderConfigMu serializes InitLoonReaderConfig. Config-event handlers
// run inline on the updating goroutine and the dispatcher gives no ordering
// guarantee across concurrent updates, so two writers (say 16 then 8) could
// otherwise read the paramtable in one order and reach
// C.InitLoonReaderThreadPool in the reverse one, leaving the pool at 16 while
// the paramtable reports 8 — and the resize is not idempotent, so nothing
// later repairs it. The lock covers read-then-apply rather than just the
// apply, so whichever caller acquires it last also reads the newest values
// and installs them last.
var loonReaderConfigMu sync.Mutex

// InitLoonReaderConfig applies the milvus-storage (loon) reader concurrency
// settings: the global reader thread pool size (chunk/file-level read
// fan-out) and the index-build read window (how many bytes one prefetch
// round may span, which bounds how many row groups download in parallel per
// round). -1 resolves both from the hardware on a DataNode, see
// ResolveLoonReaderThreadPoolSize and ResolveIndexBuildReadWindowBytes; 0 is
// the pre-existing sequential behavior.
//
// Both values are validated before either is applied. Resizing the global
// reader pool is not revertible through config (it cannot be destroyed at
// runtime), so applying it and only then rejecting the window would leave a
// hot-reload half-applied with nothing but a generic failure log to show it.
func InitLoonReaderConfig(params *paramtable.ComponentParam) error {
	loonReaderConfigMu.Lock()
	defer loonReaderConfigMu.Unlock()

	poolSize, err := ResolveLoonReaderThreadPoolSize(params)
	if err != nil {
		return err
	}
	window, err := ResolveIndexBuildReadWindowBytes(params)
	if err != nil {
		return err
	}
	status := C.InitLoonReaderThreadPool(C.int32_t(poolSize))
	if err := HandleCStatus(&status, "InitLoonReaderThreadPool failed"); err != nil {
		return err
	}
	status = C.InitIndexBuildReadWindow(C.int64_t(window))
	return HandleCStatus(&status, "InitIndexBuildReadWindow failed")
}

// EffectiveLoonReaderThreadPoolSize returns the pool size actually in effect,
// which differs from the configured value when the pool already exists: it
// cannot be destroyed at runtime, so lowering the setting to 0 does not take
// effect until restart.
func EffectiveLoonReaderThreadPoolSize() int32 {
	return int32(C.GetLoonReaderThreadPoolSize())
}

func InitArrowReaderConfig(params *paramtable.ComponentParam) error {
	arrowReaderConfig := C.CArrowReaderConfig{
		hole_size_limit_bytes:  C.int64_t(params.CommonCfg.ArrowReaderHoleSizeLimitBytes.GetAsInt64()),
		range_size_limit_bytes: C.int64_t(params.CommonCfg.ArrowReaderRangeSizeLimitBytes.GetAsInt64()),
	}
	status := C.InitArrowReaderConfig(arrowReaderConfig)
	return HandleCStatus(&status, "InitArrowReaderConfig failed")
}

// InitExternalVectorNullPolicy publishes the process-wide normalization policy
// used by both QueryNode external reads and DataNode index builds. The setting
// is intentionally startup-only so one task cannot observe different semantics
// across record batches.
func InitExternalVectorNullPolicy(params *paramtable.ComponentParam) error {
	policy := strings.ToLower(strings.TrimSpace(params.CommonCfg.ExternalVectorPartialNullPolicy.GetValue()))
	switch policy {
	case "error":
		C.SetExternalVectorPartialNullAsRowNull(C.bool(false))
	case "null":
		C.SetExternalVectorPartialNullAsRowNull(C.bool(true))
	default:
		return merr.WrapErrParameterInvalidMsg(
			"common.storage.externalVector.partialNullPolicy must be one of [error, null], got %q",
			params.CommonCfg.ExternalVectorPartialNullPolicy.GetValue())
	}
	return nil
}

// InitExternalSparseConversionConfig applies the startup-only budget shared by
// external load, take, index build and field-size sampling.
func InitExternalSparseConversionConfig(params *paramtable.ComponentParam) error {
	item := &params.CommonCfg.ExternalSparseConversionMemoryLimit
	limit, err := strconv.ParseInt(strings.TrimSpace(item.GetValue()), 10, 64)
	if err != nil || limit <= 0 {
		return merr.WrapErrParameterInvalidMsg("%s must be a positive byte count, got %q", item.Key, item.GetValue())
	}
	if !bool(C.SetExternalSparseConversionMemoryLimit(C.int64_t(limit))) {
		return merr.WrapErrParameterInvalidMsg("%s must be positive, got %d", item.Key, limit)
	}
	return nil
}

func externalSparseConversionMemoryLimit() int64 {
	return int64(C.GetExternalSparseConversionMemoryLimit())
}

func externalVectorPartialNullAsRowNullEnabled() bool {
	return bool(C.GetExternalVectorPartialNullAsRowNull())
}

var coreParamCallbackInitOnce sync.Once

func SetupCoreConfigChangelCallback() {
	coreParamCallbackInitOnce.Do(func() {
		paramtable.Get().CommonCfg.IndexSliceSize.RegisterCallback(func(ctx context.Context, key, oldValue, newValue string) error {
			size, err := strconv.Atoi(newValue)
			if err != nil {
				return err
			}
			UpdateIndexSliceSize(size)
			return nil
		})

		registerLoadFieldDataReadWindowConfig(paramtable.Get())

		paramtable.Get().QueryNodeCfg.KnowhereThreadPoolSize.RegisterCallback(func(ctx context.Context, key, oldValue, newValue string) error {
			factor, err := strconv.ParseFloat(newValue, 64)
			if err != nil {
				return err
			}
			if factor <= 0 || !paramtable.Get().QueryNodeCfg.EnableDisk.GetAsBool() {
				factor = 1
			} else if factor > 32 {
				factor = 32
			}
			knowhereThreadPoolSize := uint32(float64(hardware.GetCPUNum()) * factor)
			mlog.Info(context.TODO(), "UpdateKnowhereThreadPoolSize", mlog.Uint32("knowhereThreadPoolSize", knowhereThreadPoolSize))
			C.SegcoreSetKnowhereSearchThreadPoolNum(C.uint32_t(knowhereThreadPoolSize))
			return nil
		})

		paramtable.Get().QueryNodeCfg.KnowhereFetchThreadPoolSize.RegisterCallback(func(ctx context.Context, key, oldValue, newValue string) error {
			factor, err := strconv.ParseFloat(newValue, 64)
			if err != nil {
				return err
			}
			if factor <= 0 {
				factor = 1
			} else if factor > 32 {
				factor = 32
			}
			knowhereFetchThreadPoolSize := uint32(float64(hardware.GetCPUNum()) * factor)
			mlog.Info(context.TODO(), "UpdateKnowhereFetchThreadPoolSize", mlog.Uint32("knowhereFetchThreadPoolSize", knowhereFetchThreadPoolSize))
			C.SegcoreSetKnowhereFetchThreadPoolNum(C.uint32_t(knowhereFetchThreadPoolSize))
			return nil
		})

		paramtable.Get().CommonCfg.HighPriorityThreadCoreCoefficient.RegisterCallback(func(ctx context.Context, key, oldValue, newValue string) error {
			coefficient, err := strconv.ParseFloat(newValue, 64)
			if err != nil {
				return err
			}
			UpdateHighPriorityThreadCoreCoefficient(coefficient)
			return nil
		})

		paramtable.Get().CommonCfg.MiddlePriorityThreadCoreCoefficient.RegisterCallback(func(ctx context.Context, key, oldValue, newValue string) error {
			coefficient, err := strconv.ParseFloat(newValue, 64)
			if err != nil {
				return err
			}
			UpdateMiddlePriorityThreadCoreCoefficient(coefficient)
			return nil
		})

		paramtable.Get().CommonCfg.LowPriorityThreadCoreCoefficient.RegisterCallback(func(ctx context.Context, key, oldValue, newValue string) error {
			coefficient, err := strconv.ParseFloat(newValue, 64)
			if err != nil {
				return err
			}
			UpdateLowPriorityThreadCoreCoefficient(coefficient)
			return nil
		})

		fanoutRatio := &paramtable.Get().QueryNodeCfg.SearchFanoutPoolSizeRatio
		paramtable.Get().Watch(fanoutRatio.Key, config.NewHandler("querynode.searchfanout.poolsize", func(event *config.Event) {
			if event.HasUpdated {
				UpdateSearchFanoutThreadCoreCoefficient(fanoutRatio.GetAsFloat())
			}
		}))

		paramtable.Get().CommonCfg.ThreadPoolMaxThreadsSize.RegisterCallback(func(ctx context.Context, key, oldValue, newValue string) error {
			size, err := strconv.Atoi(newValue)
			if err != nil {
				return err
			}
			UpdateThreadPoolMaxThreadsSize(size)
			return nil
		})

		paramtable.Get().CommonCfg.EnabledOptimizeExpr.RegisterCallback(func(ctx context.Context, key, oldValue, newValue string) error {
			enable, err := strconv.ParseBool(newValue)
			if err != nil {
				return err
			}
			UpdateDefaultOptimizeExprEnable(enable)
			return nil
		})

		paramtable.Get().CommonCfg.EnableDriverPrefetch.RegisterCallback(func(ctx context.Context, key, oldValue, newValue string) error {
			enable, err := strconv.ParseBool(newValue)
			if err != nil {
				return err
			}
			UpdateDefaultDriverPrefetchEnable(enable)
			return nil
		})

		paramtable.Get().CommonCfg.EnabledJSONKeyStats.RegisterCallback(func(ctx context.Context, key, oldValue, newValue string) error {
			enable, err := strconv.ParseBool(newValue)
			if err != nil {
				return err
			}
			UpdateDefaultJSONKeyStatsEnable(enable)
			return nil
		})

		paramtable.Get().CommonCfg.EnabledGrowingSegmentJSONKeyStats.RegisterCallback(func(ctx context.Context, key, oldValue, newValue string) error {
			enable, err := strconv.ParseBool(newValue)
			if err != nil {
				return err
			}
			UpdateDefaultGrowingJSONKeyStatsEnable(enable)
			return nil
		})

		paramtable.Get().CommonCfg.EnableConfigParamTypeCheck.RegisterCallback(func(ctx context.Context, key, oldValue, newValue string) error {
			enable, err := strconv.ParseBool(newValue)
			if err != nil {
				return err
			}
			UpdateDefaultConfigParamTypeCheck(enable)
			return nil
		})

		paramtable.Get().LogCfg.Level.RegisterCallback(func(ctx context.Context, key, oldValue, newValue string) error {
			return UpdateLogLevel(newValue)
		})

		paramtable.Get().QueryNodeCfg.ExprEvalBatchSize.RegisterCallback(func(ctx context.Context, key, oldValue, newValue string) error {
			size, err := strconv.Atoi(newValue)
			if err != nil {
				return err
			}
			UpdateDefaultExprEvalBatchSize(size)
			return nil
		})

		paramtable.Get().QueryNodeCfg.DeleteDumpBatchSize.RegisterCallback(func(ctx context.Context, key, oldValue, newValue string) error {
			size, err := strconv.Atoi(newValue)
			if err != nil {
				return err
			}
			UpdateDefaultDeleteDumpBatchSize(size)
			return nil
		})

		paramtable.Get().QueryNodeCfg.EnableLatestDeleteSnapshotOptimization.RegisterCallback(func(ctx context.Context, key, oldValue, newValue string) error {
			enable, err := strconv.ParseBool(newValue)
			if err != nil {
				return err
			}
			UpdateEnableLatestDeleteSnapshotOptimization(enable)
			return nil
		})

		paramtable.Get().QueryNodeCfg.InterimIndexGrowingBuildThreadRate.RegisterCallback(func(ctx context.Context, key, oldValue, newValue string) error {
			rate, err := strconv.ParseFloat(newValue, 32)
			if err != nil {
				return err
			}
			// ParseFloat accepts "Inf" and "NaN"; reject them here so the
			// operator gets an error instead of a silently clamped value.
			if math.IsNaN(rate) || math.IsInf(rate, 0) || rate < 0 {
				return merr.WrapErrParameterInvalidMsg(
					"%s must be a finite non-negative number, got %s", key, newValue)
			}
			C.SegcoreSetGrowingIndexBuildThreadRate(C.float(rate))
			return nil
		})

		paramtable.Get().QueryNodeCfg.ExprResCacheEnabled.RegisterCallback(func(ctx context.Context, key, oldValue, newValue string) error {
			enable, err := strconv.ParseBool(newValue)
			if err != nil {
				return err
			}
			UpdateExprResCacheEnable(enable)
			if enable {
				UpdateExprResCacheConfig()
			}
			return nil
		})

		updateExprResCacheConfigCallback := func(ctx context.Context, key, oldValue, newValue string) error {
			if paramtable.Get().QueryNodeCfg.ExprResCacheEnabled.GetAsBool() {
				UpdateExprResCacheConfig()
			}
			return nil
		}
		paramtable.Get().QueryNodeCfg.ExprResCacheMode.RegisterCallback(updateExprResCacheConfigCallback)
		paramtable.Get().QueryNodeCfg.ExprResCacheMinEvalDurationUs.RegisterCallback(updateExprResCacheConfigCallback)
		paramtable.Get().QueryNodeCfg.ExprResCacheAdmissionThreshold.RegisterCallback(updateExprResCacheConfigCallback)
		paramtable.Get().QueryNodeCfg.ExprResCacheMaterializationMaxBytes.RegisterCallback(updateExprResCacheConfigCallback)
		paramtable.Get().QueryNodeCfg.ExprResCacheMemMaxBytes.RegisterCallback(updateExprResCacheConfigCallback)
		paramtable.Get().QueryNodeCfg.ExprResCacheMemCompressionEnabled.RegisterCallback(updateExprResCacheConfigCallback)
		paramtable.Get().QueryNodeCfg.ExprResCacheMemEnableGrowing.RegisterCallback(updateExprResCacheConfigCallback)
		paramtable.Get().QueryNodeCfg.ExprResCacheDiskMaxBytes.RegisterCallback(updateExprResCacheConfigCallback)
		paramtable.Get().QueryNodeCfg.ExprResCacheDiskMaxFileSizeBytes.RegisterCallback(updateExprResCacheConfigCallback)

		updateTieredStorageConfigCallback := func(ctx context.Context, key, oldValue, newValue string) error {
			return UpdateTieredStorageConfig(paramtable.Get())
		}
		paramtable.Get().QueryNodeCfg.TieredLoadingTimeoutMs.RegisterCallback(updateTieredStorageConfigCallback)
		paramtable.Get().QueryNodeCfg.TieredWarmupLoadingTimeoutMs.RegisterCallback(updateTieredStorageConfigCallback)
		paramtable.Get().QueryNodeCfg.StorageUsageTrackingEnabled.RegisterCallback(updateTieredStorageConfigCallback)
		paramtable.Get().QueryNodeCfg.TieredRejectRemoteVectorOutput.RegisterCallback(updateTieredStorageConfigCallback)
		paramtable.Get().QueryNodeCfg.TieredWarmupScalarField.RegisterCallback(updateTieredStorageConfigCallback)
		paramtable.Get().QueryNodeCfg.TieredWarmupVectorField.RegisterCallback(updateTieredStorageConfigCallback)
		paramtable.Get().QueryNodeCfg.TieredWarmupScalarIndex.RegisterCallback(updateTieredStorageConfigCallback)
		paramtable.Get().QueryNodeCfg.TieredWarmupVectorIndex.RegisterCallback(updateTieredStorageConfigCallback)
		paramtable.Get().QueryNodeCfg.TieredLazyIndexSlotEnabled.RegisterCallback(updateTieredStorageConfigCallback)
		paramtable.Get().QueryNodeCfg.TieredLazyColumnGroupEnabled.RegisterCallback(updateTieredStorageConfigCallback)
	})
}

func InitInterminIndexConfig(params *paramtable.ComponentParam) error {
	mutableEnabled := params.QueryNodeCfg.MutableScalarIndexEnabled.GetAsBool()
	mutableFormat := params.QueryNodeCfg.MutableScalarIndexFormat.GetValue()
	if mutableFormat != "posting" && mutableFormat != "single" {
		return merr.WrapErrParameterInvalid("posting or single", mutableFormat,
			"queryNode.segcore.mutableScalarIndex.format")
	}
	mutableBackend := params.QueryNodeCfg.MutableScalarIndexBackend.GetValue()
	var backend C.int32_t
	switch mutableBackend {
	case "btree":
		backend = C.CMutableScalarBTree
	case "sorted_array":
		backend = C.CMutableScalarSortedArray
	default:
		return merr.WrapErrParameterInvalid("btree or sorted_array", mutableBackend,
			"queryNode.segcore.mutableScalarIndex.backend")
	}
	rebuildValue := params.QueryNodeCfg.MutableScalarIndexSortedArrayRebuildRows.GetValue()
	rebuildRows, err := strconv.ParseUint(rebuildValue, 10, 32)
	if err != nil || rebuildRows == 0 {
		return merr.WrapErrParameterInvalid("integer in [1, 4294967295]", rebuildValue,
			"queryNode.segcore.mutableScalarIndex.sortedArrayRebuildRows")
	}
	status := C.SegcoreSetMutableScalarIndexBackend(backend, C.int64_t(rebuildRows))
	if err := HandleCStatus(&status, "SegcoreSetMutableScalarIndexBackend failed"); err != nil {
		return err
	}
	C.SegcoreSetMutableScalarIndex(C.bool(mutableEnabled), C.bool(mutableFormat == "single"))
	mlog.Info(context.TODO(), "growing mutable scalar index configuration",
		mlog.Bool("enabled", mutableEnabled), mlog.String("backend", mutableBackend),
		mlog.String("format", mutableFormat), mlog.Uint64("sorted_array_rebuild_rows", rebuildRows))

	targetVersion := C.int64_t(params.QueryNodeCfg.InterimIndexTargetIndexVersion.GetAsInt64())
	status = C.SegcoreSetInterimIndexTargetVersion(targetVersion)
	if err := HandleCStatus(&status, "SegcoreSetInterimIndexTargetVersion failed"); err != nil {
		return err
	}

	sparseIPAlgo := C.CString(params.QueryNodeCfg.InterimIndexSparseIPAlgo.GetValue())
	defer C.free(unsafe.Pointer(sparseIPAlgo))
	sparseBM25Algo := C.CString(params.QueryNodeCfg.InterimIndexSparseBM25Algo.GetValue())
	defer C.free(unsafe.Pointer(sparseBM25Algo))
	status = C.SegcoreSetSparseInterimIndexAlgorithms(sparseIPAlgo, sparseBM25Algo)
	if err := HandleCStatus(&status, "SegcoreSetSparseInterimIndexAlgorithms failed"); err != nil {
		return err
	}

	enableInterminIndex := C.bool(params.QueryNodeCfg.EnableInterminSegmentIndex.GetAsBool())
	C.SegcoreSetEnableInterminSegmentIndex(enableInterminIndex)

	memExpansionRate := C.float(params.QueryNodeCfg.InterimIndexMemExpandRate.GetAsFloat())
	C.SegcoreSetInterimIndexMemExpansionRate(memExpansionRate)

	nlist := C.int64_t(params.QueryNodeCfg.InterimIndexNlist.GetAsInt64())
	C.SegcoreSetNlist(nlist)

	nprobe := C.int64_t(params.QueryNodeCfg.InterimIndexNProbe.GetAsInt64())
	C.SegcoreSetNprobe(nprobe)

	subDim := C.int64_t(params.QueryNodeCfg.InterimIndexSubDim.GetAsInt64())
	C.SegcoreSetSubDim(subDim)

	refineRatio := C.float(params.QueryNodeCfg.InterimIndexRefineRatio.GetAsFloat())
	C.SegcoreSetRefineRatio(refineRatio)

	indexBuildRatio := C.float(params.QueryNodeCfg.InterimIndexBuildRatio.GetAsFloat())
	C.SegcoreSetIndexBuildRatio(indexBuildRatio)

	growingBuildThreadRate := C.float(params.QueryNodeCfg.InterimIndexGrowingBuildThreadRate.GetAsFloat())
	C.SegcoreSetGrowingIndexBuildThreadRate(growingBuildThreadRate)

	denseVecIndexType := C.CString(params.QueryNodeCfg.DenseVectorInterminIndexType.GetValue())
	defer C.free(unsafe.Pointer(denseVecIndexType))
	status = C.SegcoreSetDenseVectorInterminIndexType(denseVecIndexType)
	statErr := HandleCStatus(&status, "InitInterminIndexConfig failed")
	if statErr != nil {
		return statErr
	}

	refineWithQuantFlag := C.bool(params.QueryNodeCfg.InterimIndexRefineWithQuant.GetAsBool())
	C.SegcoreSetDenseVectorInterminIndexRefineWithQuantFlag(refineWithQuantFlag)

	denseVecIndexRefineQuantType := C.CString(params.QueryNodeCfg.InterimIndexRefineQuantType.GetValue())
	defer C.free(unsafe.Pointer(denseVecIndexRefineQuantType))
	status = C.SegcoreSetDenseVectorInterminIndexRefineQuantType(denseVecIndexRefineQuantType)
	return HandleCStatus(&status, "InitInterminIndexConfig failed")
}

func InitGeometryCache(params *paramtable.ComponentParam) error {
	enableGeometryCache := C.bool(params.QueryNodeCfg.EnableGeometryCache.GetAsBool())
	C.SegcoreSetEnableGeometryCache(enableGeometryCache)
	return nil
}

func InitGISSplitFusion(params *paramtable.ComponentParam) error {
	enableGISSplitFusion := C.bool(params.QueryNodeCfg.EnableGISSplitFusion.GetAsBool())
	C.SegcoreSetEnableGISSplitFusion(enableGISSplitFusion)
	return nil
}

func InitScanPinPolicy(params *paramtable.ComponentParam) error {
	cursorOwnsPin := C.bool(params.QueryNodeCfg.ScanCursorOwnsPin.GetAsBool())
	C.SegcoreSetScanCursorOwnsPin(cursorOwnsPin)
	return nil
}

func CleanRemoteChunkManager() {
	C.CleanRemoteChunkManagerSingleton()
}

func CleanGlogManager() {
	C.SegcoreCloseGlog()
}

// HandleCStatus deals with the error returned from CGO
func HandleCStatus(status *C.CStatus, extraInfo string) error {
	if status.error_code == 0 {
		return nil
	}
	errorCode := int32(status.error_code)
	errorMsg := C.GoString(status.error_msg)
	defer C.free(unsafe.Pointer(status.error_msg))

	// SegcoreError classifies the raw C++ code (2000-2099) into the right merr
	// sentinel + retriability instead of looking it up in the unrelated
	// commonpb.ErrorCode enum and flattening it to ServiceInternal; the caller
	// breadcrumb stays in the mlog.
	err := merr.SegcoreError(errorCode, errorMsg)
	mlog.Warn(context.TODO(), "C runtime exception", mlog.Err(err), mlog.String("extra", extraInfo))
	return err
}

// tlsMinVersionForStorage converts minio config's TLS min version value
// to the format expected by milvus-storage. "default" and "" map to ""
// (empty string = system/library default). Other values like "1.0", "1.1",
// "1.2", "1.3" pass through as-is.
func tlsMinVersionForStorage(v string) string {
	if v == "" || v == "default" {
		return ""
	}
	return v
}

func serializeHeaders(headerstr string) string {
	if len(headerstr) == 0 {
		return ""
	}
	decodeheaders, err := base64.StdEncoding.DecodeString(headerstr)
	if err != nil {
		return headerstr
	}
	return string(decodeheaders)
}

func InitPluginLoader() error {
	if hookutil.IsClusterEncryptionEnabled() {
		cSoPath := C.CString(paramtable.GetCipherParams().SoPathCpp.GetValue())
		mlog.Info(context.TODO(), "Init PluginLoader")
		defer C.free(unsafe.Pointer(cSoPath))
		status := C.InitPluginLoader(cSoPath)
		return HandleCStatus(&status, "InitPluginLoader failed")
	}
	return nil
}

func CleanPluginLoader() {
	C.CleanPluginLoader()
}

// InitCredentialBrokerPolicy publishes the immutable startup allowlist to native readers.
func InitCredentialBrokerPolicy(params *paramtable.ComponentParam) error {
	data, err := json.Marshal(params.CommonCfg.CredentialBrokerPolicy().Endpoints())
	if err != nil {
		return merr.WrapErrServiceInternalErr(err, "encode credential broker policy")
	}
	value := C.CString(string(data))
	defer C.free(unsafe.Pointer(value))
	status := C.InitCredentialBrokerPolicy(value)
	return HandleCStatus(&status, "InitCredentialBrokerPolicy failed")
}
