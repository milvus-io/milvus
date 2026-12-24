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

//go:build test
// +build test

package packed

/*
#cgo pkg-config: milvus_core milvus-storage
#include <stdint.h>
#include <stdlib.h>
#include "milvus-storage/ffi_c.h"
*/
import "C"

import (
	"runtime"
	"testing"
	"unsafe"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
)

// EnsureTestBucket creates the configured S3-compatible bucket when it does
// not yet exist so tests calling Loon FFI directly do not depend on an earlier
// ChunkManager test having created the default bucket.
func EnsureTestBucket(t *testing.T, cfg *indexpb.StorageConfig) {
	t.Helper()
	if cfg == nil || cfg.GetStorageType() == "local" || cfg.GetBucketName() == "" {
		return
	}
	switch cfg.GetCloudProvider() {
	case objectstorage.CloudProviderAzure, objectstorage.CloudProviderGCPNative:
		return
	}
	_, err := objectstorage.NewMinioClient(t.Context(), &objectstorage.Config{
		Address:           cfg.GetAddress(),
		BucketName:        cfg.GetBucketName(),
		AccessKeyID:       cfg.GetAccessKeyID(),
		SecretAccessKeyID: cfg.GetSecretAccessKey(),
		UseSSL:            cfg.GetUseSSL(),
		SslCACert:         cfg.GetSslCACert(),
		SslTLSMinVersion:  cfg.GetSslTlsMinVersion(),
		CreateBucket:      true,
		RootPath:          cfg.GetRootPath(),
		UseIAM:            cfg.GetUseIAM(),
		CloudProvider:     cfg.GetCloudProvider(),
		IAMEndpoint:       cfg.GetIAMEndpoint(),
		UseVirtualHost:    cfg.GetUseVirtualHost(),
		Region:            cfg.GetRegion(),
		RequestTimeoutMs:  cfg.GetRequestTimeoutMs(),
		GcpCredentialJSON: cfg.GetGcpCredentialJSON(),
	})
	require.NoError(t, err)
}

// HoldManifestFFIForTest occupies all manifest slots until cleanup and reports
// the number of subsequent admission attempts. Run only in a nonparallel test.
func HoldManifestFFIForTest(t *testing.T) func() int {
	t.Helper()
	require.NoError(t, acquireManifestFFI(t.Context()))
	held := int64(1)
	for manifestFFI.slots.TryAcquire(1) {
		held++
	}
	admission := mockey.Mock(acquireManifestFFI).Build()
	t.Cleanup(func() {
		manifestFFI.slots.Release(held)
		admission.UnPatch()
	})
	return admission.Times
}

func testManifestFieldIDsFromColumns(columnNames []*string, numColumns int) (map[int64]struct{}, error) {
	var group C.LoonColumnGroup
	group.num_of_columns = C.uint32_t(numColumns)

	var cColumns []*C.char
	if columnNames != nil {
		columnSlots := len(columnNames)
		if columnSlots == 0 {
			columnSlots = 1
		}
		cColumns = make([]*C.char, columnSlots)
		for i, columnName := range columnNames {
			if columnName == nil {
				continue
			}
			cColumns[i] = C.CString(*columnName)
			defer C.free(unsafe.Pointer(cColumns[i]))
		}
		group.columns = (**C.char)(unsafe.Pointer(&cColumns[0]))
	}

	var groups C.LoonColumnGroups
	groups.column_group_array = &group
	groups.num_of_column_groups = 1
	fields, err := manifestFieldIDsFromColumnGroups("test-manifest", &groups)
	runtime.KeepAlive(cColumns)
	return fields, err
}

// Construct raw FFI metadata that a serialized manifest cannot represent.
// None of these Go-owned arrays cross into C; only the strings need C.free.
func testManifestDeltaLogs(paths []*string, entries []uint32, count uint32) ([]*datapb.FieldBinlog, error) {
	var manifest C.LoonManifest
	manifest.delta_logs.num_delta_logs = C.uint32_t(count)
	var cPaths []*C.char
	if len(paths) > 0 {
		cPaths = make([]*C.char, len(paths))
		for i, p := range paths {
			if p != nil {
				cPaths[i] = C.CString(*p)
				defer C.free(unsafe.Pointer(cPaths[i]))
			}
		}
		manifest.delta_logs.delta_log_paths = (**C.char)(unsafe.Pointer(&cPaths[0]))
	}
	if len(entries) > 0 {
		manifest.delta_logs.delta_log_num_entries = (*C.uint32_t)(unsafe.Pointer(&entries[0]))
	}
	logs, err := deltaLogsFromManifest("test-manifest", &manifest)
	runtime.KeepAlive(cPaths)
	runtime.KeepAlive(entries)
	return logs, err
}

// Exercise the borrowed-handle bridge, including malformed native metadata.
// The returned Go values must survive freeing all native string storage.
func testManifestIndexProjection(fault string) ([]ManifestIndexInfo, error) {
	if fault == "nil" {
		return manifestIndexInfos(nil, "test-manifest")
	}
	value := C.CString("value")
	defer C.free(unsafe.Pointer(value))
	fileKeys, propertyKeys, propertyValues := []*C.char{value}, []*C.char{value}, []*C.char{value}
	index := C.LoonIndexInfo{
		column_name: value, index_name: value, index_type: value, path: value,
		index_file_keys: &fileKeys[0], num_index_file_keys: 1,
		property_keys: &propertyKeys[0], property_values: &propertyValues[0], num_properties: 1,
	}
	manifest := C.LoonManifest{indexes: C.LoonIndexes{indexes: &index, num_indexes: 1}}
	switch fault {
	case "empty":
		manifest.indexes.num_indexes = 0
	case "indexes":
		manifest.indexes.indexes = nil
	case "column":
		index.column_name = nil
	case "type":
		index.index_type = nil
	case "path":
		index.path = nil
	case "file keys":
		index.index_file_keys = nil
	case "property keys":
		index.property_keys = nil
	case "property values":
		index.property_values = nil
	case "property key":
		propertyKeys[0] = nil
	case "property value":
		propertyValues[0] = nil
	case "file key":
		fileKeys[0] = nil
	case "minimal":
		index.index_name, index.num_index_file_keys, index.num_properties = nil, 0, 0
	}
	result, err := manifestIndexInfos(&manifest, "test-manifest")
	runtime.KeepAlive(&manifest)
	return result, err
}
