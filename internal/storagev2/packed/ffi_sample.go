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
#cgo pkg-config: milvus_core

#include <stdlib.h>
#include "segcore/external_utils_c.h"
*/
import "C"

import (
	"context"
	"runtime"
	"sort"
	"strings"
	"unsafe"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// SampleExternalFieldSizes samples rows from an external segment via Take API
// and returns per-field average memory size (Arrow buffer size, decompressed).
// The returned values are equivalent to Binlog.MemorySize for internal segments.
//
// Properties are constructed from storageConfig + extfs overrides on the Go side,
// matching the pattern used by other FFI calls (explore, manifest, etc.).
// This avoids dependency on the C++ LoonFFIPropertiesSingleton.
func SampleExternalFieldSizes(
	manifestPath string,
	sampleRows int,
	collectionID int64,
	externalSource string,
	externalSpec string,
	schema *schemapb.CollectionSchema,
	storageConfig *indexpb.StorageConfig,
) (map[string]int64, error) {
	if storageConfig == nil {
		return nil, merr.WrapErrStorageMsg("storageConfig is required for SampleExternalFieldSizes")
	}
	if manifestPath == "" {
		return nil, merr.WrapErrStorageMsg("manifest_path is empty for SampleExternalFieldSizes")
	}

	cProperties, err := MakePropertiesFromStorageConfig(storageConfig, nil)
	if err != nil {
		return nil, merr.Wrap(err, "failed to create properties")
	}
	defer C.loon_properties_free(cProperties)
	if err := injectExternalSpecProperties(cProperties, collectionID, externalSource, externalSpec); err != nil {
		return nil, merr.Wrap(err, "inject extfs")
	}

	cManifestPath := C.CString(manifestPath)
	defer C.free(unsafe.Pointer(cManifestPath))

	var cSchema C.CProto
	var schemaBytes []byte
	if schema != nil {
		schemaForSample := schema
		if schemaForSample.GetExternalSpec() == "" && externalSpec != "" {
			schemaForSample = proto.Clone(schemaForSample).(*schemapb.CollectionSchema)
			schemaForSample.ExternalSpec = externalSpec
		}
		schemaBytes, err = externalspec.MarshalCollectionSchema(schemaForSample)
		if err != nil {
			return nil, merr.Wrap(err, "failed to marshal collection schema")
		}
		if len(schemaBytes) > 0 {
			cSchema.proto_blob = unsafe.Pointer(&schemaBytes[0])
			cSchema.proto_size = C.int64_t(len(schemaBytes))
		}
	}

	var result C.CFieldMemSizeList
	status := C.SampleExternalSegmentFieldSizes(
		cManifestPath, C.int(sampleRows),
		C.int64_t(collectionID), cProperties,
		cSchema,
		&result)
	runtime.KeepAlive(schemaBytes)
	defer C.FreeCFieldMemSizeList(&result)

	if err := ConsumeCStatusIntoError(&status); err != nil {
		return nil, err
	}

	sizes := make(map[string]int64, int(result.count))
	if result.count > 0 && result.sizes != nil {
		slice := unsafe.Slice(result.sizes, result.count)
		for _, entry := range slice {
			sizes[C.GoString(entry.field_name)] = int64(entry.avg_mem_bytes)
		}
	}
	return sizes, nil
}

const validateExternalStructWorkers = 16

func ExternalStructFileValidationKey(format string, fragment Fragment) string {
	var b strings.Builder
	b.Grow(len(format) + len(fragment.FilePath) + 16)
	b.WriteString(format)
	b.WriteByte(0)
	b.WriteString(fragment.FilePath)
	if len(fragment.Properties) > 0 {
		keys := make([]string, 0, len(fragment.Properties))
		for k := range fragment.Properties {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			b.WriteByte(0)
			b.WriteString(k)
			b.WriteByte('=')
			b.WriteString(fragment.Properties[k])
		}
	}
	return b.String()
}

func IsZeroRowExternalFragment(fragment Fragment) bool {
	return fragment.StartRow >= 0 && fragment.EndRow >= 0 && fragment.EndRow == fragment.StartRow && fragment.RowCount == 0
}

func structParentColumnsForValidation(schema *schemapb.CollectionSchema, externalSpec string) []string {
	if len(BuildExternalStructBindings(schema)) == 0 {
		return nil
	}
	resolver := typeutil.NewStorageColumnResolver(
		schema,
		typeutil.WithStorageColumnExternalSpec(externalSpec),
	)
	var columns []string
	seen := make(map[string]struct{})
	for _, parent := range schema.GetStructArrayFields() {
		for _, child := range parent.GetFields() {
			if child.GetExternalField() == "" {
				continue
			}
			col, ok := resolver.ManifestStoredColumnName(child)
			if !ok || col == "" {
				continue
			}
			if _, exists := seen[col]; !exists {
				seen[col] = struct{}{}
				columns = append(columns, col)
			}
		}
	}
	return columns
}

func ValidateExternalStructFiles(
	ctx context.Context,
	format string,
	fragments []Fragment,
	collectionID int64,
	externalSource string,
	externalSpec string,
	schema *schemapb.CollectionSchema,
	storageConfig *indexpb.StorageConfig,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(fragments) == 0 || schema == nil {
		return nil
	}
	columns := structParentColumnsForValidation(schema, externalSpec)
	if len(columns) == 0 {
		return nil
	}
	if storageConfig == nil {
		return merr.WrapErrStorageMsg("storageConfig is required for ValidateExternalStructFiles")
	}

	unique := make([]Fragment, 0, len(fragments))
	seen := make(map[string]struct{}, len(fragments))
	for _, fragment := range fragments {
		if IsZeroRowExternalFragment(fragment) {
			continue
		}
		key := ExternalStructFileValidationKey(format, fragment)
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = struct{}{}
		unique = append(unique, fragment)
	}
	if len(unique) == 0 {
		return nil
	}

	schemaForValidate := schema
	if schemaForValidate.GetExternalSpec() == "" && externalSpec != "" {
		schemaForValidate = proto.Clone(schemaForValidate).(*schemapb.CollectionSchema)
		schemaForValidate.ExternalSpec = externalSpec
	}
	schemaBytes, err := externalspec.MarshalCollectionSchema(schemaForValidate)
	if err != nil {
		return merr.Wrap(err, "failed to marshal collection schema")
	}
	if len(schemaBytes) == 0 {
		return merr.WrapErrStorageMsg("collection schema is empty for ValidateExternalStructFiles")
	}

	cProperties, err := MakePropertiesFromStorageConfig(storageConfig, nil)
	if err != nil {
		return merr.Wrap(err, "failed to create properties")
	}
	defer C.loon_properties_free(cProperties)
	if err := injectExternalSpecProperties(cProperties, collectionID, externalSource, externalSpec); err != nil {
		return merr.Wrap(err, "inject extfs")
	}

	validateOne := func(callCtx context.Context, fragment Fragment) error {
		if err := callCtx.Err(); err != nil {
			return err
		}
		columnGroups, err := createColumnGroups(columns, format, []Fragment{fragment})
		if err != nil {
			return merr.Wrap(err, "failed to create column groups for Struct validation")
		}
		defer C.loon_column_groups_destroy(columnGroups)

		if err := acquireManifestFFI(callCtx); err != nil {
			return err
		}
		cSchema := C.CProto{
			proto_blob: unsafe.Pointer(&schemaBytes[0]),
			proto_size: C.int64_t(len(schemaBytes)),
		}
		status := C.ValidateExternalStructColumnGroups(columnGroups, cProperties, cSchema)
		runtime.KeepAlive(schemaBytes)
		releaseManifestFFI()

		return ConsumeCStatusIntoError(&status)
	}

	if err := validateOne(ctx, unique[0]); err != nil {
		return err
	}
	if len(unique) == 1 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	valCtx, cancelVal := context.WithCancel(ctx)
	defer cancelVal()

	workers := min(validateExternalStructWorkers, len(unique)-1)
	pool := conc.NewPool[struct{}](workers)
	defer pool.Release()

	futures := make([]*conc.Future[struct{}], len(unique)-1)
	for i := 1; i < len(unique); i++ {
		frag := unique[i]
		futures[i-1] = pool.Submit(func() (struct{}, error) {
			if err := validateOne(valCtx, frag); err != nil {
				cancelVal()
				return struct{}{}, err
			}
			return struct{}{}, nil
		})
	}

	var validationErr error
	for _, f := range futures {
		if _, err := f.Await(); err != nil {
			if validationErr == nil || errors.Is(validationErr, context.Canceled) {
				validationErr = err
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return validationErr
}
