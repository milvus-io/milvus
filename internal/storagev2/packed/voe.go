// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0

package packed

/*
#cgo pkg-config: milvus_core milvus-storage
#include <stdlib.h>
#include "milvus-storage/ffi_c.h"
*/
import "C"

import (
	"unsafe"

	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// VoeGroup lists the fields still covered by its files in this manifest.
// Retracting its last field leaves the assigned ordinal with empty lists.
type VoeGroup struct {
	// Replace explicitly revokes one field before optional publication of its new files.
	// This instruction is never persisted.
	Replace bool
	GroupID int64
	Fields  []int64
	Files   []string
}

func stageVoeGroup(handle C.LoonTransactionHandle, group VoeGroup) error {
	if group.Replace {
		if len(group.Fields) != 1 {
			return merr.WrapErrServiceInternalMsg("VOE replacement requires one field")
		}
		if err := HandleLoonFFIResult(C.loon_transaction_drop_voe_field(handle, C.int64_t(group.Fields[0]))); err != nil {
			return merr.Wrap(err, "revoke previous VOE field")
		}
		if len(group.Files) == 0 {
			return nil
		}
	}
	if len(group.Fields) == 0 || len(group.Files) == 0 {
		return merr.WrapErrServiceInternalMsg("VOE manifest group requires fields and files")
	}
	files := make([]*C.char, len(group.Files))
	for i, file := range group.Files {
		files[i] = C.CString(file)
		defer C.free(unsafe.Pointer(files[i]))
	}
	result := C.loon_transaction_add_voe_group(handle, C.LoonVoeGroup{
		fields: (*C.int64_t)(unsafe.Pointer(&group.Fields[0])), num_fields: C.size_t(len(group.Fields)),
		files: &files[0], num_files: C.size_t(len(files)),
	})
	if err := HandleLoonFFIResult(result); err != nil {
		return merr.WrapErrStorage(err, "stage VOE manifest group")
	}
	return nil
}

func GetManifestVoeGroups(manifestPath string, config *indexpb.StorageConfig) ([]VoeGroup, error) {
	manifest, err := GetManifestHandle(manifestPath, config)
	if err != nil {
		return nil, merr.Wrap(err, "read VOE manifest")
	}
	defer C.loon_manifest_destroy(manifest)
	var groups []VoeGroup
	for _, item := range unsafe.Slice(manifest.voe_groups, manifest.num_voe_groups) {
		group := VoeGroup{GroupID: int64(item.group_id)}
		for _, id := range unsafe.Slice(item.fields, item.num_fields) {
			group.Fields = append(group.Fields, int64(id))
		}
		for _, file := range unsafe.Slice(item.files, item.num_files) {
			group.Files = append(group.Files, C.GoString(file))
		}
		groups = append(groups, group)
	}
	return groups, nil
}
