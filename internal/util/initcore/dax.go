// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

package initcore

/*
#cgo pkg-config: milvus_core
#include <stdlib.h>
#include "storage/storage_c.h"
*/
import "C"

import (
	"path/filepath"
	"runtime"
	"strings"
	"unsafe"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// InitDaxMmap belongs to QueryNode startup (including standalone), not
// InitQueryNode, which is also called by StreamingNode. Only QueryNode opens
// the process-wide arena, before accepting loads; it is immutable after init.
func InitDaxMmap(params *paramtable.ComponentParam) error {
	if !params.QueryNodeCfg.MmapDaxEnabled.GetAsBool() {
		return nil
	}
	if err := validateDaxMmapConfig(params, paramtable.GetRole()); err != nil {
		return err
	}
	device := C.CString(params.QueryNodeCfg.MmapDaxDevicePath.GetValue())
	defer C.free(unsafe.Pointer(device))
	status := C.InitDaxMmap(device)
	return HandleCStatus(&status, "InitDaxMmap failed")
}

func validateDaxMmapConfig(params *paramtable.ComponentParam, role string) error {
	if runtime.GOOS != "linux" || (role != typeutil.QueryNodeRole && role != typeutil.StandaloneRole) {
		return merr.WrapErrParameterInvalidMsg("Device DAX requires a Linux QueryNode or standalone process")
	}
	cfg := &params.QueryNodeCfg
	device := cfg.MmapDaxDevicePath.GetValue()
	if !filepath.IsAbs(device) || strings.ContainsRune(device, '\x00') {
		return merr.WrapErrParameterInvalidMsg("%s must be an absolute path without NUL bytes", cfg.MmapDaxDevicePath.Key)
	}
	if cfg.TieredEvictionEnabled.GetAsBool() {
		return merr.WrapErrParameterInvalidMsg("Device DAX requires %s=false", cfg.TieredEvictionEnabled.Key)
	}
	// Native DAX raw groups force sync warmup regardless of configured warmup
	// policies and load hints, so startup does not restrict warmup settings.
	return nil
}
