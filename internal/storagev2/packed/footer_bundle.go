// Copyright 2026 Zilliz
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
#cgo pkg-config: milvus_core milvus-storage
#include <stdlib.h>
#include "milvus-storage/ffi_exttable_c.h"
*/
import "C"

import (
	"context"
	"unsafe"

	"golang.org/x/sync/semaphore"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// A build may read several source files in parallel. Wait for this narrower
// limit before occupying a process-wide FFI slot, then release both before
// the transaction commits.
var footerBundleBuildSlots = semaphore.NewWeighted(64)

func buildFooterBundle(ctx context.Context, basePath string, groups *C.LoonColumnGroups, properties *C.LoonProperties) (*C.LoonColumnGroups, error) {
	if err := footerBundleBuildSlots.Acquire(ctx, 1); err != nil {
		return nil, err
	}
	defer footerBundleBuildSlots.Release(1)
	if err := acquireManifestFFI(ctx); err != nil {
		return nil, err
	}
	defer releaseManifestFFI()
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	base := C.CString(basePath)
	defer C.free(unsafe.Pointer(base))
	var built *C.LoonColumnGroups
	result := C.loon_exttable_build_footer_bundle(base, groups, properties, &built)
	// Storage already skips unextractable footers and failed shard writes.
	// A non-success result here is a hard FFI failure.
	if err := HandleLoonFFIResult(result); err != nil {
		return nil, merr.WrapErrStorage(err, "loon_exttable_build_footer_bundle failed")
	}
	if built == nil {
		return nil, merr.WrapErrServiceInternalMsg("footer bundle builder returned nil column groups")
	}
	return built, nil
}
