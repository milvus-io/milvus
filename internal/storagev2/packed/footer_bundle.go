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
#include "milvus-storage/ffi_filesystem_c.h"
*/
import "C"

import (
	"context"
	"strings"
	"time"
	"unsafe"

	"golang.org/x/sync/semaphore"

	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// A build may read several source files in parallel. Wait for this narrower
// limit before occupying a process-wide FFI slot, then release both before
// the transaction commits or cleanup starts.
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

func footerBundlePaths(groups *C.LoonColumnGroups) []string {
	var paths []string
	for _, group := range unsafe.Slice(groups.column_group_array, int(groups.num_of_column_groups)) {
		for _, bundle := range unsafe.Slice(group.footer_bundles, int(group.num_of_footer_bundles)) {
			paths = append(paths, C.GoString(bundle.path))
		}
	}
	return paths
}

// Only fresh groups from createColumnGroups reach the builder, so its output
// names exactly this attempt's UUIDs. Never list or delete a segment prefix.
func cleanupFooterBundles(ctx context.Context, basePath string, built *C.LoonColumnGroups, properties *C.LoonProperties) {
	pending := make(map[string]struct{})
	prefix := strings.TrimSuffix(basePath, "/") + "/" + ManifestDir + "/"
	for _, file := range footerBundlePaths(built) {
		name, ok := strings.CutPrefix(file, prefix)
		if ok && !strings.Contains(name, "/") && strings.HasPrefix(name, "footers-") && strings.HasSuffix(name, ".vortex") {
			pending[file] = struct{}{}
		}
	}
	if len(pending) == 0 {
		return
	}

	// A commit error can mean the storage acknowledgement was lost. Check
	// the new segment's manifest first. On uncertainty leave cleanup to GC.
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	latest, err := openManifest(cleanupCtx, ManifestJSON{BasePath: basePath, ManifestVersion: ManifestLatest}, properties, nil)
	if err != nil {
		mlog.Warn(ctx, "cannot verify footer bundle publication", mlog.Err(err))
		return
	}
	defer C.loon_manifest_destroy(latest)
	for _, file := range footerBundlePaths(&latest.column_groups) {
		delete(pending, file)
	}
	if len(pending) == 0 {
		return
	}

	if err := acquireManifestFFI(cleanupCtx); err != nil {
		mlog.Warn(ctx, "cannot acquire footer bundle cleanup slot", mlog.Err(err))
		return
	}
	defer releaseManifestFFI()
	var fs C.FileSystemHandle
	if err := HandleLoonFFIResult(C.loon_filesystem_get(properties, nil, 0, &fs)); err != nil {
		mlog.Warn(ctx, "cannot open primary filesystem for footer bundle cleanup", mlog.Err(err))
		return
	}
	defer C.loon_filesystem_destroy(fs)
	for file := range pending {
		if cleanupCtx.Err() != nil {
			return
		}
		key := C.CString(file)
		result := C.loon_filesystem_delete_file(fs, key, C.uint32_t(len(file)))
		C.free(unsafe.Pointer(key))
		if err := HandleLoonFFIResult(result); err != nil {
			mlog.RatedWarn(ctx, 1, "failed to remove uncommitted footer bundle", mlog.String("path", file), mlog.Err(err))
		}
	}
}
