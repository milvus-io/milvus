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

package spill

import (
	"context"
	"os"
	"path/filepath"
	"strconv"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"

	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Pebble truncates LOCK before taking the OS lock. Keep ownership in a
// separate, versioned empty file that survives closing and removing db/.
const spillOwnerMarker = ".milvus-idempotency-spill-v1"

func ensureDirectory(path string) error {
	if err := os.MkdirAll(path, 0o750); err != nil {
		return merr.Wrap(err, "create idempotency spill directory")
	}
	info, err := os.Lstat(path)
	if err != nil {
		return merr.Wrap(err, "inspect idempotency spill directory")
	}
	if !info.IsDir() {
		return merr.WrapErrServiceInternalMsg("invalid idempotency spill directory %q", path)
	}
	return nil
}

func lockNodeDirectory(node string) (*pebble.Lock, error) {
	if err := ensureDirectory(node); err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(node)
	if err != nil {
		return nil, merr.Wrap(err, "inspect idempotency spill directory")
	}
	// Before this root was reserved it could contain caller-owned files.
	// Only the local owner may claim an empty directory.
	if len(entries) == 0 {
		file, err := os.OpenFile(filepath.Join(node, spillOwnerMarker), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if err != nil && !errors.Is(err, os.ErrExist) {
			return nil, merr.Wrap(err, "create idempotency spill marker")
		}
		if err == nil {
			if err := file.Close(); err != nil {
				return nil, merr.Wrap(err, "close idempotency spill marker")
			}
		}
	}
	return lockOwnedDirectory(node)
}

func lockOwnedDirectory(node string) (*pebble.Lock, error) {
	marker := filepath.Join(node, spillOwnerMarker)
	owner, err := os.Lstat(marker)
	if errors.Is(err, os.ErrNotExist) {
		return nil, merr.WrapErrServiceInternalMsg("refusing to clear unowned spill directory %q", node)
	}
	if err != nil {
		return nil, merr.Wrap(err, "inspect idempotency spill marker")
	}
	if !owner.Mode().IsRegular() || owner.Size() != 0 {
		return nil, merr.WrapErrServiceInternalMsg("invalid idempotency spill marker in %q", node)
	}
	// Opening and closing LOCK ourselves could release another user's
	// process-scoped fcntl lock. Only inspect its metadata.
	lockInfo, err := os.Lstat(filepath.Join(node, "LOCK"))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, merr.Wrap(err, "inspect idempotency spill lock")
	}
	if err == nil && (!lockInfo.Mode().IsRegular() || lockInfo.Size() != 0) {
		return nil, merr.WrapErrServiceInternalMsg("invalid idempotency spill lock in %q", node)
	}
	dir, err := os.Lstat(filepath.Join(node, "db"))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, merr.Wrap(err, "inspect idempotency spill database")
	}
	if err == nil && (!dir.IsDir() || lockInfo == nil) {
		return nil, merr.WrapErrServiceInternalMsg("invalid idempotency spill database in %q", node)
	}
	lock, err := pebble.LockDirectory(node, vfs.Default)
	if err != nil {
		return nil, err
	}
	current, err := os.Lstat(marker)
	if err != nil {
		_ = lock.Close()
		return nil, merr.Wrap(err, "recheck idempotency spill marker")
	}
	if !os.SameFile(owner, current) || current.Size() != 0 {
		_ = lock.Close()
		return nil, merr.WrapErrServiceInternalMsg("idempotency spill ownership changed in %q", node)
	}
	return lock, nil
}

// Reclaim only an abandoned node's db/ while holding its directory lock.
// Keep the marker and lock file stable across opens.
func cleanIdleDatabases(base, current string) {
	entries, err := os.ReadDir(base)
	if err != nil {
		mlog.Warn(context.TODO(), "list stale idempotency databases", mlog.Err(err))
		return
	}
	for _, entry := range entries {
		node := filepath.Join(base, entry.Name())
		if !entry.IsDir() || node == current {
			continue
		}
		if _, err := strconv.ParseInt(entry.Name(), 10, 64); err != nil {
			continue
		}
		dir := filepath.Join(node, "db")
		if stat, err := os.Lstat(dir); err != nil || !stat.IsDir() {
			continue
		}
		lock, err := lockOwnedDirectory(node)
		if err != nil {
			continue
		}
		if err := errors.Join(os.RemoveAll(dir), lock.Close()); err != nil {
			mlog.RatedWarn(context.TODO(), 1, "clean stale idempotency database", mlog.String("path", dir), mlog.Err(err))
		}
	}
}
