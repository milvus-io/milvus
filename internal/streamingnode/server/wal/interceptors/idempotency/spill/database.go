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
	"time"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/bloom"
	"github.com/cockroachdb/pebble/vfs"

	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// The node directory lock outlives Pebble's own db/LOCK. It covers both
// startup cleanup and removal after the last WAL releases its store.
type database struct {
	*pebble.DB
	dir  string
	lock *pebble.Lock
}

func openDatabase(root string, nodeID int64, opts *pebble.Options) (*database, error) {
	base := filepath.Join(root, common.IdempotencySpillRootPath)
	node := filepath.Join(base, strconv.FormatInt(nodeID, 10))
	if err := os.MkdirAll(node, 0o750); err != nil {
		return nil, merr.Wrap(err, "create idempotency spill directory")
	}
	for _, path := range []string{base, node} {
		info, err := os.Lstat(path)
		if err != nil {
			return nil, merr.Wrap(err, "inspect idempotency spill directory")
		}
		if !info.IsDir() {
			return nil, merr.WrapErrServiceInternalMsg("invalid idempotency spill directory %q", path)
		}
	}
	lock, err := pebble.LockDirectory(node, vfs.Default)
	if err != nil {
		return nil, merr.Wrap(err, "lock idempotency spill directory")
	}
	// A new process may have a different node ID even on the same volume.
	cleanIdleDatabases(base, node)
	dir := filepath.Join(node, "db")
	if err := os.RemoveAll(dir); err != nil {
		_ = lock.Close()
		return nil, merr.Wrap(err, "clear stale idempotency spill database")
	}
	opts.DisableWAL = true
	opts.Levels = []pebble.LevelOptions{{FilterPolicy: bloom.FilterPolicy(10), FilterType: pebble.TableFilter}}
	opts.FlushDelayDeleteRange = time.Minute
	db, err := pebble.Open(dir, opts)
	if err != nil {
		_ = lock.Close()
		return nil, merr.Wrap(err, "open idempotency spill database")
	}
	return &database{DB: db, dir: dir, lock: lock}, nil
}

func (d *database) close() error {
	err := d.DB.Close()
	if err == nil {
		err = os.RemoveAll(d.dir)
	}
	return errors.Join(err, d.lock.Close())
}

// Only reclaim known spill directories for which we can acquire the same
// exclusive lock as the owner. Keep the lock file itself stable across opens.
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
		if stat, err := os.Lstat(filepath.Join(node, "LOCK")); err != nil || !stat.Mode().IsRegular() {
			continue
		}
		lock, err := pebble.LockDirectory(node, vfs.Default)
		if err != nil {
			continue
		}
		if err := errors.Join(os.RemoveAll(dir), lock.Close()); err != nil {
			mlog.RatedWarn(context.TODO(), 1, "clean stale idempotency database", mlog.String("path", dir), mlog.Err(err))
		}
	}
}
