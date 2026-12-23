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
	"sync"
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

	writes   chan writeRequest
	closed   chan error
	stalled  chan struct{} // holds one token while Pebble is waiting for write space
	failOnce sync.Once
	failed   chan struct{}
	err      error // published by closing failed
}

type writeRequest struct {
	batch *pebble.Batch
	done  chan error
}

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
	// This local-only root may have contained caller files before the upgrade.
	// Never create the ownership marker over an unrecognized database.
	info, err := os.Lstat(filepath.Join(node, "LOCK"))
	if errors.Is(err, os.ErrNotExist) {
		if _, err := os.Lstat(filepath.Join(node, "db")); err == nil {
			return nil, merr.WrapErrServiceInternalMsg("refusing to clear unowned spill database under %q", node)
		} else if !errors.Is(err, os.ErrNotExist) {
			return nil, merr.Wrap(err, "inspect idempotency spill database")
		}
	} else if err != nil {
		return nil, merr.Wrap(err, "inspect idempotency spill lock")
	} else if !info.Mode().IsRegular() {
		return nil, merr.WrapErrServiceInternalMsg("invalid idempotency spill lock in %q", node)
	}
	return pebble.LockDirectory(node, vfs.Default)
}

func openDatabase(root string, nodeID int64, opts *pebble.Options) (*database, error) {
	base := filepath.Join(root, common.IdempotencySpillRootPath)
	if err := ensureDirectory(base); err != nil {
		return nil, err
	}
	// Reclaim abandoned databases before allocating a new node directory.
	node := filepath.Join(base, strconv.FormatInt(nodeID, 10))
	cleanIdleDatabases(base, node)
	lock, err := lockNodeDirectory(node)
	if err != nil {
		return nil, merr.Wrap(err, "lock idempotency spill directory")
	}
	dir := filepath.Join(node, "db")
	if err := os.RemoveAll(dir); err != nil {
		_ = lock.Close()
		return nil, merr.Wrap(err, "clear stale idempotency spill database")
	}
	opts.DisableWAL = true
	opts.Levels = []pebble.LevelOptions{{FilterPolicy: bloom.FilterPolicy(10), FilterType: pebble.TableFilter}}
	opts.FlushDelayDeleteRange = time.Minute
	d := &database{
		dir:     dir,
		lock:    lock,
		writes:  make(chan writeRequest),
		closed:  make(chan error, 1),
		stalled: make(chan struct{}, 1),
		failed:  make(chan struct{}),
	}
	opts.AddEventListener(pebble.EventListener{
		BackgroundError: d.fail,
		// Pebble serializes stall events under the commit lock. Close may
		// already have consumed the token while the writer was stalled.
		WriteStallBegin: func(pebble.WriteStallBeginInfo) {
			select {
			case d.stalled <- struct{}{}:
			default:
			}
		},
		WriteStallEnd: func() {
			select {
			case <-d.stalled:
			default:
			}
		},
	})
	db, err := pebble.Open(dir, opts)
	if err != nil {
		_ = lock.Close()
		return nil, merr.Wrap(err, "open idempotency spill database")
	}
	d.DB = db
	go d.run()
	return d, nil
}

// Pebble invokes listeners under internal locks. Publish the first error
// without calling into a window, the pool or the database.
func (d *database) fail(err error) {
	if errors.Is(err, pebble.ErrCancelledCompaction) {
		return
	}
	d.failOnce.Do(func() {
		d.err = merr.Wrap(err, "idempotency spill background failure")
		close(d.failed)
	})
}

func (d *database) failure() error {
	select {
	case <-d.failed:
		return d.err
	default:
		return nil
	}
}

// Commit cannot be canceled once Pebble starts waiting for memtable space.
// One writer owns outstanding batches, even after a failed flush has released
// the callers. Close Pebble only after the last such commit returns.
func (d *database) run() {
	for req := range d.writes {
		err := d.failure()
		if err == nil {
			err = req.batch.Commit(pebble.NoSync)
		}
		_ = req.batch.Close()
		req.done <- err
	}
	err := d.DB.Close()
	if err == nil {
		err = os.RemoveAll(d.dir)
	}
	d.closed <- errors.Join(err, d.lock.Close())
}

func (d *database) Close() error {
	close(d.writes)
	// A transient background error still allows synchronous cleanup. Only
	// a failed DB with an active write stall can leave the worker behind.
	var err error
	select {
	case err = <-d.closed:
	case <-d.failed:
		select {
		case err = <-d.closed:
		case <-d.stalled:
			return d.err
		}
	}
	return errors.Join(d.failure(), err)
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
