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
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// The on-disk node lock covers both startup cleanup and removal after the
// last WAL releases its store.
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
	if err := ensureDirectory(dir); err != nil {
		_ = lock.Close()
		return nil, err
	}
	opts.DisableWAL = true
	// Rotate in-memory manifests sooner than the on-disk default (128 MiB).
	if opts.MaxManifestFileSize == 0 {
		opts.MaxManifestFileSize = 1 << 20
	}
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
	opts.WithFSDefaults() // retain Pebble's disk health checks on SSTs
	opts.FS = &spillFS{FS: vfs.NewMem(), disk: opts.FS, fail: d.fail}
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
		d.err = merr.Wrap(err, "idempotency spill database failure")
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
