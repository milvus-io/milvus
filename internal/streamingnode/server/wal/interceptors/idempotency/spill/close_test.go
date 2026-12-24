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
	"strings"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type transientSSTFailureFS struct {
	vfs.FS
	injected atomic.Bool
}

func (fs *transientSSTFailureFS) Create(name string) (vfs.File, error) {
	if strings.HasSuffix(name, ".sst") && fs.injected.CompareAndSwap(false, true) {
		return nil, syscall.EIO
	}
	return fs.FS.Create(name)
}

func TestImmediateReopenAfterTransientFlushFailure(t *testing.T) {
	root := t.TempDir()
	var stalled atomic.Bool
	db, err := openDatabase(root, paramtable.GetNodeID(), &pebble.Options{
		FS: &transientSSTFailureFS{FS: vfs.Default},
		EventListener: &pebble.EventListener{
			WriteStallBegin: func(pebble.WriteStallBeginInfo) { stalled.Store(true) },
		},
	})
	require.NoError(t, err)
	pool := &Pool{db: db}
	store, err := pool.Open(root, types.PChannelInfo{Name: "p", Term: 1})
	require.NoError(t, err)
	require.NoError(t, store.Put("v", Pack(record("k", 1))))

	// Pebble retries the SST creation and completes the flush. The spill
	// store still reports the original error, with no blocked commit.
	require.NoError(t, db.Flush())
	require.ErrorIs(t, store.Err(), syscall.EIO)
	require.False(t, stalled.Load())

	// The next writer can start as soon as the last store returns from Close.
	closeErr := store.Close()
	next, err := pool.Open(root, types.PChannelInfo{Name: "p", Term: 2})
	require.NoError(t, err)
	defer func() { require.NoError(t, next.Close()) }()
	require.ErrorIs(t, closeErr, syscall.EIO)
	require.NoError(t, next.Put("v", Pack(record("k", 2))))
}
