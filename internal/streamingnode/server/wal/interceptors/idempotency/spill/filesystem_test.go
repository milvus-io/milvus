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
	"strings"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// Reject metadata writes and directory syncs on the physical volume.
type sstOnlyDisk struct{ vfs.FS }

func (fs sstOnlyDisk) Create(name string) (vfs.File, error) {
	if !strings.HasSuffix(name, ".sst") {
		return nil, syscall.EIO
	}
	return fs.FS.Create(name)
}

func (sstOnlyDisk) OpenDir(string) (vfs.File, error) {
	return nil, syscall.EIO
}

func TestSpillKeepsMetadataInMemoryAcrossManifestRotation(t *testing.T) {
	var manifests atomic.Int32
	db, err := openDatabase(t.TempDir(), 42, &pebble.Options{
		FS:                  sstOnlyDisk{vfs.Default},
		MaxManifestFileSize: 128,
		EventListener: &pebble.EventListener{
			ManifestCreated: func(pebble.ManifestCreateInfo) { manifests.Add(1) },
		},
	})
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()

	for i := range 12 {
		key := []byte(strconv.Itoa(i))
		require.NoError(t, db.Set(key, key, pebble.NoSync))
		require.NoError(t, db.Flush())
	}
	require.Greater(t, manifests.Load(), int32(1))
	files, err := os.ReadDir(db.dir)
	require.NoError(t, err)
	require.NotEmpty(t, files)
	for _, file := range files {
		require.Equal(t, ".sst", filepath.Ext(file.Name()))
	}
	value, closer, err := db.Get([]byte("0"))
	require.NoError(t, err)
	require.Equal(t, "0", string(value))
	require.NoError(t, closer.Close())
}

type missingSSTDisk struct{ vfs.FS }

func (fs missingSSTDisk) Open(name string, opts ...vfs.OpenOption) (vfs.File, error) {
	if strings.HasSuffix(name, ".sst") {
		return nil, &os.PathError{Op: "open", Path: name, Err: syscall.ENOENT}
	}
	return fs.FS.Open(name, opts...)
}

func TestMissingSpillTableFailsAllStores(t *testing.T) {
	root := t.TempDir()
	db, err := openDatabase(root, paramtable.GetNodeID(), &pebble.Options{FS: missingSSTDisk{vfs.Default}})
	require.NoError(t, err)
	pool := &Pool{db: db}
	s, err := pool.Open(root, types.PChannelInfo{Name: "p"})
	require.NoError(t, err)
	idle, err := pool.Open(root, types.PChannelInfo{Name: "idle"})
	require.NoError(t, err)
	require.NoError(t, s.Put("v", Pack(record("k", 1))))
	require.NoError(t, db.Flush())

	got, err := s.Get("v", "k", 0)
	require.Nil(t, got)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.NotErrorIs(t, err, pebble.ErrNotFound)
	require.ErrorIs(t, idle.Err(), merr.ErrDataIntegrity)
	require.ErrorIs(t, idle.Close(), merr.ErrDataIntegrity)
	require.ErrorIs(t, s.Close(), merr.ErrDataIntegrity)

	next, err := pool.Open(root, types.PChannelInfo{Name: "p", Term: 2})
	require.NoError(t, err)
	require.NoError(t, next.Close())
}
