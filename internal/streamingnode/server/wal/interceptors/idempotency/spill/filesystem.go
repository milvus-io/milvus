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
	"strings"

	"github.com/cockroachdb/errors/oserror"
	"github.com/cockroachdb/pebble/vfs"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// spillFS is for a fresh, disposable DB. Pebble treats MANIFEST writes and
// CURRENT directory sync failures as fatal to the process. Keep this metadata
// and the inner DB lock in memory. The node lock and SSTs stay on disk.
//
// The directory starts empty and this DB only creates tables through flush
// and compaction. It never ingests, checkpoints or reopens existing files.
type spillFS struct {
	vfs.FS
	disk vfs.FS
	fail func(error)
}

func (fs *spillFS) files(name string) vfs.FS {
	if strings.HasSuffix(name, ".sst") {
		return fs.disk
	}
	return fs.FS
}

func (fs *spillFS) Create(name string) (vfs.File, error) {
	return fs.files(name).Create(name)
}

func (fs *spillFS) Open(name string, opts ...vfs.OpenOption) (vfs.File, error) {
	file, err := fs.files(name).Open(name, opts...)
	if err != nil && strings.HasSuffix(name, ".sst") && oserror.IsNotExist(err) {
		// Pebble's MustExist calls Fatalf even for a wrapped ENOENT. A
		// missing live table invalidates the entire shared cache.
		err = merr.WrapErrDataIntegrityMsg("missing idempotency spill SST %q", name)
		fs.fail(err)
	}
	return file, err
}

func (fs *spillFS) Remove(name string) error {
	return fs.files(name).Remove(name)
}

func (fs *spillFS) Stat(name string) (os.FileInfo, error) {
	return fs.files(name).Stat(name)
}

func (fs *spillFS) GetDiskUsage(path string) (vfs.DiskUsage, error) {
	return fs.disk.GetDiskUsage(path)
}
