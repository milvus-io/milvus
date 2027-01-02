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

package sst

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/objstorage/objstorageprovider"
	"github.com/cockroachdb/pebble/sstable"
	"github.com/cockroachdb/pebble/vfs"

	"github.com/milvus-io/milvus/internal/pkindex"
)

// errKeyOrder is a caller bug: Add received a key that is not above the one
// before it. It carries no category, like the engine's caller-bug errors.
var errKeyOrder = errors.New("pkindex sst keys must be added in strictly increasing order")

// FileName is the file name a table with this ID is written under.
func FileName(id ID) string { return fmt.Sprintf("%d%s", int64(id), Extension) }

// Writer builds one SST under the caller's ID. Keys must be added in strictly
// increasing order. Close publishes the file; Abort discards it.
type Writer struct {
	id      ID
	path    string
	tmpPath string
	w       *sstable.Writer

	minKey  []byte
	maxKey  []byte
	entries int64
}

// WriterOption configures how a Writer constructs an SST.
type WriterOption func(*writerConfig)

type writerConfig struct {
	anchor AnchorConfig
}

// WithAnchorCollector attaches an opt-in Pebble TablePropertyCollector that
// samples bounded order-preserving anchors into UserProperties["pkindex.anchors.v1"].
func WithAnchorCollector(cfg AnchorConfig) WriterOption {
	return func(c *writerConfig) {
		c.anchor = cfg
	}
}

// NewWriter creates a Writer for table id, producing <dir>/<id>.sst. It writes
// to a temporary name first, so a crash mid-write cannot leave a short file
// under the name the ID promises.
func NewWriter(dir string, id ID, opts ...WriterOption) (*Writer, error) {
	var cfg writerConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	tmp, err := os.CreateTemp(dir, FileName(id)+".tmp-*")
	if err != nil {
		return nil, pkindex.MarkIO(err, "create temp sst in %s", dir)
	}
	tmpPath := tmp.Name()
	tmp.Close()
	// reopen through pebble's vfs, which provides the Writable the sstable
	// writer needs
	f, err := vfs.Default.Create(tmpPath)
	if err != nil {
		os.Remove(tmpPath)
		return nil, pkindex.MarkIO(err, "open temp sst %s", tmpPath)
	}
	wo := PebbleOptions().MakeWriterOptions(0, TableFormat)
	if cfg.anchor.Enabled {
		anchorCfg := cfg.anchor
		wo.TablePropertyCollectors = append(wo.TablePropertyCollectors, func() sstable.TablePropertyCollector {
			return newAnchorCollector(anchorCfg)
		})
	}
	return &Writer{
		id:      id,
		path:    filepath.Join(dir, FileName(id)),
		tmpPath: tmpPath,
		w:       sstable.NewWriter(objstorageprovider.NewFileWritable(f), wo),
	}, nil
}

// Add appends one key/value pair; keys must arrive in strictly increasing
// order under Comparer.
func (w *Writer) Add(key, value []byte) error {
	// checked here: pebble reports it as a plain error, which the
	// classification below would turn into a disk failure
	if w.entries > 0 && Comparer.Compare(key, w.maxKey) <= 0 {
		return errors.Wrapf(errKeyOrder, "key %x after %x in sst %s", key, w.maxKey, w.tmpPath)
	}
	if err := w.w.Set(key, value); err != nil {
		return MarkPebbleErr(errors.Wrapf(err, "write sst %s", w.tmpPath))
	}
	if w.minKey == nil {
		w.minKey = append([]byte{}, key...)
		// non-nil from the first key on, so that an empty largest key gives
		// the same Info as ReadInfo
		w.maxKey = []byte{}
	}
	w.maxKey = append(w.maxKey[:0], key...)
	w.entries++
	return nil
}

// EstimatedSize returns the bytes the table takes on disk so far: the blocks
// already written plus the pending data block, counted before compression. It
// does not count the filter block that Close adds (about 1.25 bytes per key),
// so a table comes out a little bigger than the target, never smaller. After
// Close it is close to the file size.
func (w *Writer) EstimatedSize() uint64 { return w.w.EstimatedSize() }

// Close finalizes the SST, publishes it under its ID and returns its Info.
func (w *Writer) Close() (Info, error) {
	if err := w.w.Close(); err != nil {
		os.Remove(w.tmpPath)
		return Info{}, MarkPebbleErr(errors.Wrapf(err, "finalize sst %s", w.tmpPath))
	}
	st, err := os.Stat(w.tmpPath)
	if err != nil {
		return Info{}, pkindex.MarkIO(err, "stat sst %s", w.tmpPath)
	}
	if err := os.Rename(w.tmpPath, w.path); err != nil {
		return Info{}, pkindex.MarkIO(err, "publish sst as %s", w.path)
	}
	return Info{
		ID:          w.id,
		MinKey:      w.minKey,
		MaxKey:      w.maxKey,
		NumEntries:  w.entries,
		Size:        st.Size(),
		TableFormat: TableFormat,
	}, nil
}

// Abort discards the staged file.
func (w *Writer) Abort() {
	w.w.Close()
	os.Remove(w.tmpPath)
}
