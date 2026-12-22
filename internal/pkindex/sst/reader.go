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
	"os"
	"sync/atomic"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/sstable"

	"github.com/milvus-io/milvus/internal/pkindex"
)

// Reader reads one SST for point lookups and ordered iteration. It reads a
// local file; reading a table straight from object storage is later work.
type Reader struct {
	name string
	size int64
	r    *sstable.Reader

	// openIters counts the Iters not yet closed
	openIters atomic.Int32
}

// ReaderOption adjusts how a table is opened.
type ReaderOption func(*readerConfig)

type readerConfig struct {
	expectedSize int64
	haveExpected bool
}

// ExpectSize makes OpenReader fail unless the source is exactly this many
// bytes. Pass the Size the manifest recorded: reaching the wrong object, or a
// truncated copy of the right one, is then caught at open time rather than as
// a puzzling read failure later. Without it the size is not checked, which is
// what a table being described for the first time needs.
func ExpectSize(n int64) ReaderOption {
	return func(c *readerConfig) {
		c.expectedSize = n
		c.haveExpected = true
	}
}

// OpenReader opens the SST at path. Blocks it reads are cached in cache, which
// the reader references until Close; nil reads without caching.
func OpenReader(path string, cache *pebble.Cache, opts ...ReaderOption) (*Reader, error) {
	var cfg readerConfig
	for _, o := range opts {
		o(&cfg)
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, pkindex.MarkIO(err, "open sst %s", path)
	}
	readable, err := sstable.NewSimpleReadable(f)
	if err != nil {
		f.Close()
		return nil, MarkPebbleErr(errors.Wrapf(err, "read sst %s", path))
	}
	size := readable.Size()
	if cfg.haveExpected && size != cfg.expectedSize {
		readable.Close()
		return nil, errors.Mark(
			errors.Newf("sst %s is %d bytes, want %d", path, size, cfg.expectedSize),
			pkindex.ErrCorrupted)
	}
	ro := PebbleOptions().MakeReaderOptions()
	ro.Cache = cache
	r, err := sstable.NewReader(readable, ro)
	if err != nil {
		readable.Close()
		return nil, MarkPebbleErr(errors.Wrapf(err, "open sst reader %s", path))
	}
	return &Reader{name: path, size: size, r: r}, nil
}

// Preload reads the index and the filter into the block cache the reader was
// opened with, so that a later lookup does not pay for them while a caller
// holds a lock. Layout reads every index block through the cache, the top
// index and each partition below it, and decodes only the handles of the data
// blocks; a seek that the filter answers loads the filter. Both stay cached
// because the cache is the one shared by the node, not one private to this
// reader.
func (r *Reader) Preload() error {
	if _, err := r.r.Layout(); err != nil {
		return MarkPebbleErr(errors.Wrapf(err, "preload sst index %s", r.name))
	}
	it, err := r.r.NewIter(nil, nil)
	if err != nil {
		return MarkPebbleErr(errors.Wrapf(err, "preload sst %s", r.name))
	}
	defer it.Close()
	// a key almost no table holds, so the filter answers and no data block is
	// read; a varchar primary key of "\x00" does encode to it, and then this
	// costs one extra data block read
	var unlikely [1]byte
	it.SeekPrefixGE(unlikely[:], unlikely[:], 0)
	return r.iterErr(it.Error(), "preload sst %s")
}

// TableFormat reports the format version the file was written with.
func (r *Reader) TableFormat() (sstable.TableFormat, error) {
	return r.r.TableFormat()
}

// bounds returns the smallest and largest user key, reading only the blocks
// those two entries live in. Both are nil for an empty table.
func (r *Reader) bounds() (minKey, maxKey []byte, err error) {
	it, err := r.r.NewIter(nil, nil)
	if err != nil {
		return nil, nil, MarkPebbleErr(errors.Wrapf(err, "scan sst %s", r.name))
	}
	defer it.Close()
	first, _ := it.First()
	if first == nil {
		// empty, or a block that could not be read
		return nil, nil, r.iterErr(it.Error(), "read sst bounds in %s")
	}
	minKey = append([]byte{}, first.UserKey...)
	last, _ := it.Last()
	if last == nil {
		return nil, nil, r.iterErr(it.Error(), "read sst bounds in %s")
	}
	return minKey, append([]byte{}, last.UserKey...), nil
}

// iterErr turns an iterator error into a categorized one; a nil error means
// the iteration simply ran out of entries.
func (r *Reader) iterErr(err error, format string) error {
	if err == nil {
		return nil
	}
	return MarkPebbleErr(errors.Wrapf(err, format, r.name))
}

// Get returns the value stored for key, or ok=false if the key is absent.
func (r *Reader) Get(key []byte) (value []byte, ok bool, err error) {
	it, err := r.r.NewIter(nil, nil)
	if err != nil {
		return nil, false, MarkPebbleErr(errors.Wrapf(err, "scan sst %s", r.name))
	}
	defer it.Close()
	// the prefix argument is what gets checked against the bloom filter; the
	// filter holds whole keys, so the prefix is the key itself
	ik, lv := it.SeekPrefixGE(key, key, 0)
	if ik == nil {
		// a nil key is also how the iterator reports a block it could not read,
		// so skipping Error here would report a corrupt file as a missing key
		// and silently defeat deduplication
		if err := r.iterErr(it.Error(), "read sst %s"); err != nil {
			return nil, false, err
		}
		return nil, false, nil
	}
	if Comparer.Compare(ik.UserKey, key) != 0 {
		return nil, false, nil
	}
	v, callerOwned, err := lv.Value(nil)
	if err != nil {
		return nil, false, MarkPebbleErr(errors.Wrapf(err, "read sst value in %s", r.name))
	}
	if !callerOwned {
		v = append([]byte{}, v...)
	}
	return v, true, nil
}

// errPointProbeClosed marks a lookup on a PointProbe that has already been closed.
var errPointProbeClosed = errors.New("sst point probe is closed")

// PointProbe reuses one sstable iterator across multiple point lookups on a
// Reader. It is not safe for concurrent use. Always call Close before closing
// the owning Reader.
type PointProbe struct {
	name   string
	reader *Reader
	it     sstable.Iterator
	seeked bool
}

// NewPointProbe returns a reusable point-lookup probe backed by a single
// sstable iterator. Close every PointProbe before its Reader.
func (r *Reader) NewPointProbe() (*PointProbe, error) {
	it, err := r.r.NewIter(nil, nil)
	if err != nil {
		return nil, MarkPebbleErr(errors.Wrapf(err, "scan sst %s", r.name))
	}
	r.openIters.Add(1)
	return &PointProbe{name: r.name, reader: r, it: it}, nil
}

// Get returns the value stored for key, or ok=false if the key is absent.
// Keys may be queried in any order.
func (p *PointProbe) Get(key []byte) ([]byte, bool, error) {
	p.seeked = false
	return p.get(key, 0)
}

// GetSorted returns the value stored for key, or ok=false if the key is
// absent. Callers must pass keys in non-decreasing Comparer order across calls
// on the same PointProbe so pebble can reuse iterator position across seeks
// within the same index partition and data block.
func (p *PointProbe) GetSorted(key []byte) ([]byte, bool, error) {
	var flags sstable.SeekGEFlags
	if p.seeked {
		flags = flags.EnableTrySeekUsingNext()
	}
	v, ok, err := p.get(key, flags)
	if err == nil {
		p.seeked = true
	}
	return v, ok, err
}

func (p *PointProbe) get(key []byte, flags sstable.SeekGEFlags) ([]byte, bool, error) {
	if p.it == nil {
		return nil, false, errors.Wrapf(errPointProbeClosed, "sst %s", p.name)
	}
	// The prefix argument is what gets checked against the bloom filter; the
	// filter holds whole keys, so the prefix is the key itself.
	ik, lv := p.it.SeekPrefixGE(key, key, flags)
	if ik == nil {
		// A nil key is also how the iterator reports a block it could not read,
		// so skipping Error here would report a corrupt file as a missing key
		// and silently defeat deduplication.
		if err := p.reader.iterErr(p.it.Error(), "read sst %s"); err != nil {
			return nil, false, err
		}
		return nil, false, nil
	}
	if Comparer.Compare(ik.UserKey, key) != 0 {
		return nil, false, nil
	}
	v, callerOwned, err := lv.Value(nil)
	if err != nil {
		return nil, false, MarkPebbleErr(errors.Wrapf(err, "read sst value in %s", p.name))
	}
	if !callerOwned {
		v = append([]byte{}, v...)
	}
	return v, true, nil
}

// Close releases the underlying sstable iterator. Closing it again is a no-op.
func (p *PointProbe) Close() error {
	if p.it == nil {
		return nil
	}
	err := p.it.Close()
	p.it = nil
	p.seeked = false
	p.reader.openIters.Add(-1)
	if err != nil {
		return MarkPebbleErr(errors.Wrapf(err, "close sst point probe of %s", p.name))
	}
	return nil
}

// Iter iterates all entries in key order, invoking fn per entry; iteration
// stops at the first error. The key/value slices are only valid within fn.
func (r *Reader) Iter(fn func(key, value []byte) error) error {
	it, err := r.NewIter()
	if err != nil {
		return err
	}
	defer it.Close()
	for ok := it.First(); ok; ok = it.Next() {
		if err := fn(it.Key(), it.Value()); err != nil {
			return err
		}
	}
	return it.Error()
}

// errIteratorsOpen marks a Close that failed because iterators are still open.
var errIteratorsOpen = errors.New("sst reader has open iterators")

// Close releases the reader and the source it was opened from. Close every
// Iter before its Reader: while one is open, Close fails and releases nothing.
func (r *Reader) Close() error {
	if n := r.openIters.Load(); n > 0 {
		return errors.Wrapf(errIteratorsOpen, "close sst %s: %d iterators are still open", r.name, n)
	}
	if err := r.r.Close(); err != nil {
		return MarkPebbleErr(errors.Wrapf(err, "close sst %s", r.name))
	}
	return nil
}
