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
	"context"
	"encoding/binary"
	"os"
	"sync"
	"sync/atomic"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/objstorage"
	"github.com/cockroachdb/pebble/sstable"
	"github.com/klauspost/compress/snappy"
	"github.com/klauspost/compress/zstd"

	"github.com/milvus-io/milvus/internal/pkindex"
)

const (
	pebbleBlockTrailerLen        = 5
	pebbleInternalKeyTrailerLen  = 8
	pebbleBlockNoCompression     = 0
	pebbleBlockSnappyCompression = 1
	pebbleBlockZstdCompression   = 7
)

var (
	zstdDecoderOnce sync.Once
	zstdDecoder     *zstd.Decoder
	zstdDecoderErr  error
)

func getZstdDecoder() (*zstd.Decoder, error) {
	zstdDecoderOnce.Do(func() {
		zstdDecoder, zstdDecoderErr = zstd.NewReader(nil)
	})
	return zstdDecoder, zstdDecoderErr
}

// Reader reads one SST for point lookups and ordered iteration, backed either
// by a local file (OpenReader) or an objstorage.Readable (OpenReaderFromReadable).
type Reader struct {
	name     string
	size     int64
	readable objstorage.Readable
	r        *sstable.Reader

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
		if o != nil {
			o(&cfg)
		}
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
	return openReaderWithReadable(path, readable, cache, cfg)
}

// OpenReaderFromReadable opens an SST from an existing objstorage.Readable
// (for example one returned by objstore.Store.OpenReadable). Ownership of
// readable passes to the returned Reader; on any error OpenReaderFromReadable
// closes readable before returning.
func OpenReaderFromReadable(name string, readable objstorage.Readable, cache *pebble.Cache, opts ...ReaderOption) (*Reader, error) {
	if readable == nil {
		return nil, errors.Mark(errors.Newf("nil readable for sst %s", name), pkindex.ErrCorrupted)
	}
	var cfg readerConfig
	for _, o := range opts {
		if o != nil {
			o(&cfg)
		}
	}
	return openReaderWithReadable(name, readable, cache, cfg)
}

func openReaderWithReadable(name string, readable objstorage.Readable, cache *pebble.Cache, cfg readerConfig) (*Reader, error) {
	size := readable.Size()
	if cfg.haveExpected && size != cfg.expectedSize {
		readable.Close()
		return nil, errors.Mark(
			errors.Newf("sst %s is %d bytes, want %d", name, size, cfg.expectedSize),
			pkindex.ErrCorrupted)
	}
	ro := PebbleOptions().MakeReaderOptions()
	ro.Cache = cache
	r, err := sstable.NewReader(readable, ro)
	if err != nil {
		readable.Close()
		return nil, MarkPebbleErr(errors.Wrapf(err, "open sst reader %s", name))
	}
	return &Reader{name: name, size: size, readable: readable, r: r}, nil
}

// UserProperties returns the custom user properties map recorded in the SST
// properties block (for example AnchorPropertyKey).
func (r *Reader) UserProperties() map[string]string {
	return r.r.Properties.UserProperties
}

// NewRangeIter returns an iterator restricted to keys in [lower, upper). Either
// bound may be nil (-inf / +inf). Close every Iter before its Reader.
func (r *Reader) NewRangeIter(lower, upper []byte) (*Iter, error) {
	var lowerCopy []byte
	if lower != nil {
		lowerCopy = append([]byte{}, lower...)
	}
	it, err := r.r.NewIter(lowerCopy, upper)
	if err != nil {
		return nil, MarkPebbleErr(errors.Wrapf(err, "scan sst %s", r.name))
	}
	r.openIters.Add(1)
	return &Iter{name: r.name, reader: r, it: it, lower: lowerCopy}, nil
}

// IndexSeparatorKeys reads the SST's index block(s) (never touching data
// blocks) and returns all separator user keys falling inside [lower, upper).
// Either bound may be nil (-inf / +inf).
func (r *Reader) IndexSeparatorKeys(ctx context.Context, lower, upper []byte) ([][]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, errors.Mark(err, pkindex.ErrUnavailable)
	}
	layout, err := r.r.Layout()
	if err != nil {
		return nil, MarkPebbleErr(errors.Wrapf(err, "read sst layout %s", r.name))
	}
	if len(layout.Index) == 0 {
		return nil, nil
	}

	var keys [][]byte
	for _, bh := range layout.Index {
		if err := ctx.Err(); err != nil {
			return nil, errors.Mark(err, pkindex.ErrUnavailable)
		}
		buf := make([]byte, bh.Length+pebbleBlockTrailerLen)
		if err := r.readable.ReadAt(ctx, buf, int64(bh.Offset)); err != nil {
			return nil, MarkPebbleErr(errors.Wrapf(err, "read sst index block %s", r.name))
		}
		raw, err := decompressPebbleBlock(buf[:bh.Length], buf[bh.Length])
		if err != nil {
			return nil, errors.Mark(errors.Wrapf(err, "decompress sst index block %s", r.name), pkindex.ErrCorrupted)
		}
		done, err := extractIndexBlockUserKeys(raw, lower, upper, &keys)
		if err != nil {
			return nil, errors.Mark(errors.Wrapf(err, "decode sst index block %s", r.name), pkindex.ErrCorrupted)
		}
		if done {
			break
		}
	}
	return keys, nil
}

func decompressPebbleBlock(payload []byte, blockType byte) ([]byte, error) {
	switch blockType {
	case pebbleBlockNoCompression:
		return payload, nil
	case pebbleBlockSnappyCompression:
		return snappy.Decode(nil, payload)
	case pebbleBlockZstdCompression:
		_, prefixLen := binary.Uvarint(payload)
		if prefixLen <= 0 {
			return nil, errors.Mark(errors.Newf("corrupt zstd block length prefix"), pkindex.ErrCorrupted)
		}
		dec, err := getZstdDecoder()
		if err != nil {
			return nil, err
		}
		return dec.DecodeAll(payload[prefixLen:], nil)
	default:
		return nil, errors.Mark(errors.Newf("unsupported pebble block compression type %d", blockType), pkindex.ErrCorrupted)
	}
}

func extractIndexBlockUserKeys(block, lower, upper []byte, out *[][]byte) (reachedUpper bool, err error) {
	if len(block) < 4 {
		return false, errors.Mark(errors.Newf("index block too short (%d bytes)", len(block)), pkindex.ErrCorrupted)
	}
	numRestarts := binary.LittleEndian.Uint32(block[len(block)-4:])
	trailerBytes := (uint64(numRestarts) + 1) * 4
	if trailerBytes > uint64(len(block)) {
		return false, errors.Mark(errors.Newf("corrupt index block restarts count %d for block length %d", numRestarts, len(block)), pkindex.ErrCorrupted)
	}
	dataEnd := len(block) - int(trailerBytes)

	var (
		pos     int
		fullKey []byte
	)
	for pos < dataEnd {
		shared, n := binary.Uvarint(block[pos:dataEnd])
		if n <= 0 {
			return false, errors.Mark(errors.Newf("corrupt index block shared varint"), pkindex.ErrCorrupted)
		}
		pos += n
		unshared, n := binary.Uvarint(block[pos:dataEnd])
		if n <= 0 {
			return false, errors.Mark(errors.Newf("corrupt index block unshared varint"), pkindex.ErrCorrupted)
		}
		pos += n
		valLen, n := binary.Uvarint(block[pos:dataEnd])
		if n <= 0 {
			return false, errors.Mark(errors.Newf("corrupt index block value length varint"), pkindex.ErrCorrupted)
		}
		pos += n

		if shared > uint64(len(fullKey)) {
			return false, errors.Mark(errors.Newf("index block shared prefix %d exceeds previous key len %d", shared, len(fullKey)), pkindex.ErrCorrupted)
		}
		if unshared > uint64(dataEnd-pos) {
			return false, errors.Mark(errors.Newf("index block unshared key %d exceeds block bounds", unshared), pkindex.ErrCorrupted)
		}
		fullKey = append(fullKey[:shared], block[pos:pos+int(unshared)]...)
		pos += int(unshared)
		if valLen > uint64(dataEnd-pos) {
			return false, errors.Mark(errors.Newf("index block value %d exceeds block bounds", valLen), pkindex.ErrCorrupted)
		}
		pos += int(valLen)

		if len(fullKey) < pebbleInternalKeyTrailerLen {
			return false, errors.Mark(errors.Newf("index block internal key too short (%d bytes)", len(fullKey)), pkindex.ErrCorrupted)
		}
		userKey := fullKey[:len(fullKey)-pebbleInternalKeyTrailerLen]
		if len(upper) > 0 && Comparer.Compare(userKey, upper) >= 0 {
			return true, nil
		}
		if len(lower) == 0 || Comparer.Compare(userKey, lower) >= 0 {
			*out = append(*out, append([]byte{}, userKey...))
		}
	}
	return false, nil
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
