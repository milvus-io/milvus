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

// Package spill stores committed retry results that no longer fit in the hot window.
package spill

import (
	"bytes"
	"encoding/binary"
	"sync"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// Pool belongs to one StreamingNode WAL opener. Each WAL lifetime has its own
// key range, including overlapping opens of the same term.
type Pool struct {
	mu         sync.Mutex
	db         *database
	users      int
	generation uint64
}

func (p *Pool) Open(root string, ch types.PChannelInfo) (*Store, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.db == nil {
		db, err := openDatabase(root, paramtable.GetNodeID(), &pebble.Options{})
		if err != nil {
			return nil, err
		}
		p.db = db
	}
	if err := p.db.failure(); err != nil {
		if p.users == 0 {
			_ = p.db.Close()
			p.db = nil
		}
		return nil, err
	}
	p.users++
	p.generation++
	prefix := field([]byte{1}, ch.Name)
	prefix = binary.BigEndian.AppendUint64(prefix, uint64(ch.Term))
	prefix = binary.BigEndian.AppendUint64(prefix, p.generation)
	return &Store{
		pool: p, db: p.db, prefix: prefix,
		channels:  make(map[string]struct{}),
		committed: make(chan error, 1),
	}, nil
}

const (
	meta   byte = 0
	result byte = 1
)

// The owning window manager serializes all operations, including sweep batches.
type Store struct {
	pool      *Pool
	db        *database
	prefix    []byte
	channels  map[string]struct{}
	cursor    []byte
	committed chan error
}

func field(dst []byte, s string) []byte {
	return append(binary.AppendUvarint(dst, uint64(len(s))), s...)
}
func (s *Store) bound(kind byte) []byte { return append(bytes.Clone(s.prefix), kind) }
func (s *Store) key(kind byte, vc, key string) []byte {
	return append(field(s.bound(kind), vc), key...)
}
func (s *Store) MayContain(vc string) bool { _, ok := s.channels[vc]; return ok }

// Failed wakes all WALs sharing the database, including idle ones.
func (s *Store) Failed() <-chan struct{} { return s.db.failed }

func (s *Store) Err() error { return s.db.failure() }

// Operations on one Store are serialized. The single buffered reply allows
// the writer to finish after a failure, when this store stops accepting work.
func (s *Store) write(prepare func(*pebble.Batch) error) error {
	if err := s.Err(); err != nil {
		return err
	}
	batch := s.db.NewBatch()
	if err := prepare(batch); err != nil || batch.Empty() {
		_ = batch.Close()
		return err
	}
	select {
	case s.db.writes <- writeRequest{batch: batch, done: s.committed}:
	case <-s.Failed():
		_ = batch.Close()
		return s.Err()
	}
	select {
	case err := <-s.committed:
		if err != nil {
			return err
		}
		// A successful commit and a failed background flush may race.
		return s.Err()
	case <-s.Failed():
		return s.Err()
	}
}

func (s *Store) Close() error {
	p := s.pool
	p.mu.Lock()
	defer p.mu.Unlock()
	p.users--
	if p.users > 0 {
		return s.write(func(b *pebble.Batch) error {
			return b.DeleteRange(s.bound(meta), s.bound(result+1), nil)
		})
	}
	p.db = nil
	return s.db.Close()
}

func (s *Store) Put(vc string, r Record) error {
	value, err := proto.Marshal(r.CachedIdempotencyResult)
	if err != nil {
		return err
	}
	err = s.write(func(b *pebble.Batch) error {
		if err := b.Set(s.key(meta, vc, r.IdempotencyKey), binary.BigEndian.AppendUint64(nil, r.SourceTimeTick), nil); err != nil {
			return err
		}
		return b.Set(s.key(result, vc, r.IdempotencyKey), value, nil)
	})
	if err == nil {
		s.channels[vc] = struct{}{}
	}
	return err
}

// Get returns nil only for an absent or expired key. Missing result data for a
// valid timestamp is corruption and must not start another append.
func (s *Store) Get(vc, key string, cutoff uint64) (*Record, error) {
	if err := s.Err(); err != nil {
		return nil, err
	}
	if !s.MayContain(vc) {
		return nil, nil
	}
	snap := s.db.NewSnapshot()
	defer snap.Close()
	value, cl, err := snap.Get(s.key(meta, vc, key))
	if errors.Is(err, pebble.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	tick, err := readTick(value)
	_ = cl.Close()
	if err != nil {
		return nil, err
	}
	if tick <= cutoff {
		// Key reuse may create a new hot version. Remove the expired pair so a
		// later TTL extension cannot make this older response visible again.
		return nil, s.remove(vc, key)
	}
	value, cl, err = snap.Get(s.key(result, vc, key))
	if errors.Is(err, pebble.ErrNotFound) {
		return nil, merr.WrapErrDataIntegrityMsg("missing idempotency spill result")
	}
	if err != nil {
		return nil, err
	}
	defer cl.Close()
	var wire streamingpb.CachedIdempotencyResult
	if err = proto.Unmarshal(value, &wire); err != nil {
		return nil, err
	}
	return &Record{IdempotencyKey: key, SourceTimeTick: tick, CachedIdempotencyResult: &wire}, nil
}

func readTick(v []byte) (uint64, error) {
	if len(v) != 8 {
		return 0, merr.WrapErrDataIntegrityMsg("invalid idempotency spill timestamp")
	}
	return binary.BigEndian.Uint64(v), nil
}

func (s *Store) deletePair(b *pebble.Batch, key []byte) error {
	if err := b.Delete(key, nil); err != nil {
		return err
	}
	payload := bytes.Clone(key)
	payload[len(s.prefix)] = result
	return b.Delete(payload, nil)
}

// Forget removes a previous cold version before replay or replication installs
// a newer hot result. A new key needs only a metadata probe.
func (s *Store) Forget(vc, key string) error {
	if err := s.Err(); err != nil {
		return err
	}
	if !s.MayContain(vc) {
		return nil
	}
	_, closer, err := s.db.Get(s.key(meta, vc, key))
	if errors.Is(err, pebble.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if err := closer.Close(); err != nil {
		return err
	}
	return s.remove(vc, key)
}

func (s *Store) remove(vc, key string) error {
	err := s.write(func(b *pebble.Batch) error {
		return s.deletePair(b, s.key(meta, vc, key))
	})
	if err != nil {
		return err
	}
	return s.pruneEmpty(map[string]struct{}{vc: {}})
}

func (s *Store) pruneEmpty(channels map[string]struct{}) error {
	it, err := s.db.NewIter(nil)
	if err != nil {
		return err
	}
	defer it.Close()
	for vc := range channels {
		prefix := field(s.bound(meta), vc)
		if !it.SeekGE(prefix) || !bytes.HasPrefix(it.Key(), prefix) {
			if err := it.Error(); err != nil {
				return err
			}
			delete(s.channels, vc)
		}
	}
	return nil
}

// Sweep inspects at most limit metadata keys. A failure fences the store before
// the caller can reuse a key whose deletion is still pending.
func (s *Store) Sweep(cutoff uint64, limit int) (bool, error) {
	if err := s.Err(); err != nil {
		return false, err
	}
	if len(s.channels) == 0 {
		return false, nil
	}
	lo := s.bound(meta)
	it, err := s.db.NewIter(&pebble.IterOptions{LowerBound: lo, UpperBound: s.bound(result)})
	if err != nil {
		return false, err
	}
	defer it.Close()
	start := s.cursor
	if start == nil {
		start = lo
	}
	changed := make(map[string]struct{})
	ok := it.SeekGE(start)
	err = s.write(func(b *pebble.Batch) error {
		for n := 0; ok && n < limit; n++ {
			key := it.Key()
			value, err := it.ValueAndErr()
			if err != nil {
				return err
			}
			tick, err := readTick(value)
			if err != nil {
				return err
			}
			if tick <= cutoff {
				rest := key[len(lo):]
				size, off := binary.Uvarint(rest)
				if off <= 0 || size > uint64(len(rest)-off) {
					return merr.WrapErrDataIntegrityMsg("invalid idempotency spill channel")
				}
				changed[string(rest[off:off+int(size)])] = struct{}{}
				if err := s.deletePair(b, key); err != nil {
					return err
				}
			}
			ok = it.Next()
		}
		return it.Error()
	})
	if err != nil {
		return false, err
	}
	if len(changed) > 0 {
		if err := s.pruneEmpty(changed); err != nil {
			return false, err
		}
	}
	s.cursor = nil
	if ok {
		s.cursor = bytes.Clone(it.Key())
	}
	return ok, nil
}
