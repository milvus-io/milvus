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
	"errors"
	"path/filepath"
	"sync"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/bloom"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/idempotencyview"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Pool belongs to one StreamingNode WAL opener. Each WAL lifetime has its own
// key range, including overlapping opens of the same term.
type Pool struct {
	mu         sync.Mutex
	db         *pebble.DB
	users      int
	generation uint64
}

func (p *Pool) Open(root string, ch types.PChannelInfo) (*Store, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.db == nil {
		opts := &pebble.Options{DisableWAL: true, Levels: []pebble.LevelOptions{{FilterPolicy: bloom.FilterPolicy(10), FilterType: pebble.TableFilter}}}
		db, err := pebble.Open(filepath.Join(root, "idempotency"), opts)
		if err != nil {
			return nil, merr.Wrap(err, "open idempotency spill database")
		}
		// Pebble holds the exclusive directory lock. Rebuild from Summary/WAL even
		// when a container restart preserved the volume and assignment term.
		if err = db.DeleteRange([]byte{1}, []byte{2}, pebble.NoSync); err != nil {
			_ = db.Close()
			return nil, merr.Wrap(err, "clear stale idempotency spill ranges")
		}
		p.db = db
	}
	p.users++
	p.generation++
	prefix := field([]byte{1}, ch.Name)
	prefix = binary.BigEndian.AppendUint64(prefix, uint64(ch.Term))
	prefix = binary.BigEndian.AppendUint64(prefix, p.generation)
	return &Store{pool: p, db: p.db, prefix: prefix, channels: make(map[string]struct{})}, nil
}

const (
	meta   byte = 0
	result byte = 1
)

// The owning window manager serializes all operations, including sweep batches.
type Store struct {
	pool     *Pool
	db       *pebble.DB
	prefix   []byte
	channels map[string]struct{}
	cursor   []byte
}

func field(dst []byte, s string) []byte {
	return append(binary.AppendUvarint(dst, uint64(len(s))), s...)
}
func (s *Store) bound(kind byte) []byte { return append(bytes.Clone(s.prefix), kind) }
func (s *Store) key(kind byte, vc, key string) []byte {
	return append(field(s.bound(kind), vc), key...)
}
func (s *Store) MayContain(vc string) bool { _, ok := s.channels[vc]; return ok }

func (s *Store) Close() error {
	p := s.pool
	p.mu.Lock()
	defer p.mu.Unlock()
	err := s.db.DeleteRange(s.bound(meta), s.bound(result+1), pebble.NoSync)
	p.users--
	if p.users == 0 {
		err = errors.Join(err, p.db.Close())
		p.db = nil
	}
	return err
}

func (s *Store) Put(vc string, r *idempotencyview.Record) error {
	wire := &streamingpb.ProduceMessageResponseResult{Id: r.SourceMessageID, LastConfirmedId: r.LastConfirmedMessageID}
	if r.InsertResult != nil {
		extra, err := anypb.New(r.InsertResult)
		if err != nil {
			return err
		}
		wire.Extra = extra
	}
	value, err := proto.Marshal(wire)
	if err != nil {
		return err
	}
	b := s.db.NewBatch()
	defer b.Close()
	if err = b.Set(s.key(meta, vc, r.IdempotencyKey), binary.BigEndian.AppendUint64(nil, r.SourceTimeTick), nil); err != nil {
		return err
	}
	if err = b.Set(s.key(result, vc, r.IdempotencyKey), value, nil); err != nil {
		return err
	}
	if err = b.Commit(pebble.NoSync); err == nil {
		s.channels[vc] = struct{}{}
	}
	return err
}

// Get returns nil only for an absent or expired key. Missing result data for a
// valid timestamp is corruption and must not start another append.
func (s *Store) Get(vc, key string, cutoff uint64) (*idempotencyview.Record, error) {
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
	var wire streamingpb.ProduceMessageResponseResult
	if err = proto.Unmarshal(value, &wire); err != nil {
		return nil, err
	}
	r := &idempotencyview.Record{IdempotencyKey: key, SourceTimeTick: tick, SourceMessageID: wire.Id, LastConfirmedMessageID: wire.LastConfirmedId}
	if wire.Extra != nil {
		r.InsertResult = &messagespb.IdempotentInsertResult{}
		if err = wire.Extra.UnmarshalTo(r.InsertResult); err != nil {
			return nil, err
		}
	}
	return r, nil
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
	b := s.db.NewBatch()
	defer b.Close()
	if err := s.deletePair(b, s.key(meta, vc, key)); err != nil {
		return err
	}
	if err := b.Commit(pebble.NoSync); err != nil {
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

// Sweep inspects at most limit metadata keys. No iterator, snapshot or batch
// survives unlocking the window manager, so a reused key cannot be deleted
// based on a timestamp observed by an earlier sweep.
func (s *Store) Sweep(cutoff uint64, limit int) (bool, error) {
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
	b := s.db.NewBatch()
	defer b.Close()
	changed := make(map[string]struct{})
	ok := it.SeekGE(start)
	for n := 0; ok && n < limit; n++ {
		key := it.Key()
		value, err := it.ValueAndErr()
		if err != nil {
			return false, err
		}
		tick, err := readTick(value)
		if err != nil {
			return false, err
		}
		if tick <= cutoff {
			rest := key[len(lo):]
			size, off := binary.Uvarint(rest)
			if off <= 0 || size > uint64(len(rest)-off) {
				return false, merr.WrapErrDataIntegrityMsg("invalid idempotency spill channel")
			}
			changed[string(rest[off:off+int(size)])] = struct{}{}
			if err := s.deletePair(b, key); err != nil {
				return false, err
			}
		}
		ok = it.Next()
	}
	if err := it.Error(); err != nil {
		return false, err
	}
	if len(changed) > 0 {
		if err := b.Commit(pebble.NoSync); err != nil {
			return false, err
		}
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
