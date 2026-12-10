// Package hitpin retains the physical rows selected by one Search execution.
package hitpin

import (
	"bytes"
	"context"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

// Handle owns the sealed read state or growing segment that produced a hit.
type Handle interface {
	ID() int64
	Release()
}

// Source transfers ownership of matching handles out of a completed Search.
// The caller still releases the remaining Search handles normally.
type Source interface {
	TakeHitHandles(wanted map[int64]struct{}) []Handle
}

type Snapshot struct {
	View          qviews.QueryViewKey
	CollectionID  int64
	SchemaVersion int32
	GrowingTS     uint64
	TransformTS   uint64
}

type row struct {
	segment int64
	offset  int64
}

type entry struct {
	snapshot Snapshot
	handles  map[int64]Handle
	rows     map[row]struct{}
	deadline time.Time
	timer    *time.Timer
	readers  int
	retired  bool
}

// Store is scoped to a QN handler or a single SN WAL owner. Its zero value is ready for use.
type Store struct {
	mu      sync.Mutex
	issuer  uuid.UUID
	entries map[string]*entry
	closed  bool
}

// Publish transfers only handles referenced by issued offsets. A finite deadline
// is required so a lost response or a dead Proxy cannot retain resources forever.
func (s *Store) Publish(ctx context.Context, snapshot Snapshot, locations *internalpb.SearchHitLocations, source Source, deadline time.Time) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	ids, offsets := locations.GetSegmentIds(), locations.GetSegmentOffsets()
	if len(ids) == 0 || len(ids) != len(offsets) {
		return nil, viewerror.NewUnknownError("inconsistent Search hit locations")
	}
	e := &entry{snapshot: snapshot, rows: make(map[row]struct{}, len(ids)), deadline: deadline}
	wanted := make(map[int64]struct{})
	for i, id := range ids {
		if offsets[i] < 0 {
			return nil, viewerror.NewUnknownError("negative Search hit offset")
		}
		wanted[id] = struct{}{}
		e.rows[row{id, offsets[i]}] = struct{}{}
	}
	id := uuid.New()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, viewerror.NewOnShutdownError("Search hit store closed")
	}
	if !time.Now().Before(deadline) {
		return nil, viewerror.NewViewInvalidated("Search hit retention period elapsed")
	}
	handles := source.TakeHitHandles(wanted)
	e.handles = make(map[int64]Handle, len(handles))
	for _, h := range handles {
		e.handles[h.ID()] = h
	}
	valid := len(handles) == len(wanted)
	for id := range wanted {
		valid = valid && e.handles[id] != nil
	}
	if !valid {
		for _, h := range handles {
			h.Release()
		}
		return nil, viewerror.NewUnknownError("Search hit segment missing from completed tasks")
	}
	if s.entries == nil {
		s.issuer = uuid.New()
		s.entries = make(map[string]*entry)
	}
	token := append(s.issuer[:len(s.issuer):len(s.issuer)], id[:]...)
	s.entries[string(token)] = e
	e.timer = time.AfterFunc(time.Until(deadline), func() { s.Release(snapshot.View.ShardID, token) })
	return token, nil
}

// Read runs f against checked, immutable handles. Release and shutdown close
// admission immediately and let readers already inside f finish.
func (s *Store) Read(snapshot Snapshot, token []byte, groups []*viewpb.SegmentHitOffsets, f func(map[int64]Handle) error) error {
	key := string(token)
	if len(token) != 2*len(uuid.UUID{}) {
		return viewerror.NewUnknownError("invalid Search hit pin")
	}
	s.mu.Lock()
	e := s.entries[key]
	if e == nil || e.snapshot != snapshot || !time.Now().Before(e.deadline) {
		s.mu.Unlock()
		return viewerror.NewViewInvalidated("Search hit pin unavailable for this snapshot")
	}
	for _, group := range groups {
		if group == nil || len(group.Offsets) == 0 {
			s.mu.Unlock()
			return viewerror.NewUnknownError("empty Search hit offset group")
		}
		for _, offset := range group.Offsets {
			if _, ok := e.rows[row{group.SegmentId, offset}]; !ok {
				s.mu.Unlock()
				return viewerror.NewUnknownError("row was not issued by this Search")
			}
		}
	}
	e.readers++
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		e.readers--
		release := e.retired && e.readers == 0
		s.mu.Unlock()
		if release {
			e.release()
		}
	}()
	return f(e.handles)
}

func (e *entry) release() {
	for _, h := range e.handles {
		h.Release()
	}
}

// retire removes the entry under the store lock and reports whether the caller
// owns final cleanup. Otherwise the last reader performs cleanup.
func (s *Store) retire(key string, e *entry) bool {
	delete(s.entries, key)
	e.timer.Stop()
	e.retired = true
	return e.readers == 0
}

func (s *Store) Release(shard qviews.ShardID, token []byte) {
	key := string(token)
	if len(token) != 2*len(uuid.UUID{}) {
		return
	}
	s.mu.Lock()
	e := s.entries[key]
	release := e != nil && e.snapshot.View.ShardID == shard && s.retire(key, e)
	s.mu.Unlock()
	if release {
		e.release()
	}
}

func (s *Store) Close() {
	s.mu.Lock()
	s.closed = true
	var unused []*entry
	for key, e := range s.entries {
		if s.retire(key, e) {
			unused = append(unused, e)
		}
	}
	s.mu.Unlock()
	for _, e := range unused {
		e.release()
	}
}

// SameIssuer checks two pins returned by one WAL owner. WAL assignments can
// change while their channel routing key stays the same.
func SameIssuer(a, b []byte) bool {
	size := len(uuid.UUID{})
	return bytes.Equal(a, b) || (len(a) == 2*size && len(b) == 2*size && bytes.Equal(a[:size], b[:size]))
}
