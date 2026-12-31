package globalstats

import (
	"bufio"
	"context"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/pathutil"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// LegacyResolver looks up sealed field resources for segment IDs and their optional pinned manifest revisions.
type LegacyResolver func(context.Context, model.GlobalStatsKey, map[int64]int64) (map[int64][]string, error)

type legacySegment struct {
	path    string
	sources []string
	refs    atomic.Int64
}

// LegacySegments is the immutable membership of a field at publication.
type LegacySegments map[int64]*legacySegment

func (s LegacySegments) Paths(id int64) []string {
	if entry := s[id]; entry != nil {
		return entry.sources
	}
	return nil
}

type legacyCorpus struct {
	// Readers observe the sum and its members together. I/O uses a snapshot.
	mu      sync.RWMutex
	stats   *storage.BM25StatsSum
	entries atomic.Pointer[LegacySegments]
}

func (g *legacyCorpus) snapshot() LegacySegments {
	if entries := g.entries.Load(); entries != nil {
		return *entries
	}
	return nil
}

// LegacySources returns the current read-only snapshot for this shard and field.
func (m *Manager) LegacySources(field int64) LegacySegments {
	if g, ok := m.legacy.Get(field); ok {
		return g.snapshot()
	}
	return nil
}

func readLegacy(ctx context.Context, paths []string, read func(context.Context, string) (storage.BM25StatsReader, error)) (*storage.BM25Stats, error) {
	var sum storage.BM25StatsSum
	for _, path := range paths {
		// Local storage reads do not observe context cancellation.
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		stats, err := read(ctx, path)
		if err != nil {
			return nil, err
		}
		if stats == nil {
			return nil, merr.WrapErrDataIntegrityMsg("missing legacy BM25 contribution")
		}
		sum.Accumulate(stats, false)
	}
	return sum.SegmentStats()
}

func cacheLegacy(root string, stats *storage.BM25Stats) (string, error) {
	file, err := os.CreateTemp(root, "legacy-")
	if err != nil {
		return "", legacyCacheError(root, err)
	}
	writer := bufio.NewWriter(file)
	writeErr := stats.SerializeToWriter(writer)
	if writeErr == nil {
		writeErr = writer.Flush()
	}
	if writeErr == nil {
		// Retiring a View needs this file for subtraction. Catch delayed allocation errors before publishing.
		writeErr = file.Sync()
	}
	closeErr := file.Close()
	if writeErr == nil {
		writeErr = closeErr
	}
	if writeErr != nil {
		os.Remove(file.Name())
		return "", legacyCacheError(file.Name(), writeErr)
	}
	return file.Name(), nil
}

func legacyCacheError(path string, err error) error {
	if errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EDQUOT) {
		return merr.Wrap(merr.Combine(err, merr.ErrServiceResourceInsufficient), "insufficient local disk space for legacy BM25 stats")
	}
	return storage.ToMilvusIoError(path, err)
}

func discardLegacy(ctx context.Context, entry *legacySegment) {
	if err := os.Remove(entry.path); err != nil && !os.IsNotExist(err) {
		mlog.Warn(ctx, "failed to remove local legacy BM25 stats", mlog.String("path", entry.path), mlog.Err(err))
	}
}

// DiscardLegacyFiles runs after the runtime drains all Views. Nothing needs to be subtracted.
func (m *Manager) DiscardLegacyFiles() {
	m.legacy.Range(func(field int64, group *legacyCorpus) bool {
		for _, entry := range group.snapshot() {
			discardLegacy(context.Background(), entry)
		}
		m.legacy.Remove(field)
		return true
	})
}

// AcquireViewLegacy binds segment statistics for a field without a Global reference.
func (m *Manager) AcquireViewLegacy(ctx context.Context, key model.GlobalStatsKey, sources map[int64][]string) (*Handle, error) {
	field := key.FieldID
	if !m.loadingLegacy.Insert(field) {
		return nil, nodescheduler.ErrDelay
	}
	defer m.loadingLegacy.Remove(field)
	h := &Handle{manager: m, ref: model.GlobalStatsRef{Key: key}}
	if err := h.acquireLegacy(ctx, slices.Collect(maps.Keys(sources)), nil, sources); err != nil {
		return nil, err
	}
	return h, nil
}

// Only one loader adds to a field. A concurrent release can shrink its membership.
func (h *Handle) acquireLegacy(ctx context.Context, ids []int64, revisions map[int64]int64, sources map[int64][]string) (err error) {
	if len(ids) == 0 {
		return nil
	}
	m, field := h.manager, h.ref.Key.FieldID
	g, ok := m.legacy.Get(field)
	if !ok {
		g = &legacyCorpus{}
	}
	added := &storage.BM25StatsSum{}
	fresh := make(LegacySegments)
	defer func() {
		if err != nil {
			for _, entry := range fresh {
				discardLegacy(ctx, entry)
			}
		}
	}()

	for {
		before := g.entries.Load()
		var entries LegacySegments
		if before != nil {
			entries = *before
		}
		missing := make(map[int64]int64)
		for _, id := range ids {
			if entries[id] == nil && fresh[id] == nil {
				missing[id] = revisions[id]
			}
		}
		if len(missing) > 0 {
			if err := h.loadLegacy(ctx, missing, sources, fresh, added); err != nil {
				return err
			}
		}
		g.mu.Lock()
		if err := ctx.Err(); err != nil {
			g.mu.Unlock()
			return err
		}
		if before != g.entries.Load() {
			// Keep completed reads and fetch only segments lost during this load.
			g.mu.Unlock()
			continue
		}
		defer g.mu.Unlock()
		if len(fresh) > 0 {
			if len(entries) == 0 {
				if err := added.ValidateSnapshot(); err != nil {
					return err
				}
				g.stats = added
				entries = fresh
			} else {
				if err := g.stats.ValidateChange(added, false); err != nil {
					return err
				}
				g.stats.Accumulate(added, false)
				entries = maps.Clone(entries)
				maps.Copy(entries, fresh)
			}
			g.entries.Store(&entries)
			m.legacy.Insert(field, g)
		}
		for _, id := range ids {
			entries[id].refs.Add(1)
		}
		h.legacyIDs, h.legacy = ids, g
		return nil
	}
}

func (h *Handle) loadLegacy(ctx context.Context, missing map[int64]int64, sources map[int64][]string, fresh LegacySegments, added *storage.BM25StatsSum) error {
	m, key := h.manager, h.ref.Key
	if sources == nil {
		if m.resolveLegacy == nil {
			return merr.WrapErrServiceNotReadyMsg("legacy BM25 segment resolver is unavailable")
		}
		var err error
		sources, err = m.resolveLegacy(ctx, key, missing)
		if err != nil {
			return err
		}
	}
	root := filepath.Join(pathutil.GetPath(pathutil.BM25Path, paramtable.GetNodeID()), "queryview")
	if err := os.MkdirAll(root, 0o750); err != nil {
		return legacyCacheError(root, err)
	}

	ids := slices.Collect(maps.Keys(missing))
	var merge sync.Mutex
	return LoadBatch(ctx, len(ids), func(ctx context.Context, i int) error {
		id := ids[i]
		paths := sources[id]
		if len(paths) == 0 {
			return merr.WrapErrDataIntegrityMsg("missing legacy BM25 statistics for segment %d field %d", id, key.FieldID)
		}
		stats, err := readLegacy(ctx, paths, m.loadFile)
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		path, err := cacheLegacy(root, stats)
		if err != nil {
			return err
		}
		merge.Lock()
		fresh[id] = &legacySegment{path: path, sources: paths}
		added.Accumulate(stats, false)
		merge.Unlock()
		return nil
	})
}

func (h *Handle) lastReferences(entries LegacySegments) []int64 {
	var last []int64
	for _, id := range h.legacyIDs {
		if entries[id].refs.Load() == 1 {
			last = append(last, id)
		}
	}
	return last
}

// The releasing View keeps these files alive until the subtraction is published.
func (h *Handle) readRetired(ctx context.Context, entries LegacySegments, last []int64, cached bool) (*storage.BM25StatsSum, error) {
	remove := &storage.BM25StatsSum{}
	var merge sync.Mutex
	err := LoadBatch(ctx, len(last), func(ctx context.Context, i int) error {
		entry := entries[last[i]]
		var stats *storage.BM25Stats
		var err error
		if cached {
			data, readErr := os.ReadFile(entry.path)
			if readErr != nil {
				return readErr
			}
			stats, err = storage.DecodeBM25StatsMap(data)
		} else {
			// Retirement must not wait for a load that another shard has yet to cancel.
			stats, err = readLegacy(ctx, entry.sources, h.manager.read)
		}
		if err != nil {
			return err
		}
		merge.Lock()
		remove.Accumulate(stats, false)
		merge.Unlock()
		return nil
	})
	return remove, err
}

func (h *Handle) retireLegacy(ctx context.Context) error {
	g := h.legacy
	entries := g.snapshot()
	last := h.lastReferences(entries)
	all := len(last) == len(entries)
	var remove *storage.BM25StatsSum
	for cached := true; ; cached = false {
		if !all && len(last) > 0 {
			var err error
			remove, err = h.readRetired(ctx, entries, last, cached)
			if err != nil {
				if cached {
					continue
				}
				return err
			}
		}
		g.mu.Lock()
		current := g.snapshot()
		// Another View may have pinned a last reference or retired a shared one.
		if !slices.Equal(last, h.lastReferences(current)) || all && len(current) != len(last) {
			g.mu.Unlock()
			return nodescheduler.ErrDelay
		}
		if len(last) == len(current) {
			g.entries.Store(nil)
			g.stats = nil
			h.manager.legacy.Remove(h.ref.Key.FieldID)
		} else if len(last) > 0 {
			if err := g.stats.ValidateChange(remove, true); err != nil {
				g.mu.Unlock()
				if cached {
					continue
				}
				return err
			}
			next := maps.Clone(current)
			for _, id := range last {
				delete(next, id)
			}
			g.stats.Accumulate(remove, true)
			g.entries.Store(&next)
		}
		for _, id := range h.legacyIDs {
			current[id].refs.Add(-1)
		}
		h.legacy = nil
		g.mu.Unlock()
		break
	}
	for _, id := range last {
		discardLegacy(ctx, entries[id])
	}
	return nil
}
