package globalstats

import (
	"context"
	"sync"

	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type object struct {
	path  string
	stats storage.BM25StatsReader
	refs  int
}

type contribution struct {
	object   *object
	subtract bool
}

type version struct {
	loading bool
	pins    int
	shared  []contribution
	hasMain bool
	cutoff  uint64
	// Views sharing a version can have different partition scopes.
	partitions []*viewpb.GlobalStatsPartition
}

// Manager shares versions and files between live Views of one shard.
type Manager struct {
	root          string
	mu            sync.Mutex
	loadingLegacy typeutil.ConcurrentSet[int64]
	reads         syncutil.FlightGroup[string, *object]
	versions      map[model.GlobalStatsRef]*version
	legacy        typeutil.ConcurrentMap[int64, *legacyCorpus]
	objects       map[string]*object
	read          func(context.Context, string) (storage.BM25StatsReader, error)
	resolveLegacy LegacyResolver
}

func NewManager(root string, read func(context.Context, string) (storage.BM25StatsReader, error), resolveLegacy LegacyResolver) *Manager {
	return &Manager{
		root:          root,
		versions:      make(map[model.GlobalStatsRef]*version),
		objects:       make(map[string]*object),
		read:          read,
		resolveLegacy: resolveLegacy,
	}
}

// Acquire shares the immutable Global files. Each View pins its own fallback segments.
func (m *Manager) Acquire(ctx context.Context, info *viewpb.GlobalStatsInfo, revisions map[int64]int64) (*Handle, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := model.ValidateGlobalStatsLegacy(info); err != nil {
		return nil, err
	}
	ref := model.GlobalStatsRefFromProto(info.GetRef())
	if !model.GlobalStatsCanServe(info) {
		return nil, merr.WrapErrServiceNotReadyMsg("Global stats version %d cannot serve this View", ref.Version)
	}
	m.mu.Lock()
	v := m.versions[ref]
	if v == nil {
		v = &version{loading: true}
		m.versions[ref] = v
		m.mu.Unlock()
		err := m.prepare(ctx, ref, v, info)
		m.mu.Lock()
		if err == nil {
			err = ctx.Err()
		}
		if err != nil {
			m.removeLocked(ref, v)
			m.mu.Unlock()
			return nil, err
		}
		v.loading = false
	} else if v.loading {
		m.mu.Unlock()
		return nil, nodescheduler.ErrDelay
	}
	v.pins++
	m.mu.Unlock()
	h := &Handle{manager: m, ref: ref, version: v}
	if len(info.LegacyPartitions) > 0 {
		h.legacyPartitions = info.LegacyPartitions
		h.legacyRevisions = revisions
	}
	return h, nil
}

func (m *Manager) prepare(ctx context.Context, ref model.GlobalStatsRef, v *version, info *viewpb.GlobalStatsInfo) error {
	if err := model.ValidateGlobalStatsVersion(info); err != nil {
		return err
	}
	v.hasMain = info.Main != 0 && model.GlobalStatsAfterTruncate(info.MainDmlTs, info.TruncateTt)
	v.cutoff = info.TruncateTt
	key := ref.Key
	if v.hasMain {
		v.shared = append(v.shared, m.pinObject(m.mainPath(key, info.Main), false))
	}
	droppedPartitions := typeutil.NewSet(info.DroppedPartitions...)
	for _, p := range info.Partitions {
		if droppedPartitions.Contain(p.PartitionId) {
			if v.hasMain && p.Main != 0 {
				v.shared = append(v.shared, m.pinObject(m.mainPath(key, p.Main), true))
			}
			continue
		}
		v.partitions = append(v.partitions, p)
	}
	if err := m.loadObjects(ctx, v.shared); err != nil {
		return err
	}
	if len(v.partitions) == 0 {
		return v.validateTotals(nil)
	}
	return nil
}

func (m *Manager) mainPath(key model.GlobalStatsKey, id int64) string {
	return storage.GlobalBM25MainPath(m.root, key.CollectionID, key.VChannel, key.FieldID, key.GlobalID, id)
}

func (m *Manager) removeLocked(ref model.GlobalStatsRef, v *version) {
	delete(m.versions, ref)
	m.releaseObjectsLocked(v.shared)
}

func (m *Manager) releaseObjectsLocked(held []contribution) {
	for _, part := range held {
		obj := part.object
		obj.refs--
		if obj.refs == 0 {
			delete(m.objects, obj.path)
		}
	}
}

type Handle struct {
	manager *Manager
	ref     model.GlobalStatsRef
	version *version
	scoped  []contribution
	// Segment replacement can change these even when no Global diff was published.
	legacyPartitions []*viewpb.GlobalStatsLegacyPartition
	legacyRevisions  map[int64]int64
	legacy           *legacyCorpus
	legacyIDs        []int64
}

// PreparePartitions resolves the View's load scope before it can serve queries.
// Drop already deducted retired partitions from the shared version.
func (h *Handle) PreparePartitions(ctx context.Context, partitionIDs []int64) (err error) {
	v := h.version
	if v == nil || h.scoped != nil || (len(v.partitions) == 0 && len(h.legacyPartitions) == 0) {
		return nil
	}
	var loaded typeutil.Set[int64]
	if partitionIDs != nil {
		loaded = typeutil.NewSet(partitionIDs...)
	}
	m := h.manager
	key := h.ref.Key
	var ids []int64
	for _, p := range h.legacyPartitions {
		if loaded == nil || loaded.Contain(p.PartitionId) {
			ids = append(ids, p.SegmentIds...)
		}
	}
	if len(ids) > 0 {
		// Recovery may prepare several Views of this field. Releases never wait for a loader.
		if !m.loadingLegacy.Insert(key.FieldID) {
			return nodescheduler.ErrDelay
		}
		defer m.loadingLegacy.Remove(key.FieldID)
	}
	held := make([]contribution, 0)
	defer func() {
		if err != nil {
			m.mu.Lock()
			m.releaseObjectsLocked(held)
			m.mu.Unlock()
		}
	}()
	for _, p := range v.partitions {
		if loaded != nil && !loaded.Contain(p.PartitionId) {
			if v.hasMain && p.Main != 0 {
				held = append(held, m.pinObject(m.mainPath(key, p.Main), true))
			}
			continue
		}
		for _, diff := range p.Diffs {
			if !model.GlobalStatsAfterTruncate(diff.DmlTs, v.cutoff) {
				continue
			}
			for _, id := range diff.FileIds {
				path := storage.GlobalBM25DiffPath(m.root, key.CollectionID, key.VChannel, key.FieldID, id)
				held = append(held, m.pinObject(path, false))
			}
		}
	}
	if err := m.loadObjects(ctx, held); err != nil {
		return err
	}
	if err := v.validateTotals(held); err != nil {
		return err
	}
	if len(ids) > 0 {
		if err := h.acquireLegacy(ctx, ids, h.legacyRevisions, nil); err != nil {
			return err
		}
	}
	// A prepared View only needs its pinned IDs. Other fields may still need the shared revisions.
	h.legacyPartitions, h.legacyRevisions = nil, nil
	h.scoped = held
	return nil
}

// Negative totals can still be offset by legacy and growing contributions.
func (v *version) validateTotals(scoped []contribution) error {
	var total storage.BM25StatsSum
	v.accumulate(&total, scoped)
	return total.CheckCountOverflow()
}

func (v *version) accumulate(sum *storage.BM25StatsSum, scoped []contribution) {
	for _, files := range [][]contribution{v.shared, scoped} {
		for _, part := range files {
			sum.AccumulateSelected(part.object.stats, part.subtract)
		}
	}
}

func (h *Handle) SelectTermsAndLegacy(terms []uint32) (*storage.BM25StatsSum, LegacySegments) {
	result := storage.NewBM25QuerySum(terms)
	if h.version != nil {
		h.version.accumulate(result, h.scoped)
	}
	if g := h.legacy; g != nil {
		g.mu.RLock()
		defer g.mu.RUnlock()
		result.AccumulateSelected(g.stats, false)
		return result, g.snapshot()
	}
	return result, nil
}

// Release runs after the View drains. Failed legacy retirement leaves the handle pinned for retry.
func (h *Handle) Release(ctx context.Context) error {
	if h.legacy != nil {
		if err := h.retireLegacy(ctx); err != nil {
			return err
		}
	}
	if h.version == nil {
		return nil
	}
	m := h.manager
	m.mu.Lock()
	defer m.mu.Unlock()
	m.releaseObjectsLocked(h.scoped)
	h.version.pins--
	if h.version.pins == 0 {
		m.removeLocked(h.ref, h.version)
	}
	h.version = nil
	return nil
}
