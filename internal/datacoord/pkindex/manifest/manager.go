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

// Package manifest holds the only durable writer of the primary key index
// manifests: the flush and compaction rules, the pchannel term check of a
// flush, the commit protocol, and the meta keys.
package manifest

import (
	"bytes"
	"context"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/lock"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// MetaStore is the metadata store of the manifest pointers. It also holds the
// streamingcoord pchannel meta, which a flush reads but does not write.
type MetaStore interface {
	// Load returns the value of key and whether key exists.
	Load(ctx context.Context, key string) (value string, found bool, err error)
	// MultiLoad returns the value of each key and whether it exists, in the
	// order of keys. An error applies to all keys.
	MultiLoad(ctx context.Context, keys []string) (values []string, found []bool, err error)
	// Save writes all saves in one transaction, only when every predicate
	// holds. A predicate on a key that is not in saves must still conflict
	// with a concurrent write of that key. An error does not tell whether the
	// write took effect.
	Save(ctx context.Context, saves map[string]string, preds ...predicates.Predicate) error
	// List returns all keys with prefix and their values. Keys are relative to
	// the store root, in the same form as the keys passed to Load.
	List(ctx context.Context, prefix string) (keys, values []string, err error)
	// Remove deletes keys. A key that does not exist is not an error.
	Remove(ctx context.Context, keys []string) error
}

// ObjectStore is the object storage of the manifest bodies and the SSTs.
// All keys are complete object keys.
type ObjectStore interface {
	Write(ctx context.Context, key string, data []byte) error
	// Read returns an error marked with pkindex.ErrCorrupted when the key does not exist.
	Read(ctx context.Context, key string) ([]byte, error)
	// Walk calls fn for every object under prefix, recursively, until fn returns false.
	Walk(ctx context.Context, prefix string, fn func(key string, modTime time.Time) bool) error
	MultiRemove(ctx context.Context, keys []string) error
}

var (
	// ErrFenced reports a flush from a pchannel term below the term of the
	// streamingcoord pchannel meta.
	ErrFenced = errors.New("pchannel term is below the assigned term")
	// ErrTermNotAssigned reports a flush with no assigned writer or a term
	// above the assigned writer term.
	ErrTermNotAssigned = errors.New("pchannel term is not the assigned term")
	// ErrNoManifest reports a compaction on a vchannel that has no manifest.
	ErrNoManifest = errors.New("vchannel has no manifest")
	// ErrCheckpointRegressed reports a flush whose checkpoint is not after
	// the manifest checkpoint and whose term is not the last flush term.
	ErrCheckpointRegressed = errors.New("checkpoint time tick does not move forward")
	// ErrDuplicateSST reports an edit that adds an SST ID the manifest already
	// has, or that lists the same SST ID twice.
	ErrDuplicateSST = errors.New("sst ID is already in the manifest or repeated in the edit")
	// ErrStaleEdit reports a compaction that does not fit the manifest, except
	// an applied retry (no input is in the list and all outputs are in the
	// list). It covers a concurrent edit and a malformed compaction alike:
	// the inputs are not a contiguous range of the SST list in the same
	// order; the inputs split a run; the outputs are not one new run (no run
	// id, mixed run ids, a run id already in the list, a key range with its
	// min key above its max key, or ranges that overlap or are not in
	// ascending order); or an L0 table would end up behind a run.
	ErrStaleEdit = errors.New("compaction edit does not fit the manifest")
	// ErrSSTReclaimed reports an edit that is not an applied retry and adds an
	// SST ID that is not above the reclaimed SST ID of the pointer: garbage
	// collection may have deleted that SST. The edit did not take effect.
	ErrSSTReclaimed = errors.New("sst ID is not above the reclaimed sst ID")
)

var marshal = proto.MarshalOptions{Deterministic: true}

// pointerCacheTTL is the base TTL for entries in Manager.pointers.
// Each entry gets ±20% jitter via pointerExpiry so cached pointers revalidate
// against etcd without synchronized expiry spikes and converge after DataCoord
// failover overlap even for quiet vchannels.
const pointerCacheTTL = 5 * time.Minute

type cachedPointer struct {
	ptr       *pkindexpb.ManifestPointer
	expiresAt time.Time
}

// pointerExpiry returns a jittered expiry time in [now+0.8*TTL, now+1.2*TTL).
func pointerExpiry(now time.Time) time.Time {
	base := pointerCacheTTL * 4 / 5
	span := pointerCacheTTL * 2 / 5
	return now.Add(base + time.Duration(rand.Int64N(int64(span))))
}

// vchannelManifest is the current version of the manifest of one vchannel.
// pointer is the pointer to it as it is stored in the meta store, and
// maxReclaimed is the reclaimed SST ID of that pointer.
type vchannelManifest struct {
	pb           *pkindexpb.Manifest
	pointer      string
	ptr          *pkindexpb.ManifestPointer
	maxReclaimed int64
}

// Manager is the only writer of the manifests. It applies the edits of one
// vchannel one at a time. The manifests it returns are shared with its cache;
// the caller must not change them.
//
// The cache of a vchannel is filled on its first use and is refreshed only
// after a failed write, after an edit that is rejected as stale, or when
// Current is given an observed version newer than the cached one. Until
// then, the manager does not see the commits of another coordinator.
// LoadPointers does not use the cache. The predicates of each write keep
// commits safe when the cache is stale: a flush writes on the predicate that
// the pchannel meta still holds the value that the flush term was checked
// against.
type Manager struct {
	meta     MetaStore
	store    ObjectStore
	rootPath string
	locks    *lock.KeyLock[string]
	observer Observer
	now      func() time.Time

	mu        sync.Mutex
	manifests map[string]*vchannelManifest // by pointer key
	pointers  map[string]cachedPointer     // lightweight pointer cache by pointer key, with bounded TTL
	dropEpoch uint64                       // bumped on forget/invalidate to prevent stale MultiLoad cache fills
}

// New returns a Manager that keeps the pointers in meta and the manifest bodies
// in store, under rootPath of the object storage. meta also holds the
// streamingcoord pchannel meta.
func New(meta MetaStore, store ObjectStore, rootPath string) *Manager {
	return &Manager{
		meta:      meta,
		store:     store,
		rootPath:  rootPath,
		locks:     lock.NewKeyLock[string](),
		now:       time.Now,
		manifests: map[string]*vchannelManifest{},
		pointers:  map[string]cachedPointer{},
	}
}

// BaseManifestInstall describes the initial sorted run (SortedRunId = 1)
// produced by a primary-key-index backfill at cut timestamp CheckpointTimeTick.
type BaseManifestInstall struct {
	CollectionID       int64
	IndexID            int64
	VChannel           string
	CheckpointTimeTick uint64
	// SSTs may be empty for a 0-row shard. When non-empty, every SST must
	// have SortedRunId == 1, MinKey <= MaxKey, and strictly ascending
	// non-overlapping key ranges (SSTs[i-1].MaxKey < SSTs[i].MinKey).
	SSTs []*pkindexpb.SSTRef
}

// InstallBase creates Version=1 of the vchannel manifest (LastFlushTerm=0,
// CheckpointTimeTick=req.CheckpointTimeTick, Ssts=req.SSTs) via CAS KeyNotExist.
//
// Idempotency contract:
//   - cur == nil: creates Version=1, notifies observer, returns it.
//   - cur.Version == 1 && cur.LastFlushTerm == 0 && cur.CheckpointTimeTick == req.CheckpointTimeTick
//     && sstListEqual(cur.Ssts, req.SSTs): idempotent retry; re-notifies observer, returns cur.
//   - cur.Version > 1 && cur.CheckpointTimeTick >= req.CheckpointTimeTick:
//     manifest has already advanced past T_cut; idempotent no-op, returns cur.
//   - Any other existing manifest (e.g. Version=1 with different SST IDs/ranges
//     or different CheckpointTimeTick): returns ErrStaleEdit (forgets cache).
func (m *Manager) InstallBase(ctx context.Context, req BaseManifestInstall) (*pkindexpb.Manifest, error) {
	if req.CollectionID <= 0 || req.IndexID <= 0 || req.VChannel == "" || req.CheckpointTimeTick == 0 {
		return nil, merr.WrapErrServiceInternalMsg(
			"install base manifest requires positive collectionID (%d), indexID (%d), non-empty vchannel (%q), and positive checkpointTimeTick (%d)",
			req.CollectionID, req.IndexID, req.VChannel, req.CheckpointTimeTick,
		)
	}
	if err := validateBaseSSTs(req.VChannel, req.SSTs); err != nil {
		return nil, err
	}
	sstBasePath := pkindex.SSTBasePath(m.rootPath, req.CollectionID, req.IndexID, req.VChannel)
	return m.commit(ctx, req.CollectionID, req.IndexID, req.VChannel, nil, func(cur *pkindexpb.Manifest, maxReclaimed int64) (*pkindexpb.Manifest, error) {
		return applyInstallBase(cur, req, sstBasePath, maxReclaimed)
	})
}

// CommitFlush applies a flush (see applyFlush) and returns the resulting
// version. The pchannel of the flush is the pchannel of the vchannel name.
// The flush term must equal the term of the streamingcoord pchannel meta of
// that pchannel (see checkPChannelTerm), and the pointer write has the
// predicate that the pchannel meta has not changed since the check. The first
// version of a vchannel gets the SST base path of the vchannel under the root
// path.
func (m *Manager) CommitFlush(ctx context.Context, req *pkindexpb.CommitFlushRequest) (*pkindexpb.Manifest, error) {
	pchannelPred, err := checkPChannelTerm(ctx, m.meta, funcutil.ToPhysicalChannel(req.GetVchannel()), req.GetPchannelTerm())
	if err != nil {
		return nil, err
	}
	sstBasePath := pkindex.SSTBasePath(m.rootPath, req.GetCollectionId(), req.GetIndexId(), req.GetVchannel())
	return m.commit(ctx, req.GetCollectionId(), req.GetIndexId(), req.GetVchannel(), []predicates.Predicate{pchannelPred}, func(cur *pkindexpb.Manifest, maxReclaimed int64) (*pkindexpb.Manifest, error) {
		return applyFlush(cur, req, sstBasePath, maxReclaimed)
	})
}

// CommitCompaction applies a compaction (see applyCompaction) and returns the
// resulting version. A busy vchannel returns ErrUnavailable instead of waiting:
// this call runs on the shared scheduler's polling path, which must not stall
// behind a flush or GC holding the lock during remote I/O.
func (m *Manager) CommitCompaction(ctx context.Context, collectionID, indexID int64, vchannel string, c Compaction) (*pkindexpb.Manifest, error) {
	key := PointerKey(collectionID, indexID, vchannel)
	if !m.locks.TryLock(key) {
		return nil, errors.Mark(merr.WrapErrServiceUnavailableMsg("manifest %s is busy", key), pkindex.ErrUnavailable)
	}
	defer m.locks.Unlock(key)
	return m.commitLocked(ctx, collectionID, indexID, vchannel, nil, func(cur *pkindexpb.Manifest, maxReclaimed int64) (*pkindexpb.Manifest, error) {
		next, err := applyCompaction(cur, c)
		if err != nil || next == nil {
			return next, err
		}
		if err := checkReclaimedSSTs(vchannel, c.Outputs, maxReclaimed); err != nil {
			return nil, err
		}
		return next, nil
	})
}

// AdvanceMaxReclaimedSSTID raises the reclaimed SST ID of the pointer of an
// index on a vchannel to id, on the predicate that the stored pointer is still
// pointer. Garbage collection calls it with the pointer it read and the highest
// SST ID it is about to delete, and deletes only after a nil return. After that,
// no flush can add one of those SSTs: a commit before the call changed the
// pointer, so the call fails; a commit after the call gets ErrSSTReclaimed.
// When the reclaimed SST ID of pointer is already at least id, it writes
// nothing: no commit after the read can add an SST at or below id. An error
// does not tell whether the write took effect.
func (m *Manager) AdvanceMaxReclaimedSSTID(ctx context.Context, collectionID, indexID int64, vchannel string, pointer string, id int64) error {
	key := PointerKey(collectionID, indexID, vchannel)
	m.locks.Lock(key)
	defer m.locks.Unlock(key)

	p, err := decodePointer(key, pointer)
	if err != nil {
		return err
	}
	if p.GetMaxReclaimedSstId() >= id {
		return nil
	}
	nextPtr := &pkindexpb.ManifestPointer{Version: p.GetVersion(), BodyKey: p.GetBodyKey(), MaxReclaimedSstId: id}
	ptrBytes, err := marshal.Marshal(nextPtr)
	if err != nil {
		return errors.Wrapf(err, "marshal manifest pointer of %s", vchannel)
	}
	next := string(ptrBytes)
	if err := m.meta.Save(ctx, map[string]string{key: next}, predicates.ValueEqual(key, pointer)); err != nil {
		m.forget(key)
		return pkindex.MarkRemote(err, "advance reclaimed sst ID of manifest pointer %s to %d", key, id)
	}
	expiresAt := pointerExpiry(m.now())
	m.mu.Lock()
	if cur := m.manifests[key]; cur != nil {
		if cur.pointer == pointer {
			m.manifests[key] = &vchannelManifest{pb: cur.pb, pointer: next, ptr: nextPtr, maxReclaimed: id}
		} else {
			delete(m.manifests, key)
			m.dropEpoch++
		}
	}
	m.pointers[key] = cachedPointer{ptr: nextPtr, expiresAt: expiresAt}
	m.mu.Unlock()
	return nil
}

// Target names the manifest of one primary key index on one vchannel.
type Target struct {
	CollectionID int64
	IndexID      int64
	VChannel     string
}

// PointerResult is the manifest pointer of one Target. Pointer is nil when Err
// is set or the vchannel has no manifest.
type PointerResult struct {
	Pointer *pkindexpb.ManifestPointer
	Err     error
}

// LoadPointers reads the manifest pointer of each target from the store, not
// from the cache. It returns one result per target, in the order of the
// targets. A failed read fails all targets.
func (m *Manager) LoadPointers(ctx context.Context, targets []Target) []PointerResult {
	keys := make([]string, 0, len(targets))
	for _, t := range targets {
		keys = append(keys, PointerKey(t.CollectionID, t.IndexID, t.VChannel))
	}
	values, found, err := m.meta.MultiLoad(ctx, keys)
	if err == nil && (len(values) != len(keys) || len(found) != len(keys)) {
		err = errors.Newf("meta store returned %d values and %d flags for %d keys", len(values), len(found), len(keys))
	}
	results := make([]PointerResult, len(targets))
	for i, key := range keys {
		r := &results[i]
		switch {
		case err != nil:
			r.Err = pkindex.MarkRemote(err, "load manifest pointer %s", key)
		case found[i]:
			r.Pointer, r.Err = decodePointer(key, values[i])
		}
	}
	return results
}

// LoadPointersCached returns the manifest pointer of each target, serving
// fresh hits from the in-memory pointer cache and falling back to a single
// batched MetaStore.MultiLoad for cache misses or entries past their jittered
// TTL (pointerCacheTTL ±20%). Periodic streaming node manifest refresh uses it
// to avoid steady-state etcd read load while still converging after DataCoord
// failover overlap.
func (m *Manager) LoadPointersCached(ctx context.Context, targets []Target) []PointerResult {
	results := make([]PointerResult, len(targets))
	var missedIdx []int
	var missedKeys []string

	lookupNow := m.now()
	m.mu.Lock()
	epoch := m.dropEpoch
	for i, t := range targets {
		key := PointerKey(t.CollectionID, t.IndexID, t.VChannel)
		if entry, ok := m.pointers[key]; ok && lookupNow.Before(entry.expiresAt) {
			results[i].Pointer = proto.CloneOf(entry.ptr)
			continue
		}
		missedIdx = append(missedIdx, i)
		missedKeys = append(missedKeys, key)
	}
	m.mu.Unlock()

	if len(missedKeys) == 0 {
		return results
	}

	values, found, err := m.meta.MultiLoad(ctx, missedKeys)
	if err == nil && (len(values) != len(missedKeys) || len(found) != len(missedKeys)) {
		err = errors.Newf("meta store returned %d values and %d flags for %d keys", len(values), len(found), len(missedKeys))
	}

	var decoded []*pkindexpb.ManifestPointer
	if err == nil {
		decoded = make([]*pkindexpb.ManifestPointer, len(missedKeys))
	}
	for j, key := range missedKeys {
		r := &results[missedIdx[j]]
		switch {
		case err != nil:
			r.Err = pkindex.MarkRemote(err, "load manifest pointer %s", key)
		case found[j]:
			ptr, decErr := decodePointer(key, values[j])
			if decErr != nil {
				r.Err = decErr
			} else {
				decoded[j] = ptr
				r.Pointer = proto.CloneOf(ptr)
			}
		}
	}

	if err == nil {
		refillNow := m.now()
		m.mu.Lock()
		if m.dropEpoch == epoch {
			for j, key := range missedKeys {
				cur, hasCur := m.pointers[key]
				ptr := decoded[j]
				if ptr == nil {
					if hasCur && !found[j] && !lookupNow.Before(cur.expiresAt) {
						delete(m.pointers, key)
						m.dropEpoch++
					}
					continue
				}
				if !hasCur ||
					ptr.GetVersion() > cur.ptr.GetVersion() ||
					(ptr.GetVersion() == cur.ptr.GetVersion() && ptr.GetMaxReclaimedSstId() > cur.ptr.GetMaxReclaimedSstId()) ||
					(ptr.GetVersion() == cur.ptr.GetVersion() && ptr.GetMaxReclaimedSstId() == cur.ptr.GetMaxReclaimedSstId() && !lookupNow.Before(cur.expiresAt)) {
					m.pointers[key] = cachedPointer{ptr: ptr, expiresAt: pointerExpiry(refillNow)}
				}
			}
		}
		m.mu.Unlock()
	}
	return results
}

// DropIndex removes the manifest pointers of the index indexID of a
// collection, one vchannel at a time under the lock of the vchannel, forgets
// their cache, and notifies the observer to drop its summaries. A missing
// pointer is not an error, so a retry after a partial failure is safe. A late
// flush can write a pointer again; the next GC round removes it.
func (m *Manager) DropIndex(ctx context.Context, collectionID, indexID int64, vchannels []string) error {
	for _, vchannel := range vchannels {
		target := Target{CollectionID: collectionID, IndexID: indexID, VChannel: vchannel}
		if err := m.dropPointer(ctx, target); err != nil {
			return err
		}
	}
	return nil
}

func (m *Manager) dropPointer(ctx context.Context, target Target) error {
	key := PointerKey(target.CollectionID, target.IndexID, target.VChannel)
	m.locks.Lock(key)
	defer m.locks.Unlock(key)
	// Forget the cache also when the remove fails: the remove may have
	// taken effect.
	defer m.forget(key)
	if err := m.meta.Remove(ctx, []string{key}); err != nil {
		return pkindex.MarkRemote(err, "remove manifest pointer %s", key)
	}
	if m.observer != nil {
		m.observer.ManifestDropped(ctx, target)
	}
	return nil
}

// commit applies one edit to the current version of a vchannel. apply returns
// the new version, or nil when the edit does not change the manifest. When the
// edit changes the manifest, commit writes the new body under a unique key, then
// writes the pointer on the predicate that the stored pointer is still the
// one it loaded, or does not exist for the first version. The same write also
// requires preds; it does not write their keys. apply also gets the reclaimed
// SST ID of the loaded pointer, and the new pointer keeps that value.
// When apply rejects the edit as stale, commit forgets the cached manifest,
// so the next load reads the pointer and the body from the stores.
func (m *Manager) commit(ctx context.Context, collectionID, indexID int64, vchannel string, preds []predicates.Predicate,
	apply func(cur *pkindexpb.Manifest, maxReclaimed int64) (*pkindexpb.Manifest, error),
) (*pkindexpb.Manifest, error) {
	key := PointerKey(collectionID, indexID, vchannel)
	m.locks.Lock(key)
	defer m.locks.Unlock(key)
	return m.commitLocked(ctx, collectionID, indexID, vchannel, preds, apply)
}

// commitLocked requires the vchannel lock through cache, body and pointer updates.
func (m *Manager) commitLocked(ctx context.Context, collectionID, indexID int64, vchannel string, preds []predicates.Predicate,
	apply func(cur *pkindexpb.Manifest, maxReclaimed int64) (*pkindexpb.Manifest, error),
) (*pkindexpb.Manifest, error) {
	key := PointerKey(collectionID, indexID, vchannel)
	cur, err := m.load(ctx, key)
	if err != nil {
		return nil, err
	}
	var curManifest *pkindexpb.Manifest
	var maxReclaimed int64
	if cur != nil {
		curManifest = cur.pb
		maxReclaimed = cur.maxReclaimed
	}
	next, err := apply(curManifest, maxReclaimed)
	if err != nil {
		if errors.Is(err, ErrStaleEdit) {
			m.forget(key)
		}
		return nil, err
	}
	if next == nil {
		// A previous pointer write may have succeeded but returned a timeout,
		// skipping the observer. The retry must publish the recovered version
		// to the Inspector too; repeated versions are deduplicated there.
		if m.observer != nil && curManifest != nil {
			m.observer.ManifestChanged(ctx, curManifest)
		}
		return curManifest, nil
	}

	bodyKey := pkindex.ManifestBodyKey(pkindex.ManifestDir(m.rootPath, collectionID, indexID, vchannel), next.GetVersion(), uuid.NewString())
	body, err := marshal.Marshal(next)
	if err != nil {
		return nil, errors.Wrapf(err, "marshal manifest of %s", vchannel)
	}
	if err := m.store.Write(ctx, bodyKey, body); err != nil {
		return nil, pkindex.MarkRemote(err, "write manifest body %s", bodyKey)
	}
	ptrProto := &pkindexpb.ManifestPointer{Version: next.GetVersion(), BodyKey: bodyKey, MaxReclaimedSstId: maxReclaimed}
	ptrBytes, err := marshal.Marshal(ptrProto)
	if err != nil {
		return nil, errors.Wrapf(err, "marshal manifest pointer of %s", vchannel)
	}
	ptr := string(ptrBytes)

	pointerPred := predicates.KeyNotExist(key)
	if cur != nil {
		pointerPred = predicates.ValueEqual(key, cur.pointer)
	}
	if err := m.meta.Save(ctx, map[string]string{key: ptr}, append([]predicates.Predicate{pointerPred}, preds...)...); err != nil {
		// The write may have taken effect. The next commit loads the stored
		// pointer, and a retry of an applied edit returns its version.
		m.forget(key)
		return nil, pkindex.MarkRemote(err, "write manifest pointer %s version %d", key, next.GetVersion())
	}
	m.remember(key, &vchannelManifest{pb: next, pointer: ptr, ptr: ptrProto, maxReclaimed: maxReclaimed})
	if m.observer != nil {
		m.observer.ManifestChanged(ctx, next)
	}
	return next, nil
}

// Observer is told of every manifest the manager commits and, by the GC, of
// every current manifest it reads. The manifest is shared; do not change it.
//
// The manager may call ManifestChanged while it holds the lock of that
// vchannel. The observer must return quickly and must not call the Manager
// from inside the callback: a call to Current, CommitFlush or CommitCompaction
// for the same vchannel would deadlock.
//
// Calls can be concurrent. They can repeat for an unchanged manifest (the GC
// reports every round). They can carry an older version than one already
// reported (the GC reads the pointer outside the lock of the manager). The
// observer must keep the highest version per vchannel and ignore older ones.
type Observer interface {
	ManifestChanged(ctx context.Context, m *pkindexpb.Manifest)
	ManifestDropped(ctx context.Context, target Target)
}

// SetObserver sets the observer of committed manifests. Call it before
// anything commits.
func (m *Manager) SetObserver(o Observer) { m.observer = o }

// Current returns the current manifest of t, or nil when t has none. The
// manifest is shared with the cache; the caller must not change it. An
// observedVersion newer than the cached version forces a reload: otherwise
// GC can keep reporting a new version while compaction plans on an old one
// forever, with no write to invalidate it. Zero allows any cached version.
// A busy vchannel returns ErrUnavailable so the serial inspector can move on.
func (m *Manager) Current(ctx context.Context, t Target, observedVersion int64) (*pkindexpb.Manifest, error) {
	key := PointerKey(t.CollectionID, t.IndexID, t.VChannel)
	if !m.locks.TryLock(key) {
		return nil, errors.Mark(merr.WrapErrServiceUnavailableMsg("manifest %s is busy", key), pkindex.ErrUnavailable)
	}
	defer m.locks.Unlock(key)
	m.mu.Lock()
	cur := m.manifests[key]
	cachedPtr, hasPtr := m.pointers[key]
	if (cur != nil && cur.pb.GetVersion() < observedVersion) ||
		(hasPtr && cachedPtr.ptr.GetVersion() < observedVersion) {
		delete(m.manifests, key)
		delete(m.pointers, key)
		m.dropEpoch++
	}
	m.mu.Unlock()
	cur, err := m.load(ctx, key)
	if err != nil || cur == nil {
		return nil, err
	}
	return cur.pb, nil
}

// load returns the cached manifest of the pointer key, or reads it from the
// stores. It returns nil when the vchannel has no manifest.
func (m *Manager) load(ctx context.Context, key string) (*vchannelManifest, error) {
	m.mu.Lock()
	cur := m.manifests[key]
	m.mu.Unlock()
	if cur != nil {
		return cur, nil
	}
	ptr, found, err := m.meta.Load(ctx, key)
	if err != nil {
		return nil, pkindex.MarkRemote(err, "load manifest pointer %s", key)
	}
	if !found {
		m.mu.Lock()
		if _, ok := m.pointers[key]; ok {
			delete(m.pointers, key)
			m.dropEpoch++
		}
		m.mu.Unlock()
		return nil, nil
	}
	p, err := decodePointer(key, ptr)
	if err != nil {
		return nil, err
	}
	body, err := m.store.Read(ctx, p.GetBodyKey())
	if err != nil {
		return nil, pkindex.MarkRemote(err, "read manifest body %s", p.GetBodyKey())
	}
	var mf pkindexpb.Manifest
	if err := proto.Unmarshal(body, &mf); err != nil {
		return nil, errors.Mark(errors.Wrapf(err, "decode manifest body %s", p.GetBodyKey()), pkindex.ErrCorrupted)
	}
	if mf.GetVersion() != p.GetVersion() {
		return nil, errors.Mark(errors.Newf("manifest body %s has version %d, pointer has %d", p.GetBodyKey(), mf.GetVersion(), p.GetVersion()), pkindex.ErrCorrupted)
	}
	cur = &vchannelManifest{pb: &mf, pointer: ptr, ptr: p, maxReclaimed: p.GetMaxReclaimedSstId()}
	m.remember(key, cur)
	return cur, nil
}

// decodePointer decodes the stored value of the pointer key. It returns an
// error marked with pkindex.ErrCorrupted when the value does not decode or names
// no body.
func decodePointer(key, value string) (*pkindexpb.ManifestPointer, error) {
	var p pkindexpb.ManifestPointer
	if err := proto.Unmarshal([]byte(value), &p); err != nil {
		return nil, errors.Mark(errors.Wrapf(err, "decode manifest pointer %s", key), pkindex.ErrCorrupted)
	}
	if p.GetVersion() == 0 || p.GetBodyKey() == "" {
		return nil, errors.Mark(errors.Newf("manifest pointer %s has version %d and body key %q", key, p.GetVersion(), p.GetBodyKey()), pkindex.ErrCorrupted)
	}
	return &p, nil
}

func (m *Manager) remember(key string, v *vchannelManifest) {
	var expiresAt time.Time
	if v != nil && v.ptr != nil {
		expiresAt = pointerExpiry(m.now())
	}
	m.mu.Lock()
	m.manifests[key] = v
	if v != nil && v.ptr != nil {
		m.pointers[key] = cachedPointer{ptr: v.ptr, expiresAt: expiresAt}
	}
	m.mu.Unlock()
}

func (m *Manager) forget(key string) {
	m.mu.Lock()
	delete(m.manifests, key)
	delete(m.pointers, key)
	m.dropEpoch++
	m.mu.Unlock()
}

// Compaction is the edit that replaces a contiguous range of SSTs with the
// merged SSTs of one new run. The inputs must not split a run, and the L0
// tables must stay a prefix of the SST list (see ErrStaleEdit). The outputs
// may be empty when all keys of the inputs are dropped.
type Compaction struct {
	Inputs  []int64
	Outputs []*pkindexpb.SSTRef // one run: ascending key order, all with the same run id
}

// applyFlush applies a flush to cur, which is nil when the vchannel has no
// manifest; then the flush applies to an empty manifest of version 0 that
// takes the collection and vchannel from the flush and sstBasePath. It returns
// a new version when the checkpoint moves forward: the new SSTs go in front of
// the SST list, the checkpoint is raised, and the flush term becomes the last
// flush term. A flush with no SSTs only moves the
// checkpoint. When the checkpoint does not move forward and the flush term
// equals the last flush term, the flush is an applied retry and applyFlush
// returns nil; it does not look at the SSTs of the flush. It returns
// ErrCheckpointRegressed when the checkpoint does not move forward and the
// flush term differs from the last flush term, and ErrDuplicateSST when the
// checkpoint moves forward and an SST is already in cur or is listed twice in
// the flush, and ErrSSTReclaimed when the checkpoint moves forward and an SST
// ID is not above maxReclaimed, the reclaimed SST ID of the pointer. It does
// not check the flush term against the pchannel meta. It does not change cur.
func applyFlush(cur *pkindexpb.Manifest, req *pkindexpb.CommitFlushRequest, sstBasePath string, maxReclaimed int64) (*pkindexpb.Manifest, error) {
	base := cur
	if base == nil {
		base = &pkindexpb.Manifest{
			CollectionId: req.GetCollectionId(),
			IndexId:      req.GetIndexId(),
			Vchannel:     req.GetVchannel(),
			SstBasePath:  sstBasePath,
		}
	}
	if req.GetCheckpointTimeTick() <= base.GetCheckpointTimeTick() {
		if req.GetPchannelTerm() != base.GetLastFlushTerm() {
			return nil, errors.Wrapf(ErrCheckpointRegressed, "vchannel %s: manifest %d at term %d, flush %d at term %d",
				base.GetVchannel(), base.GetCheckpointTimeTick(), base.GetLastFlushTerm(), req.GetCheckpointTimeTick(), req.GetPchannelTerm())
		}
		return nil, nil
	}
	present := idSet(base.GetSsts())
	if req.GetResetTimeTick() > 0 {
		// the new SSTs replace the list, so only a repeat inside the flush
		// is a duplicate
		present = nil
	}
	if err := checkNewSSTs(base.GetVchannel(), present, req.GetAddSsts()); err != nil {
		return nil, err
	}
	if err := checkReclaimedSSTs(base.GetVchannel(), req.GetAddSsts(), maxReclaimed); err != nil {
		return nil, err
	}
	next := nextVersion(base)
	next.LastFlushTerm = req.GetPchannelTerm()
	next.CheckpointTimeTick = req.GetCheckpointTimeTick()
	added := cloneSSTs(req.GetAddSsts())
	for _, s := range added {
		s.SortedRunId = 0 // a flush always creates L0 tables
	}
	if req.GetResetTimeTick() > 0 {
		next.Ssts = added
	} else {
		next.Ssts = append(added, next.GetSsts()...)
	}
	return next, nil
}

// applyCompaction applies a compaction to cur. When the inputs are a non-empty
// contiguous range of the SST list of cur, in the same order, and they do not
// split a run, and the outputs are empty or one new run, and the L0 tables
// stay a prefix of the list, it returns a new version, in which the outputs
// replace the inputs at the position of the inputs; the checkpoint and the
// last flush term do not change. When the inputs are not empty, no input is in
// the SST list of cur and all outputs are in it, the compaction is an applied
// retry and applyCompaction returns nil. It returns ErrNoManifest when cur is
// nil, ErrStaleEdit in all other cases where the inputs or the outputs break
// one of these rules, and ErrDuplicateSST when an output ID is already in the
// SST list of cur or is listed twice in the outputs. It does not change cur.
func applyCompaction(cur *pkindexpb.Manifest, c Compaction) (*pkindexpb.Manifest, error) {
	if cur == nil {
		return nil, ErrNoManifest
	}
	list := cur.GetSsts()
	if isAppliedCompaction(idSet(list), c) {
		return nil, nil
	}
	start := -1
	for i, s := range list {
		if len(c.Inputs) > 0 && s.GetId() == c.Inputs[0] {
			start = i
			break
		}
	}
	if len(c.Inputs) == 0 || start < 0 || start+len(c.Inputs) > len(list) {
		return nil, errors.Wrapf(ErrStaleEdit, "vchannel %s: inputs %v", cur.GetVchannel(), c.Inputs)
	}
	for i, id := range c.Inputs {
		if list[start+i].GetId() != id {
			return nil, errors.Wrapf(ErrStaleEdit, "vchannel %s: inputs %v", cur.GetVchannel(), c.Inputs)
		}
	}
	if err := checkNewSSTs(cur.GetVchannel(), idSet(list), c.Outputs); err != nil {
		return nil, err
	}
	if err := checkRunEdit(cur.GetVchannel(), list, start, len(c.Inputs), c.Outputs); err != nil {
		return nil, err
	}
	next := nextVersion(cur)
	merged := make([]*pkindexpb.SSTRef, 0, len(list)-len(c.Inputs)+len(c.Outputs))
	merged = append(merged, next.GetSsts()[:start]...)
	merged = append(merged, cloneSSTs(c.Outputs)...)
	merged = append(merged, next.GetSsts()[start+len(c.Inputs):]...)
	next.Ssts = merged
	if err := checkL0Prefix(cur.GetVchannel(), merged); err != nil {
		return nil, err
	}
	return next, nil
}

// isAppliedCompaction reports whether the inputs of c are not empty, no input is
// in present, and all outputs of c are in present.
// With no outputs (all tombstones dropped), missing inputs cannot distinguish
// this task's committed removal from another concurrent or active/standby task
// replacing the same inputs. Convergence relies on the Inspector reevaluating
// the current manifest after the task ends.
func isAppliedCompaction(present map[int64]struct{}, c Compaction) bool {
	if len(c.Inputs) == 0 {
		return false
	}
	for _, id := range c.Inputs {
		if _, ok := present[id]; ok {
			return false
		}
	}
	for _, s := range c.Outputs {
		if _, ok := present[s.GetId()]; !ok {
			return false
		}
	}
	return true
}

// checkNewSSTs returns ErrDuplicateSST when an SST of add is in present or is
// listed twice in add.
func checkNewSSTs(vchannel string, present map[int64]struct{}, add []*pkindexpb.SSTRef) error {
	seen := make(map[int64]struct{}, len(add))
	for _, s := range add {
		id := s.GetId()
		if _, ok := present[id]; ok {
			return errors.Wrapf(ErrDuplicateSST, "vchannel %s: sst %d", vchannel, id)
		}
		if _, ok := seen[id]; ok {
			return errors.Wrapf(ErrDuplicateSST, "vchannel %s: sst %d is listed twice", vchannel, id)
		}
		seen[id] = struct{}{}
	}
	return nil
}

func nextVersion(cur *pkindexpb.Manifest) *pkindexpb.Manifest {
	next := proto.Clone(cur).(*pkindexpb.Manifest)
	next.Version = cur.GetVersion() + 1
	return next
}

func cloneSSTs(in []*pkindexpb.SSTRef) []*pkindexpb.SSTRef {
	out := make([]*pkindexpb.SSTRef, 0, len(in))
	for _, s := range in {
		out = append(out, proto.Clone(s).(*pkindexpb.SSTRef))
	}
	return out
}

func idSet(list []*pkindexpb.SSTRef) map[int64]struct{} {
	set := make(map[int64]struct{}, len(list))
	for _, s := range list {
		set[s.GetId()] = struct{}{}
	}
	return set
}

// applyInstallBase creates Version=1 of the vchannel manifest from a backfill
// base run, or returns nil for an idempotent retry (matching Version=1 or a
// newer version whose checkpoint has already reached CheckpointTimeTick).
func applyInstallBase(cur *pkindexpb.Manifest, req BaseManifestInstall, sstBasePath string, maxReclaimed int64) (*pkindexpb.Manifest, error) {
	if cur != nil {
		if cur.GetVersion() == 1 &&
			cur.GetLastFlushTerm() == 0 &&
			cur.GetCheckpointTimeTick() == req.CheckpointTimeTick &&
			sstListEqual(cur.GetSsts(), req.SSTs) {
			return nil, nil
		}
		if cur.GetVersion() > 1 && cur.GetCheckpointTimeTick() >= req.CheckpointTimeTick {
			return nil, nil
		}
		return nil, errors.Wrapf(ErrStaleEdit,
			"vchannel %s: cannot install base at checkpoint %d over manifest version %d (term %d, checkpoint %d)",
			req.VChannel, req.CheckpointTimeTick, cur.GetVersion(), cur.GetLastFlushTerm(), cur.GetCheckpointTimeTick())
	}
	if err := checkReclaimedSSTs(req.VChannel, req.SSTs, maxReclaimed); err != nil {
		return nil, err
	}
	return &pkindexpb.Manifest{
		Version:            1,
		CollectionId:       req.CollectionID,
		IndexId:            req.IndexID,
		Vchannel:           req.VChannel,
		SstBasePath:        sstBasePath,
		LastFlushTerm:      0,
		CheckpointTimeTick: req.CheckpointTimeTick,
		Ssts:               cloneSSTs(req.SSTs),
	}, nil
}

func validateBaseSSTs(vchannel string, ssts []*pkindexpb.SSTRef) error {
	for i, s := range ssts {
		if s == nil {
			return errors.Wrapf(ErrStaleEdit, "vchannel %s: base sst at index %d is nil", vchannel, i)
		}
	}
	if err := checkNewSSTs(vchannel, nil, ssts); err != nil {
		return err
	}
	for i, s := range ssts {
		if s.GetSortedRunId() != 1 {
			return errors.Wrapf(ErrStaleEdit, "vchannel %s: base sst %d has sorted run %d, want 1", vchannel, s.GetId(), s.GetSortedRunId())
		}
		if bytes.Compare(s.GetMinKey(), s.GetMaxKey()) > 0 {
			return errors.Wrapf(ErrStaleEdit, "vchannel %s: base sst %d has min key above its max key", vchannel, s.GetId())
		}
		if i > 0 && bytes.Compare(s.GetMinKey(), ssts[i-1].GetMaxKey()) <= 0 {
			return errors.Wrapf(ErrStaleEdit, "vchannel %s: base ssts %d and %d overlap or are out of order", vchannel, ssts[i-1].GetId(), s.GetId())
		}
	}
	return nil
}

func sstListEqual(a, b []*pkindexpb.SSTRef) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !proto.Equal(a[i], b[i]) {
			return false
		}
	}
	return true
}

// checkRunEdit returns ErrStaleEdit when the inputs list[start:start+n] split
// a run, or when the outputs do not form one new run: every output must carry
// the same run id, which is not 0 and not in list, each output must have a min
// key not above its max key, and the key ranges of the outputs must be in
// ascending order without overlap. Empty outputs are valid (all keys of the
// inputs are dropped): only the checks on the inputs apply.
func checkRunEdit(vchannel string, list []*pkindexpb.SSTRef, start, n int, outputs []*pkindexpb.SSTRef) error {
	stale := func(format string, args ...any) error {
		return errors.Wrapf(ErrStaleEdit, "vchannel %s: "+format, append([]any{vchannel}, args...)...)
	}
	if first := list[start]; first.GetSortedRunId() != 0 && start > 0 && list[start-1].GetSortedRunId() == first.GetSortedRunId() {
		return stale("input %d splits run %d", first.GetId(), first.GetSortedRunId())
	}
	end := start + n
	if last := list[end-1]; last.GetSortedRunId() != 0 && end < len(list) && list[end].GetSortedRunId() == last.GetSortedRunId() {
		return stale("input %d splits run %d", last.GetId(), last.GetSortedRunId())
	}
	if len(outputs) == 0 {
		return nil
	}
	sortedRunID := outputs[0].GetSortedRunId()
	if sortedRunID == 0 {
		return stale("outputs have no run id")
	}
	for _, s := range list {
		if s.GetSortedRunId() == sortedRunID {
			return stale("run %d is already in the manifest", sortedRunID)
		}
	}
	for i, o := range outputs {
		if o.GetSortedRunId() != sortedRunID {
			return stale("output %d has run %d, the first output has run %d", o.GetId(), o.GetSortedRunId(), sortedRunID)
		}
		if bytes.Compare(o.GetMinKey(), o.GetMaxKey()) > 0 {
			return stale("output %d has min key above its max key", o.GetId())
		}
		if i > 0 && bytes.Compare(o.GetMinKey(), outputs[i-1].GetMaxKey()) <= 0 {
			return stale("outputs %d and %d overlap or are out of order", outputs[i-1].GetId(), o.GetId())
		}
	}
	return nil
}

// checkL0Prefix returns ErrStaleEdit when an L0 table (run id 0) follows a
// run table in list: the L0 tables must be a prefix of the list.
func checkL0Prefix(vchannel string, list []*pkindexpb.SSTRef) error {
	seenRun := false
	for _, s := range list {
		if s.GetSortedRunId() != 0 {
			seenRun = true
		} else if seenRun {
			return errors.Wrapf(ErrStaleEdit, "vchannel %s: L0 table %d is behind a run", vchannel, s.GetId())
		}
	}
	return nil
}

// checkReclaimedSSTs rejects new references to objects that GC may have deleted.
// Applied retries bypass this check because they add no reference.
func checkReclaimedSSTs(vchannel string, tables []*pkindexpb.SSTRef, maxReclaimed int64) error {
	for _, table := range tables {
		if table.GetId() <= maxReclaimed {
			return errors.Wrapf(ErrSSTReclaimed, "vchannel %s: sst %d, reclaimed sst ID %d", vchannel, table.GetId(), maxReclaimed)
		}
	}
	return nil
}
