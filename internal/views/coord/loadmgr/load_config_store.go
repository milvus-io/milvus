package loadmgr

import (
	"context"
	"sync"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/metastore/kv/queryview"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/lock"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// LoadConfigStore persists and serves the per-collection desired load state.
// It is the in-memory + ETCD-backed source of truth for "what collections
// should be loaded, and which resource group constrains each replica".
//
// LoadConfigStore does NOT know about ShardID, QueryViews, or Node topology.
//
// # Copy-On-Write semantics
//
// Snapshot returns pointers into the store's copy-on-write state for zero-copy
// efficiency in this read-heavy path. Callers MUST treat the returned
// LoadConfig / ReplicaAssignment values as read-only.
//
// Put internally clones its input, so callers may reuse or mutate their own
// copy after Put returns.
//
// All methods are safe for concurrent use.
type LoadConfigStore struct {
	// mu protects the shared in-memory state.
	mu sync.RWMutex
	// collectionLocks serializes persistence and in-memory commits per collection.
	collectionLocks *lock.KeyLock[int64]
	// referenceLocks serializes acquisition with catalog deletion independently
	// of configuration updates. Existing management acceptance holds collectionLocks
	// while creating Views, so reference acquisition must not reacquire that guard.
	// Deletion takes collectionLocks before referenceLocks, never the reverse.
	referenceLocks  *lock.KeyLock[int64]
	catalog         queryview.CollectionLoadInfoCatalog
	allocateVersion func(context.Context) (uint64, error)
	indexes         func(int64, ...int64) []*indexpb.IndexInfo
	history         map[int64]map[uint64]*LoadConfig
	references      map[loadInfoKey]int
	gcEnabled       bool
	version         uint64 // In-memory publication revision, including source-only updates.
	listeners       map[uint64]LoadConfigListener
	nextListener    uint64

	// configs keeps the live in-memory snapshot per collection.
	pins     map[int64]activePin
	configs  map[int64]*LoadConfig
	versions map[int64]uint64

	// snapshot is the lazily built immutable compatibility/management view.
	// The balancer receives per-collection publication events directly.
	snapshot *LoadConfigSnapshot

	observers []func(collectionID int64, released bool)
}

// A probe failure belongs to one immutable configuration and one cluster.
// Keep it local and discard it when the snapshot changes or the load ends.
type activePin struct {
	config     *LoadConfig
	probeError int32
}

// LoadConfigEntry captures an immutable config and its version in one read.
// Config is nil and ConfigVersion is zero when the collection is absent.
type LoadConfigEntry struct {
	Config        *LoadConfig
	ConfigVersion uint64
}

// LoadConfigStoreDependencies supplies persistence and metadata for publication.
// Indexes resolves exact selected IDs for reads as well as current IDs for
// publication. Field scopes are already explicit at this boundary.
type LoadConfigStoreDependencies struct {
	Catalog         queryview.CollectionLoadInfoCatalog
	AllocateVersion func(context.Context) (uint64, error)
	Indexes         func(int64, ...int64) []*indexpb.IndexInfo
}

// RecoverLoadConfigStore loads all immutable versions before any View can acquire
// them. GC remains disabled until the registry has rebuilt every reference.
func RecoverLoadConfigStore(ctx context.Context, deps LoadConfigStoreDependencies) (*LoadConfigStore, error) {
	s := &LoadConfigStore{
		collectionLocks: lock.NewKeyLock[int64](), referenceLocks: lock.NewKeyLock[int64](), catalog: deps.Catalog,
		allocateVersion: deps.AllocateVersion, indexes: deps.Indexes,
		pins: make(map[int64]activePin), version: 1, configs: make(map[int64]*LoadConfig), versions: make(map[int64]uint64),
		history: make(map[int64]map[uint64]*LoadConfig), references: make(map[loadInfoKey]int),
	}
	records, err := deps.Catalog.List(ctx)
	if err != nil {
		return nil, err
	}

	for _, info := range records {
		if info.GetVersion() == 0 {
			return nil, merr.WrapErrDataIntegrityMsg("invalid collection load info, collection=%d version=%d", info.GetCollectionID(), info.GetVersion())
		}
		cfg := buildFromPersisted(info)
		versions := s.history[cfg.CollectionID]
		if versions == nil {
			versions = make(map[uint64]*LoadConfig)
			s.history[cfg.CollectionID] = versions
		}
		versions[cfg.Version] = cfg
		if cfg.Version > s.versions[cfg.CollectionID] {
			s.configs[cfg.CollectionID], s.versions[cfg.CollectionID] = cfg, cfg.Version
		}
	}
	for id, cfg := range s.configs {
		if cfg.Pinned() {
			s.pins[id] = activePin{config: cfg}
		}
	}
	// Durable DDL callbacks replay after startup. Release withdraws this
	// recovered intent again, drains any newly planned Views, and only then
	// removes the retained records. Collection locking serializes a later Load.
	return s, nil
}

// Put persists and publishes an immutable snapshot. Only resource requirements
// advance the version; AutoLoad changes replace the snapshot at the same version.
// The caller holds the collection DDL guard; the local guard also serializes GC
// and release.
func (s *LoadConfigStore) Put(ctx context.Context, cfg *LoadConfig) error {
	if cfg == nil {
		return nil
	}
	s.collectionLocks.Lock(cfg.CollectionID)
	defer s.collectionLocks.Unlock(cfg.CollectionID)
	return s.putLocked(ctx, cfg)
}

func (s *LoadConfigStore) putLocked(ctx context.Context, cfg *LoadConfig) error {
	cfg, err := s.normalize(ctx, cfg)
	if err != nil {
		return err
	}
	s.mu.RLock()
	previous := s.configs[cfg.CollectionID]
	s.mu.RUnlock()
	if sameLoadRequirements(previous, cfg) {
		if previous.AutoLoad == cfg.AutoLoad && proto.Equal(previous.Pin, cfg.Pin) {
			return nil
		}
		// normalize owns cfg. Replace only scheduling metadata, preserving the
		// requirements identity held by live Views and their reference counts.
		cfg.Version = previous.Version
	} else {
		version, err := s.allocateVersion(ctx)
		if err != nil {
			return err
		}
		if version == 0 || (previous != nil && version <= previous.Version) {
			return merr.WrapErrServiceInternalMsg("non-increasing collection load version %d", version)
		}
		cfg.Version = version
	}
	if err := s.catalog.Save(ctx, cfg.toCollectionLoadConfigProto()); err != nil {
		return err
	}
	s.mu.Lock()
	versions := s.history[cfg.CollectionID]
	if versions == nil {
		versions = make(map[uint64]*LoadConfig)
		s.history[cfg.CollectionID] = versions
	}
	versions[cfg.Version] = cfg
	s.configs[cfg.CollectionID], s.versions[cfg.CollectionID] = cfg, cfg.Version
	// Notify even at the same requirements version: future planning must see
	// the new AutoLoad source. Existing readers keep their immutable snapshot.
	s.version++
	s.publishConfigLocked(cfg.CollectionID)
	s.mu.Unlock()
	s.notifyObservers(cfg.CollectionID, false)
	return nil
}

// StopPlanning withdraws desired state but retains all metadata for node cleanup.
// The durable Release callback must drain reconciliation and wait for final View
// removal before calling Remove. The durable callback repeats this after restart.
func (s *LoadConfigStore) StopPlanning(collectionID int64) {
	s.collectionLocks.Lock(collectionID)
	defer s.collectionLocks.Unlock(collectionID)
	s.mu.Lock()
	delete(s.configs, collectionID)
	delete(s.versions, collectionID)
	s.version++
	s.publishConfigLocked(collectionID)
	s.mu.Unlock()
	s.notifyObservers(collectionID, true)
}

// Remove completes Release after all View references have been returned. It is
// idempotent across a crash after deletion and before the durable callback ACK.
func (s *LoadConfigStore) Remove(ctx context.Context, collectionID int64) error {
	s.collectionLocks.Lock(collectionID)
	defer s.collectionLocks.Unlock(collectionID)
	s.referenceLocks.Lock(collectionID)
	defer s.referenceLocks.Unlock(collectionID)
	s.mu.RLock()
	active := s.configs[collectionID] != nil
	referenced := false
	for version := range s.history[collectionID] {
		if s.references[loadInfoKey{collectionID, version}] != 0 {
			referenced = true
			break
		}
	}
	s.mu.RUnlock()
	if active || referenced {
		return merr.WrapErrServiceNotReadyMsg("collection %d still owns load requirements", collectionID)
	}
	if err := s.catalog.RemoveCollection(ctx, collectionID); err != nil {
		return err
	}
	s.mu.Lock()
	delete(s.history, collectionID)
	s.mu.Unlock()
	return nil
}

// sameLoadRequirements compares canonical immutable content, not its identity.
// It makes durable callback replay idempotent without reusing version IDs after
// Release. Index selections and replica priorities participate in equality.
// AutoLoad is scheduling metadata and does not change a View's requirements.
func sameLoadRequirements(a, b *LoadConfig) bool {
	if a == nil || b == nil {
		return a == b
	}
	if a.Pinned() != b.Pinned() {
		return false
	}
	left, right := a.toCollectionLoadConfigProto(), b.toCollectionLoadConfigProto()
	left.Pin, right.Pin = nil, nil
	left.Version, right.Version = 0, 0
	left.AutoLoad, right.AutoLoad = false, false
	return proto.Equal(left, right)
}

// RegisterObserver observes future committed changes. Callbacks run under the
// collection guard so a release notification precedes any subsequent reload.
// They must only signal waiters, never perform I/O or reenter the store.
func (s *LoadConfigStore) RegisterObserver(observer func(collectionID int64, released bool)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.observers = append(s.observers, observer)
}

func (s *LoadConfigStore) notifyObservers(collectionID int64, released bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, observer := range s.observers {
		observer(collectionID, released)
	}
}

// Get reads one collection and its version without materializing a snapshot.
func (s *LoadConfigStore) Get(collectionID int64) LoadConfigEntry {
	config, version := s.GetConfigWithVersion(collectionID)
	return LoadConfigEntry{Config: config, ConfigVersion: version}
}

// Contains reports whether a collection has a live load config without
// materializing the full balancer snapshot.
func (s *LoadConfigStore) Contains(collectionID int64) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.configs[collectionID] != nil
}

// GetConfig returns the live load config for a single collection without
// materializing the full balancer snapshot. Entries are immutable after Put
// (replaced, never mutated in place), so the returned pointer can be read
// safely by the caller. Unlike Snapshot(), this read is O(1) and never
// triggers an O(N) snapshot rebuild, so it is the correct accessor for hot
// single-collection paths (e.g. the load RPC current-config check).
//
// Precondition: callers must treat the returned *LoadConfig as read-only.
func (s *LoadConfigStore) GetConfig(collectionID int64) *LoadConfig {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.configs[collectionID]
}

// GetConfigVersion returns the stable requirements identity of one live config
// without materializing the full management snapshot. It is the
// O(1) counterpart of LoadConfigSnapshot.ConfigVersion. Use GetConfigWithVersion
// when a caller needs a config and its version atomically.
func (s *LoadConfigStore) GetConfigVersion(collectionID int64) uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.versions[collectionID]
}

// Snapshot returns the current immutable load-config view. It refreshes the
// resident snapshot lazily when the live version has advanced. The returned
// maps point at the store's copy-on-write snapshots and must be treated as
// read-only.
func (s *LoadConfigStore) Snapshot() *LoadConfigSnapshot {
	s.mu.RLock()
	snapshot := s.snapshot
	if snapshot != nil && snapshot.Version() == s.version {
		s.mu.RUnlock()
		return snapshot
	}
	s.mu.RUnlock()

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.snapshot == nil || s.snapshot.Version() != s.version {
		s.publishSnapshotLocked()
	}
	return s.snapshot
}

func (s *LoadConfigStore) publishSnapshotLocked() {
	s.snapshot = NewLoadConfigSnapshotWithVersions(s.version, s.configs, s.versions)
}

// GetConfigWithVersion returns one immutable configuration and its matching version.
func (s *LoadConfigStore) GetConfigWithVersion(collectionID int64) (*LoadConfig, uint64) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.configs[collectionID], s.versions[collectionID]
}

// WithCurrentConfig serializes acceptance of a management operation with
// load/release. The callback must not mutate this store or wait for workers.
func (s *LoadConfigStore) WithCurrentConfig(cfg *LoadConfig, accept func() error) error {
	s.collectionLocks.Lock(cfg.CollectionID)
	defer s.collectionLocks.Unlock(cfg.CollectionID)
	if s.GetConfig(cfg.CollectionID) != cfg {
		return merr.WrapErrServiceUnavailableMsg("load configuration changed during management operation")
	}
	return accept()
}

// LoadConfigListener receives immutable committed configs and their durable
// requirements version. Different snapshots may share a version after an
// AutoLoad-only update; nil and version zero denote withdrawal of load intent.
// It runs under the store lock and must not re-enter the store or perform I/O.
type LoadConfigListener func(collectionID int64, config *LoadConfig, version uint64)

// RegisterLoadConfigListener installs a listener and replays state atomically
// with respect to source publications. The return value unregisters it.
func (s *LoadConfigStore) RegisterLoadConfigListener(listener LoadConfigListener) func() {
	s.mu.Lock()
	if s.listeners == nil {
		s.listeners = make(map[uint64]LoadConfigListener)
	}
	s.nextListener++
	id := s.nextListener
	s.listeners[id] = listener
	for collectionID, config := range s.configs {
		listener(collectionID, config, s.versions[collectionID])
	}
	s.mu.Unlock()
	return func() { s.mu.Lock(); delete(s.listeners, id); s.mu.Unlock() }
}

// Pins takes a snapshot proportional to the number of active pins.
func (s *LoadConfigStore) Pins() []*LoadConfig {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]*LoadConfig, 0, len(s.pins))
	for _, pin := range s.pins {
		out = append(out, pin.config)
	}
	return out
}

// RecordPinProbe ignores late completions of superseded probes.
func (s *LoadConfigStore) RecordPinProbe(cfg *LoadConfig, err error) {
	code := merr.Code(err)
	s.mu.Lock()
	defer s.mu.Unlock()
	if pin := s.pins[cfg.CollectionID]; pin.config == cfg && pin.probeError != code {
		pin.probeError = code
		s.pins[cfg.CollectionID] = pin
	}
}

func (s *LoadConfigStore) PinProbeError(cfg *LoadConfig) int32 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if pin := s.pins[cfg.CollectionID]; pin.config == cfg {
		return pin.probeError
	}
	return 0
}

// RequiresPin fences recovery of obsolete views after revocation. The
// request epoch is shared by all load versions of an uninterrupted pin.
func (s *LoadConfigStore) RequiresPin(collectionID int64, version uint64) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	cfg := s.history[collectionID][version]
	current := s.configs[collectionID]
	return cfg.Pinned() && current.Pinned() && cfg.Pin.RequestedAtUnixMs == current.Pin.RequestedAtUnixMs
}

func (s *LoadConfigStore) publishConfigLocked(collectionID int64) {
	if cfg := s.configs[collectionID]; cfg.Pinned() {
		s.pins[collectionID] = activePin{config: cfg}
	} else {
		delete(s.pins, collectionID)
	}
	for _, listener := range s.listeners {
		listener(collectionID, s.configs[collectionID], s.versions[collectionID])
	}
}
