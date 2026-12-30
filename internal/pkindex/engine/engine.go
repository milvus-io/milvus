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

package engine

import (
	"context"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble"

	"github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/sst"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
)

const (
	generationDirPrefix = "gen-"
	stagedDirPrefix     = "staged-"
	// retiredDirPrefix names a generation directory that is being deleted. The
	// rename to it is what makes a retirement durable: Open deletes these and
	// never reopens them.
	retiredDirPrefix = "retired-"
	// stagedListName marks a staging directory as complete and records the
	// order its tables were produced in.
	stagedListName = "STAGED"
)

// Conditions that are bugs in the calling code rather than signals to act on.
// They are unexported because nothing outside should branch on them, and they
// carry no pkindex error category so that no boundary reports them as retriable or as
// damaged data.
var (
	errNoSharedResources      = errors.New("pkindex engine opened without shared resources")
	errNoAllocID              = errors.New("pkindex engine opened without an ID allocator")
	errReservedTombstoneValue = errors.New("pkindex value is the reserved tombstone encoding")
	errDuplicateRetire        = errors.New("pkindex generation is listed twice in retire")
	errDuplicateTable         = errors.New("pkindex table ID is listed twice in the committed set")
	errRetireOutOfOrder       = errors.New("pkindex retire must name the oldest frozen generations")
)

// errClosed is ErrClosed in the form the methods return: a closed engine is
// something a retry against a reopened engine can clear, so it also carries
// the unavailable category for the boundary translation.
var errClosed = errors.Mark(ErrClosed, pkindex.ErrUnavailable)

var (
	_ RW        = (*Engine)(nil)
	_ Lifecycle = (*Engine)(nil)
)

// SharedResources are the node-level pebble resources every engine instance on
// the node attaches to:
//   - blockCache serves read-only committed SST readers exclusively, so
//     generation memtable reservations (pebble's Cache.Reserve) can never
//     evict committed Bloom filter or index blocks;
//   - generation.cache and generation.tableCache serve active/frozen
//     generation Pebble DBs (absorbing memtable reservations, transient L0
//     blocks, and open L0 file handles).
type SharedResources struct {
	blockCache *pebble.Cache
	generation struct {
		cache      *pebble.Cache
		tableCache *pebble.TableCache
	}
}

// DefaultMaxOpenFiles is the table cache size used when SharedConfig leaves
// MaxOpenFiles at zero.
const DefaultMaxOpenFiles = 4096

// DefaultCacheBytes is the block cache budget used when SharedConfig leaves
// CacheBytes at zero. It is pebble's own default; a zero-byte pebble cache
// retains nothing, so every lookup would fault the index and the filter in.
const DefaultCacheBytes = 8 << 20

// minGenerationCacheBytes is the floor for generation.cache so even small-RAM
// nodes have headroom for multiple active vchannels' Pebble memtable
// reservations (each full 32 MiB memtable plus its recycled arena reserves
// 64 MiB) without evicting active/frozen L0 filter and index blocks.
// pebble.NewCache allocates lazily, so a higher budget uses no memory until
// L0 blocks are actually cached.
const minGenerationCacheBytes int64 = 512 << 20

// SharedConfig sizes the node-level caches. A zero field takes its default.
type SharedConfig struct {
	// CacheBytes is the block cache budget in bytes, shared by all engines on
	// the node. Zero means DefaultCacheBytes.
	CacheBytes int64
	// MaxOpenFiles is the number of sstables the table cache keeps open for the
	// generations of all engines on the node. Zero means DefaultMaxOpenFiles.
	// Readers of committed tables do not go through the table cache.
	MaxOpenFiles int
	// TableCacheShards is the number of table cache shards; each shard holds
	// MaxOpenFiles/TableCacheShards files under its own lock. Zero means
	// runtime.GOMAXPROCS(0), the pebble default.
	TableCacheShards int
}

// cacheBytes applies the default to the block cache budget.
func (cfg SharedConfig) cacheBytes() int64 {
	if cfg.CacheBytes <= 0 {
		return DefaultCacheBytes
	}
	return cfg.CacheBytes
}

// tableCacheSize applies the defaults to the table cache settings.
func (cfg SharedConfig) tableCacheSize() (maxOpenFiles, shards int) {
	maxOpenFiles = cfg.MaxOpenFiles
	if maxOpenFiles <= 0 {
		maxOpenFiles = DefaultMaxOpenFiles
	}
	shards = cfg.TableCacheShards
	if shards <= 0 {
		shards = runtime.GOMAXPROCS(0)
	}
	// every shard needs room for at least one file
	if shards > maxOpenFiles {
		shards = maxOpenFiles
	}
	return maxOpenFiles, shards
}

// generationCacheBytes returns the lazy cache budget for active/frozen
// generation Pebble DBs: max(blockCache, minGenerationCacheBytes).
func (cfg SharedConfig) generationCacheBytes() int64 {
	if b := cfg.cacheBytes(); b > minGenerationCacheBytes {
		return b
	}
	return minGenerationCacheBytes
}

// NewSharedResources creates the node-level caches.
func NewSharedResources(cfg SharedConfig) *SharedResources {
	maxOpenFiles, shards := cfg.tableCacheSize()
	blockCache := pebble.NewCache(cfg.cacheBytes())
	genCache := pebble.NewCache(cfg.generationCacheBytes())
	res := &SharedResources{
		blockCache: blockCache,
	}
	res.generation.cache = genCache
	res.generation.tableCache = pebble.NewTableCache(genCache, shards, maxOpenFiles)
	return res
}

// Release drops the references held by SharedResources; call it after every
// engine using it is closed.
func (s *SharedResources) Release() {
	s.generation.tableCache.Unref()
	s.generation.cache.Unref()
	s.blockCache.Unref()
}

// CacheStats returns a point-in-time snapshot of the node-level committed SST
// block cache's size and hit/miss counters.
func (s *SharedResources) CacheStats() CacheStats {
	if s == nil || s.blockCache == nil {
		return CacheStats{}
	}
	m := s.blockCache.Metrics()
	return CacheStats{
		Bytes:  m.Size,
		Count:  m.Count,
		Hits:   m.Hits,
		Misses: m.Misses,
	}
}

// Config configures one engine instance.
type Config struct {
	// Dir is the engine's private data directory.
	Dir string
	// VChannel is the owning vchannel, for logging only.
	VChannel string
	// Shared are the node-level caches; required.
	Shared *SharedResources
	// AllocID hands out Milvus global IDs for the tables a flush produces;
	// required. On a streaming node this is the node's ID allocator, which
	// draws batches from the coordinator.
	AllocID func(ctx context.Context) (int64, error)
	// MemTableSize caps one memtable's size in bytes; 0 keeps pebble's
	// default. Transitional: a node-level write budget on SharedResources
	// replaces it once generations stop being pebble DBs.
	MemTableSize uint64
}

// installedTable is one open table of the committed set.
//
// TODO: every committed table keeps its file open, outside the table cache,
// so the number of open files grows with the number of committed tables. If
// that becomes a limit before merging keeps the count small, bound these
// readers with an LRU. A reopened reader gets a new cache ID, so an evicted
// table loses its cached index and filter, and the first lookups after the
// reopen read them from disk again.
type installedTable struct {
	info   sst.Info
	reader *sst.Reader
}

// Engine is one per-vchannel pkindex engine, implementing both RW and
// Lifecycle over one set of state. All methods are safe for concurrent use.
type Engine struct {
	cfg    Config
	logger *mlog.Logger

	// cycleMu serializes the structural operations (RotateGeneration,
	// StageFrozen, InstallCommitted, DropFrozen, Reset, Close). They do their disk
	// IO holding only cycleMu, which MultiGet and Write never take, and hold mu
	// or commitMu just long enough to swap pointers.
	// Lock order: cycleMu, mu, commitMu.
	cycleMu sync.Mutex

	// mu guards the generations and closed. They are written holding both
	// cycleMu and mu.Lock, so either lock suffices to read them. MultiGet and
	// Write hold RLock for their whole call, so once a structural operation
	// has taken Lock to unlink a generation, no reader can still be using it.
	mu     sync.RWMutex
	active *generation
	frozen []*generation // newest first
	closed bool

	// commitMu guards the committed set, separately from mu so that installing
	// tables alone does not block writes. InstallCommitted takes both, which is
	// what makes swapping the set and retiring generations one step to a reader
	// holding them both.
	commitMu       sync.RWMutex
	committed      []installedTable
	committedRuns  [][]installedTable
	committedBytes uint64
}

// Open opens (or creates) the engine under cfg.Dir. Every generation left on
// disk is reopened: the newest becomes active, the rest are restored as
// frozen, so a cycle interrupted by a crash can be resumed rather than leaking
// its directory.
func Open(ctx context.Context, cfg Config) (*Engine, error) {
	if cfg.Shared == nil {
		return nil, errNoSharedResources
	}
	if cfg.AllocID == nil {
		return nil, errNoAllocID
	}
	if err := os.MkdirAll(cfg.Dir, 0o755); err != nil {
		return nil, pkindex.MarkIO(err, "create engine dir %s", cfg.Dir)
	}
	e := &Engine{
		cfg:    cfg,
		logger: mlog.With(mlog.FieldModule("pkindex"), mlog.FieldVChannel(cfg.VChannel)),
	}
	// a retirement whose deletion did not finish; its staging becomes an
	// orphan once the generation is gone, and removeOrphanStaging takes it
	e.removeRetired(ctx)
	found, err := existingGenerations(cfg.Dir)
	if err != nil {
		return nil, err
	}
	gens := found
	if len(gens) == 0 {
		gens = []Generation{1}
	}
	// descending: the newest generation is the active one
	sort.Slice(gens, func(i, j int) bool { return gens[i] > gens[j] })
	opened := make([]*generation, 0, len(gens))
	for _, gen := range gens {
		g, err := openGeneration(e.cfg, gen)
		if err != nil {
			for _, o := range opened {
				o.db.Close()
			}
			return nil, err
		}
		opened = append(opened, g)
	}
	e.active, e.frozen = opened[0], opened[1:]
	if err := e.removeOrphanStaging(found); err != nil {
		for _, g := range opened {
			g.db.Close()
		}
		return nil, err
	}
	e.logger.Info(ctx, "pkindex engine opened",
		mlog.String("dir", cfg.Dir),
		mlog.Int64("activeGen", int64(e.active.gen)),
		mlog.Int("frozenGenerations", len(e.frozen)))
	return e, nil
}

func existingGenerations(dir string) ([]Generation, error) {
	gens, err := dirsWithPrefix(dir, generationDirPrefix)
	if err != nil {
		return nil, err
	}
	return gens, nil
}

func dirsWithPrefix(dir, prefix string) ([]Generation, error) {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return nil, pkindex.MarkIO(err, "list engine dir %s", dir)
	}
	gens := make([]Generation, 0, len(ents))
	for _, ent := range ents {
		if !ent.IsDir() || !strings.HasPrefix(ent.Name(), prefix) {
			continue
		}
		n, err := strconv.ParseInt(strings.TrimPrefix(ent.Name(), prefix), 10, 64)
		if err != nil {
			continue
		}
		gens = append(gens, Generation(n))
	}
	return gens, nil
}

// removeRetired deletes the directories of generations whose retirement was
// interrupted after the rename. They are never reopened either way, so a
// failure here is only logged and the next Open tries again.
func (e *Engine) removeRetired(ctx context.Context) {
	retired, err := dirsWithPrefix(e.cfg.Dir, retiredDirPrefix)
	if err != nil {
		e.logger.Warn(ctx, "pkindex failed to list retired generations", mlog.Err(err))
		return
	}
	for _, gen := range retired {
		if err := os.RemoveAll(retiredDir(e.cfg.Dir, gen)); err != nil {
			e.logger.Warn(ctx, "pkindex failed to remove retired generation",
				mlog.Int64("gen", int64(gen)), mlog.Err(err))
		}
	}
}

// removeOrphanStaging deletes staging left by a generation that no longer
// exists. Its tables were either committed, in which case the manifest names
// the uploaded copies, or never committed, in which case nothing refers to
// them.
func (e *Engine) removeOrphanStaging(live []Generation) error {
	staged, err := dirsWithPrefix(e.cfg.Dir, stagedDirPrefix)
	if err != nil {
		return err
	}
	alive := make(map[Generation]struct{}, len(live))
	for _, gen := range live {
		alive[gen] = struct{}{}
	}
	for _, gen := range staged {
		if _, ok := alive[gen]; ok {
			continue
		}
		dir := stagedDir(e.cfg.Dir, gen)
		if err := os.RemoveAll(dir); err != nil {
			return pkindex.MarkIO(err, "remove orphan staged tables %s", dir)
		}
	}
	return nil
}

func (e *Engine) Stats() Stats {
	e.mu.RLock()
	defer e.mu.RUnlock()
	s := Stats{}
	if !e.closed {
		s.ActiveBytes = e.active.written()
		s.ActiveL0Files = e.active.l0FileCount()
		s.ActiveL0Bytes = e.active.l0ByteCount()
		s.FrozenGenerations = len(e.frozen)
		for _, g := range e.frozen {
			s.FrozenL0Bytes += g.l0ByteCount()
			s.StagedBytes += g.stagedByteCount()
		}
	}
	e.commitMu.RLock()
	s.CommittedTables = len(e.committed)
	s.CommittedRuns = len(e.committedRuns)
	s.CommittedBytes = e.committedBytes
	e.commitMu.RUnlock()
	return s
}

func (e *Engine) Close() error {
	e.cycleMu.Lock()
	defer e.cycleMu.Unlock()
	if e.closed {
		return nil
	}
	// once Lock is granted every in-flight MultiGet and Write has returned, and
	// later ones see closed, so the handles can be released outside mu
	e.mu.Lock()
	e.closed = true
	e.mu.Unlock()
	dbErr := e.active.db.Close()
	for _, g := range e.frozen {
		if cerr := g.db.Close(); cerr != nil && dbErr == nil {
			dbErr = cerr
		}
	}
	e.commitMu.Lock()
	old := e.committed
	e.committed = nil
	e.committedRuns = nil
	e.committedBytes = 0
	e.commitMu.Unlock()
	var readerErr error
	for _, cr := range old {
		if cerr := cr.reader.Close(); cerr != nil && readerErr == nil {
			readerErr = cerr
		}
	}
	if dbErr != nil {
		return sst.MarkPebbleErr(errors.Wrapf(dbErr, "close engine %s", e.cfg.Dir))
	}
	if readerErr != nil {
		return errors.Wrapf(readerErr, "close engine %s", e.cfg.Dir)
	}
	return nil
}

func (e *Engine) Destroy() error {
	if err := e.Close(); err != nil {
		return err
	}
	if err := os.RemoveAll(e.cfg.Dir); err != nil {
		return pkindex.MarkIO(err, "remove engine dir %s", e.cfg.Dir)
	}
	return nil
}
