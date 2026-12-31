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

package metacache

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/internal/util/routing"
	"github.com/milvus-io/milvus/internal/util/schemautil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/config"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/rootcoordpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/commonpbutil"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Cache is the interface for system metadata cache.
type Cache interface {
	// GetCollectionID get collection's id by name.
	GetCollectionID(ctx context.Context, database, collectionName string) (typeutil.UniqueID, error)
	// GetCollectionName get collection's name and database by id
	GetCollectionName(ctx context.Context, database string, collectionID int64) (string, error)
	// GetCollectionInfo get collection's information by name or collection id, such as Schema, and etc.
	GetCollectionInfo(ctx context.Context, database, collectionName string, collectionID int64) (*CollectionInfo, error)
	// GetPartitionID get partition's identifier of specific collection.
	GetPartitionID(ctx context.Context, database, collectionName string, partitionName string) (typeutil.UniqueID, error)
	// GetPartitionName get partition's name by id
	GetPartitionName(ctx context.Context, database, collectionName string, PartitionID int64) (string, error)
	// GetPartitions get all partitions' id of specific collection.
	GetPartitions(ctx context.Context, database, collectionName string) (map[string]typeutil.UniqueID, error)
	// GetPartitionInfo get partition's info.
	GetPartitionInfo(ctx context.Context, database, collectionName string, partitionName string) (*PartitionInfo, error)
	// GetPartitionsIndex returns a partition names in partition key indexed order.
	GetPartitionsIndex(ctx context.Context, database, collectionName string) ([]string, error)
	// GetCollectionSchema get collection's Schema.
	GetCollectionSchema(ctx context.Context, database, collectionName string) (*SchemaInfo, error)
	// ResolveCollectionAlias returns the actual collection name if input is an alias,
	// or returns the input name if it's already a collection name.
	ResolveCollectionAlias(ctx context.Context, database, nameOrAlias string) (string, error)
	// GetShard(ctx context.Context, withCache bool, database, collectionName string, collectionID int64, channel string) ([]nodeInfo, error)
	// GetShardLeaderList(ctx context.Context, database, collectionName string, collectionID int64, withCache bool) ([]string, error)
	// DeprecateShardCache(database, collectionName string)
	// InvalidateShardLeaderCache(collections []int64)
	// ListShardLocation() map[int64]nodeInfo
	RemoveCollection(ctx context.Context, database, collectionName string)
	RemoveCollectionsByID(ctx context.Context, collectionID typeutil.UniqueID) []string
	// InvalidateCollectionMeta atomically applies the O(1) collection-cache
	// invalidations carried by one expiration request: resolution by real name
	// or alias, eviction by forwarded id, and optional alias-hint removal.
	// O(N) fallbacks such as RemoveAliasHolders remain separate operations.
	InvalidateCollectionMeta(ctx context.Context, database, collectionName string, collectionID typeutil.UniqueID, removeAlias bool) []string

	// RemoveAlias removes a cached alias entry.
	RemoveAlias(ctx context.Context, database, alias string)
	// RemoveAliasHolders evicts every cached entry of database whose declared
	// Aliases contain alias. FALLBACK for alias-DDL broadcasts that carry no
	// target id (id==0) -- i.e. when the old target could not be precisely
	// located. Two sources reach here, so it is a PERMANENT safety net, NOT
	// upgrade-window-only: (a) an old rootcoord that predates old_collection_id,
	// and (b) a new rootcoord that could not resolve the pre-alter AlterAlias
	// target (a meta inconsistency). Do not delete it as post-upgrade dead code.
	RemoveAliasHolders(ctx context.Context, database, alias string)
	// RemoveDatabase evicts every cached entry of the database. Ordering against
	// in-flight fills is handled by fillMu, so no version floor is needed.
	RemoveDatabase(ctx context.Context, database string)
	// RemoveDatabaseInfo invalidates only database-level metadata. AlterDatabase
	// changes database Properties but does not invalidate collection metadata, so
	// it must not pay RemoveDatabase's O(number of cached collections) cleanup.
	RemoveDatabaseInfo(ctx context.Context, database string)
	HasDatabase(ctx context.Context, database string) bool
	GetDatabaseInfo(ctx context.Context, database string) (*DatabaseInfo, error)
	// AllocID is only using on requests that need to skip timestamp allocation, don't overuse it.
	AllocID(ctx context.Context) (int64, error)

	RemovePartition(ctx context.Context, database string, collectionID typeutil.UniqueID, collectionName string, partitionName string)
	Close()
}

type CollectionInfo struct {
	WriteRoute            *routing.WriteRoute
	ReadVChannels         []string
	ReadShardEpoch        uint64
	CollID                typeutil.UniqueID
	DBID                  typeutil.UniqueID
	DBName                string
	Schema                *SchemaInfo
	CreatedTimestamp      uint64
	CreatedUtcTimestamp   uint64
	ConsistencyLevel      commonpb.ConsistencyLevel
	PartitionKeyIsolation bool
	QueryMode             string
	UpdateTimestamp       uint64
	CollectionTTL         uint64
	NumPartitions         int64
	VChannels             []string
	PChannels             []string
	ShardsNum             int32
	Aliases               []string
	Properties            []*commonpb.KeyValuePair
}

type DatabaseInfo struct {
	DBID             typeutil.UniqueID
	Properties       []*commonpb.KeyValuePair
	CreatedTimestamp uint64
}

// SchemaInfo preserves the Proxy schema API; read and write snapshots share its type.
type SchemaInfo = schemautil.SchemaInfo

var NewSchemaInfo = schemautil.NewSchemaInfo

const partitionLinearScanThreshold = 8

// PartitionInfos contains the cached collection partition informations.
// Entries are stored in a contiguous value slice to minimize heap pointers;
// collections with <= 8 partitions skip allocating a name lookup map, and the
// Name -> ID map required by GetPartitions() is built lazily on first demand.
type PartitionInfos struct {
	PartitionInfos        []PartitionInfo
	IndexedPartitionNames []string
	name2Idx              map[string]int
	name2ID               atomic.Pointer[map[string]int64]
}

func (p *PartitionInfos) getPartitionInfo(name string) (*PartitionInfo, bool) {
	if p == nil || len(p.PartitionInfos) == 0 {
		return nil, false
	}
	if len(p.PartitionInfos) <= partitionLinearScanThreshold {
		for i := range p.PartitionInfos {
			if p.PartitionInfos[i].Name == name {
				return &p.PartitionInfos[i], true
			}
		}
		return nil, false
	}
	if idx, ok := p.name2Idx[name]; ok && idx >= 0 && idx < len(p.PartitionInfos) {
		return &p.PartitionInfos[idx], true
	}
	return nil, false
}

func (p *PartitionInfos) getName2ID() map[string]int64 {
	if p == nil {
		return nil
	}
	if cached := p.name2ID.Load(); cached != nil {
		return *cached
	}
	m := make(map[string]int64, len(p.PartitionInfos))
	for i := range p.PartitionInfos {
		m[p.PartitionInfos[i].Name] = p.PartitionInfos[i].PartitionID
	}
	if p.name2ID.CompareAndSwap(nil, &m) {
		return m
	}
	return *p.name2ID.Load()
}

// PartitionInfo single model for partition information.
type PartitionInfo struct {
	Name                string
	PartitionID         typeutil.UniqueID
	CreatedTimestamp    uint64
	CreatedUtcTimestamp uint64
	IsDefault           bool
}

func (info *CollectionInfo) isCollectionCached() bool {
	return info != nil && info.CollID != typeutil.UniqueID(0) && info.Schema != nil
}

// make sure MetaCache implements Cache.
var _ Cache = (*MetaCache)(nil)

// MetaCache implements Cache, provides collection meta cache based on internal RootCoord.
//
// Strict global lock order (deadlock-free):
//
//	fillMu -> idxMu -> shards[i].mu  (at most one shard lock held at any time)
//
// Read-hit paths never nest idxMu and shard.mu: by-name lookups read the hint
// under idxMu.RLock(), release idxMu, and then validate identity under shard.mu.RLock().
type MetaCache struct {
	mixCoord types.MixCoordClient

	// Global index layer (lightweight mappings only; no large schema/partition objects).
	idxMu     sync.RWMutex
	dbInfo    map[string]*DatabaseInfo                // normalized database -> db_info
	nameIdx   map[string]map[string]typeutil.UniqueID // normalized database -> real collection name -> id
	aliasInfo map[string]map[string]string            // normalized database -> alias -> target real name (positive entries only)

	// Sharded primary store: 64 independent shards routed by CollectionID Fibonacci hash.
	// Each shard owns its CollectionInfo entries, partitionCache entries, and S3-FIFO queues.
	shards [metaCacheShardCount]metaCacheShard

	// Global observability totals (atomically maintained; lock-free reads).
	totalEntries     atomic.Int64
	totalPartEntries atomic.Int64
	metricsMu        sync.Mutex // serializes Gauge.Set in reportSizeMetrics (write/evict path only; never touched on read hits)

	sfGlobal         conc.Singleflight[*CollectionInfo]
	sfDB             conc.Singleflight[*DatabaseInfo]
	sfPartitionCache conc.Singleflight[*PartitionInfos]

	idStart      int64
	idCount      int64
	idIndex      int64
	idLock       sync.Mutex
	idRefilling  bool
	idRefillDone chan struct{}

	// testHookRemoveDatabaseMidWindow, when non-nil (tests only), runs between
	// RemoveDatabase's bucket drop (fill lock released) and its batched primary
	// walk -- the exact window where a racing fill can rebuild an entry with
	// fresh hints that the walk must then evict through the unified routine.
	testHookRemoveDatabaseMidWindow func()

	// fillMu orders cache fills against invalidations, replacing the previous
	// per-collection version floor (collectionCacheVersion). A fill holds the READ
	// side for the whole singleflight lifecycle: RPC, write-back, result delivery,
	// and removal of the completed flight. An invalidation takes the WRITE side,
	// so it drains every in-flight fill before evicting. Any fill that read a
	// pre-DDL snapshot has therefore finished serving its result BEFORE the
	// eviction runs (and its write-back is cleaned by it), and any fill issued
	// after the eviction reads post-DDL state (rootcoord commits before
	// broadcasting) -- no timestamp comparison needed, and it also covers
	// write-backs the floor could not (alias resolution entries, RequestTime==0
	// responses from older rootcoords).
	// A queued invalidation waits for all active fills and blocks new fills.
	// Bound the coordinator and schema RPCs inside each flight so even callers
	// without a deadline eventually release the read lock.
	// Cache HITS never touch this lock; fills don't block each other.
	// Lock order: fillMu -> idxMu -> shards[i].mu.
	fillMu sync.RWMutex

	// testHookBeforeSingleflightReturn, when non-nil (tests only), runs after a
	// collection fill has written back but before its singleflight callback
	// returns. fillMu.RLock is still held across this hook and the subsequent
	// singleflight cleanup.
	testHookBeforeSingleflightReturn func()

	// testHookInvalidateCollectionMetaMidMutation, when non-nil (tests only),
	// runs after the batch has evicted every resolved collection but before it
	// removes the explicit alias hint. Both fillMu and idxMu are still held.
	testHookInvalidateCollectionMetaMidMutation func()

	// testHookAfterIdxLookup, when non-nil (tests only), runs in getCollection
	// after releasing idxMu.RLock() and before acquiring shard.mu.RLock().
	testHookAfterIdxLookup func()

	// testHookAfterTrimBatch, when non-nil (tests only), runs in runTrimLoop
	// right after each bounded shard eviction batch releases its locks.
	testHookAfterTrimBatch func()

	// testHookBeforeTrimShardLock, when non-nil (tests only), runs in runTrimLoop
	// after the read-only fast path decides to clear stale trim state and before
	// acquiring shard.mu.Lock().
	testHookBeforeTrimShardLock func()

	// On-demand background trimmer state (leaf lock; zero idle goroutines).
	trimGen       atomic.Uint64
	trimMu        sync.Mutex
	trimRunning   bool
	trimPending   bool
	closed        bool
	trimWG        sync.WaitGroup
	configHandler config.EventHandler

	stopCh    chan struct{}
	closeOnce sync.Once
}

// NewMetaCache creates a MetaCache with provided RootCoord and QueryNode
func NewMetaCache(mixCoord types.MixCoordClient) (*MetaCache, error) {
	metaCache := &MetaCache{
		mixCoord:  mixCoord,
		dbInfo:    map[string]*DatabaseInfo{},
		aliasInfo: map[string]map[string]string{},
		nameIdx:   map[string]map[string]typeutil.UniqueID{},
		stopCh:    make(chan struct{}),
	}
	for i := range metaCache.shards {
		metaCache.shards[i].collections = make(map[typeutil.UniqueID]*cacheNode)
		metaCache.shards[i].partitionCache = make(map[typeutil.UniqueID]*PartitionInfos)
	}
	params := paramtable.Get()
	metaCache.configHandler = config.NewHandler(
		fmt.Sprintf("metacache.trim.%p", metaCache),
		func(*config.Event) {
			metaCache.trimGen.Add(1)
			metaCache.scheduleTrim()
		},
	)
	params.Watch(params.ProxyCfg.MetaCacheEvictionEnabled.Key, metaCache.configHandler)
	params.Watch(params.ProxyCfg.MetaCacheMaxCollections.Key, metaCache.configHandler)
	return metaCache, nil
}

// liveLocked returns the primary entry for id inside its shard.
// Caller must hold shard.mu (read or write).
func (m *MetaCache) liveLocked(shard *metaCacheShard, collectionID typeutil.UniqueID) (*CollectionInfo, bool) {
	node, ok := shard.collections[collectionID]
	if !ok {
		return nil, false
	}
	return node.info, true
}

func (m *MetaCache) getCollection(database, collectionName string, collectionID typeutil.UniqueID) (*CollectionInfo, bool) {
	if collectionName == "" {
		// By-id lookup: collection ids are cluster-unique and rootcoord ignores
		// the db name when describing by id, so serve straight from the shard.
		return m.getCollectionByID(collectionID)
	}

	database = normalizeDBName(database)

	// Step 1: resolve candidate IDs under idxMu.RLock() and immediately release
	// idxMu before touching any shard lock (no nested read locks).
	var (
		nameID      typeutil.UniqueID
		hasNameID   bool
		aliasTarget string
		aliasID     typeutil.UniqueID
		hasAliasID  bool
	)
	m.idxMu.RLock()
	if ids, ok := m.nameIdx[database]; ok {
		nameID, hasNameID = ids[collectionName]
	}
	if aliasDB, ok := m.aliasInfo[database]; ok {
		if target, ok := aliasDB[collectionName]; ok && target != "" {
			if ids, ok := m.nameIdx[database]; ok {
				if id, ok := ids[target]; ok {
					aliasTarget = target
					aliasID = id
					hasAliasID = true
				}
			}
		}
	}
	m.idxMu.RUnlock()

	if h := m.testHookAfterIdxLookup; h != nil {
		h()
	}

	// Step 2: validate candidate against primary shard under shard.mu.RLock().
	// Even if evicted or replaced between Step 1 and Step 2, identity validation
	// fails cleanly and degrades to a miss (zero stale reads).
	if hasNameID {
		if info, ok := m.validateAndTouchShard(nameID, database, collectionName, ""); ok {
			return info, info.isCollectionCached()
		}
	}
	if hasAliasID && (aliasID != nameID || aliasTarget != collectionName) {
		if info, ok := m.validateAndTouchShard(aliasID, database, aliasTarget, collectionName); ok {
			return info, info.isCollectionCached()
		}
	}

	return nil, false
}

func (m *MetaCache) getCollectionByID(collectionID typeutil.UniqueID) (*CollectionInfo, bool) {
	shard := m.shardFor(collectionID)

	shard.mu.RLock()
	node, ok := shard.collections[collectionID]
	if !ok {
		shard.mu.RUnlock()
		return nil, false
	}
	node.touch()
	info := node.info
	shard.mu.RUnlock()

	return info, info.isCollectionCached()
}

func (m *MetaCache) validateAndTouchShard(collectionID typeutil.UniqueID, normalizedDB, expectedName, expectedAlias string) (*CollectionInfo, bool) {
	shard := m.shardFor(collectionID)

	shard.mu.RLock()
	node, ok := shard.collections[collectionID]
	if !ok || node.info == nil || node.info.Schema == nil ||
		node.info.Schema.GetName() != expectedName || normalizeDBName(node.info.DBName) != normalizedDB ||
		(expectedAlias != "" && !slices.Contains(node.info.Aliases, expectedAlias)) {
		shard.mu.RUnlock()
		return nil, false
	}
	node.touch()
	info := node.info
	shard.mu.RUnlock()

	return info, true
}

func (m *MetaCache) update(ctx context.Context, database, collectionName string, collectionID typeutil.UniqueID) (*CollectionInfo, error) {
	return m.updateInternal(ctx, database, collectionName, collectionID, false)
}

func (m *MetaCache) updateInternal(
	ctx context.Context,
	database, collectionName string,
	collectionID typeutil.UniqueID,
	forceRefresh bool,
) (*CollectionInfo, error) {
	if collInfo, ok := m.getCollection(database, collectionName, collectionID); ok {
		if !forceRefresh {
			return collInfo, nil
		}
		if database == "" && collInfo.DBName != "" {
			database = collInfo.DBName
		}
	}

	collection, err := m.describeCollection(ctx, database, collectionName, collectionID)
	if err != nil {
		return nil, err
	}
	schemaInfo, err := loadCollectionSchema(ctx, collection)
	if IsSplitRefusalError(err) {
		prevTS := collection.GetUpdateTimestamp()
		prevChannels := collection.GetVirtualChannelNames()
		reCollection, descErr := m.describeCollection(ctx, database, collectionName, collectionID)
		if descErr != nil {
			return nil, descErr
		}
		if reCollection.GetUpdateTimestamp() != prevTS || !slices.Equal(reCollection.GetVirtualChannelNames(), prevChannels) {
			collection = reCollection
			schemaInfo, err = loadCollectionSchema(ctx, collection)
		}
	}
	if err != nil {
		return nil, err
	}

	realName := collection.Schema.GetName()
	// the caller may have addressed the collection by an alias; cache under the
	// real name (the alias hint comes from the declared-Aliases loop below)
	if collectionName == "" || (realName != "" && realName != collectionName) {
		collectionName = realName
	}
	isolation, err := common.IsPartitionKeyIsolationKvEnabled(collection.Properties...)
	if err != nil {
		return nil, err
	}
	queryMode := common.GetQueryMode(collection.Properties...)

	info := newCollectionInfo(collection, schemaInfo, isolation, queryMode)
	if collection.GetRoutingModulus() > 0 {
		writeRoute, readVChannels, readEpoch, err := decodeSplitRouting(collection)
		if err != nil {
			return nil, err
		}
		info.WriteRoute = writeRoute
		info.ReadShardEpoch = readEpoch
		info.ReadVChannels = readVChannels
	}
	bucketDB := collection.GetDbName()
	if bucketDB == "" {
		if collectionID != 0 && (!forceRefresh || database == "") {
			// Old-rootcoord id-only describe: the response omits the db, so the
			// entry's database is unknown and NO database DDL could ever
			// reach it (no database event could ever name its db). Serve
			// the response uncached instead of inventing a compat mechanism for
			// an upgrade-window-only entry class -- repeat lookups just
			// re-describe until the rootcoords are upgraded.
			return info, nil
		}
		// By-name lookup (or refresh with known database): the request database is authoritative.
		bucketDB = normalizeDBName(database)
	} else {
		bucketDB = normalizeDBName(bucketDB)
	}

	if info.DBName == "" {
		info.DBName = bucketDB // authoritative for by-name fills
	}

	collID := collection.GetCollectionID()

	shard := m.shardFor(collID)
	// Strict lock order: fillMu.RLock (held by caller) -> idxMu.Lock -> shard.mu.Lock.
	m.idxMu.Lock()
	shard.mu.Lock()
	shard.ensureInitLocked()

	// A fill can observe a rename before the rename broadcast arrives: the same
	// id re-fills under a new canonical (database, name) location. Delete the
	// previous name/alias hints when coordinates changed so nothing dangles.
	if prevNode, ok := shard.collections[collID]; ok {
		prev := prevNode.info
		if prev != nil && prev.Schema != nil {
			// A by-name and a by-ID fill may complete in reverse order. Every
			// routing ACK advances the catalog timestamp.
			if prev.UpdateTimestamp > info.UpdateTimestamp {
				shard.mu.Unlock()
				m.idxMu.Unlock()
				return prev, nil
			}
			// Preserve an SN-learned preparing WriteRoute while RootCoord has not
			// yet observed PrepareShardSplit's AckSyncUp callback.
			if prev.UpdateTimestamp == info.UpdateTimestamp && info.WriteRoute == nil && prev.WriteRoute != nil {
				info.WriteRoute = prev.WriteRoute
				info.ReadVChannels = prev.ReadVChannels
			}
			prevName := prev.Schema.GetName()
			prevDB := normalizeDBName(prev.DBName)
			if prevName != "" && (prevDB != bucketDB || prevName != collectionName) {
				if ids, ok := m.nameIdx[prevDB]; ok && ids[prevName] == collID {
					delete(ids, prevName)
					if len(ids) == 0 {
						delete(m.nameIdx, prevDB)
					}
				}
			}
			if prevName != "" && len(prev.Aliases) > 0 {
				if aliases, ok := m.aliasInfo[prevDB]; ok {
					for _, alias := range prev.Aliases {
						if aliases[alias] == prevName {
							delete(aliases, alias)
						}
					}
					if len(aliases) == 0 {
						delete(m.aliasInfo, prevDB)
					}
				}
			}
		}
		prevNode.info = info
		prevNode.touch()
	} else {
		node := &cacheNode{
			info: info,
		}
		if shard.ghost.contains(collID) {
			shard.ghost.remove(collID)
			node.queueKind = queueMain
			node.elem = shard.mainQueue.PushBack(node)
		} else {
			node.queueKind = queueSmall
			node.elem = shard.smallQueue.PushBack(node)
		}
		shard.collections[collID] = node
		if len(shard.collections) > shard.peakCollLen {
			shard.peakCollLen = len(shard.collections)
		}
		m.totalEntries.Add(1)
	}

	if bucketDB != "" {
		// name hint; overwrites any stale hint for this name (rename, or a
		// drop+recreate reusing it) -- old hints self-invalidate on read
		ids, ok := m.nameIdx[bucketDB]
		if !ok {
			ids = make(map[string]typeutil.UniqueID)
			m.nameIdx[bucketDB] = ids
		}
		ids[collectionName] = collID

		// Alias hints are written ONLY from the entry's own declared Aliases, so
		// every hint is discoverable from its target entry and eviction can
		// always clean them -- no stray hints can exist (a stray would validate
		// again after a same-name recreate and resurrect a dead alias).
		for _, alias := range collection.Aliases {
			if alias != "" && alias != collectionName {
				m.setAliasLocked(bucketDB, alias, collectionName)
			}
		}
	}

	_, remaining := m.evictShardBoundedLocked(shard, collID, evictBatchLimit, evictScanBudget)

	shard.mu.Unlock()
	m.idxMu.Unlock()

	if remaining {
		m.scheduleTrim()
	}
	m.reportSizeMetrics()
	return info, nil
}

// normalizeDBName maps an empty database name to the default database,
// mirroring rootcoord's backward-compat normalization for name lookups
// (meta_table.getCollectionByNameInternal).
func normalizeDBName(database string) string {
	if database == "" {
		return util.DefaultDBName
	}
	return database
}

func NormalizeDBName(database string) string {
	return normalizeDBName(database)
}

// newCollectionInfo builds a CollectionInfo from a describe response. It does
// not touch any cache map, so it is safe to use for entries that are returned
// without being cached.
func newCollectionInfo(collection *milvuspb.DescribeCollectionResponse, schemaInfo *SchemaInfo, isolation bool, queryMode string) *CollectionInfo {
	return &CollectionInfo{
		CollID:                collection.CollectionID,
		DBID:                  collection.GetDbId(),
		DBName:                collection.GetDbName(),
		Schema:                schemaInfo,
		CreatedTimestamp:      collection.CreatedTimestamp,
		CreatedUtcTimestamp:   collection.CreatedUtcTimestamp,
		ConsistencyLevel:      collection.ConsistencyLevel,
		PartitionKeyIsolation: isolation,
		QueryMode:             queryMode,
		UpdateTimestamp:       collection.UpdateTimestamp,
		CollectionTTL:         GetCollectionTTL(schemaInfo.GetProperties()),
		VChannels:             collection.VirtualChannelNames,
		PChannels:             collection.PhysicalChannelNames,
		NumPartitions:         collection.NumPartitions,
		ShardsNum:             collection.ShardsNum,
		Aliases:               collection.Aliases,
		Properties:            collection.Properties,
	}
}

func decodeSplitRouting(collection *milvuspb.DescribeCollectionResponse) (*routing.WriteRoute, []string, uint64, error) {
	rawModulus := collection.GetRoutingModulus()
	if rawModulus > math.MaxUint32 {
		return nil, nil, 0, merr.WrapErrDataIntegrityMsg("collection %d routing modulus %d overflows uint32", collection.GetCollectionID(), rawModulus)
	}
	shardInfos := collection.GetShardInfos()
	if len(shardInfos) == 0 {
		return nil, nil, 0, merr.WrapErrDataIntegrityMsg("collection %d has routing modulus %d without shard infos", collection.GetCollectionID(), rawModulus)
	}
	vchannels := make([]string, len(shardInfos))
	infos := make([]*etcdpb.CollectionShardInfo, len(shardInfos))
	for i, si := range shardInfos {
		if si == nil || si.GetVchannelName() == "" {
			return nil, nil, 0, merr.WrapErrDataIntegrityMsg("collection %d has empty shard routing entry at %d", collection.GetCollectionID(), i)
		}
		vchannels[i] = si.GetVchannelName()
		var state etcdpb.ShardState
		switch si.GetState() {
		case schemapb.ShardState_ShardNormal:
			state = etcdpb.ShardState_ShardNormal
		case schemapb.ShardState_ShardSplitting:
			state = etcdpb.ShardState_ShardSplitSourcePreparing
		case schemapb.ShardState_ShardCreating:
			state = etcdpb.ShardState_ShardSplitTargetPreparing
		case schemapb.ShardState_ShardDropped:
			state = etcdpb.ShardState_ShardFenced
		default:
			return nil, nil, 0, merr.WrapErrDataIntegrityMsg("collection %d shard %s has unknown state %v", collection.GetCollectionID(), si.GetVchannelName(), si.GetState())
		}
		var residues []uint32
		if hr := si.GetHashRouting(); hr != nil && len(hr.GetBuckets()) > 0 {
			residues = make([]uint32, len(hr.GetBuckets()))
			for j, b := range hr.GetBuckets() {
				if b > math.MaxUint32 {
					return nil, nil, 0, merr.WrapErrDataIntegrityMsg("collection %d shard %s bucket %d overflows uint32", collection.GetCollectionID(), si.GetVchannelName(), b)
				}
				residues[j] = uint32(b)
			}
		}
		infos[i] = &etcdpb.CollectionShardInfo{
			State:                state,
			Residues:             residues,
			LastTruncateTimeTick: si.GetLastTruncateTimeTick(),
		}
	}
	table, err := routing.Compile(vchannels, infos, uint32(rawModulus))
	if err != nil {
		return nil, nil, 0, err
	}
	readVChannels := routing.PublishedReadVChannels(vchannels, infos)
	// Prepare preserves the initial published read generation (epoch zero).
	if len(readVChannels) == 0 {
		return nil, nil, 0, merr.WrapErrDataIntegrityMsg("collection %d is missing its published shard topology", collection.GetCollectionID())
	}
	return routing.NewWriteRoute(table), readVChannels, routing.PublishedReadShardEpoch(infos), nil
}

func buildSfKeyByName(database, collectionName string) string {
	return database + "-" + collectionName
}

// GetCollectionTTL returns ttl if collection's ttl is specified.
// Return 0 when ttl is unspecified or malformed, preserving the previous proxy behavior.
func GetCollectionTTL(pairs []*commonpb.KeyValuePair) uint64 {
	ttl, err := common.GetCollectionTTL(pairs)
	if err != nil || ttl <= 0 {
		return 0
	}
	return uint64(ttl)
}

func buildSfKeyById(database string, collectionID typeutil.UniqueID) string {
	return database + "--" + fmt.Sprint(collectionID)
}

// The partition cache is keyed by the collection id: the primary store is
// id-keyed, ids are cluster-unique and never reused, so a drop+recreate can
// never alias into old partition entries, and no name/alias expansion is ever
// needed to invalidate them.
func buildPartitionCacheKey(collectionID typeutil.UniqueID) string {
	return strconv.FormatInt(collectionID, 10)
}

func BuildPartitionCacheKey(collectionID typeutil.UniqueID) string {
	return buildPartitionCacheKey(collectionID)
}

var errFillTimeout = errors.New("meta cache fill exceeded proxy.metaCacheFillTimeout")

func newFillContext(ctx context.Context) (context.Context, context.CancelFunc) {
	timeout := paramtable.Get().ProxyCfg.MetaCacheFillTimeout.GetAsDuration(time.Second)
	return context.WithTimeoutCause(ctx, timeout, errFillTimeout)
}

func fillError(ctx context.Context, err error) error {
	// Only relabel a deadline error caused by our own timer. A coordinator
	// can return a more specific failure at the same time as the timer fires.
	if context.Cause(ctx) == errFillTimeout &&
		(errors.Is(err, context.DeadlineExceeded) || status.Code(err) == codes.DeadlineExceeded) {
		return merr.WrapErrServiceUnavailableErr(err, "%s", errFillTimeout)
	}
	return err
}

func (m *MetaCache) updateWithSingleflight(
	ctx context.Context,
	key string,
	database string,
	collectionName string,
	collectionID typeutil.UniqueID,
) (*CollectionInfo, error) {
	var retry SplitRefusalRetry
	for {
		collection, err := m.fillOnceWithSingleflight(ctx, key, database, collectionName, collectionID)
		if !IsSplitRefusalError(err) {
			return collection, err
		}
		// Back off outside fillMu.RLock so RootCoord's SwitchShardSplit cache
		// invalidation and unrelated collections' cache fills are never blocked.
		if waitErr := retry.Wait(ctx, collectionName, collectionID); waitErr != nil {
			return nil, waitErr
		}
	}
}

func (m *MetaCache) fillOnceWithSingleflight(
	ctx context.Context,
	key string,
	database string,
	collectionName string,
	collectionID typeutil.UniqueID,
) (*CollectionInfo, error) {
	// The read lock must cover the entire singleflight.Do call, not only update().
	// singleflight keeps a completed callback in its map until its own cleanup
	// runs. Releasing fillMu inside update would let an invalidation evict the
	// write-back while a post-invalidation caller could still join that old flight
	// and receive its pre-DDL result directly, bypassing the cache maps.
	m.fillMu.RLock()
	defer m.fillMu.RUnlock()

	collection, err, _ := m.sfGlobal.Do(key, func() (*CollectionInfo, error) {
		fillCtx, cancel := newFillContext(ctx)
		defer cancel()
		info, err := m.update(fillCtx, database, collectionName, collectionID)
		err = fillError(fillCtx, err)
		if h := m.testHookBeforeSingleflightReturn; h != nil {
			h()
		}
		return info, err
	})
	return collection, err
}

func (m *MetaCache) UpdateByName(ctx context.Context, database, collectionName string) (*CollectionInfo, error) {
	database = normalizeDBName(database)
	collection, err := m.updateWithSingleflight(
		ctx,
		buildSfKeyByName(database, collectionName),
		database,
		collectionName,
		0,
	)
	// Name resolution failed -> the caller named a collection/db that does not
	// exist, which is the user's input error, not a system fault. Mark it here,
	// the single name-resolution chokepoint shared by every name-based
	// GetCollection* path (data-plane and control-plane proxy tasks), so the
	// error_type is Input. The id-based UpdateByID path is deliberately left as
	// SystemError: a by-id lookup miss is an internal/component query (e.g.
	// rootcoord answering another component by collectionID), not user input.
	// The sentinel itself stays SystemError so datacoord's internal retry.Do
	// recovery loops still retry a transient not-found.
	return collection, merr.WrapErrAsInputErrorWhen(err, merr.ErrCollectionNotFound, merr.ErrDatabaseNotFound)
}

func (m *MetaCache) UpdateByID(ctx context.Context, database string, collectionID typeutil.UniqueID) (*CollectionInfo, error) {
	// Do not normalize an empty db to default here: update() needs to tell an
	// external id-only lookup (no db context) apart from an internal by-id
	// refresh that carries a real db, to decide whether it may cache by name.
	return m.updateWithSingleflight(
		ctx,
		buildSfKeyById(database, collectionID),
		database,
		"",
		collectionID,
	)
}

// WithPreparingShardSplit derives a copy of CollectionInfo with one shard's
// PrepareShardSplit write routing patched in from StreamingNode write state,
// preserving the published read shard topology untouched.
func (info *CollectionInfo) WithPreparingShardSplit(split *streamingpb.VChannelSplitState) (*CollectionInfo, bool, error) {
	if info == nil || split == nil || len(split.GetTargetVchannels()) != 2 {
		return nil, false, merr.WrapErrDataIntegrityMsg("incomplete preparing split state")
	}
	targets := [2]string{split.TargetVchannels[0], split.TargetVchannels[1]}
	nextRoute, changed, err := info.WriteRoute.WithPreparingShard(
		info.VChannels,
		split.GetSourceVchannel(),
		targets,
		split.GetShardModulus(),
		split.GetFirstTargetResidues(),
		split.GetSecondTargetResidues(),
	)
	if err != nil || !changed {
		return info, false, err
	}
	next := *info
	next.WriteRoute = nextRoute
	if next.ReadVChannels == nil {
		next.ReadVChannels = slices.Clone(info.VChannels)
	}
	return &next, true, nil
}

// ApplyPreparingShardSplit patches a single shard's PrepareShardSplit write
// routing (learned directly from that shard's StreamingNode) into the cached
// CollectionInfo in place, loading the base CollectionInfo first on a miss.
func (m *MetaCache) ApplyPreparingShardSplit(
	ctx context.Context,
	database string,
	collectionID typeutil.UniqueID,
	split *streamingpb.VChannelSplitState,
) (*CollectionInfo, bool, error) {
	base, ok := m.getCollection(database, "", collectionID)
	if !ok {
		var err error
		base, err = m.GetCollectionInfo(ctx, database, "", collectionID)
		if err != nil {
			return nil, false, err
		}
	}
	m.fillMu.RLock()
	defer m.fillMu.RUnlock()
	shard := m.shardFor(collectionID)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	if node, exists := shard.collections[collectionID]; exists && node.info != nil {
		patched, changed, err := node.info.WithPreparingShardSplit(split)
		if err != nil {
			return nil, false, err
		}
		if changed {
			node.info = patched
		}
		node.touch()
		return patched, changed, nil
	}
	return base.WithPreparingShardSplit(split)
}

// RefreshCollectionByID refreshes collection metadata in-place under fillMu.RLock()
// + singleflight when the cached entry has not advanced past knownTS (or unconditionally
// when knownTS == 0), avoiding RemoveCollectionsByID's global fillMu.Lock() and
// preserving partitionCache[collectionID].
func (m *MetaCache) RefreshCollectionByID(ctx context.Context, database string, collectionID typeutil.UniqueID, knownTS uint64) (*CollectionInfo, error) {
	if cached, ok := m.getCollection(database, "", collectionID); ok {
		if knownTS != 0 && cached.UpdateTimestamp > knownTS {
			return cached, nil
		}
		if database == "" && cached.DBName != "" {
			database = cached.DBName
		}
	}
	key := "refresh--" + strconv.FormatInt(collectionID, 10)
	var retry SplitRefusalRetry
	for {
		m.fillMu.RLock()
		collection, err, _ := m.sfGlobal.Do(key, func() (*CollectionInfo, error) {
			fillCtx, cancel := newFillContext(ctx)
			defer cancel()
			info, err := m.updateInternal(fillCtx, database, "", collectionID, true)
			return info, fillError(fillCtx, err)
		})
		m.fillMu.RUnlock()
		if !IsSplitRefusalError(err) {
			return collection, err
		}
		if waitErr := retry.Wait(ctx, "", collectionID); waitErr != nil {
			return nil, waitErr
		}
	}
}

// GetCollectionID returns the corresponding collection id for provided collection name
func (m *MetaCache) GetCollectionID(ctx context.Context, database, collectionName string) (typeutil.UniqueID, error) {
	method := "GetCollectionID"
	collInfo, ok := m.getCollection(database, collectionName, 0)
	if !ok {
		metrics.ProxyCacheStatsCounter.WithLabelValues(paramtable.GetStringNodeID(), method, metrics.CacheMissLabel).Inc()
		tr := timerecord.NewTimeRecorder("UpdateCache")

		collInfo, err := m.UpdateByName(ctx, database, collectionName)
		if err != nil {
			return typeutil.UniqueID(0), err
		}

		metrics.ProxyUpdateCacheLatency.WithLabelValues(paramtable.GetStringNodeID(), method).Observe(float64(tr.ElapseSpan().Milliseconds()))
		return collInfo.CollID, nil
	}
	metrics.ProxyCacheStatsCounter.WithLabelValues(paramtable.GetStringNodeID(), method, metrics.CacheHitLabel).Inc()

	return collInfo.CollID, nil
}

// GetCollectionName returns the corresponding collection name for provided collection id
func (m *MetaCache) GetCollectionName(ctx context.Context, database string, collectionID int64) (string, error) {
	method := "GetCollectionName"
	collInfo, ok := m.getCollection(database, "", collectionID)

	if !ok {
		metrics.ProxyCacheStatsCounter.WithLabelValues(paramtable.GetStringNodeID(), method, metrics.CacheMissLabel).Inc()
		tr := timerecord.NewTimeRecorder("UpdateCache")

		collInfo, err := m.UpdateByID(ctx, database, collectionID)
		if err != nil {
			return "", err
		}

		metrics.ProxyUpdateCacheLatency.WithLabelValues(paramtable.GetStringNodeID(), method).Observe(float64(tr.ElapseSpan().Milliseconds()))
		return collInfo.Schema.Name, nil
	}
	metrics.ProxyCacheStatsCounter.WithLabelValues(paramtable.GetStringNodeID(), method, metrics.CacheHitLabel).Inc()

	return collInfo.Schema.Name, nil
}

func (m *MetaCache) GetCollectionInfo(ctx context.Context, database string, collectionName string, collectionID int64) (*CollectionInfo, error) {
	// Pass collectionID through so an id-only lookup (collectionName == "") hits
	// the cluster-wide id index instead of probing id 0, which always misses and
	// forces a needless UpdateByID/singleflight round plus a spurious cache-miss
	// metric. For name lookups getCollection ignores the id.
	collInfo, ok := m.getCollection(database, collectionName, collectionID)

	method := "GetCollectionInfo"
	// if collInfo.CollID != collectionID, means that the cache is not trustable
	// try to get collection according to collectionID
	// Why use collectionID? Because the collectionID is not always provided in the proxy.
	if !ok || (collectionID != 0 && collInfo.CollID != collectionID) {
		tr := timerecord.NewTimeRecorder("UpdateCache")
		metrics.ProxyCacheStatsCounter.WithLabelValues(paramtable.GetStringNodeID(), method, metrics.CacheMissLabel).Inc()

		if collectionID == 0 {
			collInfo, err := m.UpdateByName(ctx, database, collectionName)
			if err != nil {
				return nil, err
			}
			metrics.ProxyUpdateCacheLatency.WithLabelValues(paramtable.GetStringNodeID(), method).Observe(float64(tr.ElapseSpan().Milliseconds()))
			return collInfo, nil
		}
		collInfo, err := m.UpdateByID(ctx, database, collectionID)
		if err != nil {
			return nil, err
		}
		metrics.ProxyUpdateCacheLatency.WithLabelValues(paramtable.GetStringNodeID(), method).Observe(float64(tr.ElapseSpan().Milliseconds()))
		return collInfo, nil
	}

	metrics.ProxyCacheStatsCounter.WithLabelValues(paramtable.GetStringNodeID(), method, metrics.CacheHitLabel).Inc()
	return collInfo, nil
}

func (m *MetaCache) GetCollectionSchema(ctx context.Context, database, collectionName string) (*SchemaInfo, error) {
	collInfo, ok := m.getCollection(database, collectionName, 0)

	method := "GetCollectionSchema"
	if !ok {
		tr := timerecord.NewTimeRecorder("UpdateCache")
		metrics.ProxyCacheStatsCounter.WithLabelValues(paramtable.GetStringNodeID(), method, metrics.CacheMissLabel).Inc()

		collInfo, err := m.UpdateByName(ctx, database, collectionName)
		if err != nil {
			return nil, err
		}
		metrics.ProxyUpdateCacheLatency.WithLabelValues(paramtable.GetStringNodeID(), method).Observe(float64(tr.ElapseSpan().Milliseconds()))
		mlog.Debug(ctx, "Reload collection from root coordinator ",
			mlog.String("collectionName", collectionName),
			mlog.Int64("time (milliseconds) take ", tr.ElapseSpan().Milliseconds()))
		return collInfo.Schema, nil
	}
	metrics.ProxyCacheStatsCounter.WithLabelValues(paramtable.GetStringNodeID(), method, metrics.CacheHitLabel).Inc()

	return collInfo.Schema, nil
}

// setAliasLocked sets an alias hint (alias -> real name). Caller must hold idxMu.Lock().
func (m *MetaCache) setAliasLocked(database, alias, realName string) {
	database = normalizeDBName(database)
	if m.aliasInfo == nil {
		m.aliasInfo = make(map[string]map[string]string)
	}
	if _, ok := m.aliasInfo[database]; !ok {
		m.aliasInfo[database] = make(map[string]string)
	}
	m.aliasInfo[database][alias] = realName
}

// removeAliasLocked removes an alias hint and cleans up empty database buckets.
// Caller must hold idxMu.Lock().
func (m *MetaCache) removeAliasLocked(database, alias string) {
	normalizedDB := normalizeDBName(database)
	if db, ok := m.aliasInfo[normalizedDB]; ok {
		delete(db, alias)
		if len(db) == 0 {
			delete(m.aliasInfo, normalizedDB)
		}
	}
}

func (m *MetaCache) RemoveAlias(ctx context.Context, database, alias string) {
	// Invalidation: drain in-flight fills (e.g. a DescribeAlias write-back racing
	// this alias DDL) before removing, see fillMu.
	m.fillMu.Lock()
	defer m.fillMu.Unlock()
	m.idxMu.Lock()
	defer m.idxMu.Unlock()
	m.removeAliasLocked(database, alias)
	mlog.Debug(ctx, "remove alias from cache", mlog.String("db", database), mlog.String("alias", alias))
}

// RemoveAliasHolders evicts every cached entry of database whose declared
// Aliases contain alias, by scanning the primary shards. FALLBACK gated by the
// caller to alias-DDL broadcasts that carry no target id (id==0) -- i.e. when
// the old target could not be precisely located. This is a PERMANENT safety
// net, not upgrade-window compat: id==0 arrives both from an old rootcoord that
// predates old_collection_id AND from a new rootcoord that could not resolve
// the pre-alter AlterAlias target (a meta inconsistency).
func (m *MetaCache) RemoveAliasHolders(ctx context.Context, database, alias string) {
	// Invalidation: drain in-flight fills first, see fillMu.
	m.fillMu.Lock()
	defer m.fillMu.Unlock()
	m.idxMu.Lock()
	defer m.idxMu.Unlock()

	db := normalizeDBName(database)
	totalHolders := 0
	for i := range m.shards {
		shard := &m.shards[i]
		var ids []typeutil.UniqueID
		shard.mu.RLock()
		for id, node := range shard.collections {
			if node.info == nil || normalizeDBName(node.info.DBName) != db {
				continue
			}
			for _, a := range node.info.Aliases {
				if a == alias {
					ids = append(ids, id)
					break
				}
			}
		}
		shard.mu.RUnlock()

		if len(ids) > 0 {
			shard.mu.Lock()
			for _, id := range ids {
				if _, ok := m.evictCollectionEntryLocked(shard, id, metrics.MetaCacheEvictReasonDDL); ok {
					totalHolders++
				}
			}
			shard.maybeShrinkMapsLocked()
			shard.mu.Unlock()
		}
	}
	if totalHolders > 0 {
		m.reportSizeMetrics()
	}
	mlog.Debug(ctx, "removed alias holders (old-rootcoord fallback)", mlog.String("db", database),
		mlog.String("alias", alias), mlog.Int("holders", totalHolders))
}

// ResolveCollectionAlias normalizes a caller-supplied name -- which may be an
// alias -- to the collection's real name, for RBAC object resolution.
func (m *MetaCache) ResolveCollectionAlias(ctx context.Context, database, nameOrAlias string) (string, error) {
	if collInfo, ok := m.getCollection(database, nameOrAlias, 0); ok {
		if collInfo.Schema != nil && collInfo.Schema.GetName() != "" {
			return collInfo.Schema.GetName(), nil
		}
		return nameOrAlias, nil
	}

	info, err := m.GetCollectionInfo(ctx, database, nameOrAlias, 0)
	if err != nil {
		if errors.Is(err, merr.ErrCollectionNotFound) || errors.Is(err, merr.ErrAliasNotFound) {
			return nameOrAlias, nil
		}
		return "", err
	}
	if info.Schema != nil && info.Schema.GetName() != "" {
		return info.Schema.GetName(), nil
	}
	return nameOrAlias, nil
}

func (m *MetaCache) GetPartitionID(ctx context.Context, database, collectionName string, partitionName string) (typeutil.UniqueID, error) {
	partInfo, err := m.GetPartitionInfo(ctx, database, collectionName, partitionName)
	if err != nil {
		return 0, err
	}
	return partInfo.PartitionID, nil
}

func (m *MetaCache) GetPartitionName(ctx context.Context, database, collectionName string, PartitionID int64) (string, error) {
	partitions, err := m.GetPartitionInfos(ctx, database, collectionName)
	if err != nil {
		return "", err
	}

	for i := range partitions.PartitionInfos {
		if partitions.PartitionInfos[i].PartitionID == PartitionID {
			return partitions.PartitionInfos[i].Name, nil
		}
	}

	return "", merr.WrapErrPartitionNotFound(PartitionID)
}

func (m *MetaCache) GetPartitions(ctx context.Context, database, collectionName string) (map[string]typeutil.UniqueID, error) {
	partitions, err := m.GetPartitionInfos(ctx, database, collectionName)
	if err != nil {
		return nil, err
	}

	return partitions.getName2ID(), nil
}

// resolvePartitionCollection resolves the caller-supplied (database, name) --
// which may be an alias and/or an empty db -- to the collection entry, filling
// the collection cache on a miss.
func (m *MetaCache) resolvePartitionCollection(ctx context.Context, database, collectionName string) (*CollectionInfo, string, error) {
	info, err := m.GetCollectionInfo(ctx, database, collectionName, 0)
	if err != nil {
		return nil, "", err
	}
	db := info.DBName
	if db == "" {
		db = normalizeDBName(database)
	}
	return info, db, nil
}

func (m *MetaCache) GetPartitionInfo(ctx context.Context, database, collectionName string, partitionName string) (*PartitionInfo, error) {
	// Handle empty partitionName - use default partition
	if partitionName == "" {
		partitionName = paramtable.Get().CommonCfg.DefaultPartitionName.GetValue()
	}
	// One partition cache for everything: resolve the full list (cached by
	// collection id) and answer the point lookup from its compact storage.
	partitions, err := m.GetPartitionInfos(ctx, database, collectionName)
	if err != nil {
		return nil, err
	}
	if info, ok := partitions.getPartitionInfo(partitionName); ok {
		return info, nil
	}
	// partitionName is caller-supplied; a failed name resolution is the user's
	// input error, not a system fault. Mark it here, the single partition-name
	// chokepoint (GetPartitionID also routes through here), so the proxy reports
	// InputError without per-task wrappers. ErrPartitionNotFound stays
	// SystemError by default so id-based lookups (GetPartitionName) are unaffected.
	return nil, merr.WrapErrAsInputError(merr.WrapErrPartitionNotFound(partitionName))
}

func (m *MetaCache) GetPartitionsIndex(ctx context.Context, database, collectionName string) ([]string, error) {
	partitions, err := m.GetPartitionInfos(ctx, database, collectionName)
	if err != nil {
		return nil, err
	}

	if partitions.IndexedPartitionNames == nil {
		return nil, merr.WrapErrServiceInternal("partitions not in partition key naming pattern")
	}

	return partitions.IndexedPartitionNames, nil
}

func (m *MetaCache) GetPartitionInfos(ctx context.Context, database, collectionName string) (*PartitionInfos, error) {
	method := "GetPartitionInfo"
	// See resolvePartitionCollection: entries are keyed by the collection id, so
	// they have exactly one location and invalidation stales exact id-keys.
	collection, rpcDB, err := m.resolvePartitionCollection(ctx, database, collectionName)
	if err != nil {
		return nil, err
	}
	collectionID := collection.CollID
	shard := m.shardFor(collectionID)

	shard.mu.RLock()
	cached, ok := shard.partitionCache[collectionID]
	if ok && cached != nil {
		if cnode, exists := shard.collections[collectionID]; exists {
			cnode.touch()
		}
		shard.mu.RUnlock()
		metrics.ProxyCacheStatsCounter.WithLabelValues(paramtable.GetStringNodeID(), method, metrics.CacheHitLabel).Inc()
		return cached, nil
	}
	shard.mu.RUnlock()

	tr := timerecord.NewTimeRecorder("UpdateCache")
	metrics.ProxyCacheStatsCounter.WithLabelValues(paramtable.GetStringNodeID(), method, metrics.CacheMissLabel).Inc()
	// Keep the fill lock through singleflight cleanup, not only its callback.
	// Otherwise a partition invalidation can finish after the callback unlocks
	// while a new caller still joins the completed pre-invalidation flight.
	m.fillMu.RLock()
	defer m.fillMu.RUnlock()
	sfKey := buildPartitionCacheKey(collectionID)
	partitionsInfo, err, _ := m.sfPartitionCache.Do(sfKey, func() (*PartitionInfos, error) {
		// Partition-key status is fixed at creation, so the resolved schema answers
		// it; ShowPartitions stays ID-addressed so a same-name recreate cannot leak in.
		isPartitionKey := collection.Schema.IsPartitionKeyCollection()
		fillCtx, cancel := newFillContext(ctx)
		defer cancel()

		resp, err := m.showPartitions(fillCtx, rpcDB, "", collectionID)
		if err != nil {
			return nil, fillError(fillCtx, err)
		}
		entries := make([]PartitionInfo, len(resp.PartitionNames))
		for i, name := range resp.PartitionNames {
			entries[i] = PartitionInfo{
				Name:                name,
				PartitionID:         resp.PartitionIDs[i],
				CreatedTimestamp:    resp.CreatedTimestamps[i],
				CreatedUtcTimestamp: resp.CreatedUtcTimestamps[i],
			}
		}
		partitionsInfo := parsePartitionsValueInfo(entries, isPartitionKey)

		// Write partitionCache under shard.mu.Lock() only while the collection's
		// primary entry is still live (never leaves an orphan partitionCache entry).
		shard.mu.Lock()
		shard.ensureInitLocked()
		if _, ok := shard.collections[collectionID]; ok {
			if _, existed := shard.partitionCache[collectionID]; !existed {
				m.totalPartEntries.Add(1)
			}
			shard.partitionCache[collectionID] = partitionsInfo
			if len(shard.partitionCache) > shard.peakPartLen {
				shard.peakPartLen = len(shard.partitionCache)
			}
			shard.maybeShrinkMapsLocked()
		}
		shard.mu.Unlock()

		m.reportSizeMetrics()
		metrics.ProxyUpdateCacheLatency.WithLabelValues(paramtable.GetStringNodeID(), method).Observe(float64(tr.ElapseSpan().Milliseconds()))
		return partitionsInfo, nil
	})
	if err != nil {
		return nil, err
	}
	if partitionsInfo == nil {
		return nil, merr.WrapErrServiceInternal("partition info not found")
	}
	return partitionsInfo, nil
}

// Get the collection information from rootcoord.
func (m *MetaCache) describeCollection(ctx context.Context, database, collectionName string, collectionID int64) (*milvuspb.DescribeCollectionResponse, error) {
	req := &milvuspb.DescribeCollectionRequest{
		Base: commonpbutil.NewMsgBase(
			commonpbutil.WithMsgType(commonpb.MsgType_DescribeCollection),
		),
		DbName:         database,
		CollectionName: collectionName,
		CollectionID:   collectionID,
	}
	coll, err := m.mixCoord.DescribeCollection(ctx, req)
	if err != nil {
		return nil, err
	}
	if err = merr.Error(coll.GetStatus()); err != nil {
		return nil, err
	}
	return coll, nil
}

func (m *MetaCache) showPartitions(ctx context.Context, DBName string, collectionName string, collectionID typeutil.UniqueID) (*milvuspb.ShowPartitionsResponse, error) {
	req := &milvuspb.ShowPartitionsRequest{
		Base: commonpbutil.NewMsgBase(
			commonpbutil.WithMsgType(commonpb.MsgType_ShowPartitions),
		),
		DbName:         DBName,
		CollectionName: collectionName,
		CollectionID:   collectionID,
	}

	partitions, err := m.mixCoord.ShowPartitions(ctx, req)
	if err != nil {
		return nil, err
	}

	if err := merr.Error(partitions.GetStatus()); err != nil {
		return nil, err
	}

	// The response shape is produced by the coordinator, not the caller: a
	// misaligned array is backend metadata inconsistency, not user input.
	if len(partitions.PartitionIDs) != len(partitions.PartitionNames) {
		return nil, merr.WrapErrServiceInternalMsg("partition ids len: %d doesn't equal Partition name len %d",
			len(partitions.PartitionIDs), len(partitions.PartitionNames))
	}
	if len(partitions.PartitionNames) != len(partitions.CreatedTimestamps) ||
		len(partitions.PartitionNames) != len(partitions.CreatedUtcTimestamps) {
		return nil, merr.WrapErrServiceInternalMsg(
			"partition names and timestamps number is not aligned, response: %s",
			partitions.String(),
		)
	}

	return partitions, nil
}

func (m *MetaCache) describeDatabase(ctx context.Context, DBName string) (*rootcoordpb.DescribeDatabaseResponse, error) {
	req := &rootcoordpb.DescribeDatabaseRequest{
		DbName: DBName,
	}

	resp, err := m.mixCoord.DescribeDatabase(ctx, req)
	if err = merr.CheckRPCCall(resp, err); err != nil {
		return nil, err
	}

	return resp, nil
}

// parsePartitionsInfo parses a slice of *PartitionInfo into compact PartitionInfos.
func parsePartitionsInfo(infos []*PartitionInfo, hasPartitionKey bool) *PartitionInfos {
	entries := make([]PartitionInfo, 0, len(infos))
	for _, info := range infos {
		if info != nil {
			entries = append(entries, *info)
		}
	}
	return parsePartitionsValueInfo(entries, hasPartitionKey)
}

func parsePartitionsValueInfo(entries []PartitionInfo, hasPartitionKey bool) *PartitionInfos {
	result := &PartitionInfos{
		PartitionInfos: entries,
	}
	if len(entries) > partitionLinearScanThreshold {
		name2Idx := make(map[string]int, len(entries))
		for i := range entries {
			name2Idx[entries[i].Name] = i
		}
		result.name2Idx = name2Idx
	}

	if !hasPartitionKey {
		return result
	}

	// Make sure the order of the partition names got every time is the same
	partitionNames := make([]string, len(entries))
	for i := range entries {
		partitionName := entries[i].Name
		splits := strings.Split(partitionName, "_")
		if len(splits) < 2 {
			mlog.Info(context.TODO(), "partition group not in partitionKey pattern", mlog.String("partitionName", partitionName))
			return result
		}
		index, err := strconv.ParseInt(splits[len(splits)-1], 10, 64)
		if err != nil {
			mlog.Info(context.TODO(), "partition group not in partitionKey pattern", mlog.String("partitionName", partitionName), mlog.Err(err))
			return result
		}
		// Defense against anomalous ShowPartitions metadata (e.g. a "_3" suffix
		// with only two partitions): a raw index into partitionNames would panic.
		// Degrade to the unindexed result, like the sibling
		// typeutil.RearrangePartitionsForPartitionKey.
		if index < 0 || index >= int64(len(entries)) {
			mlog.Info(context.TODO(), "partition group index out of range for partitionKey pattern",
				mlog.String("partitionName", partitionName), mlog.Int64("index", index), mlog.Int("partitionCount", len(entries)))
			return result
		}
		partitionNames[index] = partitionName
	}

	result.IndexedPartitionNames = partitionNames
	return result
}

func ParsePartitionsInfo(infos []*PartitionInfo, hasPartitionKey bool) *PartitionInfos {
	return parsePartitionsInfo(infos, hasPartitionKey)
}

// removeCollectionByAliasLocked, when alias is a cached alias hint in database,
// invalidates the collection it currently resolves to (by id).
// Caller must hold fillMu.Lock() and idxMu.Lock() (and NO shard lock).
func (m *MetaCache) removeCollectionByAliasLocked(ctx context.Context, database, alias string) bool {
	aliases, ok := m.aliasInfo[database]
	if !ok {
		return false
	}
	target, ok := aliases[alias]
	if !ok || target == "" {
		return false
	}
	if ids, ok := m.nameIdx[database]; ok {
		if id, ok := ids[target]; ok {
			m.removeCollectionByIDIdxLocked(ctx, id)
			return true
		}
	}
	// Defense against stray alias hint whose target is missing from nameIdx.
	delete(aliases, alias)
	if len(aliases) == 0 {
		delete(m.aliasInfo, database)
	}
	return true
}

func (m *MetaCache) RemoveCollection(ctx context.Context, database, collectionName string) {
	// Invalidation: drain in-flight fills first, see fillMu.
	m.fillMu.Lock()
	defer m.fillMu.Unlock()
	m.idxMu.Lock()

	// All hint buckets are keyed by the normalized database.
	database = normalizeDBName(database)
	evicted := false
	if ids, ok := m.nameIdx[database]; ok {
		if id, ok := ids[collectionName]; ok {
			if _, ok := m.removeCollectionByIDIdxLocked(ctx, id); ok {
				evicted = true
			}
		}
	}
	// The name may be an alias (alias DDL from an older rootcoord broadcasts
	// only the alias name); resolve it to its target and evict that primary
	// entry too.
	if m.removeCollectionByAliasLocked(ctx, database, collectionName) {
		evicted = true
	}
	m.idxMu.Unlock()

	if evicted {
		m.reportSizeMetrics()
	}
	mlog.Debug(ctx, "remove collection", mlog.String("db", database), mlog.String("collection", collectionName))
}

// InvalidateCollectionMeta applies every O(1) mutation carried by one cache
// expiration request under one fillMu/idxMu critical section, locking at most
// one shard at a time (at most 3 IDs).
func (m *MetaCache) InvalidateCollectionMeta(
	ctx context.Context,
	database string,
	collectionName string,
	collectionID typeutil.UniqueID,
	removeAlias bool,
) []string {
	m.fillMu.Lock()
	defer m.fillMu.Unlock()
	m.idxMu.Lock()

	database = normalizeDBName(database)
	ids := make([]typeutil.UniqueID, 0, 3)
	seenIDs := make(map[typeutil.UniqueID]struct{}, 3)
	addID := func(id typeutil.UniqueID) {
		if id == 0 {
			return
		}
		if _, ok := seenIDs[id]; ok {
			return
		}
		seenIDs[id] = struct{}{}
		ids = append(ids, id)
	}

	if collectionName != "" {
		if names, ok := m.nameIdx[database]; ok {
			addID(names[collectionName])
		}
		if aliases, ok := m.aliasInfo[database]; ok {
			if target := aliases[collectionName]; target != "" {
				if names, ok := m.nameIdx[database]; ok {
					addID(names[target])
				}
			}
		}
	}
	addID(collectionID)

	removedNames := make([]string, 0, len(ids))
	anyEvicted := false
	for _, id := range ids {
		shard := m.shardFor(id)
		shard.mu.Lock()
		if name, ok := m.evictCollectionEntryLocked(shard, id, metrics.MetaCacheEvictReasonDDL); ok {
			anyEvicted = true
			if name != "" {
				removedNames = append(removedNames, name)
			}
			shard.maybeShrinkMapsLocked()
		}
		shard.mu.Unlock()
	}

	if h := m.testHookInvalidateCollectionMetaMidMutation; h != nil {
		h()
	}
	if removeAlias && collectionName != "" {
		m.removeAliasLocked(database, collectionName)
	}
	m.idxMu.Unlock()

	if anyEvicted {
		m.reportSizeMetrics()
	}

	mlog.Debug(ctx, "invalidated collection meta cache",
		mlog.String("db", database),
		mlog.String("collection", collectionName),
		mlog.Int64("id", collectionID),
		mlog.Bool("removeAlias", removeAlias),
		mlog.Strings("removedCollections", removedNames))
	return removedNames
}

func (m *MetaCache) RemoveCollectionsByID(ctx context.Context, collectionID typeutil.UniqueID) []string {
	// Invalidation: drain in-flight fills first, see fillMu.
	m.fillMu.Lock()
	defer m.fillMu.Unlock()
	m.idxMu.Lock()
	names, evicted := m.removeCollectionByIDIdxLocked(ctx, collectionID)
	m.idxMu.Unlock()
	if evicted {
		m.reportSizeMetrics()
	}
	return names
}

// evictCollectionEntryLocked is THE single eviction routine: it removes the
// primary entry and everything the entry owns, all O(1)-reachable from the
// entry in hand:
//  1. its declared alias hints (and deletes empty aliasInfo[db]);
//  2. its name hint, only while it still points at this id (and deletes empty nameIdx[db]);
//  3. its partition list and S3-FIFO queue node.
//
// EVERY deletion from shard.collections must go through here.
// Caller must hold idxMu.Lock() and shard.mu.Lock() (in that exact order).
func (m *MetaCache) evictCollectionEntryLocked(shard *metaCacheShard, collectionID typeutil.UniqueID, reason string) (string, bool) {
	node, ok := shard.collections[collectionID]
	if !ok {
		return "", false
	}
	entry := node.info
	name := ""
	db := ""
	if entry != nil {
		if entry.Schema != nil {
			name = entry.Schema.GetName()
		}
		db = normalizeDBName(entry.DBName)
		if aliases, ok := m.aliasInfo[db]; ok {
			for _, alias := range entry.Aliases {
				if aliases[alias] == name {
					delete(aliases, alias)
				}
			}
			if len(aliases) == 0 {
				delete(m.aliasInfo, db)
			}
		}
		if ids, ok := m.nameIdx[db]; ok && ids[name] == collectionID {
			delete(ids, name)
			if len(ids) == 0 {
				delete(m.nameIdx, db)
			}
		}
	}

	if node.elem != nil {
		if node.queueKind == queueSmall {
			shard.smallQueue.Remove(node.elem)
		} else {
			shard.mainQueue.Remove(node.elem)
		}
		node.elem = nil
	}

	m.stalePartitionCacheLocked(shard, collectionID, reason)
	delete(shard.collections, collectionID)
	m.totalEntries.Add(-1)
	if reason != "" {
		recordEvictionMetric(metrics.MetaCacheTypeCollection, reason)
	}
	return name, true
}

func (m *MetaCache) removeCollectionByIDIdxLocked(ctx context.Context, collectionID typeutil.UniqueID) ([]string, bool) {
	var collNames []string
	shard := m.shardFor(collectionID)
	shard.mu.Lock()
	name, evicted := m.evictCollectionEntryLocked(shard, collectionID, metrics.MetaCacheEvictReasonDDL)
	if evicted {
		if name != "" {
			collNames = append(collNames, name)
		}
		shard.maybeShrinkMapsLocked()
	}
	shard.mu.Unlock()
	mlog.Debug(ctx, "remove collection by id", mlog.Int64("id", collectionID),
		mlog.Strings("collection", collNames))
	return collNames, evicted
}

func (m *MetaCache) RemoveDatabase(ctx context.Context, database string) {
	database = normalizeDBName(database)
	mlog.Debug(ctx, "remove database", mlog.String("name", database))
	// Invalidation: drain in-flight fills first, then O(1) detach the db's hint
	// buckets under fillMu.Lock() -> idxMu.Lock(), release both locks, and walk
	// primary shards in batches outside fillMu.
	m.fillMu.Lock()
	m.idxMu.Lock()
	bucket := m.nameIdx[database]
	delete(m.dbInfo, database)
	delete(m.nameIdx, database)
	delete(m.aliasInfo, database)
	m.idxMu.Unlock()
	m.fillMu.Unlock()

	// Collect and group the doomed ids by shard OUTSIDE all locks.
	var byShard [metaCacheShardCount][]typeutil.UniqueID
	for _, id := range bucket {
		idx := shardIndex(id)
		byShard[idx] = append(byShard[idx], id)
	}

	if h := m.testHookRemoveDatabaseMidWindow; h != nil {
		h()
	}

	// O(the db's cached collections), batched per shard so each critical section
	// holds only idxMu + one shard lock for O(batch) work.
	const removeBatch = 1024
	evicted := 0
	for s := range byShard {
		ids := byShard[s]
		if len(ids) == 0 {
			continue
		}
		shard := &m.shards[s]
		for start := 0; start < len(ids); start += removeBatch {
			end := min(start+removeBatch, len(ids))
			m.idxMu.Lock()
			shard.mu.Lock()
			for _, id := range ids[start:end] {
				if _, ok := m.evictCollectionEntryLocked(shard, id, metrics.MetaCacheEvictReasonDDL); ok {
					evicted++
				}
			}
			shard.maybeShrinkMapsLocked()
			shard.mu.Unlock()
			m.idxMu.Unlock()
		}
	}
	if evicted > 0 {
		m.reportSizeMetrics()
	}
	mlog.Debug(ctx, "removed database collections", mlog.String("db", database), mlog.Int("evicted", evicted))
}

// RemoveDatabaseInfo invalidates only the database metadata entry. Drain the
// complete database-info singleflight lifecycle before deleting the write-back,
// so a DescribeDatabase issued before AlterDatabase cannot resurrect stale
// Properties after this method returns. Collection metadata is deliberately
// left untouched: AlterDatabase changes database Properties only.
func (m *MetaCache) RemoveDatabaseInfo(ctx context.Context, database string) {
	database = normalizeDBName(database)
	m.fillMu.Lock()
	defer m.fillMu.Unlock()

	m.idxMu.Lock()
	delete(m.dbInfo, database)
	m.idxMu.Unlock()

	mlog.Debug(ctx, "removed database info", mlog.String("db", database))
}

func (m *MetaCache) HasDatabase(ctx context.Context, database string) bool {
	database = normalizeDBName(database)
	m.idxMu.RLock()
	defer m.idxMu.RUnlock()
	if _, ok := m.dbInfo[database]; ok {
		return true
	}
	_, ok := m.nameIdx[database]
	return ok
}

func (m *MetaCache) GetDatabaseInfo(ctx context.Context, database string) (*DatabaseInfo, error) {
	database = normalizeDBName(database)
	dbInfo := m.safeGetDBInfo(database)
	if dbInfo != nil {
		return dbInfo, nil
	}

	// Keep the fill lock through singleflight cleanup, matching collection and
	// partition fills. RemoveDatabase/RemoveDatabaseInfo must not finish while a
	// new caller can still join a completed pre-invalidation database flight.
	m.fillMu.RLock()
	defer m.fillMu.RUnlock()
	dbInfo, err, _ := m.sfDB.Do(database, func() (*DatabaseInfo, error) {
		fillCtx, cancel := newFillContext(ctx)
		defer cancel()
		resp, err := m.describeDatabase(fillCtx, database)
		if err != nil {
			return nil, fillError(fillCtx, err)
		}

		m.idxMu.Lock()
		defer m.idxMu.Unlock()
		if m.dbInfo == nil {
			m.dbInfo = make(map[string]*DatabaseInfo)
		}
		dbInfo := &DatabaseInfo{
			DBID:             resp.GetDbID(),
			Properties:       resp.Properties,
			CreatedTimestamp: resp.GetCreatedTimestamp(),
		}
		m.dbInfo[database] = dbInfo
		return dbInfo, nil
	})

	// Symmetric with UpdateByName: a failed database-name resolution means the
	// caller named a database that does not exist — the user's input error, not a
	// system fault.
	return dbInfo, merr.WrapErrAsInputErrorWhen(err, merr.ErrDatabaseNotFound)
}

func (m *MetaCache) safeGetDBInfo(database string) *DatabaseInfo {
	database = normalizeDBName(database)
	m.idxMu.RLock()
	defer m.idxMu.RUnlock()
	db, ok := m.dbInfo[database]
	if !ok {
		return nil
	}
	return db
}

func (m *MetaCache) AllocID(ctx context.Context) (int64, error) {
	for {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		m.idLock.Lock()
		if m.idIndex < m.idCount {
			id := m.idStart + m.idIndex
			m.idIndex++
			m.idLock.Unlock()
			return id, nil
		}
		if m.idRefilling {
			done := m.idRefillDone
			m.idLock.Unlock()
			select {
			case <-done:
				continue
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		}
		done := make(chan struct{})
		m.idRefilling, m.idRefillDone = true, done
		m.idLock.Unlock()
		if err := m.refillIDs(ctx, done); err != nil {
			return 0, err
		}
		// Even if the caller expired during a successful RPC, its allocation
		// is now cached. Recheck ctx before consuming an ID.
	}
}

func (m *MetaCache) refillIDs(ctx context.Context, done chan struct{}) error {
	var allocated *rootcoordpb.AllocIDResponse
	defer func() {
		m.idLock.Lock()
		if allocated != nil {
			m.idStart, m.idCount, m.idIndex = allocated.GetID(), int64(allocated.GetCount()), 0
		}
		m.idRefilling, m.idRefillDone = false, nil
		close(done)
		m.idLock.Unlock()
	}()

	resp, err := m.mixCoord.AllocID(ctx, &rootcoordpb.AllocIDRequest{Count: 1000000})
	if err := merr.CheckRPCCall(resp, err); err != nil {
		mlog.Warn(ctx, "Refreshing ID cache from rootcoord failed", mlog.Err(err))
		return err
	}
	if resp.GetCount() == 0 {
		return merr.WrapErrServiceInternalMsg("RootCoord returned an empty ID allocation")
	}
	allocated = resp
	return nil
}

func (m *MetaCache) RemovePartition(ctx context.Context, database string, collectionID typeutil.UniqueID, collectionName string, partitionName string) {
	// Invalidation: drain in-flight fills first, see fillMu.
	m.fillMu.Lock()
	defer m.fillMu.Unlock()
	m.idxMu.Lock()

	id := collectionID
	if id == 0 && collectionName != "" {
		db := normalizeDBName(database)
		resolved := collectionName
		if aliasDB, ok := m.aliasInfo[db]; ok {
			if target, ok := aliasDB[collectionName]; ok && target != "" {
				resolved = target
			}
		}
		if ids, ok := m.nameIdx[db]; ok {
			id = ids[resolved]
		}
	}
	evicted := false
	if id != 0 {
		shard := m.shardFor(id)
		shard.mu.Lock()
		if _, ok := m.evictCollectionEntryLocked(shard, id, metrics.MetaCacheEvictReasonDDL); ok {
			evicted = true
		}
		// Drop the partition list unconditionally. Idempotent when the primary path
		// already cleaned it.
		if m.stalePartitionCacheLocked(shard, id, metrics.MetaCacheEvictReasonDDL) {
			evicted = true
		}
		if evicted {
			shard.maybeShrinkMapsLocked()
		}
		shard.mu.Unlock()
	}
	m.idxMu.Unlock()

	if evicted {
		m.reportSizeMetrics()
	}

	mlog.Debug(ctx, "remove partition", mlog.String("db", database), mlog.Int64("collectionID", id), mlog.String("collection", collectionName), mlog.String("partition", partitionName))
}

// stalePartitionCacheLocked drops a collection's partition list from its shard.
// Caller must hold shard.mu.Lock(). Returns true if an entry existed.
func (m *MetaCache) stalePartitionCacheLocked(shard *metaCacheShard, collectionID typeutil.UniqueID, reason string) bool {
	m.sfPartitionCache.Forget(buildPartitionCacheKey(collectionID))
	if _, ok := shard.partitionCache[collectionID]; !ok {
		return false
	}
	delete(shard.partitionCache, collectionID)
	m.totalPartEntries.Add(-1)
	if reason != "" {
		recordEvictionMetric(metrics.MetaCacheTypePartition, reason)
	}
	return true
}

func (m *MetaCache) Close() {
	m.closeOnce.Do(func() {
		m.trimMu.Lock()
		m.closed = true
		if m.stopCh != nil {
			close(m.stopCh)
		}
		m.trimMu.Unlock()

		// Unwatch outside trimMu to avoid any lock-order inversion with
		// config.EventDispatcher -> configHandler -> scheduleTrim.
		if m.configHandler != nil {
			params := paramtable.Get()
			params.Unwatch(params.ProxyCfg.MetaCacheEvictionEnabled.Key, m.configHandler)
			params.Unwatch(params.ProxyCfg.MetaCacheMaxCollections.Key, m.configHandler)
		}

		m.trimWG.Wait()
	})
}
