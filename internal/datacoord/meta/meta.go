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

// Package datacoord contains core functions in datacoord
package meta

import (
	"context"
	"fmt"
	"math"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/broker"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	datacoordkv "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/segmentutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/lock"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type CompactionMeta interface {
	GetProducerChangeGroup(source model.SegmentChangeSource, jobID int64, channel string) *model.SegmentChangeGroup
	StageAdmittedChange(ctx context.Context, group *model.SegmentChangeGroup, admitted bool, operators ...UpdateOperator) (*model.SegmentChangeGroup, bool, error)
	AbortProducerChange(ctx context.Context, group *model.SegmentChangeGroup, reason string) error
	RecomputeCompactionDataView(ctx context.Context, collectionID int64)
	GetCompactionChangeGroup(task *datapb.CompactionTask) (*model.SegmentChangeGroup, error)
	ReserveGroupSort(task *datapb.CompactionTask) bool
	UnpublishedSegmentMembers(ctx context.Context, collectionID int64) typeutil.UniqueSet
	GetSegmentChangeGroupBySegmentID(ctx context.Context, segmentID int64) *model.SegmentChangeGroup
	SegmentChangeL0Channels(copyCollectionIDs []int64) typeutil.Set[string]
	CompactionContext() context.Context
	CommitSegmentManifests(context.Context, []SegmentManifestCommit, ...UpdateOperator) error
	CommitSegmentManifest(context.Context, SegmentManifestCommit) error
	GetCollection(collectionID UniqueID) *CollectionInfo
	GetCompactionTo(segmentID int64) ([]*SegmentInfo, bool)
	CompactionStorageRoot() string
	GetSegment(ctx context.Context, segID UniqueID) *SegmentInfo
	GetSegmentInfos(segIDs []UniqueID) []*SegmentInfo
	SelectSegments(ctx context.Context, filters ...SegmentFilter) []*SegmentInfo
	GetHealthySegment(ctx context.Context, segID UniqueID) *SegmentInfo
	UpdateSegmentsInfo(ctx context.Context, operators ...UpdateOperator) error
	SetSegmentsCompacting(ctx context.Context, segmentID []int64, compacting bool)
	CheckAndSetSegmentsCompacting(ctx context.Context, segmentIDs []int64) (bool, bool)
	CompleteCompactionMutation(ctx context.Context, t *datapb.CompactionTask, result *datapb.CompactionPlanResult) ([]*SegmentInfo, error)
	ValidateSegmentStateBeforeCompleteCompactionMutation(t *datapb.CompactionTask) error

	GetFileResources(ctx context.Context, resourceIDs ...int64) ([]*internalpb.FileResourceInfo, error)
}

var _ CompactionMeta = (*Meta)(nil)

type Meta struct {
	Ctx     context.Context
	Catalog metastore.GenericCatalog

	// metaStore is the shared MetaStore — the backbone for segments, collections,
	// channel checkpoints, file resources, and catalog persistence.
	MetaStore metacache.MetaStore
	// Installed by Coordinator before background planning starts. Standalone
	// metadata users can continue using their supplied collection snapshots.
	PreparationSchema func(context.Context, int64, *schemapb.CollectionSchema) (*schemapb.CollectionSchema, error)

	Segments *SegmentsInfo // segment id to segment info
	// segmentLocks are the segment writer locks (see segment_locks.go). The
	// Onces initialize them and segmentManifestLocks for a meta built without
	// newMeta.
	segmentLocks             *lock.KeyLock[int64]
	segmentLocksOnce         sync.Once
	segmentManifestLocksOnce sync.Once
	// segmentManifestLocks serializes the full StorageV3 manifest commit for a
	// segment. It must be acquired before the segment writer locks. Manifest
	// I/O runs outside them; the final full-record catalog write and memory
	// publication run under them.
	segmentManifestLocks   *lock.KeyLock[int64]
	copyResultLocksOnce    sync.Once
	copyResultLocks        *lock.KeyLock[int64]
	ManifestCommitExecutor *manifestCommitExecutor
	manifestCopyOnce       sync.Once
	manifestCopySlots      *semaphore.Weighted
	manifestCopyLimit      int
	manifestReadOnce       sync.Once
	manifestReadSlots      *semaphore.Weighted
	DataViewManager        DataViewManager
	StreamingNodeCatalog   metastore.StreamingNodeCataLog

	ChannelSync  *channelSync
	ChunkManager storage.ChunkManager

	IndexCatalog         SegmentIndexCatalog
	Broker               broker.Broker
	CompactionProtection CompactionProtection
	PartitionStats       PartitionStatsPublication
	quotaMetricsMu       sync.Mutex
	quotaDisplay         *quotaDisplayCache

	// groupMu guards segmentChangeGroups and its reverse indexes. A write that
	// also writes segments takes it after their writer locks.
	groupMu sync.RWMutex
	// segmentChangeGroups is the in-memory table of SegmentChangeGroup, keyed by
	// groupID and guarded by groupMu (the group record composes into the same
	// catalog txn as segment writes). The reverse
	// indexes map an ALIVE (STAGED/READY) group's referenced segments to their
	// owning group for cheap "is this segment claimed" lookups and to enforce
	// the anti-duplication invariant (an L1/L2 segment may be referenced — as a
	// member or a superseded parent — by at most one alive group):
	//   - stagedSegmentToGroup:    new_segment (member)     -> groupID
	//   - supersededSegmentToGroup: superseded (parent)      -> groupID
	//   - segmentChangeSuccessors: predecessor groupID -> number of persisted
	//     successor groups; a predecessor cannot be deleted while this is nonzero.
	segmentChangeGroups       map[int64]*model.SegmentChangeGroup
	stagedSegmentToGroup      map[int64]int64
	supersededSegmentToGroup  map[int64]int64
	unpublishedSegmentToGroup map[int64]int64
	segmentChangeSuccessors   map[int64]int
	groupNotifications        groupNotificationQueue

	specialGroupsMu           sync.RWMutex
	specialGroups             map[ClusterScopeKey]int64
	clusterDeltaMu            sync.Mutex
	clusterDeltaLedger        *ClusterDeltaLedger
	clusterSnapshotCacheMu    sync.Mutex
	clusterSnapshotCache      map[string]*clusterutil.Snapshot
	clusterSnapshotCacheOrder []string
}

// DeltaLedger returns the pure inline double-buffer CompactionDelta ledger for this Meta instance.
func (m *Meta) DeltaLedger() *ClusterDeltaLedger {
	if m == nil {
		return nil
	}
	m.clusterDeltaMu.Lock()
	defer m.clusterDeltaMu.Unlock()
	if m.clusterDeltaLedger == nil {
		m.clusterDeltaLedger = NewClusterDeltaLedger()
	}
	return m.clusterDeltaLedger
}

// collectionInfo is DataCoord's name for the collection metadata held in the
// shared metacache. It is an alias, not a copy: the store owns the type, since
// QueryCoord reads the same records through metacache.MetaView.
type CollectionInfo = metacache.CollectionInfo

type channelSync struct {
	channelLocks *lock.KeyLock[string]
}

func NewChannelSync() *channelSync {
	return &channelSync{
		channelLocks: lock.NewKeyLock[string](),
	}
}

type dbInfo struct {
	ID         int64
	Name       string
	Properties []*commonpb.KeyValuePair
}

func (m *Meta) CloseManifestCommitExecutor() {
	if m.ManifestCommitExecutor != nil {
		m.ManifestCommitExecutor.Close()
	}
}

func isNilInterface(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Ptr, reflect.Slice:
		return rv.IsNil()
	default:
		return false
	}
}

// NewMeta creates meta from provided `kv.TxnKV`
func NewMeta(ctx context.Context, catalog metastore.GenericCatalog, chunkManager storage.ChunkManager, metaStore metacache.MetaStore, broker broker.Broker, loadDomainMetas DomainMetaLoader) (*Meta, error) {
	if isNilInterface(catalog) {
		catalog = nil
	}
	if isNilInterface(chunkManager) {
		chunkManager = nil
	}
	if isNilInterface(broker) {
		broker = nil
	}
	// RootCoord has loaded the collection view before DataCoord starts, so
	// its IDs (Dropping included) drive per-collection loading in both
	// MetaStore.LoadFromCatalog and indexMeta.
	var collectionIDs []int64
	if !isNilInterface(metaStore) {
		collectionIDs = metaStore.GetCollectionIDs()
	}

	var (
		indexCatalog SegmentIndexCatalog
		protection   CompactionProtection
	)

	// Construct meta struct first. MetaStore.LoadFromCatalog runs in parallel with domain meta loading.
	commitConcurrency := paramtable.Get().DataCoordCfg.ManifestCommitConcurrency.GetAsInt()
	mt := &Meta{
		ManifestCommitExecutor:    NewManifestCommitExecutor(commitConcurrency),
		Ctx:                       ctx,
		Catalog:                   catalog,
		MetaStore:                 metaStore,
		Segments:                  NewSegmentsInfo(metaStore),
		segmentLocks:              lock.NewKeyLock[int64](),
		segmentManifestLocks:      lock.NewKeyLock[int64](),
		ChannelSync:               NewChannelSync(),
		ChunkManager:              chunkManager,
		Broker:                    broker,
		segmentChangeGroups:       make(map[int64]*model.SegmentChangeGroup),
		stagedSegmentToGroup:      make(map[int64]int64),
		supersededSegmentToGroup:  make(map[int64]int64),
		unpublishedSegmentToGroup: make(map[int64]int64),
		segmentChangeSuccessors:   make(map[int64]int),
	}

	initialized := false
	defer func() {
		if !initialized {
			mt.CloseManifestCommitExecutor()
		}
	}()

	g, _ := errgroup.WithContext(ctx)

	if loadDomainMetas != nil {
		g.Go(func() error {
			var err error
			indexCatalog, protection, err = loadDomainMetas(ctx, collectionIDs)
			return err
		})
	}

	var (
		scg  map[int64]*model.SegmentChangeGroup
		stag map[int64]int64
		sup  map[int64]int64
	)

	// MetaStore.LoadFromCatalog loads segments + channel checkpoints in parallel with domain meta loading.
	if !isNilInterface(metaStore) {
		g.Go(func() error {
			return metaStore.LoadFromCatalog(ctx, collectionIDs, mt.segmentLoadNormalizer())
		})
	}

	if err := g.Wait(); err != nil {
		return nil, err
	}

	// Segments entered the store directly, so seed the DataCoord-side state
	// (compaction relations, per-segment transient state) they skipped.
	if !isNilInterface(metaStore) {
		mt.Segments.RebuildFromStore()
	}

	// Install the index catalog and compaction protection after all goroutines complete
	if isNilInterface(indexCatalog) {
		indexCatalog = nil
	}
	if isNilInterface(protection) {
		protection = nil
	}
	mt.IndexCatalog = indexCatalog
	if indexCatalog != nil {
		indexCatalog.SetCollectionSchemaGetter(func(collectionID UniqueID) *schemapb.CollectionSchema {
			collection := mt.GetCollection(collectionID)
			if collection == nil {
				return nil
			}
			return collection.Schema
		})
	}
	if protection != nil {
		mt.CompactionProtection = protection
	}

	// Index inventory is recovered from catalog rows and segment summaries in
	// both write modes. Manifest files are opened only by artifact consumers.
	if source, ok := mt.IndexCatalog.(interface {
		UseSegmentSummaries(metacache.MetaView) error
	}); ok {
		if err := source.UseSegmentSummaries(mt.MetaStore); err != nil {
			return nil, err
		}
	}

	// Segment change groups load AFTER segments are in memory: the recovery
	// index build exempts L0 superseded parents, which requires segment levels
	// (MetaStore must be populated by LoadFromCatalog above).
	var loadErr error
	scg, stag, sup, loadErr = mt.loadSegmentChangeGroups(ctx)
	if loadErr != nil {
		return nil, loadErr
	}
	mt.segmentChangeGroups = scg
	mt.stagedSegmentToGroup = stag
	mt.supersededSegmentToGroup = sup
	mt.rebuildSegmentChangeSuccessorsLocked()
	var rawLedgerEntries []metastore.ClusterDeltaLedgerEntry
	hasLedgerCatalog := false
	if ledgerCatalog, ok := catalog.(interface {
		ListClusterDeltaLedgers(context.Context) ([]datacoordkv.PersistedClusterDeltaLedger, error)
	}); ok {
		hasLedgerCatalog = true
		persisted, err := ledgerCatalog.ListClusterDeltaLedgers(ctx)
		if err != nil {
			return nil, err
		}
		rawLedgerEntries = make([]metastore.ClusterDeltaLedgerEntry, 0, len(persisted))
		for _, item := range persisted {
			rawLedgerEntries = append(rawLedgerEntries, metastore.ClusterDeltaLedgerEntry{
				Scope:  item.Scope,
				Ledger: item.Ledger,
			})
		}
	} else if entryCatalog, ok := catalog.(interface {
		ListClusterDeltaLedgers(context.Context) ([]metastore.ClusterDeltaLedgerEntry, error)
	}); ok {
		hasLedgerCatalog = true
		var err error
		rawLedgerEntries, err = entryCatalog.ListClusterDeltaLedgers(ctx)
		if err != nil {
			return nil, err
		}
	}
	if hasLedgerCatalog {
		if !isNilInterface(metaStore) {
			liveEntries := make([]metastore.ClusterDeltaLedgerEntry, 0, len(rawLedgerEntries))
			orphanColls := make(map[int64]struct{})
			for _, entry := range rawLedgerEntries {
				if entry.Scope == nil {
					continue
				}
				collID := entry.Scope.GetCollectionId()
				if collID > 0 && mt.GetCollection(collID) == nil {
					orphanColls[collID] = struct{}{}
					continue
				}
				liveEntries = append(liveEntries, entry)
			}
			for orphanCollID := range orphanColls {
				if delErr := catalog.Update(ctx, metastore.DeleteCollectionClusterDeltaLedgers(orphanCollID)); delErr != nil {
					mlog.Warn(ctx, "failed to prune dropped-collection cluster delta ledgers during NewMeta recovery",
						mlog.Int64("collectionID", orphanCollID), mlog.Err(delErr))
				}
			}
			rawLedgerEntries = liveEntries
		}
		mt.DeltaLedger().LoadPersisted(rawLedgerEntries)
	}
	for _, grp := range mt.segmentChangeGroups {
		if grp == nil || grp.IsTerminal() || grp.SourceJobID <= 0 {
			continue
		}
		if grp.HasCluster() && grp.Cluster.Scope() != nil && grp.Cluster.BaseSnapshotVersion > 0 {
			mt.DeltaLedger().RegisterInflight(grp.Cluster.Scope(), grp.SourceJobID, grp.Cluster.BaseSnapshotVersion)
		} else if grp.ClusterDelta != nil && grp.ClusterDelta.Scope != nil && grp.ClusterDelta.BaseSnapshotVersion > 0 {
			mt.DeltaLedger().RegisterInflight(grp.ClusterDelta.Scope, grp.SourceJobID, grp.ClusterDelta.BaseSnapshotVersion)
		} else {
			var superseded []*SegmentInfo
			for _, sid := range grp.SupersededSegmentIDs {
				if seg := mt.Segments.GetSegment(sid); seg != nil && seg.GetClusterGroupId() > 0 && seg.GetClusterSnapshotVersion() > 0 {
					superseded = append(superseded, seg)
				}
			}
			if minVer := minPositiveClusterSnapshotVersion(superseded); minVer > 0 {
				if coll := mt.GetCollection(grp.CollectionID); coll != nil {
					partID := grp.PartitionID
					vch := grp.VChannel
					if partID <= 0 {
						partID = superseded[0].GetPartitionID()
					}
					if vch == "" {
						vch = superseded[0].GetInsertChannel()
					}
					if f := mt.ResolveScopeClusteringKeyField(grp.CollectionID, partID, vch, coll.Schema, superseded...); f != nil {
						if partID > 0 && vch != "" {
							mt.DeltaLedger().RegisterInflight(&clusteringpb.ClusterScope{
								CollectionId: grp.CollectionID,
								PartitionId:  partID,
								Channel:      vch,
								FieldId:      f.GetFieldID(),
							}, grp.SourceJobID, minVer)
						}
					}
				}
			}
		}
	}

	initialized = true
	return mt, nil
}

// segmentLoadNormalizer prepares each segment read back from the catalog
// before it enters the shared store: it materializes Stats (as NewSegmentInfo
// does for segments created at runtime, so later readers do not recompute it
// from the binlogs on every access) and, on local storage, rewrites V3
// manifest paths. Returning an error keeps the whole load from installing
// anything, so invalid metadata never reaches the segment cache.
func (m *Meta) segmentLoadNormalizer() metacache.SegmentNormalizer {
	local, localStorage := m.ChunkManager.(*storage.LocalChunkManager)
	return func(segment *datapb.SegmentInfo) (*datapb.SegmentInfo, error) {
		// The caller owns the proto the catalog handed back, so any rewrite
		// happens on a copy.
		normalized := segment
		clone := func() {
			if normalized == segment {
				normalized = proto.Clone(segment).(*datapb.SegmentInfo)
			}
		}
		if segment.GetStats() == nil {
			clone()
			normalized.Stats = storage.BuildStatsFromFieldBinlogs(segment.GetBinlogs(), segment.GetStatslogs(),
				segment.GetBm25Statslogs(), segment.GetDeltalogs())
		}
		// A segment persisted before the row-count reconciliation existed can
		// carry a stale NumOfRows; correct it once, on the way in.
		if segment.GetStorageVersion() != storage.StorageV3 && segment.GetManifestPath() == "" {
			if corrected := segmentutil.CalcRowCountFromBinLog(segment); corrected > 0 && corrected != segment.GetNumOfRows() {
				clone()
				normalized.NumOfRows = corrected
			}
		}
		// An older DataCoord can preserve unknown proto fields while replacing
		// the manifest. A matching row count cannot authenticate those fields.
		if sizes := normalized.GetStats().GetFieldLogicalSizes(); sizes.GetVersion() == storage.FieldLogicalSizeVersion && (m.GetCollection(normalized.GetCollectionID()).IsExternal() || SegmentFieldLogicalSizes(normalized) == nil) {
			clone()
			ClearFieldLogicalSizes(normalized)
		}
		if !localStorage || segment.GetStorageVersion() != storage.StorageV3 {
			return normalized, nil
		}
		manifestPath, err := NormalizeLocalManifestPath(segment.GetManifestPath(), local.RootPath(),
			Params.MinioCfg.RootPath.GetValue(), segment.GetCollectionID(), segment.GetPartitionID(), segment.GetID())
		if err != nil {
			return nil, err
		}
		if manifestPath != segment.GetManifestPath() {
			clone()
			moveFieldLogicalSizes(normalized, manifestPath)
		}
		return normalized, nil
	}
}

// GetCollection returns the collection from the shared CollectionSource,
// including a Dropping one (check IsCreated). nil means the source has no
// such collection.
func (m *Meta) GetCollection(collectionID UniqueID) *CollectionInfo {
	coll, ok := m.MetaStore.GetCollection(collectionID)
	if !ok {
		return nil
	}
	return coll
}

// GetCollectionByName resolves a collection name or alias in dbName.
func (m *Meta) GetCollectionByName(dbName, name string) *CollectionInfo {
	coll, ok := m.MetaStore.GetCollectionByName(dbName, name)
	if !ok {
		return nil
	}
	return coll
}

// GetCollectionOrNotFound is GetCollection with a miss reported as
// ErrCollectionNotFound, as RootCoord's internal describe does. A Dropping
// collection is returned with its State.
func (m *Meta) GetCollectionOrNotFound(collectionID UniqueID) (*CollectionInfo, error) {
	coll := m.GetCollection(collectionID)
	if coll == nil {
		return nil, merr.WrapErrCollectionNotFound(collectionID)
	}
	return coll, nil
}

// GetCollections returns the Created collections, the ones DataCoord serves.
func (m *Meta) GetCollections() []*CollectionInfo {
	return lo.Filter(m.MetaStore.GetCollections(), func(c *CollectionInfo, _ int) bool {
		return c.IsCreated()
	})
}

// GetAllCollections returns every published collection, Dropping ones
// included until RootCoord removes them.
func (m *Meta) GetAllCollections() []*CollectionInfo {
	return m.MetaStore.GetCollections()
}

// GetSegmentsChanPart returns segments organized in Channel-Partition dimension with selector applied
// TODO: Move this function to the compaction module after reorganizing the DataCoord modules.
func GetSegmentsChanPart(m *Meta, collectionID int64, filters ...SegmentFilter) []*ChanPartSegments {
	type dim struct {
		partitionID int64
		channelName string
	}

	mDimEntry := make(map[dim]*ChanPartSegments)

	filters = append(filters, WithCollection(collectionID))
	candidates := m.SelectSegments(context.Background(), filters...)
	for _, si := range candidates {
		d := dim{si.PartitionID, si.InsertChannel}
		entry, ok := mDimEntry[d]
		if !ok {
			entry = &ChanPartSegments{
				CollectionID: si.CollectionID,
				PartitionID:  si.PartitionID,
				ChannelName:  si.InsertChannel,
			}
			mDimEntry[d] = entry
		}
		entry.Segments = append(entry.Segments, si)
	}
	result := make([]*ChanPartSegments, 0, len(mDimEntry))
	for _, entry := range mDimEntry {
		result = append(result, entry)
	}
	return result
}

// GetNumRowsOfCollection returns total rows count of segments belongs to provided collection
func (m *Meta) GetNumRowsOfCollection(ctx context.Context, collectionID UniqueID) int64 {
	return m.countPublishedRows(collectionID, nil)
}

func getBinlogFileCount(s *datapb.SegmentInfo) int {
	stats := s.GetStats()
	cnt := int(stats.GetInsertBinlogCount() + stats.GetDeltaBinlogCount())
	// Statistics has no stat-file count; V3's empty statslogs array = 0
	// matches the manifest-driven layout, so the array path is correct.
	for _, fbs := range s.GetStatslogs() {
		cnt += len(fbs.Binlogs)
	}
	return cnt
}

// dbSegmentStateKey identifies an aggregate-mode series that GetQuotaInfo
// publishes per database and segment state.
type dbSegmentStateKey struct {
	dbName string
	state  commonpb.SegmentState
}

func (m *Meta) getQuotaInfoByScan() *metricsinfo.DataCoordQuotaMetrics {
	aggregateCollectionMetrics := metrics.IsCollectionLevelMetricsAggregateMode()
	collectionBinlogSize := make(map[UniqueID]int64)
	partitionBinlogSize := make(map[UniqueID]map[UniqueID]int64)
	collectionRowsNum := make(map[UniqueID]map[commonpb.SegmentState]int64)
	// collection id => l0 delta entry count
	collectionL0RowCounts := make(map[UniqueID]int64)

	var total int64
	storedBinlogSize := make(map[string]map[string]int64) // map[collectionID]map[segment_state]size
	binlogFileCount := make(map[string]int64)             // map[collectionID]count
	deltalogAggregates := make(map[string]*deltalogAggregate)
	coll2DbName := make(map[string]string)
	// Aggregate-mode metrics, per database and segment state or as one total.
	storedBinlogSizeByDB := make(map[dbSegmentStateKey]int64)
	storedRowsByDB := make(map[dbSegmentStateKey]int64)
	l0DeleteEntriesByDB := make(map[string]int64)
	l0DeltalogFilesByDB := make(map[string]int64)
	var totalBinlogFileCount int64

	m.Segments.RangeReused(func(segment *SegmentInfo) bool {
		segmentSize := segment.GetSegmentSize()
		if IsSegmentHealthy(segment) && !segment.GetIsImporting() {
			total += segmentSize
			collectionBinlogSize[segment.GetCollectionID()] += segmentSize

			partBinlogSize, ok := partitionBinlogSize[segment.GetCollectionID()]
			if !ok {
				partBinlogSize = make(map[int64]int64)
				partitionBinlogSize[segment.GetCollectionID()] = partBinlogSize
			}
			partBinlogSize[segment.GetPartitionID()] += segmentSize

			coll, ok := m.MetaStore.GetCollection(segment.GetCollectionID())
			if segment.GetLevel() == datapb.SegmentLevel_L0 {
				deltas := segment.getDeltaCount()
				collectionL0RowCounts[segment.GetCollectionID()] += deltas
				if aggregateCollectionMetrics && ok {
					l0DeleteEntriesByDB[coll.DatabaseName] += deltas
					l0DeltalogFilesByDB[coll.DatabaseName] += segment.EnsureStats().GetDeltaBinlogCount()
				}
			}
			if aggregateCollectionMetrics {
				if ok {
					key := dbSegmentStateKey{dbName: coll.DatabaseName, state: segment.GetState()}
					storedBinlogSizeByDB[key] += segmentSize
					storedRowsByDB[key] += segment.GetNumOfRows()
					totalBinlogFileCount += int64(getBinlogFileCount(segment.SegmentInfo))
				}
				return true
			}
			if ok {
				collIDStr := strconv.FormatInt(segment.GetCollectionID(), 10)
				coll2DbName[collIDStr] = coll.DatabaseName
				if _, ok := storedBinlogSize[collIDStr]; !ok {
					storedBinlogSize[collIDStr] = make(map[string]int64)
				}

				storedBinlogSize[collIDStr][segment.GetState().String()] += segmentSize
				binlogFileCount[collIDStr] += int64(getBinlogFileCount(segment.SegmentInfo))

				agg, ok := deltalogAggregates[collIDStr]
				if !ok {
					agg = &deltalogAggregate{dbName: coll.DatabaseName}
					deltalogAggregates[collIDStr] = agg
				}
				agg.observe(segment)
			}

			if _, ok := collectionRowsNum[segment.GetCollectionID()]; !ok {
				collectionRowsNum[segment.GetCollectionID()] = make(map[commonpb.SegmentState]int64)
			}
			collectionRowsNum[segment.GetCollectionID()][segment.GetState()] += segment.GetNumOfRows()
		}
		return true
	})

	info := &metricsinfo.DataCoordQuotaMetrics{
		TotalBinlogSize:      total,
		CollectionBinlogSize: collectionBinlogSize,
		PartitionsBinlogSize: partitionBinlogSize,
		CollectionL0RowCount: collectionL0RowCounts,
	}
	m.quotaMetricsMu.Lock()
	defer m.quotaMetricsMu.Unlock()
	if Params.QuotaConfig.CollectionStatsCacheEnabled.GetAsBool() {
		return info
	}

	// Reset to remove dropped collection
	metrics.DataCoordStoredBinlogSize.Reset()
	if aggregateCollectionMetrics {
		for key, size := range storedBinlogSizeByDB {
			metrics.DataCoordStoredBinlogSize.WithLabelValues(key.dbName, metrics.AllLabel, key.state.String()).Set(float64(size))
		}
	} else {
		for collectionID, state2Size := range storedBinlogSize {
			for state, size := range state2Size {
				metrics.DataCoordStoredBinlogSize.WithLabelValues(coll2DbName[collectionID], collectionID, state).Set(float64(size))
			}
		}
	}
	// Reset to remove dropped collection
	metrics.DataCoordSegmentBinLogFileCount.Reset()
	if aggregateCollectionMetrics {
		metrics.DataCoordSegmentBinLogFileCount.WithLabelValues(metrics.AllLabel).Set(float64(totalBinlogFileCount))
	} else {
		for collectionID, size := range binlogFileCount {
			metrics.DataCoordSegmentBinLogFileCount.WithLabelValues(collectionID).Set(float64(size))
		}
	}

	metrics.DataCoordNumStoredRows.Reset()
	if aggregateCollectionMetrics {
		for key, rows := range storedRowsByDB {
			metrics.DataCoordNumStoredRows.WithLabelValues(
				key.dbName, metrics.AllLabel, metrics.AllLabel, key.state.String()).Set(float64(rows))
		}
	} else {
		for collectionID, statesRows := range collectionRowsNum {
			coll, ok := m.MetaStore.GetCollection(collectionID)
			if ok {
				for state, rows := range statesRows {
					metrics.DataCoordNumStoredRows.WithLabelValues(coll.DatabaseName, strconv.FormatInt(collectionID, 10), coll.Schema.GetName(), state.String()).Set(float64(rows))
				}
			}
		}
	}

	metrics.DataCoordL0DeleteEntriesNum.Reset()
	if aggregateCollectionMetrics {
		for dbName, entriesNum := range l0DeleteEntriesByDB {
			metrics.DataCoordL0DeleteEntriesNum.WithLabelValues(dbName, metrics.AllLabel).Set(float64(entriesNum))
		}
		// Of the deltalog gauges only the L0 file count adds up across
		// collections; aggregate mode suppresses the quantile gauges.
		metrics.DataCoordL0DeltalogFileNum.Reset()
		for dbName, fileNum := range l0DeltalogFilesByDB {
			metrics.DataCoordL0DeltalogFileNum.WithLabelValues(dbName, metrics.AllLabel).Set(float64(fileNum))
		}
	} else {
		for collectionID, entriesNum := range collectionL0RowCounts {
			coll, ok := m.MetaStore.GetCollection(collectionID)
			if ok {
				metrics.DataCoordL0DeleteEntriesNum.WithLabelValues(coll.DatabaseName, strconv.FormatInt(collectionID, 10)).Set(float64(entriesNum))
			}
		}
		reportDeltalogMetrics(deltalogAggregates)
	}

	return info
}

func (m *Meta) getAllCollectionNumRowsByScan() map[int64]int64 {
	ret := make(map[int64]int64)
	m.Segments.RangeReused(func(segment *SegmentInfo) bool {
		if IsSegmentHealthy(segment) {
			ret[segment.GetCollectionID()] += segment.GetNumOfRows()
		}
		return true
	})
	return ret
}

// AddSegment records segment info, persisting info into kv store
func (m *Meta) AddSegment(ctx context.Context, segment *SegmentInfo) error {
	mlog.Info(ctx, "meta update: adding segment - Start", mlog.Int64("segmentID", segment.GetID()))
	defer m.LockSegments(segment.GetID())()
	if info := m.Segments.GetSegment(segment.GetID()); info != nil {
		mlog.Info(ctx, "segment is already exists, ignore the operation", mlog.Int64("segmentID", segment.ID))
		return nil
	}
	if err := m.validateSegmentChangeVisibility(map[int64]*SegmentInfo{segment.GetID(): segment}); err != nil {
		return err
	}
	if err := m.Catalog.Update(ctx, metastore.AddSegment(segment.SegmentInfo)...); err != nil {
		mlog.Error(ctx, "meta update: adding segment failed",
			mlog.Int64("segmentID", segment.GetID()),
			mlog.Err(err))
		return err
	}
	m.Segments.SetSegment(segment.GetID(), segment)
	mlog.Info(ctx, "meta update: adding segment - complete", mlog.Int64("segmentID", segment.GetID()))
	return nil
}

// DropSegment remove segment with provided id, etcd persistence also removed
func (m *Meta) DropSegment(ctx context.Context, segmentID UniqueID) error {
	mlog.Debug(ctx, "meta update: dropping segment", mlog.Int64("segmentID", segmentID))
	defer m.LockSegments(segmentID)()
	segment := m.Segments.GetSegment(segmentID)
	if segment == nil {
		mlog.Warn(ctx, "meta update: dropping segment failed - segment not found",
			mlog.Int64("segmentID", segmentID))
		return nil
	}
	m.groupMu.RLock()
	groupID := m.stagedSegmentToGroup[segmentID]
	m.groupMu.RUnlock()
	if isEmptySegmentChangeOutput(segment) && groupID != 0 {
		// Keep the durable no-output evidence until the owning group finishes.
		// Otherwise GC could turn a legitimate empty result into a missing
		// member, causing recovery to fail or abandon the rest of the batch.
		return merr.WrapErrServiceUnavailableMsg("zero-row segment %d is retained by segment change group %d", segmentID, groupID)
	}
	if err := metastore.DropSegment(ctx, m.Catalog, segment.SegmentInfo); err != nil {
		mlog.Warn(ctx, "meta update: dropping segment failed",
			mlog.Int64("segmentID", segmentID),
			mlog.Err(err))
		return err
	}
	m.Segments.DropSegment(segmentID)
	mlog.Info(ctx, "meta update: dropping segment - complete",
		mlog.Int64("segmentID", segmentID))
	return nil
}

// GetHealthySegment returns segment info with provided id
// if not segment is found, nil will be returned
func (m *Meta) GetHealthySegment(ctx context.Context, segID UniqueID) *SegmentInfo {
	segment := m.Segments.GetSegment(segID)
	if segment != nil && IsSegmentHealthy(segment) {
		return segment
	}
	return nil
}

// Get segments By filter function
func (m *Meta) GetSegments(segIDs []UniqueID, filterFunc SegmentInfoSelector) []UniqueID {
	segments := m.Segments.GetSegmentsByIDs(segIDs)
	var result []UniqueID
	for _, id := range segIDs {
		segment := segments[id]
		if segment != nil && filterFunc(segment) {
			result = append(result, id)
		}
	}
	return result
}

func (m *Meta) GetSegmentInfos(segIDs []UniqueID) []*SegmentInfo {
	segments := m.Segments.GetSegmentsByIDs(segIDs)
	var result []*SegmentInfo
	for _, id := range segIDs {
		segment := segments[id]
		if segment != nil {
			result = append(result, segment)
		}
	}
	return result
}

// GetSegment returns segment info with provided id
// include the unhealthy segment
// if not segment is found, nil will be returned
func (m *Meta) GetSegment(ctx context.Context, segID UniqueID) *SegmentInfo {
	return m.Segments.GetSegment(segID)
}

// GetAllSegmentsUnsafe returns all segments
func (m *Meta) GetAllSegmentsUnsafe() []*SegmentInfo {
	return m.Segments.GetSegments()
}

func (m *Meta) GetSegmentsTotalNumRows(segmentIDs []UniqueID) int64 {
	segments := m.Segments.GetSegmentsByIDs(segmentIDs)
	var sum int64 = 0
	for _, segmentID := range segmentIDs {
		segment := segments[segmentID]
		if segment == nil {
			mlog.Warn(m.Ctx, "cannot find segment", mlog.Int64("segmentID", segmentID))
			continue
		}
		sum += segment.GetNumOfRows()
	}
	return sum
}

func (m *Meta) GetSegmentsChannels(segmentIDs []UniqueID) (map[int64]string, error) {
	segments := m.Segments.GetSegmentsByIDs(segmentIDs)
	segChannels := make(map[int64]string)
	for _, segmentID := range segmentIDs {
		segment := segments[segmentID]
		if segment == nil {
			return nil, merr.WrapErrServiceInternalMsg("cannot find segment %d", segmentID)
		}
		segChannels[segmentID] = segment.GetInsertChannel()
	}
	return segChannels, nil
}

// SetState setting segment with provided ID state
func (m *Meta) SetState(ctx context.Context, segmentID UniqueID, targetState commonpb.SegmentState) error {
	mlog.Debug(ctx, "meta update: setting segment state",
		mlog.Int64("segmentID", segmentID),
		mlog.Any("target state", targetState))
	defer m.LockSegments(segmentID)()
	curSegInfo := m.Segments.GetSegment(segmentID)
	if curSegInfo == nil {
		mlog.Warn(ctx, "meta update: setting segment state - segment not found",
			mlog.Int64("segmentID", segmentID),
			mlog.Any("target state", targetState))
		// idempotent drop
		if targetState == commonpb.SegmentState_Dropped {
			return nil
		}
		return merr.WrapErrSegmentNotFound(segmentID)
	}
	// Persist segment updates first.
	clonedSegment := curSegInfo.Clone()
	if clonedSegment != nil && IsSegmentHealthy(clonedSegment) {
		UpdateSegState(clonedSegment, targetState)
		if err := metastore.AlterSegments(ctx, m.Catalog, []*datapb.SegmentInfo{clonedSegment.SegmentInfo}); err != nil {
			mlog.Warn(ctx, "meta update: setting segment state - failed to alter segments",
				mlog.Int64("segmentID", segmentID),
				mlog.String("target state", targetState.String()),
				mlog.Err(err))
			return err
		}
		// Update in-memory meta.
		m.Segments.SetSegment(segmentID, clonedSegment)
	}
	mlog.Info(ctx, "meta update: setting segment state - complete",
		mlog.Int64("segmentID", segmentID),
		mlog.String("target state", targetState.String()))
	return nil
}

func (m *Meta) UpdateSegment(segmentID int64, operators ...SegmentOperator) error {
	defer m.LockSegments(segmentID)()
	info := m.Segments.GetSegment(segmentID)
	if info == nil {
		mlog.Warn(m.Ctx, "meta update: UpdateSegment - segment not found",
			mlog.Int64("segmentID", segmentID))

		return merr.WrapErrSegmentNotFound(segmentID)
	}
	// Persist segment updates first.
	cloned := info.Clone()

	var updated bool
	for _, operator := range operators {
		if operator(cloned) {
			updated = true
		}
	}

	if !updated {
		mlog.Warn(m.Ctx, "meta update:UpdateSegmnt skipped, no update",
			mlog.Int64("segmentID", segmentID),
		)
		return nil
	}

	if err := metastore.AlterSegments(m.Ctx, m.Catalog, []*datapb.SegmentInfo{cloned.SegmentInfo}); err != nil {
		mlog.Warn(m.Ctx, "meta update: update segment - failed to alter segments",
			mlog.Int64("segmentID", segmentID),
			mlog.Err(err))
		return err
	}
	// Update in-memory meta.
	m.Segments.SetSegment(segmentID, cloned)

	mlog.Info(m.Ctx, "meta update: update segment - complete",
		mlog.Int64("segmentID", segmentID))
	return nil
}

type UpdateSegmentPack struct {
	Meta *Meta
	// locks, if not nil, takes the writer lock of each segment the pack reads.
	locks    *segmentLockSet
	Segments map[int64]*SegmentInfo
	// for update etcd binlog paths
	Increments                  map[int64]metastore.BinlogsIncrement
	fromSaveBinlogPathSegmentID int64 // if true, the operator is from save binlog paths
	l0ManifestUpdates           []*L0ManifestUpdate
	err                         error
}

func (p *UpdateSegmentPack) Fail(err error) bool {
	if err != nil {
		p.err = err
	}
	return false
}

func (p *UpdateSegmentPack) Validate() error {
	if p.fromSaveBinlogPathSegmentID != 0 {
		segment, ok := p.Segments[p.fromSaveBinlogPathSegmentID]
		if !ok {
			panic(fmt.Sprintf("segment %d not found when validating save binlog paths", p.fromSaveBinlogPathSegmentID))
		}
		if segment.Level == datapb.SegmentLevel_L0 {
			return nil
		}
		segmentInMeta := p.Meta.Segments.GetSegment(segment.ID)
		if segmentInMeta.State == commonpb.SegmentState_Flushed && segment.State != commonpb.SegmentState_Dropped {
			// if the segment is flushed, we should not update the segment meta, ignore the operation directly.
			return merr.Wrapf(errIgnoredSegmentMetaOperation,
				"segment is flushed, segmentID: %d",
				segment.ID)
		}
		if segment.GetDmlPosition().GetTimestamp() < segmentInMeta.GetDmlPosition().GetTimestamp() {
			return merr.Wrapf(errIgnoredSegmentMetaOperation,
				"dml time tick is less than the segment meta, segmentID: %d, new incoming time tick: %d, existing time tick: %d",
				segment.ID,
				segment.GetDmlPosition().GetTimestamp(),
				segmentInMeta.GetDmlPosition().GetTimestamp())
		}
	}
	return nil
}

// Get returns a copy of a segment to modify, or nil if the segment does not
// exist, or if another write holds it (that run is then discarded).
func (p *UpdateSegmentPack) Get(segmentID int64) *SegmentInfo {
	if segment, ok := p.Segments[segmentID]; ok {
		return segment
	}

	if !p.lock(segmentID) {
		return nil
	}
	segment := p.Meta.Segments.GetSegment(segmentID)
	if segment == nil {
		mlog.Warn(p.Meta.Ctx, "meta update: get segment failed - segment not found",
			mlog.Int64("segmentID", segmentID),
			mlog.Bool("segment nil", segment == nil),
			mlog.Bool("segment unhealthy", !IsSegmentHealthy(segment)))
		return nil
	}

	p.Segments[segmentID] = segment.Clone()
	return p.Segments[segmentID]
}

// Peek returns the current value of a segment, without a copy to modify, for
// an operator that decides on it. It must not be modified. Like Get, it
// returns nil for a segment another write holds.
func (p *UpdateSegmentPack) Peek(segmentID int64) *SegmentInfo {
	if !p.lock(segmentID) {
		return nil
	}
	return p.Meta.Segments.GetSegment(segmentID)
}

// lock takes the writer lock of segmentID and reports whether the pack holds
// it. A pack without locks holds every segment.
func (p *UpdateSegmentPack) lock(segmentID int64) bool {
	return p.locks == nil || p.locks.lock(segmentID)
}

type UpdateOperator func(*UpdateSegmentPack) bool

func CreateL0Operator(collectionID, partitionID, segmentID int64, channel string) UpdateOperator {
	return func(modPack *UpdateSegmentPack) bool {
		segment := modPack.Peek(segmentID)
		if segment == nil {
			mlog.Info(modPack.Meta.Ctx, "meta update: add new l0 segment",
				mlog.Int64("collectionID", collectionID),
				mlog.Int64("partitionID", partitionID),
				mlog.Int64("segmentID", segmentID))

			modPack.Segments[segmentID] = NewSegmentInfo(&datapb.SegmentInfo{
				ID:            segmentID,
				CollectionID:  collectionID,
				PartitionID:   partitionID,
				InsertChannel: channel,
				State:         commonpb.SegmentState_Flushed,
				Level:         datapb.SegmentLevel_L0,
			})
		}
		return true
	}
}

func UpdateStorageVersionOperator(segmentID int64, version int64) UpdateOperator {
	return func(modPack *UpdateSegmentPack) bool {
		segment := modPack.Get(segmentID)
		if segment == nil {
			mlog.Info(modPack.Meta.Ctx, "meta update: update storage version - segment not found",
				mlog.Int64("segmentID", segmentID))
			return false
		}

		segment.StorageVersion = version
		return true
	}
}

// Set status of segment
// and record dropped time when change segment status to dropped
func UpdateStatusOperator(segmentID int64, status commonpb.SegmentState) UpdateOperator {
	return func(modPack *UpdateSegmentPack) bool {
		segment := modPack.Get(segmentID)
		if segment == nil {
			mlog.Warn(modPack.Meta.Ctx, "meta update: update status failed - segment not found",
				mlog.Int64("segmentID", segmentID),
				mlog.String("status", status.String()))
			return false
		}

		if segment.GetState() == status {
			mlog.Info(modPack.Meta.Ctx, "meta update: segment stats already is target state",
				mlog.Int64("segmentID", segmentID), mlog.String("status", status.String()))
			return false
		}

		// Dropped is terminal. A late writer (an import result, a flush
		// completion) that still holds the segment ID must not revive a
		// segment that DropVirtualChannel, compaction or GC already retired.
		if segment.GetState() == commonpb.SegmentState_Dropped {
			mlog.Warn(modPack.Meta.Ctx, "meta update: segment is dropped, refuse to change its state",
				mlog.Int64("segmentID", segmentID), mlog.String("status", status.String()))
			return false
		}

		UpdateSegState(segment, status)
		return true
	}
}

// Set storage version
func SetStorageVersion(segmentID int64, version int64) UpdateOperator {
	return func(modPack *UpdateSegmentPack) bool {
		segment := modPack.Get(segmentID)
		if segment == nil {
			mlog.Warn(modPack.Meta.Ctx, "meta update: update storage version failed - segment not found",
				mlog.Int64("segmentID", segmentID))
			return false
		}

		if segment.GetStorageVersion() == version {
			mlog.Info(modPack.Meta.Ctx, "meta update: segment stats already is target version",
				mlog.Int64("segmentID", segmentID), mlog.Int64("version", version))
			return false
		}

		segment.StorageVersion = version
		return true
	}
}

func ValidateSaveBinlogStorageVersion(segmentID int64, incoming int64) UpdateOperator {
	return func(modPack *UpdateSegmentPack) bool {
		segment := modPack.Get(segmentID)
		if segment == nil {
			modPack.err = merr.WrapErrSegmentNotFound(segmentID)
			return false
		}

		current := segment.GetStorageVersion()
		if incoming != current {
			modPack.err = merr.WrapErrDataIntegrityMsg(
				"segment %d storage version mismatch, current=%d incoming=%d",
				segmentID, current, incoming)
			return false
		}
		return true
	}
}

func UpdateCompactedOperator(segmentID int64) UpdateOperator {
	return func(modPack *UpdateSegmentPack) bool {
		segment := modPack.Get(segmentID)
		if segment == nil {
			mlog.Warn(modPack.Meta.Ctx, "meta update: update binlog failed - segment not found",
				mlog.Int64("segmentID", segmentID))
			return false
		}
		segment.Compacted = true
		return true
	}
}

func SetSegmentIsInvisible(segmentID int64, isInvisible bool) UpdateOperator {
	return func(modPack *UpdateSegmentPack) bool {
		segment := modPack.Get(segmentID)
		if segment == nil {
			mlog.Warn(modPack.Meta.Ctx, "meta update: update segment visible fail - segment not found",
				mlog.Int64("segmentID", segmentID))
			return false
		}
		segment.IsInvisible = isInvisible
		return true
	}
}

func UpdateSegmentLevelOperator(segmentID int64, level datapb.SegmentLevel) UpdateOperator {
	return func(modPack *UpdateSegmentPack) bool {
		segment := modPack.Get(segmentID)
		if segment == nil {
			mlog.Warn(modPack.Meta.Ctx, "meta update: update level fail - segment not found",
				mlog.Int64("segmentID", segmentID))
			return false
		}
		if segment.LastLevel == segment.Level && segment.Level == level {
			mlog.Debug(modPack.Meta.Ctx, "segment already is this level", mlog.Int64("segID", segmentID), mlog.String("level", level.String()))
			return true
		}
		segment.LastLevel = segment.Level
		segment.Level = level
		return true
	}
}

func UpdateSegmentPartitionStatsVersionOperator(segmentID int64, version int64) UpdateOperator {
	return func(modPack *UpdateSegmentPack) bool {
		segment := modPack.Get(segmentID)
		if segment == nil {
			mlog.Warn(modPack.Meta.Ctx, "meta update: update partition stats version fail - segment not found",
				mlog.Int64("segmentID", segmentID))
			return false
		}
		segment.LastPartitionStatsVersion = segment.PartitionStatsVersion
		segment.PartitionStatsVersion = version
		mlog.Debug(modPack.Meta.Ctx, "update segment version", mlog.Int64("segmentID", segmentID), mlog.Int64("PartitionStatsVersion", version), mlog.Int64("LastPartitionStatsVersion", segment.LastPartitionStatsVersion))
		return true
	}
}

func RevertSegmentLevelOperator(segmentID int64) UpdateOperator {
	return func(modPack *UpdateSegmentPack) bool {
		segment := modPack.Get(segmentID)
		if segment == nil {
			mlog.Warn(modPack.Meta.Ctx, "meta update: revert level fail - segment not found",
				mlog.Int64("segmentID", segmentID))
			return false
		}
		// just for compatibility,
		if segment.GetLevel() != segment.GetLastLevel() && segment.GetLastLevel() != datapb.SegmentLevel_Legacy {
			segment.Level = segment.LastLevel
			mlog.Debug(modPack.Meta.Ctx, "revert segment level", mlog.Int64("segmentID", segmentID), mlog.String("LastLevel", segment.LastLevel.String()))
			return true
		}
		return false
	}
}

func RevertSegmentPartitionStatsVersionOperator(segmentID int64) UpdateOperator {
	return func(modPack *UpdateSegmentPack) bool {
		segment := modPack.Get(segmentID)
		if segment == nil {
			mlog.Warn(modPack.Meta.Ctx, "meta update: revert level fail - segment not found",
				mlog.Int64("segmentID", segmentID))
			return false
		}
		segment.PartitionStatsVersion = segment.LastPartitionStatsVersion
		mlog.Debug(modPack.Meta.Ctx, "revert segment partition stats version", mlog.Int64("segmentID", segmentID), mlog.Int64("LastPartitionStatsVersion", segment.LastPartitionStatsVersion))
		return true
	}
}

// Add binlogs in segmentInfo
func AddBinlogsOperator(segmentID int64, binlogs, statslogs, deltalogs, bm25logs []*datapb.FieldBinlog) UpdateOperator {
	return func(modPack *UpdateSegmentPack) bool {
		segment := modPack.Get(segmentID)
		if segment == nil {
			mlog.Warn(modPack.Meta.Ctx, "meta update: add binlog failed - segment not found",
				mlog.Int64("segmentID", segmentID))
			return false
		}

		segment.Binlogs = MergeFieldBinlogs(segment.GetBinlogs(), binlogs)
		segment.Statslogs = MergeFieldBinlogs(segment.GetStatslogs(), statslogs)
		segment.Deltalogs = MergeFieldBinlogs(segment.GetDeltalogs(), deltalogs)
		segment.Bm25Statslogs = MergeFieldBinlogs(segment.GetBm25Statslogs(), bm25logs)
		// Stats is array-derived and the arrays just changed. SaveBinlogPaths
		// always chains UpdateSegmentStats next to repopulate Stats from the
		// new arrays under the same write lock — this nil-out marks the
		// transient invalidated state. Any caller that bypasses that chain
		// leaves Stats nil on the persisted record; EnsureStats falls back
		// to a transient array-derived value for reads, but the persisted
		// proto stays nil until a future write reaches UpdateSegmentStats.
		segment.Stats = nil
		segment.FieldLogicalSizesManifest = ""
		modPack.Increments[segmentID] = metastore.BinlogsIncrement{
			Segment: segment.SegmentInfo,
			UpdateMask: metastore.BinlogsUpdateMask{
				WithoutBinlogs:       len(binlogs) == 0,
				WithoutDeltalogs:     len(deltalogs) == 0,
				WithoutStatslogs:     len(statslogs) == 0,
				WithoutBm25Statslogs: len(bm25logs) == 0,
			},
		}
		return true
	}
}

func addDeltalogsToSegment(modPack *UpdateSegmentPack, segmentID int64, segment *SegmentInfo, deltalogs []*datapb.FieldBinlog) bool {
	if len(deltalogs) == 0 {
		return false
	}

	// Drop deltalogs already present on the segment before merging or
	// accumulating. The same L0 compaction output can reach here twice — a retry
	// after the meta_saved task-state write failed and saveSegmentMeta re-ran, or
	// a restart between the etcd write and the task-state transition. The
	// committedV3Manifests cache only makes the manifest re-commit idempotent; the
	// delta Stats accumulation below is now durable for V3 (its per-field deltalog
	// KVs are skipped), so a blind re-add would permanently over-count deletes and
	// inflate hasTooManyDeletions / GetResidualSegmentSize. Dedup by (fieldID,
	// logID) keeps both the Deltalogs array and the delta Stats idempotent.
	deltalogs = FilterDuplicateFieldBinlogs(segment.GetDeltalogs(), deltalogs)
	if len(deltalogs) == 0 {
		return false
	}

	segment.Deltalogs = MergeFieldBinlogs(segment.GetDeltalogs(), deltalogs)
	// Accumulate the incoming deltalogs onto the existing delta Stats instead
	// of recomputing from segment.GetDeltalogs(). For V3 segments AlterSegments
	// skips persisting per-FieldBinlog KVs, so after a DataCoord restart the
	// in-memory Deltalogs array is empty and the cumulative deltas live only in
	// the persisted Stats. A full recompute over the (post-restart empty array
	// + new batch) would overwrite e.g. DeleteNumRows=1000 with just the new
	// batch and permanently undercount deletes — feeding hasTooManyDeletions,
	// GetResidualSegmentSize, view counts and getSegmentSize. Incremental
	// addition is correct both within a process lifetime and across restart;
	// the L0 compaction commit applies each batch exactly once.
	if segment.Stats == nil {
		segment.Stats = &datapb.Statistics{}
	}
	for _, fb := range deltalogs {
		for _, l := range fb.GetBinlogs() {
			segment.Stats.DeltaBinlogSize += l.GetMemorySize()
			segment.Stats.DeleteNumRows += l.GetEntriesNum()
			segment.Stats.DeltaBinlogCount++
			if from := l.GetTimestampFrom(); from > 0 && (segment.Stats.DeltaTimestampFrom == 0 || from < segment.Stats.DeltaTimestampFrom) {
				segment.Stats.DeltaTimestampFrom = from
			}
			if to := l.GetTimestampTo(); to > segment.Stats.DeltaTimestampTo {
				segment.Stats.DeltaTimestampTo = to
			}
		}
	}
	modPack.Increments[segmentID] = metastore.BinlogsIncrement{
		Segment: segment.SegmentInfo,
		UpdateMask: metastore.BinlogsUpdateMask{
			WithoutBinlogs:       true,
			WithoutDeltalogs:     false,
			WithoutStatslogs:     true,
			WithoutBm25Statslogs: true,
		},
	}
	return true
}

func clearBinlogPaths(fieldBinlogs []*datapb.FieldBinlog) {
	for _, fieldBinlog := range fieldBinlogs {
		for _, binlog := range fieldBinlog.GetBinlogs() {
			binlog.LogPath = ""
		}
	}
}

func updateManifestPathIfNewer(segment *SegmentInfo, manifestPath string) error {
	if manifestPath == "" || segment.GetManifestPath() == manifestPath {
		return nil
	}

	currentBase, currentVersion, err := packed.UnmarshalManifestPath(segment.GetManifestPath())
	if err != nil {
		return err
	}
	incomingBase, incomingVersion, err := packed.UnmarshalManifestPath(manifestPath)
	if err != nil {
		return err
	}
	if currentBase != incomingBase {
		return merr.WrapErrServiceInternalMsg("manifest base path mismatch for segment %d: current %s, incoming %s", segment.GetID(), currentBase, incomingBase)
	}
	if incomingVersion > currentVersion {
		moveFieldLogicalSizes(segment.SegmentInfo, manifestPath)
	}
	return nil
}

type L0ManifestUpdate struct {
	SegmentID            int64
	deltalogs            []*datapb.FieldBinlog
	StorageConfig        *indexpb.StorageConfig
	CommittedV3Manifests map[int64]string
	Segment              *SegmentInfo
	ManifestPath         string
	Entries              []packed.DeltaLogEntry
}

func (u *L0ManifestUpdate) prepare(modPack *UpdateSegmentPack) bool {
	u.Segment = modPack.Get(u.SegmentID)
	if u.Segment == nil {
		mlog.Warn(modPack.Meta.Ctx, "meta update: add L0 deltalog failed - segment not found",
			mlog.Int64("segmentID", u.SegmentID))
		return false
	}
	if len(u.deltalogs) == 0 {
		return false
	}
	if u.Segment.GetStorageVersion() == storage.StorageV3 && u.Segment.GetManifestPath() != "" {
		return modPack.Fail(merr.WrapErrServiceInternalMsg("StorageV3 L0 manifest publication must use CommitSegmentManifest, segmentID=%d", u.SegmentID))
	}

	if u.Segment.GetManifestPath() == "" {
		if err := binlog.CompressFieldBinlogs(u.deltalogs); err != nil {
			return modPack.Fail(err)
		}
		return true
	}

	if u.CommittedV3Manifests != nil {
		u.ManifestPath = u.CommittedV3Manifests[u.SegmentID]
	}
	if u.ManifestPath != "" {
		return true
	}

	entries, err := BuildL0V3DeltaLogEntries(u.SegmentID, u.deltalogs)
	if err != nil {
		return modPack.Fail(err)
	}
	if len(entries) == 0 {
		return false
	}
	u.Entries = entries
	return true
}

// submitManifest advances this segment's private snapshot only on confirmed
// success. Cached revisions and empty updates complete inline without I/O.
func (u *L0ManifestUpdate) submitManifest(ctx context.Context, io *packed.ManifestIOContext, complete func(error)) error {
	if u.ManifestPath != "" || len(u.Entries) == 0 {
		complete(updateManifestPathIfNewer(u.Segment, u.ManifestPath))
		return nil
	}
	return packed.SubmitManifestUpdates(ctx, io, u.Segment.GetManifestPath(), u.StorageConfig,
		&packed.ManifestUpdates{DeltaLogs: u.Entries}, func(result packed.ManifestUpdateResult, err error) {
			if err == nil {
				u.ManifestPath = result.ManifestPath
				err = updateManifestPathIfNewer(u.Segment, u.ManifestPath)
			}
			complete(err)
		})
}

func CommitL0ManifestUpdates(ctx context.Context, executor *manifestCommitExecutor, updates []*L0ManifestUpdate) error {
	groups := make(map[int64][]*L0ManifestUpdate)
	for _, update := range updates {
		if update.Segment.GetManifestPath() != "" {
			groups[update.SegmentID] = append(groups[update.SegmentID], update)
		}
	}
	if len(groups) == 0 {
		return nil
	}
	io, releaseIO, err := executor.acquire(ctx)
	if err != nil {
		return err
	}
	defer releaseIO()

	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	// Each segment has at most one outstanding commit. A completion makes its
	// remaining updates ready for the caller to submit, never the callback.
	// One buffered slot per group lets callbacks finish even during admission.
	ready := make(chan []*L0ManifestUpdate, len(groups))
	for _, group := range groups {
		ready <- group
	}
	var failed sync.Once
	var firstErr error
	for remaining := len(groups); remaining > 0; {
		group := <-ready
		if len(group) == 0 || workCtx.Err() != nil {
			remaining--
			continue
		}
		complete := func(err error) {
			if err != nil {
				failed.Do(func() {
					firstErr = err
					cancel()
				})
			}
			ready <- group[1:]
		}
		if err := group[0].submitManifest(workCtx, io, complete); err != nil {
			complete(err) // Rejection has no callback.
		}
	}
	// All accepted callbacks have finished before shared retry caches are updated
	// or the caller can release its segment locks, including on partial failure.
	for _, update := range updates {
		if update.CommittedV3Manifests != nil && update.ManifestPath != "" {
			update.CommittedV3Manifests[update.SegmentID] = update.ManifestPath
		}
	}
	if firstErr != nil {
		return firstErr
	}
	return ctx.Err()
}

func (u *L0ManifestUpdate) apply(modPack *UpdateSegmentPack) bool {
	if u.Segment.GetManifestPath() != "" {
		if err := updateManifestPathIfNewer(u.Segment, u.ManifestPath); err != nil {
			return modPack.Fail(err)
		}
	}
	return applyL0Deltalogs(modPack, u.SegmentID, u.Segment, u.deltalogs)
}

// applyL0Deltalogs is the catalog half of an L0 result. Both the legacy L0
// manifest writer and the segment-manifest commit adapter use it, so merging,
// statistics accumulation, retry deduplication, and path elision are shared.
func applyL0Deltalogs(modPack *UpdateSegmentPack, segmentID int64, segment *SegmentInfo, deltalogs []*datapb.FieldBinlog) bool {
	if segment.GetManifestPath() != "" {
		clearBinlogPaths(deltalogs)
	}
	return addDeltalogsToSegment(modPack, segmentID, segment, deltalogs)
}

// AddL0DeltalogsOperator applies an L0 result after its manifest pointer has
// been published separately. It deliberately does not perform manifest I/O.
func AddL0DeltalogsOperator(segmentID int64, deltalogs []*datapb.FieldBinlog) UpdateOperator {
	return func(modPack *UpdateSegmentPack) bool {
		segment := modPack.Get(segmentID)
		if segment == nil {
			mlog.Warn(modPack.Meta.Ctx, "meta update: add L0 deltalog failed - segment not found",
				mlog.Int64("segmentID", segmentID))
			return false
		}
		return applyL0Deltalogs(modPack, segmentID, segment, deltalogs)
	}
}

func AddL0DeltalogsAndUpdateManifestOperator(
	segmentID int64,
	deltalogs []*datapb.FieldBinlog,
	storageConfig *indexpb.StorageConfig,
	committedV3Manifests map[int64]string,
) UpdateOperator {
	return func(modPack *UpdateSegmentPack) bool {
		update := &L0ManifestUpdate{
			SegmentID:            segmentID,
			deltalogs:            deltalogs,
			StorageConfig:        storageConfig,
			CommittedV3Manifests: committedV3Manifests,
		}
		if !update.prepare(modPack) {
			return false
		}
		modPack.l0ManifestUpdates = append(modPack.l0ManifestUpdates, update)
		return true
	}
}

func UpdateBinlogsOperator(segmentID int64, binlogs, statslogs, deltalogs, bm25logs []*datapb.FieldBinlog) UpdateOperator {
	return func(modPack *UpdateSegmentPack) bool {
		segment := modPack.Get(segmentID)
		if segment == nil {
			mlog.Warn(modPack.Meta.Ctx, "meta update: update binlog failed - segment not found",
				mlog.Int64("segmentID", segmentID))
			return false
		}

		segment.Binlogs = binlogs
		segment.Statslogs = statslogs
		segment.Deltalogs = deltalogs
		segment.Bm25Statslogs = bm25logs
		// Refresh Stats so callers (import / copy-segment / sort) don't have
		// to remember to chain UpdateSegmentStats. Stats-fields-from-arrays
		// is the right semantic for these paths: they don't carry a
		// writer-reported V3 stats override, and the segment is being
		// (re)initialized with the supplied arrays.
		segment.Stats = storage.BuildStatsFromFieldBinlogs(binlogs, statslogs, bm25logs, deltalogs)
		segment.FieldLogicalSizesManifest = ""
		modPack.Increments[segmentID] = metastore.BinlogsIncrement{
			Segment: segment.SegmentInfo,
		}
		return true
	}
}

// UpdateSegmentStats stores the complete cumulative Statistics shipped by
// the datanode's StatisticsCollector onto SegmentInfo.Stats wholesale —
// one object, no per-field recompute.
//
// When requestStats is nil (storage V1 / pre-Statistics datanodes during
// rolling upgrade), it falls back to deriving Statistics from the
// cumulative binlog arrays via storage.BuildStatsFromFieldBinlogs.
func UpdateSegmentStats(segmentID int64, requestStats *datapb.Statistics) UpdateOperator {
	return func(modPack *UpdateSegmentPack) bool {
		segment := modPack.Get(segmentID)
		if segment == nil {
			mlog.Warn(context.TODO(), "meta update: update segment stats failed - segment not found",
				mlog.Int64("segmentID", segmentID))
			return false
		}
		if requestStats != nil {
			if err := modPack.Meta.installReportedStats(segment.SegmentInfo, requestStats); err != nil {
				return modPack.Fail(err)
			}
		} else {
			segment.Stats = storage.BuildStatsFromFieldBinlogs(segment.GetBinlogs(), segment.GetStatslogs(), segment.GetBm25Statslogs(), segment.GetDeltalogs())
			segment.FieldLogicalSizesManifest = ""
		}
		return true
	}
}

func UpdateBinlogsFromSaveBinlogPathsOperator(segmentID int64, binlogs, statslogs, deltalogs, bm25logs []*datapb.FieldBinlog) UpdateOperator {
	return func(modPack *UpdateSegmentPack) bool {
		modPack.fromSaveBinlogPathSegmentID = segmentID
		segment := modPack.Get(segmentID)
		if segment == nil {
			mlog.Warn(modPack.Meta.Ctx, "meta update: update binlog failed - segment not found",
				mlog.Int64("segmentID", segmentID))
			return false
		}

		segment.Binlogs = MergeFieldBinlogs(nil, binlogs)
		segment.Statslogs = MergeFieldBinlogs(nil, statslogs)
		segment.Deltalogs = MergeFieldBinlogs(nil, deltalogs)
		segment.Bm25Statslogs = MergeFieldBinlogs(nil, bm25logs)
		// Stats invalidated; UpdateSegmentStats is chained next under the
		// same write lock to repopulate from the replaced arrays.
		segment.Stats = nil
		segment.FieldLogicalSizesManifest = ""
		modPack.Increments[segmentID] = metastore.BinlogsIncrement{
			Segment: segment.SegmentInfo,
		}
		return true
	}
}

// mergeSegmentColumnGroups upserts incoming column groups into an existing
// FieldBinlog array: a group whose top-level FieldID already exists is replaced,
// a new one is appended, and every child field claimed by an incoming group is
// stripped from whichever other group used to hold it, so that each field lives
// in exactly one column group. A pre-existing group left with no child fields is
// dropped and its FieldID returned in droppedFieldIDs, so the caller can have the
// catalog delete the orphan etcd KV -- otherwise ListSegments will resurrect
// the zombie on restart.
//
// The result is sorted by FieldID, which makes the merge idempotent down to the
// serialized bytes: re-applying the same groups yields an identical array, never
// a reordered or duplicated one.
//
// Elements of existing are mutated in place (ChildFields filtering) and the
// incoming group pointers are stored as-is, so callers must pass an array they
// own.
func mergeSegmentColumnGroups(existing []*datapb.FieldBinlog, groups map[int64]*datapb.FieldBinlog) ([]*datapb.FieldBinlog, []int64) {
	incomingChildFields := typeutil.NewSet[int64]()
	for _, g := range groups {
		incomingChildFields.Insert(g.GetChildFields()...)
	}

	var droppedFieldIDs []int64
	merged := make([]*datapb.FieldBinlog, 0, len(existing)+len(groups))
	for _, fb := range existing {
		if _, replaced := groups[fb.GetFieldID()]; replaced {
			continue
		}
		if len(fb.GetChildFields()) > 0 {
			fb.ChildFields = lo.Filter(fb.GetChildFields(), func(fid int64, _ int) bool {
				return !incomingChildFields.Contain(fid)
			})
			if len(fb.ChildFields) == 0 {
				droppedFieldIDs = append(droppedFieldIDs, fb.GetFieldID())
				continue
			}
		}
		merged = append(merged, fb)
	}
	for _, g := range groups {
		merged = append(merged, g)
	}
	sort.Slice(merged, func(i, j int) bool {
		return merged[i].GetFieldID() < merged[j].GetFieldID()
	})
	return merged, droppedFieldIDs
}

// UpdateSegmentColumnGroupsOperator upserts storage-v2 column groups on a
// segment's FieldBinlogs and removes the listed child fields from any other
// pre-existing group whose child_fields contained them, so that every field
// lives in exactly one column group. Idempotent: if a group with the same
// top-level fieldID already exists, it is replaced in place.
//
// The caller must validate up front that:
//   - the segment exists,
//   - its storage_version is 2.
func UpdateSegmentColumnGroupsOperator(segmentID int64, groups map[int64]*datapb.FieldBinlog) UpdateOperator {
	return func(modPack *UpdateSegmentPack) bool {
		segment := modPack.Get(segmentID)
		if segment == nil {
			mlog.Warn(modPack.Meta.Ctx, "meta update: update column groups failed - segment not found",
				mlog.Int64("segmentID", segmentID))
			return false
		}

		merged, droppedFieldIDs := mergeSegmentColumnGroups(segment.Binlogs, groups)
		segment.Binlogs = merged

		// Bump DataVersion so querynodes with the segment already loaded will Reopen;
		// ManifestPath is intentionally not moved here (see segment_checker.isSegmentUpdate).
		segment.DataVersion++

		// Backfill column-group commit only mutates segment.Binlogs; skipping
		// Deltalogs / Statslogs / Bm25Statslogs avoids rewriting their KVs on
		// every call and the write amplification that comes with it.
		modPack.Increments[segmentID] = metastore.BinlogsIncrement{
			Segment: segment.SegmentInfo,
			UpdateMask: metastore.BinlogsUpdateMask{
				WithoutDeltalogs:     true,
				WithoutStatslogs:     true,
				WithoutBm25Statslogs: true,
			},
			DroppedBinlogFieldIDs: droppedFieldIDs,
		}
		return true
	}
}

// UpdateBumpSchemaVersionMaterializationOperator applies the catalog half of an
// in-place schema-bump materialization to a segment clone. It is the operator
// counterpart of the pre-CommitSegmentManifest completeBumpSchemaVersionCompactionMutation
// in-place branch, minus the manifest CAS and pointer write, which
// CommitSegmentManifest now owns. It:
//   - upserts the freshly written column groups onto SegmentInfo.Binlogs
//     (mergeSegmentColumnGroups, idempotent by FieldID) so the materialized
//     field becomes indexable — this is load-bearing, see buildNewInsertLogsV3;
//   - advances the schema version (never regresses it);
//   - folds the reported footprint INCREMENT into Stats.
//
// It must NOT set ManifestPath: CommitSegmentManifest sets it from the revision
// it commits. Replay idempotency is enforced by the caller
// (commitBumpV3Materialization short-circuits once the persisted schema version
// has reached the target), and the column-group merge is itself idempotent by
// FieldID, so this operator is a straight apply.
func UpdateBumpSchemaVersionMaterializationOperator(segmentID int64, schema *schemapb.CollectionSchema, result *datapb.CompactionSegment) UpdateOperator {
	newSchemaVersion := schema.GetVersion()
	return func(modPack *UpdateSegmentPack) bool {
		segment := modPack.Get(segmentID)
		if segment == nil {
			modPack.err = merr.WrapErrSegmentNotFound(segmentID)
			return false
		}
		before := proto.Clone(segment.SegmentInfo).(*datapb.SegmentInfo)

		if newGroups := result.GetInsertLogs(); len(newGroups) > 0 {
			merged, droppedFieldIDs := mergeSegmentColumnGroups(segment.Binlogs,
				lo.KeyBy(newGroups, func(fb *datapb.FieldBinlog) int64 { return fb.GetFieldID() }))
			segment.Binlogs = merged
			if len(droppedFieldIDs) > 0 {
				// Materialization only ADDS output-field column groups; it must
				// never empty a pre-existing group. A non-empty drop set means the
				// result collides with existing data — refuse rather than silently
				// orphan a group's KV.
				modPack.err = merr.WrapErrServiceInternalMsg("schema bump materialization dropped column groups %v for segment %d", droppedFieldIDs, segmentID)
				return false
			}
		}

		if newSchemaVersion > segment.GetSchemaVersion() {
			segment.SchemaVersion = newSchemaVersion
		}

		segment.Stats = addStatsDelta(modPack.Meta.Ctx, segment, result, schema)
		bindFieldLogicalSizes(segment.SegmentInfo)

		// Bump DataVersion so querynodes with the segment loaded Reopen and pick
		// up the new column group. Materialization always changes Binlogs, so this
		// fires; guard on equality anyway to stay a no-op on an empty apply.
		if !proto.Equal(before, segment.SegmentInfo) {
			segment.DataVersion++
		}
		return true
	}
}

// A Woodpecker (segment 0, entry 0) ID has an empty protobuf encoding.
// Its backend tag distinguishes it from a missing position.
func hasWALPosition(pos *msgpb.MsgPosition) bool {
	return len(pos.GetMsgID()) != 0 || (pos.GetWALName() == commonpb.WALName_WoodPecker && pos.GetTimestamp() != 0)
}

// UpdateStartPosition records each segment's physical start.
func UpdateStartPosition(startPositions []*datapb.SegmentStartPosition) UpdateOperator {
	return func(modPack *UpdateSegmentPack) bool {
		for _, pos := range startPositions {
			s := modPack.Get(pos.GetSegmentID())
			if s == nil {
				continue
			}
			startPosition := pos.GetStartPosition()
			// Transform coverage is a logical timestamp, independent of the
			// physical seek ID (Woodpecker 0/0 serializes to empty bytes).
			// Persist it with the first data pack even if its seek ID is empty.
			if s.GetLevel() != datapb.SegmentLevel_L0 && !s.GetIsImporting() && s.GetTransformStartAfterTimetick() == 0 {
				s.TransformStartAfterTimetick = startPosition.GetTimestamp()
			}
			// L0 segments materialized from WALSummary have no physical WAL
			// position. Their timestamp-only StartPosition is a valid delete
			// retention boundary used by QueryCoord/delegators, not a WAL seek
			// position. Dropping it would allow live L0 deletes to be evicted.
			if !hasWALPosition(startPosition) &&
				(s.GetLevel() != datapb.SegmentLevel_L0 || startPosition.GetTimestamp() == 0) {
				continue
			}

			s.StartPosition = startPosition
		}
		return true
	}
}

func UpdateDmlPosition(segmentID int64, dmlPosition *msgpb.MsgPosition) UpdateOperator {
	return func(modPack *UpdateSegmentPack) bool {
		if !hasWALPosition(dmlPosition) {
			mlog.Warn(modPack.Meta.Ctx, "meta update: update dml position failed - nil position msg id",
				mlog.Int64("segmentID", segmentID))
			return false
		}

		segment := modPack.Get(segmentID)
		if segment == nil {
			mlog.Warn(modPack.Meta.Ctx, "meta update: update dml position failed - segment not found",
				mlog.Int64("segmentID", segmentID))
			return false
		}

		segment.DmlPosition = dmlPosition
		return true
	}
}

// UpdateCheckPointOperator updates segment checkpoint and num rows
func UpdateCheckPointOperator(segmentID int64, checkpoints []*datapb.CheckPoint, skipDmlPositionCheck ...bool) UpdateOperator {
	return func(modPack *UpdateSegmentPack) bool {
		segment := modPack.Get(segmentID)
		if segment == nil {
			mlog.Warn(modPack.Meta.Ctx, "meta update: update checkpoint failed - segment not found",
				mlog.Int64("segmentID", segmentID))
			return false
		}

		var cpNumRows int64

		// Set segment dml position
		for _, cp := range checkpoints {
			if cp.GetSegmentID() != segmentID {
				// Don't think this is gonna to happen, ignore for now.
				mlog.Warn(modPack.Meta.Ctx, "checkpoint in segment is not same as flush segment to update, igreo", mlog.Int64("current", segmentID), mlog.Int64("checkpoint segment", cp.GetSegmentID()))
				continue
			}

			if cp.GetPosition() == nil {
				mlog.Warn(modPack.Meta.Ctx, "checkpoint has nil position, skip", mlog.Int64("segmentID", segmentID))
				continue
			}

			if segment.DmlPosition != nil && segment.DmlPosition.Timestamp >= cp.Position.Timestamp && (len(skipDmlPositionCheck) == 0 || !skipDmlPositionCheck[0]) {
				mlog.Warn(modPack.Meta.Ctx, "checkpoint in segment is larger than reported", mlog.Any("current", segment.GetDmlPosition()), mlog.Any("reported", cp.GetPosition()))
				// segment position in etcd is larger than checkpoint, then dont change it
				continue
			}

			cpNumRows = cp.NumOfRows
			segment.DmlPosition = cp.GetPosition()
		}

		// update segments num rows
		count := segmentutil.CalcRowCountFromBinLog(segment.SegmentInfo)
		// V3 segments carry the authoritative cumulative row count on the
		// checkpoint (FlushedRows + batchRows maintained on the writer). Their
		// in-memory binlog arrays are a pass-through cache that may be empty
		// (V3 recovery) or contain only an incremental update, so the
		// array-derived count must never override the checkpoint.
		if segment.GetStorageVersion() == storage.StorageV3 {
			if cpNumRows > 0 {
				if cpNumRows != count && count > 0 {
					mlog.Info(modPack.Meta.Ctx, "check point reported row count inconsistent with binlog row count",
						mlog.Int64("segmentID", segmentID),
						mlog.Int64("binlog reported (wrong)", cpNumRows),
						mlog.Int64("segment binlog row count (correct)", count))
				}
				segment.NumOfRows = cpNumRows
			}
			// no valid checkpoint: keep the current NumOfRows
		} else if count > 0 {
			if cpNumRows != count {
				mlog.Info(modPack.Meta.Ctx, "check point reported row count inconsistent with binlog row count",
					mlog.Int64("segmentID", segmentID),
					mlog.Int64("binlog reported (wrong)", cpNumRows),
					mlog.Int64("segment binlog row count (correct)", count))
			}
			segment.NumOfRows = count
		}

		return true
	}
}

func UpdateManifest(segmentID int64, manifestPath string) UpdateOperator {
	return func(modPack *UpdateSegmentPack) bool {
		segment := modPack.Get(segmentID)
		if segment == nil {
			mlog.Warn(modPack.Meta.Ctx, "meta update: update manifest failed - segment not found",
				mlog.Int64("segmentID", segmentID))
			return false
		}
		// Skip an empty update and a re-report of the current revision. The
		// revision decides, not the text: rewriting the pointer to another
		// spelling of the same revision would look like a manifest change to
		// every exact comparison downstream.
		if manifestPath == "" || packed.SameManifestPath(segment.ManifestPath, manifestPath) {
			return false
		}
		// Inline publication is used by single-writer manifest paths: the flush of
		// a growing/L0 segment (SaveBinlogPaths, serialized by its single WAL
		// owner) and the finalization of a fresh copy/import target. These segments
		// have no concurrent manifest writer, so no CommitSegmentManifest
		// serialization is needed even for StorageV3. Concurrent post-flush writers
		// (stats, index, GC, compaction) never reach this operator; they build
		// revisions and advance the pointer through CommitSegmentManifest. Batch
		// DDL and backfill adoption do not: they adopt an externally built
		// revision through UpdateManifestVersion below, guarded only by version
		// monotonicity - a known bypass of the manifest lock (see the design
		// doc's known limitations).
		// A bare pointer does not identify the insert values. Flush, import
		// and copy can establish coverage in their subsequent catalog operator.
		ClearFieldLogicalSizes(segment.SegmentInfo)
		segment.ManifestPath = manifestPath
		return true
	}
}

// UpdateManifestHasIndex sets the segment's manifest_has_index marker
// when a copy target adopts a worker-produced manifest containing target index
// entries. It must be committed together with UpdateManifest so recovery can
// never observe the pointer without the marker. Clearing requires proof of an
// empty index section at the exact pointer being published or recovered.
func UpdateManifestHasIndex(segmentID int64) UpdateOperator {
	return func(modPack *UpdateSegmentPack) bool {
		segment := modPack.Get(segmentID)
		if segment == nil {
			mlog.Warn(modPack.Meta.Ctx, "meta update: set manifest has index failed - segment not found",
				mlog.Int64("segmentID", segmentID))
			return false
		}
		if segment.ManifestHasIndex {
			return false
		}
		segment.ManifestHasIndex = true
		return true
	}
}

func UpdateManifestVersion(segmentID int64, manifestVersion int64) UpdateOperator {
	return func(modPack *UpdateSegmentPack) bool {
		// Inspect the pending value without registering a write for a stale/no-op
		// manifest. Other operators in this batch may already have changed it.
		segment := modPack.Segments[segmentID]
		if segment == nil {
			segment = modPack.Peek(segmentID)
		}
		if segment == nil {
			mlog.Warn(modPack.Meta.Ctx, "meta update: update manifest version failed - segment not found",
				mlog.Int64("segmentID", segmentID))
			return false
		}
		if segment.ManifestPath == "" {
			mlog.Warn(modPack.Meta.Ctx, "meta update: update manifest version failed - no manifest path",
				mlog.Int64("segmentID", segmentID))
			return false
		}
		basePath, currentVer, err := packed.UnmarshalManifestPath(segment.ManifestPath)
		if err != nil {
			mlog.Warn(modPack.Meta.Ctx, "meta update: update manifest version failed - unmarshal error",
				mlog.Int64("segmentID", segmentID), mlog.Err(err))
			return false
		}
		// Guard against version rollback. classifyBackfillSegments pre-checks
		// monotonicity at broadcast time, but a concurrent compaction may
		// advance ManifestPath between pre-check and this apply (compaction
		// commits use a different serialization path than this broadcaster).
		// Only accept strictly forward motion; equality is a no-op.
		if currentVer >= manifestVersion {
			if currentVer > manifestVersion {
				mlog.Warn(modPack.Meta.Ctx, "meta update: update manifest version rejected - would regress",
					mlog.Int64("segmentID", segmentID),
					mlog.Int64("currentVer", currentVer),
					mlog.Int64("incomingVer", manifestVersion))
			}
			return false
		}
		segment = modPack.Get(segmentID)
		segment.ManifestPath = packed.MarshalManifestPath(basePath, manifestVersion)
		// This external V3 pointer advance contains no changed-column list.
		ClearFieldLogicalSizes(segment.SegmentInfo)
		return true
	}
}

func UpdateImportedRows(segmentID int64, rows int64) UpdateOperator {
	return func(modPack *UpdateSegmentPack) bool {
		segment := modPack.Get(segmentID)
		if segment == nil {
			mlog.Warn(modPack.Meta.Ctx, "meta update: update NumOfRows failed - segment not found",
				mlog.Int64("segmentID", segmentID))
			return false
		}
		if segment.GetNumOfRows() != rows {
			ClearFieldLogicalSizes(segment.SegmentInfo)
		}
		segment.NumOfRows = rows
		segment.MaxRowNum = rows
		return true
	}
}

// ResetImportingSegmentRows clears NumOfRows and MaxRowNum on each given
// segment that is still in the Importing state. Used to discard partial
// progress reported by a failed import attempt before the task is rescheduled,
// so segments the retried attempt skips do not keep stale row counts that
// would break sort compaction.
func ResetImportingSegmentRows(segmentIDs ...int64) UpdateOperator {
	return func(modPack *UpdateSegmentPack) bool {
		anyReset := false
		for _, segmentID := range segmentIDs {
			segment := modPack.Get(segmentID)
			if segment == nil {
				mlog.Warn(modPack.Meta.Ctx, "meta update: reset importing segment rows failed - segment not found",
					mlog.Int64("segmentID", segmentID))
				continue
			}
			if segment.GetState() != commonpb.SegmentState_Importing {
				mlog.Warn(modPack.Meta.Ctx, "meta update: reset importing segment rows skipped - segment not in Importing state",
					mlog.Int64("segmentID", segmentID),
					mlog.String("state", segment.GetState().String()))
				continue
			}
			ClearFieldLogicalSizes(segment.SegmentInfo)
			segment.NumOfRows = 0
			segment.MaxRowNum = 0
			anyReset = true
		}
		return anyReset
	}
}

func UpdateIsImporting(segmentID int64, isImporting bool) UpdateOperator {
	return func(modPack *UpdateSegmentPack) bool {
		segment := modPack.Get(segmentID)
		if segment == nil {
			mlog.Warn(modPack.Meta.Ctx, "meta update: update isImporting failed - segment not found",
				mlog.Int64("segmentID", segmentID))
			return false
		}
		segment.IsImporting = isImporting
		return true
	}
}

// maxSegmentTimestampTo returns the highest accepted insert timestamp bound for
// a segment: the max of the insert-binlog TimestampTo values and
// Statistics.TimestampTo. V2/CDC segments carry the bound in their binlogs;
// manifest-backed V3 segments have no FieldBinlog arrays and persist it in
// Statistics instead, so the durable bound is whichever is larger.
func maxSegmentTimestampTo(segment *SegmentInfo) uint64 {
	if segment == nil {
		return 0
	}
	maxTsTo := maxBinlogTimestampTo(segment.GetBinlogs())
	if stats := segment.EnsureStats(); stats != nil && stats.GetTimestampTo() > maxTsTo {
		maxTsTo = stats.GetTimestampTo()
	}
	return maxTsTo
}

// maxBinlogTimestampTo returns the highest TimestampTo across a segment's insert
// binlogs, or 0 when the arrays are absent. It is retained for legacy V2 callers.
func maxBinlogTimestampTo(fieldBinlogs []*datapb.FieldBinlog) uint64 {
	var maxTsTo uint64
	for _, fb := range fieldBinlogs {
		for _, l := range fb.GetBinlogs() {
			if l.GetTimestampTo() > maxTsTo {
				maxTsTo = l.GetTimestampTo()
			}
		}
	}
	return maxTsTo
}

// UpdateCommitTimestamp sets the commit_timestamp on an import/CDC segment.
// Non-zero marks it as committed at that transaction time, overriding
// start_position.Timestamp for all temporal decisions.
//
// Invariant: a non-zero commit_timestamp MUST be >= the accepted segment
// timestamp bound (the binlog TimestampTo for V2/CDC segments, or
// Statistics.TimestampTo for manifest-backed V3 segments, whose binlog arrays
// are absent).
// Row timestamps cannot exceed the commit
// time logically (the data did not "exist" until commit). Violating inputs
// (e.g., CDC where source-cluster TSO > target-cluster TSO) are rejected at
// this entry point rather than letting C++ segcore silently lower row
// timestamps during the load-time overwrite. ts == 0 is the reset path
// (used by compaction completion) and always passes.
func UpdateCommitTimestamp(segmentID int64, ts uint64) UpdateOperator {
	return func(modPack *UpdateSegmentPack) bool {
		segment := modPack.Get(segmentID)
		if segment == nil {
			mlog.Warn(modPack.Meta.Ctx, "meta update: update commit timestamp failed - segment not found",
				mlog.Int64("segmentID", segmentID))
			return false
		}
		if ts != 0 {
			maxTsTo := maxSegmentTimestampTo(segment)
			if ts < maxTsTo {
				mlog.Error(modPack.Meta.Ctx, "meta update: update commit timestamp rejected - commit_ts < segment timestamp bound",
					mlog.Int64("segmentID", segmentID),
					mlog.Uint64("commitTs", ts),
					mlog.Uint64("segmentTimestampTo", maxTsTo))
				// Preserve the commit fence and let the broadcast callback retry.
				// It must not publish segment visibility or complete the job
				// with a timestamp preceding the imported rows.
				return modPack.Fail(merr.WrapErrImportSysFailedMsg(
					"commit timestamp %d is less than the segment timestamp bound %d for import segment %d",
					ts, maxTsTo, segmentID))
			}
		}
		segment.CommitTimestamp = ts
		if ts != 0 {
			segment.TransformStartAfterTimetick = ts
		}
		return true
	}
}

// UpdateImportSegmentPosition updates the segment's StartPosition and DmlPosition
// for import segments using actual timestamps from the imported data.
// Unlike UpdateStartPosition/UpdateDmlPosition, this operator allows nil MsgID
// since import segments don't have message queue positions.
func UpdateImportSegmentPosition(segmentID int64, minTs, maxTs uint64) UpdateOperator {
	return func(modPack *UpdateSegmentPack) bool {
		segment := modPack.Get(segmentID)
		if segment == nil {
			mlog.Warn(modPack.Meta.Ctx, "meta update: update import segment position failed - segment not found",
				mlog.Int64("segmentID", segmentID))
			return false
		}
		channelName := segment.GetInsertChannel()
		// Use actual min timestamp for StartPosition
		segment.StartPosition = &msgpb.MsgPosition{
			ChannelName: channelName,
			MsgID:       nil,
			Timestamp:   minTs,
		}
		// Use actual max timestamp for DmlPosition
		segment.DmlPosition = &msgpb.MsgPosition{
			ChannelName: channelName,
			MsgID:       nil,
			Timestamp:   maxTs,
		}
		return true
	}
}

// setSealedAtDataVersion binds the first publication in the same transaction as
// SegmentMeta and DataView. The caller holds the DataView collection lock.
func SetSealedAtDataVersion(segmentID int64, version *viewpb.DataVersion) UpdateOperator {
	return func(pack *UpdateSegmentPack) bool {
		current := pack.Peek(segmentID)
		if current == nil || current.GetState() == commonpb.SegmentState_Dropped {
			return pack.Fail(merr.WrapErrSegmentNotFound(segmentID))
		}
		if current.GetState() == commonpb.SegmentState_Flushed && current.GetSealedAtDataVersion() == nil {
			return pack.Fail(merr.WrapErrServiceInternalMsg("flushed segment %d has no publication version", segmentID))
		}
		segment := pack.Get(segmentID)
		if segment == nil {
			return pack.Fail(merr.WrapErrSegmentNotFound(segmentID))
		}
		if segment.GetSealedAtDataVersion() != nil && !proto.Equal(segment.GetSealedAtDataVersion(), version) {
			return pack.Fail(merr.WrapErrServiceInternalMsg("conflicting sealed DataVersion for segment %d", segmentID))
		}
		segment.SealedAtDataVersion = proto.Clone(version).(*viewpb.DataVersion)
		return true
	}
}

// UpdateAsDroppedIfEmptyWhenFlushing updates segment state to Dropped if segment is empty and in Flushing state
// It's used to make a empty flushing segment to be dropped directly.
func UpdateAsDroppedIfEmptyWhenFlushing(segmentID int64) UpdateOperator {
	return func(modPack *UpdateSegmentPack) bool {
		segment := modPack.Get(segmentID)
		if segment == nil {
			mlog.Warn(modPack.Meta.Ctx, "meta update: update as dropped if empty when flusing failed - segment not found",
				mlog.Int64("segmentID", segmentID))
			return false
		}
		if segment.Level != datapb.SegmentLevel_L0 && segment.GetNumOfRows() == 0 && (segment.GetState() == commonpb.SegmentState_Flushing || segment.GetState() == commonpb.SegmentState_Flushed) {
			mlog.Info(modPack.Meta.Ctx, "meta update: update as dropped if empty when flusing", mlog.Int64("segmentID", segmentID))
			UpdateSegState(segment, commonpb.SegmentState_Dropped)
		}
		return true
	}
}

// updateSegmentsInfo update segment infos
// will exec all operators, and update all changed segments
func (m *Meta) UpdateSegmentsInfo(ctx context.Context, operators ...UpdateOperator) error {
	committedUpdates, err := m.UpdateSegmentsInfoWithoutNotify(ctx, operators...)
	if err != nil {
		return err
	}
	m.NotifyQueryViewSegmentUpdates(ctx, committedUpdates)
	return nil
}

// UpdateSegmentsInfoWithoutNotify returns committed segment changes for the caller to notify
// after releasing any manifest locks it owns.
func (m *Meta) UpdateSegmentsInfoWithoutNotify(ctx context.Context, operators ...UpdateOperator) ([]*SegmentInfo, error) {
	locks, updatePack, err := m.buildUpdateSegmentPack(ctx, operators)
	defer locks.release()
	if errors.Is(err, errIgnoredSegmentMetaOperation) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if updatePack == nil {
		return nil, nil
	}

	segments := lo.MapToSlice(updatePack.Segments, func(_ int64, segment *SegmentInfo) *datapb.SegmentInfo { return segment.SegmentInfo })
	increments := lo.Values(updatePack.Increments)

	if err := metastore.AlterSegments(ctx, m.Catalog, segments, increments...); err != nil {
		mlog.Error(ctx, "meta update: update flush segments info - failed to store flush segment info into Etcd",
			mlog.Err(err))
		return nil, err
	}
	// update memory status
	committedUpdates := lo.Values(updatePack.Segments)
	m.publishUpdatedSegments(committedUpdates)
	mlog.Info(ctx, "meta update: update flush segments info - update flush segments info successfully")
	return committedUpdates, nil
}

// publishUpdatedSegments installs a durable update under the segment writer
// locks. A finished legacy index may have appeared while its segment was still
// importing, when the migration inspector deliberately skips it.
func (m *Meta) publishUpdatedSegments(updates []*SegmentInfo) {
	wakeBackfill := m.IndexCatalog != nil && slices.ContainsFunc(updates, func(segment *SegmentInfo) bool {
		if segment.GetIsImporting() || segment.GetStorageVersion() != storage.StorageV3 ||
			segment.GetState() != commonpb.SegmentState_Flushed || segment.GetLevel() == datapb.SegmentLevel_L0 {
			return false
		}
		previous := m.Segments.GetSegment(segment.GetID())
		return previous != nil && (previous.GetIsImporting() || previous.GetState() == commonpb.SegmentState_Importing)
	})
	m.Segments.PublishSegments(updates)
	if wakeBackfill {
		m.IndexCatalog.WakeManifestIndexBackfill()
	}
}

// UpdateSegmentsInfoAndDataView persists SegmentMeta and its DataView before
// publishing either in memory. Binlogs land first; the first-publication
// binding and DataView commit together in a final atomic Update.
// dataView may be nil to commit SegmentMeta alone. A supplied DataView is saved
// even without SegmentMeta mutations; (false, nil) means both are absent.
// Catalog retries overwrite the same actions until success or cancellation.
func (m *Meta) UpdateSegmentsInfoAndDataView(ctx context.Context, dataView *viewpb.DataViewOfCollection, operators ...UpdateOperator) (bool, error) {
	var updates []*SegmentInfo
	defer func() { m.NotifyQueryViewSegmentUpdates(ctx, updates) }()
	locks, updatePack, err := m.buildUpdateSegmentPack(ctx, operators)
	defer locks.release()
	// A regressing V3 checkpoint/manifest must publish neither half of this
	// transaction (the prepared DataView carries that request's revision).
	if errors.Is(err, errIgnoredSegmentMetaOperation) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if updatePack == nil && dataView == nil {
		return false, nil
	}

	// The flushed segments, sealed at the DataView's version, become visible
	// with it: their records and the DataView land together in a final
	// atomic Update. Everything else, their binlogs included, lands first,
	// so a crash in between leaves the publication invisible, and keeps the
	// final Update small.
	var first, visible []metastore.UpdateAction
	if updatePack != nil {
		segments := lo.MapToSlice(updatePack.Segments, func(_ int64, segment *SegmentInfo) *datapb.SegmentInfo { return segment.SegmentInfo })
		var actions []metastore.UpdateAction
		// The stored-binlog lookups of AlterSegmentActions retry like the writes.
		if err := retryUntilDone(ctx, func() (err error) {
			actions, err = metastore.AlterSegmentActions(ctx, m.Catalog, segments, lo.Values(updatePack.Increments)...)
			return err
		}); err != nil {
			mlog.Error(ctx, "meta update: update flush segments info and DataView - failed to read the catalog", mlog.Err(err))
			return false, err
		}
		for _, action := range actions {
			segment, ok := action.Entry.(*datapb.SegmentInfo)
			if ok && dataView != nil && proto.Equal(segment.GetSealedAtDataVersion(), dataView.GetDataVersion()) {
				visible = append(visible, action)
			} else {
				first = append(first, action)
			}
		}
	}
	if dataView != nil {
		visible = append(visible, metastore.SaveDataView(dataView))
	}
	// The flush publish keeps retrying until it lands a durable
	// streaming_version (writeUntilDone).
	if err := writeUntilDone(ctx, m.Catalog.Update, first); err != nil {
		mlog.Error(ctx, "meta update: update flush segments info and DataView - failed to store into Etcd", mlog.Err(err))
		return false, err
	}
	if err := writeUntilDone(ctx, m.Catalog.UpdateAtomic, visible); err != nil {
		mlog.Error(ctx, "meta update: update flush segments info and DataView - failed to store into Etcd", mlog.Err(err))
		return false, err
	}
	if updatePack != nil {
		// update memory status
		updates = lo.Values(updatePack.Segments)
		m.publishUpdatedSegments(updates)
	}
	mlog.Info(ctx, "meta update: update flush segments info and DataView successfully")
	return true, nil
}

// buildUpdateSegmentPack applies operators to a fresh updateSegmentPack and
// validates it, holding the writer locks of the segments they read and of
// those the pack writes. It returns them, for the caller to release after it
// stored and published the pack. It returns (nil, nil) when the update touches
// no segment or is a benign stale no-op, and (pack, nil) otherwise.
func (m *Meta) buildUpdateSegmentPack(ctx context.Context, operators []UpdateOperator) (*segmentLockSet, *UpdateSegmentPack, error) {
	locks, updatePack, err := m.runOperators(operators)
	if err != nil {
		return locks, nil, err
	}
	updatePack, err = m.finishUpdateSegmentPack(ctx, updatePack)
	return locks, updatePack, err
}

// runOperators applies operators to a fresh update pack, holding the writer
// locks of the segments they read and of those the pack writes. A run that
// could not take a lock is discarded and runs again with the locks it reached
// (see segment_locks.go); operators change only the pack, never their inputs,
// so a discarded run has no effect. The caller releases the locks.
func (m *Meta) runOperators(operators []UpdateOperator) (*segmentLockSet, *UpdateSegmentPack, error) {
	locks := newSegmentLockSet(m.GetSegmentLocks())
	for {
		updatePack := &UpdateSegmentPack{
			Meta:       m,
			locks:      locks,
			Segments:   make(map[int64]*SegmentInfo),
			Increments: make(map[int64]metastore.BinlogsIncrement),
		}
		for _, operator := range operators {
			operator(updatePack)
			if updatePack.err != nil {
				break
			}
		}
		// Operators may add a segment to the pack without reading it.
		written := lo.Keys(updatePack.Segments)
		slices.Sort(written)
		for _, segmentID := range written {
			locks.lock(segmentID)
		}
		if locks.complete() {
			return locks, updatePack, updatePack.err
		}
		locks.relock()
	}
}

// finishUpdateSegmentPack commits the L0 manifest updates of a pack whose
// operators ran and validates it.
func (m *Meta) finishUpdateSegmentPack(ctx context.Context, updatePack *UpdateSegmentPack) (*UpdateSegmentPack, error) {
	if err := m.validateSegmentChangeVisibility(updatePack.Segments); err != nil {
		return nil, err
	}
	if err := CommitL0ManifestUpdates(ctx, m.ManifestCommitExecutor, updatePack.l0ManifestUpdates); err != nil {
		return nil, err
	}
	for _, update := range updatePack.l0ManifestUpdates {
		if !update.apply(updatePack) {
			return nil, updatePack.err
		}
	}

	// skip if all segment not exist
	if len(updatePack.Segments) == 0 {
		return nil, nil
	}

	// Validate the update pack.
	if err := updatePack.Validate(); err != nil {
		// A stale save-binlog-paths update (segment already flushed, or an
		// outdated time tick) is a benign no-op: skip the meta write and
		// report success so the caller does not retry. The signal stays
		// inside this package on purpose; see errIgnoredSegmentMetaOperation.
		if errors.Is(err, errIgnoredSegmentMetaOperation) {
			mlog.Info(ctx, "meta update: ignored stale segment meta operation", mlog.Err(err))
			return nil, nil
		}
		return nil, err
	}
	return updatePack, nil
}

// UpdateDropChannelSegmentInfo updates segment checkpoints and binlogs before drop
// reusing segment info to pass segment id, binlogs, statslog, deltalog, start position and checkpoint
func (m *Meta) UpdateDropChannelSegmentInfo(ctx context.Context, channel string, segments []*SegmentInfo) error {
	mlog.Debug(ctx, "meta update: update drop channel segment info",
		mlog.String("channel", channel))
	locks := newSegmentLockSet(m.GetSegmentLocks())
	defer locks.release()
	selected := lockSelection(locks, func() []int64 {
		ids := lo.Map(segments, func(segment *SegmentInfo, _ int) int64 { return segment.GetID() })
		for _, seg := range m.Segments.GetSegmentsBySelector(WithChannel(channel)) {
			ids = append(ids, seg.GetID())
		}
		return ids
	})

	modSegments := make(map[UniqueID]*SegmentInfo)
	// save new segments flushed from buffer data
	for _, seg2Drop := range segments {
		segment := m.mergeDropSegment(seg2Drop)
		if segment != nil {
			modSegments[seg2Drop.GetID()] = segment
		}
	}
	// set existed segments of channel to Dropped
	for _, id := range selected {
		seg := m.Segments.GetSegment(id)
		if seg == nil || seg.InsertChannel != channel {
			continue
		}
		_, ok := modSegments[seg.ID]
		// seg inf mod segments are all in dropped state
		if !ok {
			clonedSeg := seg.Clone()
			UpdateSegState(clonedSeg, commonpb.SegmentState_Dropped)
			modSegments[seg.ID] = clonedSeg
		}
	}
	err := m.BatchSaveDropSegments(ctx, channel, modSegments)
	if err != nil {
		mlog.Warn(ctx, "meta update: update drop channel segment info failed",
			mlog.String("channel", channel),
			mlog.Err(err))
	} else {
		mlog.Info(ctx, "meta update: update drop channel segment info - complete",
			mlog.String("channel", channel))
	}
	return err
}

// mergeDropSegment merges drop segment information with meta segments
func (m *Meta) mergeDropSegment(seg2Drop *SegmentInfo) *SegmentInfo {
	segment := m.Segments.GetSegment(seg2Drop.ID)
	// healthy check makes sure the Idempotence
	if segment == nil || !IsSegmentHealthy(segment) {
		mlog.Warn(m.Ctx, "UpdateDropChannel skipping nil or unhealthy", mlog.Bool("is nil", segment == nil),
			mlog.Bool("isHealthy", IsSegmentHealthy(segment)))
		return nil
	}

	clonedSegment := segment.Clone()
	UpdateSegState(clonedSegment, commonpb.SegmentState_Dropped)

	currBinlogs := clonedSegment.GetBinlogs()

	getFieldBinlogs := func(id UniqueID, binlogs []*datapb.FieldBinlog) *datapb.FieldBinlog {
		for _, binlog := range binlogs {
			if id == binlog.GetFieldID() {
				return binlog
			}
		}
		return nil
	}
	// binlogs
	for _, tBinlogs := range seg2Drop.GetBinlogs() {
		fieldBinlogs := getFieldBinlogs(tBinlogs.GetFieldID(), currBinlogs)
		if fieldBinlogs == nil {
			currBinlogs = append(currBinlogs, tBinlogs)
		} else {
			fieldBinlogs.Binlogs = append(fieldBinlogs.Binlogs, tBinlogs.Binlogs...)
		}
	}
	clonedSegment.Binlogs = currBinlogs
	// statlogs
	currStatsLogs := clonedSegment.GetStatslogs()
	for _, tStatsLogs := range seg2Drop.GetStatslogs() {
		fieldStatsLog := getFieldBinlogs(tStatsLogs.GetFieldID(), currStatsLogs)
		if fieldStatsLog == nil {
			currStatsLogs = append(currStatsLogs, tStatsLogs)
		} else {
			fieldStatsLog.Binlogs = append(fieldStatsLog.Binlogs, tStatsLogs.Binlogs...)
		}
	}
	clonedSegment.Statslogs = currStatsLogs
	// deltalogs
	clonedSegment.Deltalogs = append(clonedSegment.Deltalogs, seg2Drop.GetDeltalogs()...)

	// start position
	if seg2Drop.GetStartPosition() != nil {
		clonedSegment.StartPosition = seg2Drop.GetStartPosition()
	}
	// checkpoint
	if seg2Drop.GetDmlPosition() != nil {
		clonedSegment.DmlPosition = seg2Drop.GetDmlPosition()
	}
	clonedSegment.NumOfRows = seg2Drop.GetNumOfRows()
	return clonedSegment
}

// batchSaveDropSegments saves the dropped segments of a channel and deletes the
// channel's removal flag as a single composite catalog.Update call (or, when
// the op count exceeds the txn size limit, via the caller-ordered chunked
// fallback - see kv/txn.Commit for the exact atomicity contract). A missing
// flag reads as a dropped channel, so the flag is deleted instead of being
// rewritten to "removed" and leaking forever.
func (m *Meta) BatchSaveDropSegments(ctx context.Context, channel string, modSegments map[int64]*SegmentInfo) error {
	var modSegIDs []int64
	for k := range modSegments {
		modSegIDs = append(modSegIDs, k)
	}
	mlog.Info(ctx, "meta update: batch save drop segments",
		mlog.Int64s("drop segments", modSegIDs))
	actions := make([]metastore.UpdateAction, 0, len(modSegments)+1)
	for _, seg := range modSegments {
		if seg.GetState() != commonpb.SegmentState_Dropped {
			return merr.WrapErrServiceInternalMsg(
				"batchSaveDropSegments: segment %d is not in Dropped state, got %s",
				seg.GetID(), seg.GetState())
		}
		actions = append(actions, metastore.UpdateSegment(seg.SegmentInfo))
	}
	// The flag delete is the visibility marker. It is the last action, so
	// the chunked fallback lands it after the dropped segments.
	actions = append(actions, metastore.DropChannelFlag(channel))
	if err := m.Catalog.Update(ctx, actions...); err != nil {
		return err
	}

	// update memory info
	m.Segments.PublishSegments(lo.Values(modSegments))

	return nil
}

// GetSegmentsByChannel returns all segment info which insert channel equals provided `dmlCh`
func (m *Meta) GetSegmentsByChannel(channel string) []*SegmentInfo {
	return m.SelectSegments(m.Ctx, SegmentFilterFunc(IsSegmentHealthy), WithChannel(channel))
}

// GetSegmentsOfCollection get all segments of collection
func (m *Meta) GetSegmentsOfCollection(ctx context.Context, collectionID UniqueID) []*SegmentInfo {
	return m.SelectSegments(ctx, SegmentFilterFunc(IsSegmentHealthy), WithCollection(collectionID))
}

// GetSegmentsIDOfCollection returns all segment ids which collection equals to provided `collectionID`
func (m *Meta) GetSegmentsIDOfCollection(ctx context.Context, collectionID UniqueID) []UniqueID {
	segments := m.SelectSegments(ctx, SegmentFilterFunc(IsSegmentHealthy), WithCollection(collectionID))

	return lo.Map(segments, func(segment *SegmentInfo, _ int) int64 {
		return segment.ID
	})
}

// GetSegmentsIDOfCollectionWithDropped returns all dropped segment ids which collection equals to provided `collectionID`
func (m *Meta) GetSegmentsIDOfCollectionWithDropped(ctx context.Context, collectionID UniqueID) []UniqueID {
	segments := m.SelectSegments(ctx, WithCollection(collectionID), SegmentFilterFunc(func(segment *SegmentInfo) bool {
		return segment != nil &&
			segment.GetState() != commonpb.SegmentState_SegmentStateNone &&
			segment.GetState() != commonpb.SegmentState_NotExist
	}))

	return lo.Map(segments, func(segment *SegmentInfo, _ int) int64 {
		return segment.ID
	})
}

// GetSegmentsIDOfPartition returns all segments ids which collection & partition equals to provided `collectionID`, `partitionID`
func (m *Meta) GetSegmentsIDOfPartition(ctx context.Context, collectionID, partitionID UniqueID) []UniqueID {
	segments := m.SelectSegments(ctx, WithCollection(collectionID), SegmentFilterFunc(func(segment *SegmentInfo) bool {
		return IsSegmentHealthy(segment) &&
			segment.PartitionID == partitionID
	}))

	return lo.Map(segments, func(segment *SegmentInfo, _ int) int64 {
		return segment.ID
	})
}

// GetSegmentsIDOfPartitionWithDropped returns all dropped segments ids which collection & partition equals to provided `collectionID`, `partitionID`
func (m *Meta) GetSegmentsIDOfPartitionWithDropped(ctx context.Context, collectionID, partitionID UniqueID) []UniqueID {
	segments := m.SelectSegments(ctx, WithCollection(collectionID), SegmentFilterFunc(func(segment *SegmentInfo) bool {
		return segment.GetState() != commonpb.SegmentState_SegmentStateNone &&
			segment.GetState() != commonpb.SegmentState_NotExist &&
			segment.PartitionID == partitionID
	}))

	return lo.Map(segments, func(segment *SegmentInfo, _ int) int64 {
		return segment.ID
	})
}

// GetNumRowsOfPartition returns row count of segments belongs to provided collection & partition
func (m *Meta) GetNumRowsOfPartition(ctx context.Context, collectionID UniqueID, partitionID UniqueID) int64 {
	return m.countPublishedRows(collectionID, &partitionID)
}

// countPublishedRows observes group exclusions and segment states atomically.
func (m *Meta) countPublishedRows(collectionID UniqueID, partitionID *UniqueID) int64 {
	m.groupMu.RLock()
	defer m.groupMu.RUnlock()
	unpublished := m.segmentChangeExclusionsLocked(collectionID, false)
	var ret int64
	segments := m.Segments.GetSegmentsBySelector(WithCollection(collectionID), SegmentFilterFunc(func(si *SegmentInfo) bool {
		return IsSegmentHealthy(si) && !unpublished.Contain(si.GetID()) && (partitionID == nil || si.GetPartitionID() == *partitionID)
	}))
	for _, segment := range segments {
		ret += segment.NumOfRows
	}
	return ret
}

// GetUnFlushedSegments get all segments which state is not `Flushing` nor `Flushed`
func (m *Meta) GetUnFlushedSegments() []*SegmentInfo {
	return m.SelectSegments(m.Ctx, SegmentFilterFunc(func(segment *SegmentInfo) bool {
		return segment.GetState() == commonpb.SegmentState_Growing || segment.GetState() == commonpb.SegmentState_Sealed
	}))
}

// GetFlushingSegments get all segments which state is `Flushing`
func (m *Meta) GetFlushingSegments() []*SegmentInfo {
	return m.SelectSegments(m.Ctx, SegmentFilterFunc(func(segment *SegmentInfo) bool {
		return segment.GetState() == commonpb.SegmentState_Flushing
	}))
}

// SelectSegments select segments with selector
func (m *Meta) SelectSegments(ctx context.Context, filters ...SegmentFilter) []*SegmentInfo {
	return m.Segments.GetSegmentsBySelector(filters...)
}

func (m *Meta) GetRealSegmentsForChannel(channel string) []*SegmentInfo {
	return m.Segments.GetRealSegmentsForChannel(channel)
}

// SetLastFlushTime set LastFlushTime for segment with provided `segmentID`
// Note that lastFlushTime is not persisted in KV store
func (m *Meta) SetLastFlushTime(segmentID UniqueID, t time.Time) {
	defer m.LockSegments(segmentID)()
	m.Segments.SetFlushTime(segmentID, t)
}

// SetLastWrittenTime set LastWrittenTime for segment with provided `segmentID`
// Note that lastWrittenTime is not persisted in KV store
func (m *Meta) SetLastWrittenTime(segmentID UniqueID) {
	defer m.LockSegments(segmentID)()
	m.Segments.SetLastWrittenTime(segmentID)
}

// SetSegmentCompacting sets compaction state for segment
func (m *Meta) SetSegmentCompacting(segmentID UniqueID, compacting bool) {
	defer m.LockSegments(segmentID)()

	m.Segments.SetIsCompacting(segmentID, compacting)
}

// IsSegmentCompacting check if segment is compacting
func (m *Meta) IsSegmentCompacting(segmentID UniqueID) bool {
	seg := m.Segments.GetSegment(segmentID)
	if seg == nil {
		return false
	}
	return seg.IsCompacting
}

// CheckAndSetSegmentsCompacting check all segments are not compacting
// if true, set them compacting and return true
// if false, skip setting and
func (m *Meta) CheckAndSetSegmentsCompacting(ctx context.Context, segmentIDs []UniqueID) (exist, canDo bool) {
	defer m.LockSegments(segmentIDs...)()
	m.groupMu.RLock()
	defer m.groupMu.RUnlock()
	var hasCompacting bool
	excluded := m.segmentChangeExclusionsLocked(0, true)
	exist = true
	for _, segmentID := range segmentIDs {
		seg := m.Segments.GetSegment(segmentID)
		if seg != nil {
			if seg.IsCompacting || excluded.Contain(segmentID) {
				hasCompacting = true
			}
		} else {
			exist = false
			break
		}
	}
	canDo = exist && !hasCompacting
	if canDo {
		for _, segmentID := range segmentIDs {
			m.Segments.SetIsCompacting(segmentID, true)
		}
	}
	return exist, canDo
}

func (m *Meta) SetSegmentsCompacting(ctx context.Context, segmentIDs []UniqueID, compacting bool) {
	defer m.LockSegments(segmentIDs...)()
	for _, segmentID := range segmentIDs {
		m.Segments.SetIsCompacting(segmentID, compacting)
	}
}

func getMinPosition(positions []*msgpb.MsgPosition) *msgpb.MsgPosition {
	var minPos *msgpb.MsgPosition
	for _, pos := range positions {
		if minPos == nil ||
			pos != nil && pos.GetTimestamp() < minPos.GetTimestamp() {
			minPos = pos
		}
	}
	return minPos
}

func GetMaxPosition(positions []*msgpb.MsgPosition) *msgpb.MsgPosition {
	var maxPos *msgpb.MsgPosition
	for _, pos := range positions {
		if maxPos == nil ||
			pos != nil && pos.GetTimestamp() > maxPos.GetTimestamp() {
			maxPos = pos
		}
	}
	return maxPos
}

// recalculateSegmentPosition recalculates StartPosition and DmlPosition from
// actual binlog timestamps on the compaction result segment. This makes compaction
// self-healing: wrong positions from import or prior compaction are corrected.
// Also fixes the DmlPosition bug where getMinPosition was used instead of max.
// Falls back to the provided fallback positions if binlog timestamps are unavailable
// (e.g., legacy segments without TimestampFrom/TimestampTo populated).
func RecalculateSegmentPosition(binlogs []*datapb.FieldBinlog, channel string, fallbackStart, fallbackDml *msgpb.MsgPosition) (startPos, dmlPos *msgpb.MsgPosition) {
	stats := storage.BuildStatsFromFieldBinlogs(binlogs, nil, nil, nil)
	minTs, maxTs := stats.GetTimestampFrom(), stats.GetTimestampTo()
	if minTs > 0 && maxTs > 0 {
		return &msgpb.MsgPosition{ChannelName: channel, Timestamp: minTs},
			&msgpb.MsgPosition{ChannelName: channel, Timestamp: maxTs}
	}
	return fallbackStart, fallbackDml
}

// normalizePositionTimestamp updates a position's timestamp to commitTs if
// commitTs is non-zero and larger. Used during compaction completion to
// normalize import segment positions after row timestamps are rewritten.
//
// Note: this intentionally bumps Timestamp without advancing MsgID, so the
// returned MsgPosition violates the usual Timestamp == TSO(MsgID) invariant.
// Safe here because the result is only consumed as a *fallback* start/dml
// position for compaction-output segments by ts-only callers — GC,
// TruncateChannelByTime, GetEarliestTs — never seeked in the WAL by MsgID.
// Any future caller that needs MsgID/Timestamp consistency (WAL seek,
// resume-from-position) must NOT use this helper.
func normalizePositionTimestamp(pos *msgpb.MsgPosition, commitTs uint64) *msgpb.MsgPosition {
	if commitTs == 0 || pos == nil || pos.Timestamp >= commitTs {
		return pos
	}
	return &msgpb.MsgPosition{
		ChannelName: pos.ChannelName,
		MsgID:       pos.MsgID,
		Timestamp:   commitTs,
	}
}

func compactionTaskCreateTS(t *datapb.CompactionTask) uint64 {
	return t.GetCreateTs()
}

func maxCommitTimestamp(compactFromSegInfos []*SegmentInfo) uint64 {
	var maxCommitTs uint64
	for _, info := range compactFromSegInfos {
		maxCommitTs = max(maxCommitTs, info.GetCommitTimestamp())
	}
	return maxCommitTs
}

func validateCompactionFallbackStartPosition(compactFromSegInfos []*SegmentInfo, fallbackStart *msgpb.MsgPosition) error {
	if fallbackStart == nil {
		return nil
	}
	maxCommitTs := maxCommitTimestamp(compactFromSegInfos)
	if maxCommitTs == 0 || fallbackStart.GetTimestamp() >= maxCommitTs {
		return nil
	}
	return merr.WrapErrServiceInternalMsg(
		"compaction fallback start position timestamp %d is earlier than max input commit timestamp %d",
		fallbackStart.GetTimestamp(),
		maxCommitTs)
}

func getCompactionFallbackPositions(compactFromSegInfos []*SegmentInfo) (fallbackStart, fallbackDml *msgpb.MsgPosition) {
	maxCommitTs := maxCommitTimestamp(compactFromSegInfos)

	// Fallback positions are used only when output binlog timestamps are
	// unavailable. Keep the raw minimum start timestamp so normal rows in mixed
	// compaction still receive deletes after their original start. Normalize the
	// fallback DML timestamp to commit_ts so temporal cleanup does not treat the
	// compacted output as complete before committed import rows become visible.
	fallbackStart = getMinPosition(lo.Map(compactFromSegInfos, func(info *SegmentInfo, _ int) *msgpb.MsgPosition {
		return info.GetStartPosition()
	}))
	fallbackDml = normalizePositionTimestamp(GetMaxPosition(lo.Map(compactFromSegInfos, func(info *SegmentInfo, _ int) *msgpb.MsgPosition {
		return info.GetDmlPosition()
	})), maxCommitTs)
	return fallbackStart, fallbackDml
}

func (m *Meta) clusterCompactionOutputs(t *datapb.CompactionTask, result *datapb.CompactionPlanResult) ([]*SegmentInfo, []*SegmentInfo, error) {
	compactFromSegIDs := make([]int64, 0)
	compactFromSegInfos := make([]*SegmentInfo, 0)
	compactToSegInfos := make([]*SegmentInfo, 0)

	for _, segmentID := range t.GetInputSegments() {
		segment := m.Segments.GetSegment(segmentID)
		if segment == nil {
			return nil, nil, merr.WrapErrSegmentNotFound(segmentID)
		}

		// Re-validate segment health to prevent race condition with drop collection
		// between ValidateSegmentStateBeforeCompleteCompactionMutation and here
		if !IsSegmentHealthy(segment) {
			mlog.Warn(m.Ctx, "input segment was dropped during compaction mutation",
				mlog.Int64("planID", t.GetPlanID()),
				mlog.Int64("segmentID", segmentID),
				mlog.String("state", segment.GetState().String()))
			return nil, nil, merr.WrapErrSegmentNotFound(segmentID, "input segment was dropped")
		}

		cloned := segment.Clone()

		compactFromSegInfos = append(compactFromSegInfos, cloned)
		compactFromSegIDs = append(compactFromSegIDs, cloned.GetID())
	}

	fallbackStart, fallbackDml := getCompactionFallbackPositions(compactFromSegInfos)
	var newOutputs []*SegmentInfo
	for _, seg := range result.GetSegments() {
		// Clustering keeps its inputs live, so a retry can reach this path
		// after its output (or a later revision of it) was persisted.
		if existing := m.Segments.GetSegment(seg.GetSegmentID()); t.GetType() == datapb.CompactionType_ClusteringCompaction && existing != nil && existing.GetStorageVersion() == storage.StorageV3 && existing.GetManifestPath() != "" {
			if !segmentIDSetEqual(existing.GetCompactionFrom(), compactFromSegIDs) || existing.GetNumOfRows() != seg.GetNumOfRows() {
				return nil, nil, merr.WrapErrDataIntegrityMsg("conflicting clustering output for segment %d", seg.GetSegmentID())
			}
			cmp, err := packed.CompareManifestPath(seg.GetManifest(), existing.GetManifestPath())
			if err != nil {
				return nil, nil, err
			}
			if cmp > 0 {
				return nil, nil, merr.WrapErrDataIntegrityMsg("clustering replay changed the published manifest for segment %d", seg.GetSegmentID())
			}
			if err := checkCompactionFieldSizeReplay(existing.SegmentInfo, seg); err != nil {
				return nil, nil, err
			}
			compactToSegInfos = append(compactToSegInfos, existing)
			continue
		}
		startPos, dmlPos := RecalculateSegmentPosition(seg.GetInsertLogs(), t.GetChannel(), fallbackStart, fallbackDml)
		segmentInfo := &datapb.SegmentInfo{
			ID:                          seg.GetSegmentID(),
			CollectionID:                compactFromSegInfos[0].CollectionID,
			PartitionID:                 compactFromSegInfos[0].PartitionID,
			InsertChannel:               t.GetChannel(),
			NumOfRows:                   seg.NumOfRows,
			State:                       commonpb.SegmentState_Flushed,
			MaxRowNum:                   compactFromSegInfos[0].MaxRowNum,
			Binlogs:                     seg.GetInsertLogs(),
			Statslogs:                   seg.GetField2StatslogPaths(),
			ClusterGroupId:              seg.GetClusterGroupId(),
			VectorClusterLogs:           compactResultClusterStatsLogs(seg),
			ClusterSnapshotVersion:      seg.GetClusterSnapshotVersion(),
			IsSorted:                    seg.GetIsSorted(),
			IsSortedByNamespace:         seg.GetIsSortedByNamespace(),
			Bm25Statslogs:               seg.GetBm25Logs(),
			TextStatsLogs:               seg.GetTextStatsLogs(),
			Deltalogs:                   seg.GetDeltalogs(),
			CreatedByCompaction:         true,
			CompactionFrom:              compactFromSegIDs,
			TransformStartAfterTimetick: MinSegmentTransformStart(compactFromSegInfos),
			LastExpireTime:              tsoutil.ComposeTSByTime(time.Unix(t.GetStartTime(), 0)),
			CreateTs:                    compactionTaskCreateTS(t),
			Level:                       datapb.SegmentLevel_L2,
			StartPosition:               startPos,
			DmlPosition:                 dmlPos,
			// visible after stats and index
			IsInvisible:     true,
			StorageVersion:  seg.GetStorageVersion(),
			ManifestPath:    seg.GetManifest(),
			ExpirQuantiles:  seg.GetExpirQuantiles(),
			SchemaVersion:   t.GetSchema().GetVersion(),
			CommitTimestamp: 0, // Normalized: row timestamps already rewritten
		}
		// Statistics is computed at the compactor and shipped on the
		// CompactionSegment. V3 outputs whose stats live in the manifest
		// are populated correctly there (the compactor sees the stats
		// blob size); the receiver does not recompute.
		if err := m.installReportedStats(segmentInfo, seg.GetStats()); err != nil {
			return nil, nil, err
		}
		segment := NewSegmentInfo(segmentInfo)
		newOutputs = append(newOutputs, segment)
		compactToSegInfos = append(compactToSegInfos, segment)
	}
	return compactToSegInfos, newOutputs, nil
}

// StageClusterCompactionResult creates the post-hoc SegmentChangeGroup once
// after a ClusterShuffleCompaction worker succeeds.
func (m *Meta) StageClusterCompactionResult(ctx context.Context, t *datapb.CompactionTask, result *datapb.CompactionPlanResult) (*model.SegmentChangeGroup, error) {
	if result.GetPlanID() != t.GetPlanID() || result.GetState() != datapb.CompactionTaskState_completed {
		return nil, merr.WrapErrDataIntegrityMsg("invalid cluster worker result for plan %d", t.GetPlanID())
	}
	if t.GetType() != datapb.CompactionType_ClusterShuffleCompaction {
		return nil, merr.WrapErrDataIntegrityMsg("only ClusterShuffleCompaction stages cluster segment changes (got %s)", t.GetType())
	}
	outputs, _, err := m.clusterCompactionOutputs(t, result)
	if err != nil {
		return nil, err
	}
	routeSnap := t.GetRouteSnapshot()
	if routeSnap == nil || routeSnap.GetVersion() <= 0 {
		return nil, merr.WrapErrDataIntegrityMsg("cluster shuffle plan %d missing route snapshot version", t.GetPlanID())
	}
	routeSnap = proto.Clone(routeSnap).(*clusteringpb.ClusterSnapshotRef)

	scope := &clusteringpb.ClusterScope{
		CollectionId: t.GetCollectionID(),
		PartitionId:  t.GetPartitionID(),
		Channel:      t.GetChannel(),
		FieldId:      t.GetClusteringKeyField().GetFieldID(),
	}
	var repairGroupIDs []int64
	for _, gid := range t.GetTargetClusterGroupIds() {
		if gid > 0 {
			repairGroupIDs = append(repairGroupIDs, gid)
		}
	}
	slices.Sort(repairGroupIDs)
	repairGroupIDs = slices.Compact(repairGroupIDs)

	g := &model.SegmentChangeGroup{
		GroupID:              t.GetPlanID(),
		SourceJobID:          t.GetPlanID(),
		Source:               model.SegmentChangeSourceClusterShuffle,
		CollectionID:         t.GetCollectionID(),
		PartitionID:          t.GetPartitionID(),
		VChannel:             t.GetChannel(),
		SupersededSegmentIDs: append([]int64(nil), t.GetInputSegments()...),
		Cluster: &model.ClusterChangeState{
			BaseSnapshotVersion: routeSnap.GetVersion(),
			ExpectedSnapshot:    routeSnap,
			SpecialGroupID:      m.GetClusterSpecialGroupID(scope),
			RepairGroupIDs:      repairGroupIDs,
		},
		ClusterDelta: buildClusterDeltaCommit(scope, routeSnap.GetVersion(), result),
	}
	for _, out := range outputs {
		g.NewSegmentIDs = append(g.NewSegmentIDs, out.GetID())
		out.IsInvisible = true
	}
	if existing := m.GetSegmentChangeGroup(ctx, g.CollectionID, g.GroupID); existing != nil {
		return existing, nil
	}
	staged, _, err := m.StageAdmittedChange(ctx, g, true, func(pack *UpdateSegmentPack) bool {
		for _, out := range outputs {
			pack.Segments[out.GetID()] = out.Clone()
			pack.Increments[out.GetID()] = metastore.BinlogsIncrement{Segment: out.SegmentInfo}
		}
		return true
	})
	if err != nil {
		return nil, err
	}
	for _, id := range t.GetInputSegments() {
		m.Segments.SetIsCompacting(id, true)
	}
	return staged, nil
}

func (m *Meta) completeClusterCompactionMutation(t *datapb.CompactionTask, result *datapb.CompactionPlanResult) ([]*SegmentInfo, error) {
	compactToSegInfos, newOutputs, err := m.clusterCompactionOutputs(t, result)
	if err != nil {
		return nil, err
	}
	if len(newOutputs) == 0 {
		return compactToSegInfos, nil
	}

	mlog.Debug(m.Ctx, "meta update: prepare for meta mutation - complete")

	compactToInfos := lo.Map(newOutputs, func(info *SegmentInfo, _ int) *datapb.SegmentInfo {
		return info.SegmentInfo
	})

	binlogs := make([]metastore.BinlogsIncrement, 0)
	for _, seg := range compactToInfos {
		binlogs = append(binlogs, metastore.BinlogsIncrement{Segment: seg})
	}
	// only add new segments
	if err := metastore.AlterSegments(m.Ctx, m.Catalog, compactToInfos, binlogs...); err != nil {
		mlog.Warn(m.Ctx, "fail to alter compactTo segments", mlog.Err(err))
		return nil, err
	}
	m.Segments.PublishSegments(newOutputs)
	mlog.Info(m.Ctx, "meta update: alter in memory meta after compaction - complete")
	return compactToSegInfos, nil
}

func (m *Meta) completeMixCompactionMutation(
	t *datapb.CompactionTask,
	result *datapb.CompactionPlanResult,
	hasBorrowedView bool,
	borrowedView *viewpb.DataViewOfCollection,
) ([]*SegmentInfo, error) {
	var compactFromSegIDs []int64
	var compactFromSegInfos []*SegmentInfo
	for _, segmentID := range t.GetInputSegments() {
		segment := m.Segments.GetSegment(segmentID)
		if segment == nil {
			return nil, merr.WrapErrSegmentNotFound(segmentID)
		}

		// Re-validate segment health to prevent race condition with drop collection
		// between ValidateSegmentStateBeforeCompleteCompactionMutation and here
		if !IsSegmentHealthy(segment) {
			mlog.Warn(m.Ctx, "input segment was dropped during compaction mutation",
				mlog.Int64("planID", t.GetPlanID()),
				mlog.Int64("segmentID", segmentID),
				mlog.String("state", segment.GetState().String()))
			return nil, merr.WrapErrSegmentNotFound(segmentID, "input segment was dropped")
		}

		cloned := segment.Clone()
		cloned.DroppedAt = uint64(time.Now().UnixNano())
		cloned.Compacted = true

		compactFromSegInfos = append(compactFromSegInfos, cloned)
		compactFromSegIDs = append(compactFromSegIDs, cloned.GetID())

		UpdateSegState(cloned, commonpb.SegmentState_Dropped)

		mlog.Info(m.Ctx, "compact from segment",
			mlog.Int64("segmentID", cloned.GetID()),
			mlog.Int64("segment size", cloned.GetSegmentSize()),
			mlog.Int64("num rows", cloned.GetNumOfRows()),
		)
	}

	if t.GetSchema() == nil {
		return nil, merr.WrapErrIllegalCompactionPlan("mix compaction task schema is nil")
	}
	outputLevel, err := clusterutil.MixOutputLevel(compactFromSegInfos)
	if err != nil {
		return nil, err
	}
	source := compactFromSegInfos[0]
	if !clusterutil.HasClusterOwnership(source) {
		outputLevel = datapb.SegmentLevel_L1
	}
	if clusterutil.HasClusterOwnership(source) && (source.GetCollectionID() != t.GetCollectionID() || source.GetPartitionID() != t.GetPartitionID() || source.GetInsertChannel() != t.GetChannel()) {
		return nil, merr.WrapErrDataIntegrityMsg("Mix task %d does not own the input cluster scope", t.GetPlanID())
	}
	minClusterSnapVer := minPositiveClusterSnapshotVersion(compactFromSegInfos)
	expectedMinClusterSnapVer := minClusteredInputSnapshotVersion(compactFromSegInfos)
	outputSchemaVersion := t.GetSchema().GetVersion()

	fallbackStart, fallbackDml := getCompactionFallbackPositions(compactFromSegInfos)

	compactToSegments := make([]*SegmentInfo, 0)
	for _, compactToSegment := range result.GetSegments() {
		if err := clusterutil.ValidateMixOutputCluster(compactFromSegInfos[0], compactToSegment, compactToSegment.GetNumOfRows(), compactToSegment.GetManifest() != "", expectedMinClusterSnapVer); err != nil {
			return nil, err
		}
		outSnapVer := compactToSegment.GetClusterSnapshotVersion()
		if compactToSegment.GetClusterGroupId() > 0 && minClusterSnapVer > 0 {
			outSnapVer = minClusterSnapVer
		}
		startPos, dmlPos := RecalculateSegmentPosition(compactToSegment.GetInsertLogs(), t.GetChannel(), fallbackStart, fallbackDml)
		compactToProto := &datapb.SegmentInfo{
			ID:                          compactToSegment.GetSegmentID(),
			CollectionID:                compactFromSegInfos[0].CollectionID,
			PartitionID:                 compactFromSegInfos[0].PartitionID,
			InsertChannel:               t.GetChannel(),
			NumOfRows:                   compactToSegment.NumOfRows,
			State:                       commonpb.SegmentState_Flushed,
			MaxRowNum:                   compactFromSegInfos[0].MaxRowNum,
			Binlogs:                     compactToSegment.GetInsertLogs(),
			Statslogs:                   compactToSegment.GetField2StatslogPaths(),
			ClusterGroupId:              compactToSegment.GetClusterGroupId(),
			VectorClusterLogs:           compactResultClusterStatsLogs(compactToSegment),
			ClusterSnapshotVersion:      outSnapVer,
			Deltalogs:                   compactToSegment.GetDeltalogs(),
			Bm25Statslogs:               compactToSegment.GetBm25Logs(),
			TextStatsLogs:               compactToSegment.GetTextStatsLogs(),
			CreatedByCompaction:         true,
			CompactionFrom:              compactFromSegIDs,
			TransformStartAfterTimetick: MinSegmentTransformStart(compactFromSegInfos),
			LastExpireTime:              tsoutil.ComposeTSByTime(time.Unix(t.GetStartTime(), 0)),
			CreateTs:                    compactionTaskCreateTS(t),
			Level:                       outputLevel,
			StorageVersion:              compactToSegment.GetStorageVersion(),
			StartPosition:               startPos,
			DmlPosition:                 dmlPos,
			IsSorted:                    compactToSegment.GetIsSorted(),
			ManifestPath:                compactToSegment.GetManifest(),
			ExpirQuantiles:              compactToSegment.GetExpirQuantiles(),
			SchemaVersion:               outputSchemaVersion,
			CommitTimestamp:             0, // Normalized: row timestamps already rewritten
		}
		// Statistics is computed at the compactor and shipped on the
		// CompactionSegment. V3 outputs whose stats live in the manifest
		// are populated correctly there; the receiver does not recompute.
		if err := m.installReportedStats(compactToProto, compactToSegment.GetStats()); err != nil {
			return nil, err
		}
		compactToSegmentInfo := NewSegmentInfo(compactToProto)

		if compactToSegmentInfo.GetNumOfRows() == 0 {
			compactToSegmentInfo.State = commonpb.SegmentState_Dropped
		}

		mlog.Info(m.Ctx, "Add a new compactTo segment",
			mlog.Int64("compactTo", compactToSegmentInfo.GetID()),
			mlog.Int64("compactTo segment numRows", compactToSegmentInfo.GetNumOfRows()),
			mlog.Int("binlog count", len(compactToSegmentInfo.GetBinlogs())),
			mlog.Int("statslog count", len(compactToSegmentInfo.GetStatslogs())),
			mlog.Int("deltalog count", len(compactToSegmentInfo.GetDeltalogs())),
			mlog.Int64("segment size", compactToSegmentInfo.GetSegmentSize()),
			mlog.Int64s("expirQuantiles", compactToSegmentInfo.GetExpirQuantiles()),
		)
		compactToSegments = append(compactToSegments, compactToSegmentInfo)
	}
	deltaCommit := m.extractCompactionClusterDelta(t, compactFromSegInfos, result)
	if m.canStageCompactionOutputs(t, compactToSegments) {
		// Persist outputs and their group together. Originals remain live and
		// reserved until the inspector commits the group's publication.
		if err := m.stageCompactionOutputsLocked(m.Ctx, t, compactToSegments, deltaCommit); err != nil {
			return nil, err
		}
		return compactToSegments, nil
	}

	mlog.Debug(m.Ctx, "meta update: prepare for meta mutation - complete")
	compactFromInfos := lo.Map(compactFromSegInfos, func(info *SegmentInfo, _ int) *datapb.SegmentInfo {
		return info.SegmentInfo
	})

	compactToInfos := lo.Map(compactToSegments, func(info *SegmentInfo, _ int) *datapb.SegmentInfo {
		return info.SegmentInfo
	})

	// Add the compactTo segments before marking the compactFrom segments
	// dropped, so a crash on the ordered-fallback path always leaves the new
	// segments published before the old ones are retired (no data loss).
	actions := make([]metastore.UpdateAction, 0, len(compactToInfos)+len(compactFromInfos)+1)
	for _, seg := range compactToInfos {
		actions = append(actions, metastore.AddSegment(seg)...)
	}
	// Retire the inputs, with the GC-compat binlog write for a dropped
	// segment whose binlogs are not stored separately (the pre-split
	// inline-binlog format). A modern compacted input has them, so the
	// write is a no-op.
	retirements, err := metastore.AlterSegmentActions(m.Ctx, m.Catalog, compactFromInfos)
	if err != nil {
		return nil, err
	}
	actions = append(actions, retirements...)
	var applyLedger func()
	hasLedgerAction := false
	if deltaCommit != nil && deltaCommit.Scope != nil {
		activeFloorVer, floorErr := m.resolveDirectCompactionClusterLedgerFloor(m.Ctx, hasBorrowedView, borrowedView, deltaCommit)
		if floorErr != nil {
			return nil, floorErr
		}
		unlockLedger := m.DeltaLedger().LockScope(deltaCommit.Scope)
		defer unlockLedger()
		if syncErr := m.DeltaLedger().EnsureScopeSyncedLocked(m.Ctx, m.Catalog, deltaCommit.Scope); syncErr != nil {
			return nil, syncErr
		}
		ledgerAction, hasAction, fn := m.DeltaLedger().PrepareCommit(deltaCommit.Scope, activeFloorVer, t.GetPlanID(), deltaCommit)
		if hasAction {
			actions = append(actions, ledgerAction)
			applyLedger = fn
			hasLedgerAction = true
		}
	}
	if err := m.Catalog.Update(m.Ctx, actions...); err != nil {
		if hasLedgerAction {
			_ = m.DeltaLedger().ReconcileScopeFromCatalogLocked(m.Ctx, m.Catalog, deltaCommit.Scope)
		}
		mlog.Warn(m.Ctx, "fail to update compaction segments", mlog.Err(err))
		return nil, err
	}
	if applyLedger != nil {
		applyLedger()
	}
	m.DeltaLedger().UnregisterTaskEverywhere(t.GetPlanID())
	m.Segments.PublishSegments(append(append([]*SegmentInfo{}, compactFromSegInfos...), compactToSegments...))

	mlog.Info(m.Ctx, "meta update: alter in memory meta after compaction - complete")
	return compactToSegments, nil
}

func (m *Meta) ValidateSegmentStateBeforeCompleteCompactionMutation(t *datapb.CompactionTask) error {
	if group, err := m.GetCompactionChangeGroup(t); err != nil {
		return err
	} else if group != nil {
		return nil // The output/group transaction already owns this mutation.
	}

	// Snapshot compaction protection exists to keep the sealed-segment list stable during
	// backfill — if an L1/L2 segment gets merged away mid-backfill, the backfill breaks.
	// L0 segments are transient delete-log carriers, not part of that stable list, and
	// L0 compaction only appends deltalogs to L1/L2 targets without touching L1/L2 binlogs.
	// So L0 delete compaction is outside the protection's concern and must not be blocked.
	if t.GetType() != datapb.CompactionType_Level0DeleteCompaction && t.GetType() != datapb.CompactionType_RestoreLevel0DeleteCompaction {
		// Check if compaction is blocked for this collection (snapshot pending or RefIndex not loaded).
		if m.IsCollectionCompactionBlocked(t.GetCollectionID()) {
			mlog.Info(m.Ctx, "compaction rejected: collection has pending snapshot or unloaded RefIndex",
				mlog.Int64("planID", t.GetPlanID()),
				mlog.String("type", t.GetType().String()),
				mlog.Int64("collectionID", t.GetCollectionID()),
				mlog.String("channel", t.GetChannel()),
				mlog.Int64s("inputSegments", t.GetInputSegments()),
			)
			return merr.WrapErrCompactionBlocked(
				fmt.Sprintf("collection %d has pending snapshot or unloaded snapshot RefIndex",
					t.GetCollectionID()))
		}

		// Check if any input segment is protected by a snapshot.
		for _, segmentID := range t.GetInputSegments() {
			if m.IsSegmentCompactionProtected(segmentID) {
				mlog.Info(m.Ctx, "compaction rejected: input segment is protected by snapshot",
					mlog.Int64("planID", t.GetPlanID()),
					mlog.String("type", t.GetType().String()),
					mlog.Int64("collectionID", t.GetCollectionID()),
					mlog.String("channel", t.GetChannel()),
					mlog.Int64("segmentID", segmentID),
					mlog.Int64s("inputSegments", t.GetInputSegments()),
				)
				return merr.WrapErrCompactionBlocked(
					fmt.Sprintf("input segment %d is protected by a snapshot", segmentID))
			}
		}
	}

	mutationApplied := m.compactionMutationAppliedLocked(t.GetInputSegments())
	for _, segmentID := range t.GetInputSegments() {
		segment := m.Segments.GetSegment(segmentID)
		if !IsSegmentHealthy(segment) {
			if mutationApplied {
				continue
			}
			// SHOULD NOT HAPPEN: input segment was dropped.
			// This indicates that compaction tasks, which should be mutually exclusive,
			// may have executed concurrently.
			mlog.Warn(m.Ctx, "should not happen! input segment was dropped",
				mlog.Int64("planID", t.GetPlanID()),
				mlog.String("type", t.GetType().String()),
				mlog.String("channel", t.GetChannel()),
				mlog.Int64("partitionID", t.GetPartitionID()),
				mlog.Int64("segmentID", segmentID),
			)
			return merr.WrapErrSegmentNotFound(segmentID, "input segment was dropped")
		}
	}
	return nil
}

func (m *Meta) compactionMutationAppliedLocked(inputSegments []int64) bool {
	if len(inputSegments) == 0 {
		return false
	}
	for _, segmentID := range inputSegments {
		segment := m.Segments.GetSegment(segmentID)
		if segment == nil || !segment.GetCompacted() {
			return false
		}
	}
	return true
}

func (m *Meta) appliedCompactionResultLocked(
	task *datapb.CompactionTask,
	result *datapb.CompactionPlanResult,
) ([]*SegmentInfo, bool, error) {
	switch task.GetType() {
	case datapb.CompactionType_MixCompaction,
		datapb.CompactionType_SortCompaction,
		datapb.CompactionType_BumpSchemaVersionCompaction:
	default:
		return nil, false, nil
	}
	if !m.compactionMutationAppliedLocked(task.GetInputSegments()) {
		return nil, false, nil
	}

	actual := make(map[int64]*SegmentInfo)
	for _, segmentID := range task.GetInputSegments() {
		compactTo, _ := m.Segments.GetCompactionTo(segmentID)
		for _, segment := range compactTo {
			actual[segment.GetID()] = segment
		}
	}
	if len(actual) != len(result.GetSegments()) {
		return nil, true, merr.WrapErrIllegalCompactionPlanMsg(
			"compaction inputs were already committed to %d outputs, but worker result contains %d",
			len(actual),
			len(result.GetSegments()),
		)
	}

	compactTo := make([]*SegmentInfo, 0, len(result.GetSegments()))
	for _, resultSegment := range result.GetSegments() {
		segment := actual[resultSegment.GetSegmentID()]
		if segment == nil {
			return nil, true, merr.WrapErrIllegalCompactionPlanMsg(
				"compaction inputs were already committed to different outputs than worker result Segment %d",
				resultSegment.GetSegmentID(),
			)
		}
		if err := checkCompactionFieldSizeReplay(segment.SegmentInfo, resultSegment); err != nil {
			return nil, true, err
		}
		compactTo = append(compactTo, segment)
	}
	return compactTo, true, nil
}

// compactionSegmentIDs returns the inputs and the outputs of a compaction.
func compactionSegmentIDs(t *datapb.CompactionTask, result *datapb.CompactionPlanResult) []int64 {
	ids := slices.Clone(t.GetInputSegments())
	for _, segment := range result.GetSegments() {
		ids = append(ids, segment.GetSegmentID())
	}
	return ids
}

func (m *Meta) CompleteCompactionMutation(ctx context.Context, t *datapb.CompactionTask, result *datapb.CompactionPlanResult) (newSegments []*SegmentInfo, retErr error) {
	if err := m.checkCompactionSchemaPublication(ctx, t.GetCollectionID(), t.GetSchema()); err != nil {
		return nil, err
	}
	defer func() {
		if retErr == nil && t.GetType() == datapb.CompactionType_BumpSchemaVersionCompaction {
			m.NotifyQueryViewSegmentUpdates(ctx, newSegments)
		}
	}()
	// Borrow DataView BEFORE acquiring segmentLocks to preserve strict global lock ordering
	// (DataView collection lock -> segmentLocks -> groupMu -> commitLocks[scope]).
	var borrowedView *viewpb.DataViewOfCollection
	hasBorrowedView := false
	if m.DataViewManager != nil && t.GetCollectionID() > 0 {
		lease, err := m.DataViewManager.Latest(ctx, t.GetCollectionID())
		if err != nil {
			return nil, err
		}
		hasBorrowedView = true
		if lease != nil {
			defer lease.Deref()
			borrowedView = lease.DataView()
		}
	}
	defer m.LockSegments(compactionSegmentIDs(t, result)...)()
	if segments, applied, err := m.stagedCompactionResultLocked(t, result); applied || err != nil {
		return segments, err
	}
	if appliedSegments, applied, appliedErr := m.appliedCompactionResultLocked(t, result); applied {
		newSegments = appliedSegments
		retErr = appliedErr
	} else {
		switch t.GetType() {
		case datapb.CompactionType_MixCompaction:
			newSegments, retErr = m.completeMixCompactionMutation(t, result, hasBorrowedView, borrowedView)
		case datapb.CompactionType_ClusteringCompaction:
			newSegments, retErr = m.completeClusterCompactionMutation(t, result)
		case datapb.CompactionType_SortCompaction:
			newSegments, retErr = m.completeSortCompactionMutation(t, result, hasBorrowedView, borrowedView)
		case datapb.CompactionType_BumpSchemaVersionCompaction:
			newSegments, retErr = m.completeBumpSchemaVersionCompactionMutation(t, result, hasBorrowedView, borrowedView)
		default:
			retErr = merr.WrapErrIllegalCompactionPlan("illegal compaction type")
		}
	}
	if retErr != nil {
		return nil, retErr
	}
	return newSegments, nil
}

// recomputeDataView requests an asynchronous DataView snapshot reconciliation
// for collectionID after a Flushed->Flushed SegmentMeta mutation committed.
// All reconciliation logic lives inside the DataView manager (deduplicated
// queue + worker). This also wakes pending groups after artifact completion,
// including when DataView management is disabled (nil manager).
func (m *Meta) RecomputeDataView(ctx context.Context, collectionID int64) {
	m.NotifySegmentChangeGroups(collectionID)
	// collectionID == 0 (e.g. a 2PC import job without import tasks) would
	// persist an orphan DataView key that recovery never reclaims; refuse it
	// at the entry point so no caller can create one.
	if m.DataViewManager == nil || collectionID <= 0 {
		return
	}
	_ = m.DataViewManager.Recompute(ctx, collectionID)
}

// buildSegment utility function for compose datapb.SegmentInfo struct with provided info
func BuildSegment(collectionID UniqueID, partitionID UniqueID, segmentID UniqueID, channelName string) *SegmentInfo {
	info := &datapb.SegmentInfo{
		ID:            segmentID,
		CollectionID:  collectionID,
		PartitionID:   partitionID,
		InsertChannel: channelName,
		NumOfRows:     0,
		State:         commonpb.SegmentState_Growing,
	}
	return NewSegmentInfo(info)
}

func IsSegmentHealthy(segment *SegmentInfo) bool {
	return segment != nil &&
		segment.GetState() != commonpb.SegmentState_SegmentStateNone &&
		segment.GetState() != commonpb.SegmentState_NotExist &&
		segment.GetState() != commonpb.SegmentState_Dropped
}

func (m *Meta) HasSegments(segIDs []UniqueID) (bool, error) {
	segments := m.Segments.GetSegmentsByIDs(segIDs)
	for _, segID := range segIDs {
		if seg := segments[segID]; seg == nil {
			return false, merr.WrapErrServiceInternalMsg("segment is not exist with ID = %d", segID)
		}
	}
	return true, nil
}

// GetCompactionTo returns the segment info of the segment to be compacted to.
func (m *Meta) GetCompactionTo(segmentID int64) ([]*SegmentInfo, bool) {
	return m.Segments.GetCompactionTo(segmentID)
}

// collectionTextFieldIDs returns the field IDs of all TEXT type fields in the collection schema.
func (m *Meta) CollectionTextFieldIDs(collectionID int64) []int64 {
	coll := m.GetCollection(collectionID)
	if coll == nil || coll.Schema == nil {
		return nil
	}
	var ids []int64
	for _, field := range coll.Schema.GetFields() {
		if field.GetDataType() == schemapb.DataType_Text {
			ids = append(ids, field.GetFieldID())
		}
	}
	return ids
}

// UpdateChannelCheckpoint updates and saves channel checkpoint.
func (m *Meta) UpdateChannelCheckpoint(ctx context.Context, vChannel string, pos *msgpb.MsgPosition) error {
	if pos == nil || pos.GetMsgID() == nil {
		return merr.WrapErrServiceInternalMsg("channelCP is nil, vChannel=%s", vChannel)
	}

	// The writer reports a safe channel position after accounting for buffered
	// data, in-flight syncs and metadata publication. A Growing segment's last
	// DmlPosition is a data-flush position, not a limit on later idle progress.
	// Clamping to it would pin TEXT channels indefinitely after a data sync.
	m.ChannelSync.channelLocks.Lock(vChannel)
	defer m.ChannelSync.channelLocks.Unlock(vChannel)

	return m.MetaStore.UpdateChannelCheckpoint(ctx, vChannel, pos)
}

// MarkChannelCheckpointDropped writes the dropped-channel sentinel so no later
// UpdateChannelCheckpoint can overwrite it, and removes the checkpoint metric.
func (m *Meta) MarkChannelCheckpointDropped(ctx context.Context, channel string) error {
	m.ChannelSync.channelLocks.Lock(channel)
	defer m.ChannelSync.channelLocks.Unlock(channel)

	return m.MetaStore.MarkChannelCheckpointDropped(ctx, channel)
}

// UpdateChannelCheckpoints updates and saves channel checkpoints.
func (m *Meta) UpdateChannelCheckpoints(ctx context.Context, positions []*msgpb.MsgPosition) error {
	// Serialize with single-channel updates on the same channels. Locks are
	// taken in sorted order so overlapping batches cannot deadlock.
	channelSet := make(map[string]struct{}, len(positions))
	for _, pos := range positions {
		if pos != nil && pos.GetChannelName() != "" {
			channelSet[pos.GetChannelName()] = struct{}{}
		}
	}
	channels := lo.Keys(channelSet)
	sort.Strings(channels)
	for _, channel := range channels {
		m.ChannelSync.channelLocks.Lock(channel)
	}
	defer func() {
		for i := len(channels) - 1; i >= 0; i-- {
			m.ChannelSync.channelLocks.Unlock(channels[i])
		}
	}()

	if err := m.MetaStore.UpdateChannelCheckpoints(ctx, positions); err != nil {
		return err
	}

	return nil
}

func (m *Meta) GetChannelCheckpoint(vChannel string) *msgpb.MsgPosition {
	return m.MetaStore.GetChannelCheckpoint(vChannel)
}

func (m *Meta) DropChannelCheckpoint(vChannel string) error {
	m.ChannelSync.channelLocks.Lock(vChannel)
	defer m.ChannelSync.channelLocks.Unlock(vChannel)

	return m.MetaStore.DropChannelCheckpoint(m.Ctx, vChannel)
}

func (m *Meta) GetChannelCheckpoints() map[string]*msgpb.MsgPosition {
	return m.MetaStore.GetChannelCheckpoints()
}

func (m *Meta) GcConfirm(ctx context.Context, collectionID, partitionID UniqueID) bool {
	return m.MetaStore.GcConfirm(ctx, collectionID, partitionID)
}

// isSegmentCompactionProtected checks if a segment is protected from compaction by a snapshot.
func (m *Meta) IsSegmentCompactionProtected(segmentID int64) bool {
	if m.CompactionProtection == nil {
		return false
	}
	return m.CompactionProtection.IsSegmentCompactionProtected(segmentID)
}

// isCollectionCompactionBlocked checks if compaction is blocked for a collection
// because a protected snapshot's RefIndex hasn't been loaded yet (fail-closed).
func (m *Meta) IsCollectionCompactionBlocked(collectionID int64) bool {
	if m.CompactionProtection == nil {
		return false
	}
	return m.CompactionProtection.IsCollectionCompactionBlocked(collectionID)
}

// GetCompactableSegmentGroupByCollection returns eligible L0 segments grouped by collection.
// Collections with eligible L1/L2 segments retain an empty entry for the L0
// policy's active/idle bookkeeping, without allocating wrappers for those segments.
// Snapshot protection applies to referenced L1/L2 segments and must not block
// L0 delete-log compaction, which would cause delta log accumulation and write stalls.
func (m *Meta) GetCompactableSegmentGroupByCollection() map[int64][]*SegmentInfo {
	ret := make(map[int64][]*SegmentInfo)
	segment := &SegmentInfo{}
	for id, segProto := range m.Segments.store.GetAllSegments() {
		dc := m.Segments.dcStateOf(id)
		segment.SegmentInfo = segProto
		segment.IsCompacting = dc != nil && dc.isCompacting
		if !IsSegmentHealthy(segment) || !IsFlushed(segment) ||
			segment.IsCompacting || segment.GetIsImporting() {
			continue
		}

		collectionID := segment.GetCollectionID()
		if _, ok := ret[collectionID]; !ok {
			ret[collectionID] = nil
		}
		if segment.GetLevel() == datapb.SegmentLevel_L0 {
			ret[collectionID] = append(ret[collectionID], m.Segments.assemble(segProto, dc))
		}
	}
	return ret
}

func (m *Meta) GetEarliestStartPositionOfGrowingSegments(collectionID, partitionID int64, channel string) *msgpb.MsgPosition {
	segments := m.SelectSegments(m.Ctx, WithCollection(collectionID), SegmentFilterFunc(func(segment *SegmentInfo) bool {
		return segment.GetState() == commonpb.SegmentState_Growing &&
			(partitionID == common.AllPartitionsID || segment.GetPartitionID() == partitionID) &&
			segment.GetInsertChannel() == channel
	}))

	earliest := &msgpb.MsgPosition{Timestamp: math.MaxUint64}
	for _, seg := range segments {
		if earliest.GetTimestamp() == math.MaxUint64 || earliest.GetTimestamp() > seg.GetStartPosition().GetTimestamp() {
			earliest = seg.GetStartPosition()
		}
	}
	return earliest
}

func UpdateSegState(segToUpdate *SegmentInfo, targetState commonpb.SegmentState) {
	segToUpdate.State = targetState
	if targetState == commonpb.SegmentState_Dropped {
		segToUpdate.DroppedAt = uint64(time.Now().UnixNano())
	}
}

func (m *Meta) ListCollections() []int64 {
	return m.MetaStore.GetCollectionIDs()
}

func (m *Meta) CompleteSortCompactionMutation(
	t *datapb.CompactionTask,
	result *datapb.CompactionPlanResult,
) ([]*SegmentInfo, error) {
	return m.completeSortCompactionMutation(t, result, false, nil)
}

func (m *Meta) completeSortCompactionMutation(
	t *datapb.CompactionTask,
	result *datapb.CompactionPlanResult,
	hasBorrowedView bool,
	borrowedView *viewpb.DataViewOfCollection,
) ([]*SegmentInfo, error) {
	if len(t.GetInputSegments()) != 1 || len(result.GetSegments()) != 1 {
		return nil, merr.WrapErrIllegalCompactionPlan("sort compaction requires exactly one input and one output Segment")
	}
	if t.GetSchema() == nil {
		return nil, merr.WrapErrIllegalCompactionPlan("sort compaction task schema is nil")
	}

	compactFromSegID := t.GetInputSegments()[0]
	oldSegment := m.Segments.GetSegment(compactFromSegID)
	if oldSegment == nil {
		return nil, merr.WrapErrSegmentNotFound(compactFromSegID)
	}

	// Re-validate segment health to prevent race condition with drop collection
	// between ValidateSegmentStateBeforeCompleteCompactionMutation and here
	if !IsSegmentHealthy(oldSegment) {
		resultSegmentID := result.GetSegments()[0].GetSegmentID()
		compactTo, _ := m.Segments.GetCompactionTo(compactFromSegID)
		for _, segment := range compactTo {
			if segment.GetID() == resultSegmentID {
				if err := checkCompactionFieldSizeReplay(segment.SegmentInfo, result.GetSegments()[0]); err != nil {
					return nil, err
				}
				return []*SegmentInfo{segment}, nil
			}
		}
		if len(compactTo) > 0 {
			return nil, merr.WrapErrIllegalCompactionPlanMsg(
				"sort compaction input Segment %d was already compacted to a different output than %d",
				compactFromSegID,
				resultSegmentID,
			)
		}
		mlog.Warn(m.Ctx, "input segment was dropped during compaction mutation",
			mlog.Int64("planID", t.GetPlanID()),
			mlog.Int64("segmentID", compactFromSegID),
			mlog.String("state", oldSegment.GetState().String()))
		return nil, merr.WrapErrSegmentNotFound(compactFromSegID, "input segment was dropped")
	}

	resultInvisible := oldSegment.GetIsInvisible()
	if !oldSegment.GetCreatedByCompaction() {
		resultInvisible = false
	}

	resultSegment := result.GetSegments()[0]

	// Compaction normalizes import segments: row timestamps in the output
	// binlogs are already rewritten to commit_ts by the compactor, so
	// recalculateSegmentPosition picks up commit_ts from output binlogs.
	// The fallback is also normalized to commit_ts for safety.
	commitTs := oldSegment.GetCommitTimestamp()
	startPos, dmlPos := RecalculateSegmentPosition(resultSegment.GetInsertLogs(), oldSegment.GetInsertChannel(),
		normalizePositionTimestamp(oldSegment.GetStartPosition(), commitTs),
		normalizePositionTimestamp(oldSegment.GetDmlPosition(), commitTs))

	outputSchemaVersion := t.GetSchema().GetVersion()
	outSnapVer := resultSegment.GetClusterSnapshotVersion()
	if resultSegment.GetClusterGroupId() > 0 && oldSegment.GetClusterSnapshotVersion() > 0 {
		outSnapVer = oldSegment.GetClusterSnapshotVersion()
	}

	segmentInfo := &datapb.SegmentInfo{
		CollectionID:                oldSegment.GetCollectionID(),
		PartitionID:                 oldSegment.GetPartitionID(),
		InsertChannel:               oldSegment.GetInsertChannel(),
		MaxRowNum:                   oldSegment.GetMaxRowNum(),
		LastExpireTime:              oldSegment.GetLastExpireTime(),
		StartPosition:               startPos,
		DmlPosition:                 dmlPos,
		IsImporting:                 oldSegment.GetIsImporting(),
		State:                       commonpb.SegmentState_Flushed,
		Level:                       oldSegment.GetLevel(),
		LastLevel:                   oldSegment.GetLastLevel(),
		PartitionStatsVersion:       oldSegment.GetPartitionStatsVersion(),
		LastPartitionStatsVersion:   oldSegment.GetLastPartitionStatsVersion(),
		CreatedByCompaction:         oldSegment.GetCreatedByCompaction(),
		IsInvisible:                 resultInvisible,
		StorageVersion:              resultSegment.GetStorageVersion(),
		ID:                          resultSegment.GetSegmentID(),
		NumOfRows:                   resultSegment.GetNumOfRows(),
		Binlogs:                     resultSegment.GetInsertLogs(),
		Statslogs:                   resultSegment.GetField2StatslogPaths(),
		ClusterGroupId:              resultSegment.GetClusterGroupId(),
		VectorClusterLogs:           compactResultClusterStatsLogs(resultSegment),
		ClusterSnapshotVersion:      outSnapVer,
		TextStatsLogs:               resultSegment.GetTextStatsLogs(),
		Bm25Statslogs:               resultSegment.GetBm25Logs(),
		Deltalogs:                   resultSegment.GetDeltalogs(),
		CompactionFrom:              []int64{compactFromSegID},
		TransformStartAfterTimetick: SegmentTransformStart(oldSegment),
		CreateTs:                    compactionTaskCreateTS(t),
		IsSorted:                    resultSegment.GetIsSorted(),
		ManifestPath:                resultSegment.GetManifest(),
		ExpirQuantiles:              resultSegment.GetExpirQuantiles(),
		SchemaVersion:               outputSchemaVersion,
		CommitTimestamp:             0, // Normalized: row timestamps already rewritten
	}
	// Statistics is computed at the compactor and shipped on the
	// CompactionSegment. V3 outputs whose stats live in the manifest are
	// populated correctly there; the receiver does not recompute.
	if err := m.installReportedStats(segmentInfo, resultSegment.GetStats()); err != nil {
		return nil, err
	}

	segment := NewSegmentInfo(segmentInfo)
	if segment.GetNumOfRows() == 0 {
		segment.State = commonpb.SegmentState_Dropped
		segment.DroppedAt = uint64(time.Now().UnixNano())
		mlog.Info(m.Ctx, "drop segment due to 0 rows", mlog.Int64("segmentID", segment.GetID()))
	}
	if err := clusterutil.ValidateMixOutputCluster(oldSegment, resultSegment, resultSegment.GetNumOfRows(), resultSegment.GetManifest() != "", minClusteredInputSnapshotVersion([]*SegmentInfo{oldSegment})); err != nil {
		return nil, err
	}
	if handled, err := m.completeGroupSortLocked(t, oldSegment, segment, resultSegment, result); handled {
		if err != nil {
			return nil, err
		}
		return []*SegmentInfo{segment}, nil
	}
	deltaCommit := m.extractCompactionClusterDelta(t, []*SegmentInfo{oldSegment}, result)
	// Import and clustering prepare their private sort chains before their
	// enclosing producer registers the final publication group.
	if Params.DataCoordCfg.SegmentChangeEnabled.GetAsBool() && !oldSegment.GetIsImporting() &&
		(!oldSegment.GetCreatedByCompaction() || !oldSegment.GetIsInvisible()) {
		if err := m.stageCompactionOutputsLocked(m.Ctx, t, []*SegmentInfo{segment}, deltaCommit); err != nil {
			return nil, err
		}
		return []*SegmentInfo{segment}, nil
	}

	cloned := oldSegment.Clone()
	UpdateSegState(cloned, commonpb.SegmentState_Dropped)
	cloned.Compacted = true

	mlog.Info(m.Ctx, "meta update: prepare for complete stats mutation - complete",
		mlog.Int64("num rows", segment.GetNumOfRows()),
		mlog.Int64("segment size", segment.GetSegmentSize()),
		mlog.Int64s("expirQuantiles", segment.GetExpirQuantiles()))
	if deltaCommit != nil && deltaCommit.Scope != nil {
		if err := m.commitSingleTxReplacementWithDelta(m.Ctx, t.GetPlanID(), segment.SegmentInfo, cloned.SegmentInfo, deltaCommit, hasBorrowedView, borrowedView); err != nil {
			mlog.Warn(m.Ctx, "fail to alter segments and cluster delta ledger", mlog.Err(err))
			return nil, err
		}
	} else {
		if err := metastore.AlterSegments(m.Ctx, m.Catalog, []*datapb.SegmentInfo{cloned.SegmentInfo, segment.SegmentInfo}, metastore.BinlogsIncrement{Segment: segment.SegmentInfo}); err != nil {
			mlog.Warn(m.Ctx, "fail to alter segments and new segment", mlog.Err(err))
			return nil, err
		}
		m.DeltaLedger().UnregisterTaskEverywhere(t.GetPlanID())
	}

	m.Segments.PublishSegments([]*SegmentInfo{cloned, segment})
	mlog.Info(m.Ctx, "meta update: alter in memory meta after compaction - complete")
	return []*SegmentInfo{segment}, nil
}

func (m *Meta) CompleteBumpSchemaVersionCompactionMutation(
	t *datapb.CompactionTask,
	result *datapb.CompactionPlanResult,
) ([]*SegmentInfo, error) {
	return m.completeBumpSchemaVersionCompactionMutation(t, result, false, nil)
}

func (m *Meta) completeBumpSchemaVersionCompactionMutation(
	t *datapb.CompactionTask,
	result *datapb.CompactionPlanResult,
	hasBorrowedView bool,
	borrowedView *viewpb.DataViewOfCollection,
) ([]*SegmentInfo, error) {
	// Schema bump compaction has one input and one result.
	if len(t.GetInputSegments()) != 1 {
		return nil, merr.WrapErrIllegalCompactionPlan("schema bump compaction should have exactly one input segment")
	}
	if len(result.GetSegments()) != 1 {
		return nil, merr.WrapErrIllegalCompactionPlan("schema bump compaction result should have exactly one segment")
	}

	segmentID := t.GetInputSegments()[0]
	oldSegment := m.Segments.GetSegment(segmentID)
	if oldSegment == nil {
		return nil, merr.WrapErrSegmentNotFound(segmentID)
	}

	// Re-validate segment health to prevent race condition with drop collection
	// between ValidateSegmentStateBeforeCompleteCompactionMutation and here
	if !IsSegmentHealthy(oldSegment) {
		mlog.Warn(m.Ctx, "input segment was dropped during compaction mutation",
			mlog.Int64("planID", t.GetPlanID()),
			mlog.Int64("segmentID", segmentID),
			mlog.String("state", oldSegment.GetState().String()))
		return nil, merr.WrapErrSegmentNotFound(segmentID, "input segment was dropped")
	}

	resultSegment := result.GetSegments()[0]
	if t.GetSchema() == nil {
		return nil, merr.WrapErrIllegalCompactionPlan("schema bump compaction requires task schema")
	}
	newSchemaVersion := t.GetSchema().GetVersion()
	if newSchemaVersion < oldSegment.GetSchemaVersion() {
		return nil, merr.WrapErrIllegalCompactionPlan("schema bump compaction schema version is older than input segment")
	}
	if oldSegment.GetIsInvisible() {
		return nil, merr.WrapErrIllegalCompactionPlan("schema bump compaction input segment should not be invisible")
	}
	if resultSegment.GetNumOfRows() == 0 && resultSegment.GetSegmentID() != segmentID {
		if resultSegment.GetStorageVersion() < storage.StorageV3 {
			return nil, merr.WrapErrIllegalCompactionPlan("schema bump compaction result should contain a StorageV3 segment")
		}
		return m.completeBumpSchemaVersionReplacementMutation(t, oldSegment, result, resultSegment, newSchemaVersion, hasBorrowedView, borrowedView)
	}

	resultManifest := resultSegment.GetManifest()
	if resultSegment.GetStorageVersion() < storage.StorageV3 || resultManifest == "" {
		return nil, merr.WrapErrIllegalCompactionPlan("schema bump compaction result should contain a StorageV3 manifest")
	}
	if resultSegment.GetSegmentID() != segmentID {
		return m.completeBumpSchemaVersionReplacementMutation(t, oldSegment, result, resultSegment, newSchemaVersion, hasBorrowedView, borrowedView)
	}

	currentManifest := oldSegment.GetManifestPath()
	if currentManifest == "" {
		return nil, merr.WrapErrIllegalCompactionPlan("schema bump compaction input segment should contain a StorageV3 manifest")
	}
	// Optimistic-concurrency CAS on the manifest pointer. Adopt the in-place
	// result only when it is a valid successor of the current pointer:
	//   - result is the current revision: idempotent replay of an adoption whose
	//     task state was lost to a crash after AlterSegments but before meta_saved.
	//   - base == current AND result strictly newer on the same base path: a
	//     fresh forward commit built on the current pointer.
	// Reject anything else — a stale base (a concurrent stats/index/bump commit
	// advanced the pointer), a rollback, a different base path, or an unparsable
	// result — so the task re-triggers and rebuilds on the current manifest
	// instead of overwriting the concurrent commit (mirrors the stats path's
	// errStatsResultStale). The check also self-heals a lost result: the pointer
	// stays put, so the retry re-pins the same base.
	baseManifest := resultSegment.GetBaseManifest()
	if baseManifest == "" {
		return nil, merr.WrapErrIllegalCompactionPlan("schema bump result missing base manifest")
	}
	replay := packed.SameManifestPath(resultManifest, currentManifest)
	if replay {
		if err := CheckMaterializationFieldSizeReplay(oldSegment.SegmentInfo, resultSegment); err != nil {
			return nil, err
		}
	} else {
		if !packed.SameManifestPath(baseManifest, currentManifest) {
			return nil, merr.WrapErrIllegalCompactionPlanMsg("schema bump result base manifest %s no longer matches current %s", baseManifest, currentManifest)
		}
		cmp, err := packed.CompareManifestPath(resultManifest, currentManifest)
		if err != nil {
			return nil, merr.WrapErrIllegalCompactionPlanMsg("schema bump result manifest %s not comparable with current %s: %v", resultManifest, currentManifest, err)
		}
		if cmp <= 0 {
			return nil, merr.WrapErrIllegalCompactionPlanMsg("schema bump result manifest %s does not advance current %s", resultManifest, currentManifest)
		}
	}

	// Clone the segment for update
	cloned := oldSegment.Clone()

	// SegmentInfo.Binlogs is where a field's data becomes visible: this array's
	// ChildFields carry the real field IDs of a StorageV2/V3 column group, and a
	// function-output field with no data here has nothing to index.
	// Materialization exists precisely to make such a field indexable, and
	// compaction_task_bump_schema_version enqueues the segment for index
	// building right after this mutation — so the column groups this run wrote
	// must land here, or the index on the materialized field is never built.
	//
	// This is an upsert, not an assignment: the compactor ships only the groups
	// it just wrote, so overwriting would drop the segment's other groups. Same
	// semantics as the backfill path's UpdateSegmentColumnGroupsOperator, shared
	// through mergeSegmentColumnGroups. The merge is idempotent (groups are
	// upserted by FieldID and the result is FieldID-sorted), so unlike the
	// additive Stats increment below it needs no manifest gate: re-applying a
	// replayed result cannot double-count. Index eligibility is gated by the
	// schema-version update below, while Binlogs retains the materialized column
	// group metadata on the live SegmentInfo.
	var droppedBinlogFieldIDs []int64
	if newGroups := resultSegment.GetInsertLogs(); len(newGroups) > 0 {
		cloned.Binlogs, droppedBinlogFieldIDs = mergeSegmentColumnGroups(cloned.GetBinlogs(),
			lo.KeyBy(newGroups, func(fb *datapb.FieldBinlog) int64 { return fb.GetFieldID() }))
	}

	if newSchemaVersion > cloned.GetSchemaVersion() {
		cloned.SchemaVersion = newSchemaVersion
		mlog.Info(m.Ctx, "meta update: update schema version for schema bump compaction",
			mlog.Int64("segmentID", segmentID),
			mlog.Int32("oldSchemaVersion", oldSegment.GetSchemaVersion()),
			mlog.Int32("newSchemaVersion", newSchemaVersion))
	}
	if clusterutil.HasClusterOwnership(cloned) && t.GetSchema() != nil && m.isBoundClusteringFieldRemovedFromSchema(oldSegment, t.GetSchema(), hasBorrowedView, borrowedView) {
		cloned.ClusterGroupId = 0
		cloned.VectorClusterLogs = nil
		cloned.ClusterSnapshotVersion = 0
		if cloned.GetLevel() == datapb.SegmentLevel_L2 {
			cloned.Level = datapb.SegmentLevel_L1
		}
	}

	cloned.StorageVersion = resultSegment.GetStorageVersion()
	// Statistics semantics depend on the adoption path: this branch updates an
	// existing SegmentInfo, so a non-nil result Stats is an INCREMENT to add
	// onto the segment's current value. See CompactionSegment.stats.
	//
	// The gate is the exactly-once token. !replay is the forward-commit branch
	// of the CAS above; a replay is an adoption that already persisted, and its
	// increment is already in Stats. Loosening the CAS silently double-counts.
	//
	// runSchemaVersionBumpOnly ships nil, which preserves oldSegment.Stats.
	if !replay {
		// Validate retained columns against the original revision before
		// binding the new projection to the adopted revision.
		cloned.Stats = addStatsDelta(m.Ctx, cloned, resultSegment, t.GetSchema())
		cloned.ManifestPath = resultManifest
		bindFieldLogicalSizes(cloned.SegmentInfo)
		if delta := resultSegment.GetStats(); delta != nil {
			mlog.Info(m.Ctx, "meta update: applied schema bump stats increment",
				mlog.Int64("segmentID", segmentID),
				mlog.String("baseManifest", baseManifest),
				mlog.String("resultManifest", resultManifest),
				mlog.Int64("deltaInsertBinlogSize", delta.GetInsertBinlogSize()),
				mlog.Int64("deltaInsertBinlogCount", delta.GetInsertBinlogCount()),
				mlog.Int64("deltaStatsBinlogSize", delta.GetStatsBinlogSize()),
				mlog.Int64("insertBinlogSize", cloned.GetStats().GetInsertBinlogSize()),
				mlog.Int64("insertBinlogCount", cloned.GetStats().GetInsertBinlogCount()),
				mlog.Int64("statsBinlogSize", cloned.GetStats().GetStatsBinlogSize()))
		}
	}
	if !proto.Equal(oldSegment.SegmentInfo, cloned.SegmentInfo) {
		cloned.DataVersion = oldSegment.GetDataVersion() + 1
	}

	// Prepare binlogs increment for catalog update. droppedBinlogFieldIDs is
	// empty unless the merge above emptied a pre-existing group; when it is not,
	// the catalog must delete that group's KV or ListSegments resurrects it.
	binlogsIncrement := metastore.BinlogsIncrement{
		Segment:               cloned.SegmentInfo,
		DroppedBinlogFieldIDs: droppedBinlogFieldIDs,
	}

	mlog.Info(m.Ctx, "meta update: prepare for complete schema bump compaction mutation - complete",
		mlog.Int64("num rows", cloned.GetNumOfRows()))

	// Save to catalog
	if err := metastore.AlterSegments(m.Ctx, m.Catalog, []*datapb.SegmentInfo{cloned.SegmentInfo}, binlogsIncrement); err != nil {
		mlog.Warn(m.Ctx, "fail to alter segment for schema bump compaction", mlog.Err(err))
		return nil, err
	}
	m.DeltaLedger().UnregisterTaskEverywhere(t.GetPlanID())

	// Update in-memory meta
	m.Segments.SetSegment(segmentID, cloned)
	mlog.Info(m.Ctx, "meta update: alter in memory meta after schema bump compaction - complete")

	return []*SegmentInfo{cloned}, nil
}

func compactResultClusterStatsLogs(seg *datapb.CompactionSegment) []*datapb.FieldBinlog {
	if seg.GetManifest() != "" {
		return nil
	}
	return seg.GetVectorClusterLogs()
}

func minPositiveClusterSnapshotVersion(segs []*SegmentInfo) int64 {
	var minVer int64
	for _, s := range segs {
		if s == nil {
			continue
		}
		if v := s.GetClusterSnapshotVersion(); v > 0 && (minVer == 0 || v < minVer) {
			minVer = v
		}
	}
	return minVer
}

func minClusteredInputSnapshotVersion(segs []*SegmentInfo) int64 {
	hasClustered := false
	var minVer int64
	for _, s := range segs {
		if s == nil || !clusterutil.HasClusterOwnership(s) {
			continue
		}
		v := s.GetClusterSnapshotVersion()
		if !hasClustered || v < minVer {
			minVer = v
			hasClustered = true
		}
	}
	return minVer
}

func (m *Meta) isBoundClusteringFieldRemovedFromSchema(
	seg *SegmentInfo,
	newSchema *schemapb.CollectionSchema,
	hasBorrowedView bool,
	borrowedView *viewpb.DataViewOfCollection,
) bool {
	if seg == nil || newSchema == nil {
		return false
	}
	var boundFieldID int64
	for _, fl := range seg.GetVectorClusterLogs() {
		if fl != nil && fl.GetFieldID() > 0 {
			boundFieldID = fl.GetFieldID()
			break
		}
	}
	if boundFieldID <= 0 && m != nil {
		boundFieldID = m.ActiveClusterScopeFieldID(seg.GetCollectionID(), seg.GetPartitionID(), seg.GetInsertChannel())
	}
	if boundFieldID <= 0 && m != nil {
		extractViewScopeField := func(view *viewpb.DataViewOfCollection) int64 {
			if view == nil {
				return 0
			}
			for _, shard := range view.GetShards() {
				if shard.GetVchannel() != seg.GetInsertChannel() {
					continue
				}
				for _, part := range shard.GetPartitions() {
					if part.GetPartitionId() != seg.GetPartitionID() {
						continue
					}
					if len(part.GetClusterStats()) == 1 {
						return part.GetClusterStats()[0].GetScope().GetFieldId()
					}
				}
			}
			return 0
		}
		if hasBorrowedView {
			boundFieldID = extractViewScopeField(borrowedView)
		} else if m.DataViewManager != nil {
			ctx := m.Ctx
			if ctx == nil {
				ctx = context.Background()
			}
			if lease, err := m.DataViewManager.Latest(ctx, seg.GetCollectionID()); err == nil && lease != nil {
				boundFieldID = extractViewScopeField(lease.DataView())
				lease.Deref()
			}
		}
	}
	if boundFieldID <= 0 && m != nil {
		if coll := m.GetCollection(seg.GetCollectionID()); coll != nil && coll.Schema != nil {
			if f := m.ResolveScopeClusteringKeyField(seg.GetCollectionID(), seg.GetPartitionID(), seg.GetInsertChannel(), coll.Schema, seg); f != nil {
				boundFieldID = f.GetFieldID()
			}
		}
	}
	if boundFieldID > 0 {
		return typeutil.GetFieldByID(newSchema, boundFieldID) == nil
	}
	for _, f := range newSchema.GetFields() {
		if f == nil {
			continue
		}
		if f.GetIsClusteringKey() || f.GetIsPartitionKey() || clusterutil.IsVectorClusterDataType(f.GetDataType()) {
			return false
		}
	}
	return true
}

func (m *Meta) completeBumpSchemaVersionReplacementMutation(
	t *datapb.CompactionTask,
	oldSegment *SegmentInfo,
	result *datapb.CompactionPlanResult,
	resultSegment *datapb.CompactionSegment,
	schemaVersion int32,
	hasBorrowedView bool,
	borrowedView *viewpb.DataViewOfCollection,
) ([]*SegmentInfo, error) {
	idRange := t.GetPreAllocatedSegmentIDs()
	if idRange == nil || idRange.GetBegin() >= idRange.GetEnd() || resultSegment.GetSegmentID() != idRange.GetBegin() {
		return nil, merr.WrapErrIllegalCompactionPlanMsg("schema bump replacement result segment ID %d does not match the pre-allocated segment ID range", resultSegment.GetSegmentID())
	}
	exemplar := clusterutil.SegmentClusterMetadata(oldSegment)
	outputLevel := oldSegment.GetLevel()
	if clusterutil.HasClusterOwnership(oldSegment) && t.GetSchema() != nil && m.isBoundClusteringFieldRemovedFromSchema(oldSegment, t.GetSchema(), hasBorrowedView, borrowedView) {
		exemplar = &datapb.SegmentInfo{}
		if outputLevel == datapb.SegmentLevel_L2 {
			outputLevel = datapb.SegmentLevel_L1
		}
	}
	expectedMinSnapVer := minClusteredInputSnapshotVersion([]*SegmentInfo{oldSegment})
	if !clusterutil.HasClusterOwnership(exemplar) {
		expectedMinSnapVer = 0
	}
	if err := clusterutil.ValidateMixOutputCluster(exemplar, resultSegment, resultSegment.GetNumOfRows(), resultSegment.GetManifest() != "", expectedMinSnapVer); err != nil {
		return nil, err
	}
	outSnapVer := resultSegment.GetClusterSnapshotVersion()
	if resultSegment.GetClusterGroupId() > 0 && oldSegment.GetClusterSnapshotVersion() > 0 {
		outSnapVer = oldSegment.GetClusterSnapshotVersion()
	}

	dropped := oldSegment.Clone()
	dropped.Compacted = true
	UpdateSegState(dropped, commonpb.SegmentState_Dropped)

	startPos, dmlPos := RecalculateSegmentPosition(resultSegment.GetInsertLogs(), oldSegment.GetInsertChannel(), oldSegment.GetStartPosition(), oldSegment.GetDmlPosition())
	segmentInfo := &datapb.SegmentInfo{
		ID:                          resultSegment.GetSegmentID(),
		CollectionID:                oldSegment.GetCollectionID(),
		PartitionID:                 oldSegment.GetPartitionID(),
		InsertChannel:               oldSegment.GetInsertChannel(),
		MaxRowNum:                   oldSegment.GetMaxRowNum(),
		LastExpireTime:              oldSegment.GetLastExpireTime(),
		StartPosition:               startPos,
		DmlPosition:                 dmlPos,
		IsImporting:                 oldSegment.GetIsImporting(),
		State:                       commonpb.SegmentState_Flushed,
		Level:                       outputLevel,
		LastLevel:                   oldSegment.GetLastLevel(),
		PartitionStatsVersion:       oldSegment.GetPartitionStatsVersion(),
		LastPartitionStatsVersion:   oldSegment.GetLastPartitionStatsVersion(),
		CreatedByCompaction:         true,
		IsInvisible:                 false,
		StorageVersion:              resultSegment.GetStorageVersion(),
		NumOfRows:                   resultSegment.GetNumOfRows(),
		Binlogs:                     resultSegment.GetInsertLogs(),
		Statslogs:                   resultSegment.GetField2StatslogPaths(),
		ClusterGroupId:              resultSegment.GetClusterGroupId(),
		VectorClusterLogs:           compactResultClusterStatsLogs(resultSegment),
		ClusterSnapshotVersion:      outSnapVer,
		TextStatsLogs:               resultSegment.GetTextStatsLogs(),
		Bm25Statslogs:               resultSegment.GetBm25Logs(),
		Deltalogs:                   resultSegment.GetDeltalogs(),
		CompactionFrom:              []int64{oldSegment.GetID()},
		TransformStartAfterTimetick: SegmentTransformStart(oldSegment),
		CreateTs:                    compactionTaskCreateTS(t),
		IsSorted:                    oldSegment.GetIsSorted(),
		ManifestPath:                resultSegment.GetManifest(),
		ExpirQuantiles:              resultSegment.GetExpirQuantiles(),
		SchemaVersion:               schemaVersion,
	}
	if err := m.installReportedStats(segmentInfo, resultSegment.GetStats()); err != nil {
		return nil, err
	}
	newSegment := NewSegmentInfo(segmentInfo)
	if newSegment.GetNumOfRows() <= 0 {
		newSegment.State = commonpb.SegmentState_Dropped
		newSegment.DroppedAt = uint64(time.Now().UnixNano())
	}
	deltaCommit := m.extractCompactionClusterDelta(t, []*SegmentInfo{oldSegment}, result)
	if Params.DataCoordCfg.SegmentChangeEnabled.GetAsBool() {
		if err := m.stageCompactionOutputsLocked(m.Ctx, t, []*SegmentInfo{newSegment}, deltaCommit); err != nil {
			return nil, err
		}
		return []*SegmentInfo{newSegment}, nil
	}

	binlogsIncrement := metastore.BinlogsIncrement{Segment: newSegment.SegmentInfo}
	mlog.Info(m.Ctx, "meta update: prepare replacement for schema bump full rewrite", mlog.Int64("num rows", newSegment.GetNumOfRows()))

	if deltaCommit != nil && deltaCommit.Scope != nil {
		if err := m.commitSingleTxReplacementWithDelta(m.Ctx, t.GetPlanID(), newSegment.SegmentInfo, dropped.SegmentInfo, deltaCommit, hasBorrowedView, borrowedView); err != nil {
			mlog.Warn(m.Ctx, "fail to alter replacement segments and cluster delta ledger for schema bump compaction", mlog.Err(err))
			return nil, err
		}
	} else {
		if err := metastore.AlterSegments(m.Ctx, m.Catalog, []*datapb.SegmentInfo{dropped.SegmentInfo, newSegment.SegmentInfo}, binlogsIncrement); err != nil {
			mlog.Warn(m.Ctx, "fail to alter replacement segments for schema bump compaction", mlog.Err(err))
			return nil, err
		}
		m.DeltaLedger().UnregisterTaskEverywhere(t.GetPlanID())
	}

	m.Segments.PublishSegments([]*SegmentInfo{dropped, newSegment})
	mlog.Info(m.Ctx, "meta update: alter in memory meta after schema bump full rewrite replacement - complete")
	return []*SegmentInfo{newSegment}, nil
}

func (m *Meta) extractCompactionClusterDelta(t *datapb.CompactionTask, compactFrom []*SegmentInfo, result *datapb.CompactionPlanResult) *model.ClusterDeltaCommit {
	if t == nil || result == nil {
		return nil
	}
	if result.GetClusterDeltaLogId() <= 0 && len(result.GetGroupRowDeltas()) == 0 && result.GetChangedRows() <= 0 {
		return nil
	}
	partID := t.GetPartitionID()
	ch := t.GetChannel()
	baseVer := minPositiveClusterSnapshotVersion(compactFrom)
	if len(compactFrom) > 0 && compactFrom[0] != nil {
		if partID <= 0 {
			partID = compactFrom[0].GetPartitionID()
		}
		if ch == "" {
			ch = compactFrom[0].GetInsertChannel()
		}
	}
	f := m.ResolveScopeClusteringKeyField(t.GetCollectionID(), partID, ch, t.GetSchema(), compactFrom...)
	if f == nil {
		return nil
	}
	if baseVer <= 0 && t.GetRouteSnapshot() != nil {
		baseVer = t.GetRouteSnapshot().GetVersion()
	}
	if t.GetCollectionID() <= 0 || partID <= 0 || ch == "" {
		return nil
	}
	scope := &clusteringpb.ClusterScope{
		CollectionId: t.GetCollectionID(),
		PartitionId:  partID,
		Channel:      ch,
		FieldId:      f.GetFieldID(),
	}
	commit := buildClusterDeltaCommit(scope, baseVer, result)
	if commit != nil && t.GetRouteSnapshot() != nil {
		if av, ok := metautil.ParseClusterSnapshotRefAnalyzeVersion(t.GetRouteSnapshot()); ok && av > 0 {
			commit.AnalyzeVersion = av
		}
	}
	return commit
}

func (m *Meta) resolveDirectCompactionClusterLedgerFloor(
	ctx context.Context,
	hasBorrowedView bool,
	borrowedView *viewpb.DataViewOfCollection,
	deltaCommit *model.ClusterDeltaCommit,
) (int64, error) {
	if deltaCommit == nil || deltaCommit.Scope == nil {
		return 0, nil
	}
	if hasBorrowedView {
		if borrowedView == nil {
			return 0, nil
		}
		return clusterLedgerFloorFromViewWithAnalyze(
			borrowedView,
			deltaCommit.Scope,
			deltaCommit.BaseSnapshotVersion,
			deltaCommit.AnalyzeVersion,
		), nil
	}
	if m.DataViewManager != nil {
		if ctx == nil {
			ctx = context.Background()
		}
		lease, err := m.DataViewManager.Latest(ctx, deltaCommit.Scope.GetCollectionId())
		if err != nil {
			return 0, err
		}
		if lease == nil || lease.DataView() == nil {
			if lease != nil {
				lease.Deref()
			}
			return 0, nil
		}
		defer lease.Deref()
		return clusterLedgerFloorFromViewWithAnalyze(
			lease.DataView(),
			deltaCommit.Scope,
			deltaCommit.BaseSnapshotVersion,
			deltaCommit.AnalyzeVersion,
		), nil
	}
	return 1, nil
}

func (m *Meta) commitSingleTxReplacementWithDelta(
	ctx context.Context,
	planID int64,
	newSeg *datapb.SegmentInfo,
	droppedSeg *datapb.SegmentInfo,
	deltaCommit *model.ClusterDeltaCommit,
	hasBorrowedView bool,
	borrowedView *viewpb.DataViewOfCollection,
) error {
	segActions, err := metastore.AlterSegmentActions(ctx, m.Catalog, []*datapb.SegmentInfo{droppedSeg, newSeg}, metastore.BinlogsIncrement{Segment: newSeg})
	if err != nil {
		return err
	}
	actions := make([]metastore.UpdateAction, 0, len(segActions)+1)
	actions = append(actions, segActions...)
	var applyLedger func()
	hasLedgerAction := false
	if deltaCommit != nil && deltaCommit.Scope != nil {
		activeFloorVer, floorErr := m.resolveDirectCompactionClusterLedgerFloor(ctx, hasBorrowedView, borrowedView, deltaCommit)
		if floorErr != nil {
			return floorErr
		}
		unlockLedger := m.DeltaLedger().LockScope(deltaCommit.Scope)
		defer unlockLedger()
		if syncErr := m.DeltaLedger().EnsureScopeSyncedLocked(ctx, m.Catalog, deltaCommit.Scope); syncErr != nil {
			return syncErr
		}
		ledgerAction, hasAction, fn := m.DeltaLedger().PrepareCommit(deltaCommit.Scope, activeFloorVer, planID, deltaCommit)
		if hasAction {
			actions = append(actions, ledgerAction)
			applyLedger = fn
			hasLedgerAction = true
		}
	}
	if err := m.Catalog.Update(ctx, actions...); err != nil {
		if hasLedgerAction {
			_ = m.DeltaLedger().ReconcileScopeFromCatalogLocked(ctx, m.Catalog, deltaCommit.Scope)
		}
		return err
	}
	if applyLedger != nil {
		applyLedger()
	}
	m.DeltaLedger().UnregisterTaskEverywhere(planID)
	return nil
}

func (m *Meta) GetSegmentsMetrics(collectionID int64) []*metricsinfo.Segment {
	var filters []SegmentFilter
	if collectionID > 0 {
		filters = append(filters, WithCollection(collectionID))
	}
	// Non-nil: an empty result marshals as [].
	segments := make([]*metricsinfo.Segment, 0)
	readiness := make(map[int64]*segmentReadiness)
	m.Segments.RangeReused(func(s *SegmentInfo) bool {
		// Ordinary flush can publish a segment before the PK artifact arrives.
		// Resolve the policy once per collection and keep physical order separate.
		var pkReady *bool
		if s.GetState() == commonpb.SegmentState_Flushed && m.MetaStore != nil {
			r, ok := readiness[s.CollectionID]
			if !ok {
				r = m.PrepareReadiness(m.GetCollection(s.CollectionID))
				readiness[s.CollectionID] = r
			}
			if r != nil {
				pkReady = lo.ToPtr(r.PKLookupReady(s))
			}
		}
		segments = append(segments, &metricsinfo.Segment{
			SegmentID:     s.ID,
			CollectionID:  s.CollectionID,
			PartitionID:   s.PartitionID,
			Channel:       s.InsertChannel,
			NumOfRows:     s.NumOfRows,
			State:         s.State.String(),
			MemSize:       s.GetSegmentSize(),
			Level:         s.Level.String(),
			IsImporting:   s.IsImporting,
			Compacted:     s.Compacted,
			IsSorted:      s.IsSorted,
			IsInvisible:   s.IsInvisible,
			PKLookupReady: pkReady,
			NodeID:        paramtable.GetNodeID(),
		})
		return true
	}, filters...)
	return segments
}

func (m *Meta) DropSegmentsOfPartition(ctx context.Context, partitionIDs []int64) error {
	locks := newSegmentLockSet(m.GetSegmentLocks())
	defer locks.release()
	selected := lockSelection(locks, func() []int64 {
		var ids []int64
		for _, seg := range m.Segments.GetSegments() {
			if Contains(partitionIDs, seg.PartitionID) {
				ids = append(ids, seg.GetID())
			}
		}
		return ids
	})

	modSegments := make([]*SegmentInfo, 0)
	segments := make([]*datapb.SegmentInfo, 0)
	for _, id := range selected {
		if seg := m.Segments.GetSegment(id); seg != nil {
			clonedSeg := seg.Clone()
			UpdateSegState(clonedSeg, commonpb.SegmentState_Dropped)
			modSegments = append(modSegments, clonedSeg)
			segments = append(segments, clonedSeg.SegmentInfo)
		}
	}

	actions := make([]metastore.UpdateAction, 0, len(segments))
	for _, segment := range segments {
		actions = append(actions, metastore.UpdateSegment(segment))
	}
	if err := m.Catalog.Update(m.Ctx, actions...); err != nil {
		return err
	}
	m.Segments.PublishSegments(modSegments)
	return nil
}

func Contains(arr []int64, target int64) bool {
	for _, val := range arr {
		if val == target {
			return true
		}
	}
	return false
}

func (m *Meta) GetFileResources(ctx context.Context, resourceIDs ...int64) ([]*internalpb.FileResourceInfo, error) {
	if m.Broker == nil {
		return nil, merr.WrapErrServiceInternalMsg("file resource broker is not initialized")
	}
	return m.Broker.GetFileResources(ctx, resourceIDs...)
}

// TruncateChannelByTime drops segments of a channel that were updated before the flush timestamp
func (m *Meta) TruncateChannelByTime(ctx context.Context, vChannel string, flushTs uint64) error {
	locks := newSegmentLockSet(m.GetSegmentLocks())
	defer locks.release()
	selected := lockSelection(locks, func() []int64 {
		var ids []int64
		for _, segment := range m.Segments.GetSegmentsBySelector(SegmentFilterFunc(IsSegmentHealthy), WithChannel(vChannel)) {
			if SegmentEffectiveDmlTs(segment.SegmentInfo) <= flushTs && segment.GetState() != commonpb.SegmentState_Dropped {
				ids = append(ids, segment.GetID())
			}
		}
		return ids
	})
	segmentsToDrop := make([]*SegmentInfo, 0)

	for _, id := range selected {
		if segment := m.Segments.GetSegment(id); segment != nil {
			cloned := segment.Clone()
			UpdateSegState(cloned, commonpb.SegmentState_Dropped)
			segmentsToDrop = append(segmentsToDrop, cloned)
		}
	}

	if len(segmentsToDrop) == 0 {
		return nil
	}

	segmentsProto := lo.Map(segmentsToDrop, func(seg *SegmentInfo, _ int) *datapb.SegmentInfo {
		return seg.SegmentInfo
	})
	if err := metastore.AlterSegments(ctx, m.Catalog, segmentsProto); err != nil {
		mlog.Warn(ctx, "Failed to batch set segments state to dropped", mlog.Err(err))
		return err
	}

	m.Segments.PublishSegments(segmentsToDrop)

	return nil
}

// writeUntilDone writes actions with write, retrying until it succeeds or
// ctx ends. A catalog write is an idempotent overwrite of the same
// actions, so retrying converges without replaying caller-side effects.
func writeUntilDone(ctx context.Context, write func(context.Context, ...metastore.UpdateAction) error, actions []metastore.UpdateAction) error {
	if len(actions) == 0 {
		return nil
	}
	return retryUntilDone(ctx, func() error { return write(ctx, actions...) })
}

// retryUntilDone runs fn until it succeeds or ctx ends. retry.Do
// short-circuits InputError-typed errors unless an explicit RetryErr
// predicate is supplied, so AttemptAlways alone is not enough.
func retryUntilDone(ctx context.Context, fn func() error) error {
	return retry.Do(ctx, fn, retry.AttemptAlways(), retry.MaxSleepTime(10*time.Second),
		retry.RetryErr(func(error) bool { return true }))
}
