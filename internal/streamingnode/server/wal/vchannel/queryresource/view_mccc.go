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

package queryresource

import (
	"context"
	"maps"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/internal/util/clusterparquet"
	"github.com/milvus-io/milvus/internal/util/clusterquery"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

const (
	mclvLoadTimeout     = 15 * time.Second
	mclvLoadConcurrency = 16
)

// GroupMCCC holds the immutable, 100% complete cluster row counts for one group in a prepared QueryView.
type GroupMCCC struct {
	Counts map[int32]int64
}

type segCacheKey struct {
	segmentID    int64
	mclvLogID    int64
	manifestBase string
}

func makeSegCacheKey(res *datapb.StreamingNodeClusterResource) segCacheKey {
	manifestBase := ""
	if mp := res.GetManifestPath(); mp != "" {
		base, ver, err := packed.UnmarshalManifestPath(mp)
		if err == nil {
			manifestBase = packed.MarshalManifestPath(base, ver)
		} else {
			manifestBase = mp
		}
	}
	return segCacheKey{
		segmentID:    res.GetSegmentId(),
		mclvLogID:    res.GetMclvLogId(),
		manifestBase: manifestBase,
	}
}

type segMCCCEntry struct {
	key     segCacheKey
	groupID int64
	numRows int64
	counts  map[int32]int64 // immutable once constructed

	// Protected by viewMCCCMgr.mu:
	refs int
}

type partitionCoWState struct {
	segEntries map[int64]*segMCCCEntry
	groupMCCC  map[int64]*GroupMCCC
}

type viewMCCCMgr struct {
	mu            sync.Mutex
	cm            storage.ChunkManager
	segCache      map[segCacheKey]*segMCCCEntry
	partitions    map[int64]*partitionCoWState
	partitionRefs map[int64]int
}

func newViewMCCCMgr(cm storage.ChunkManager) *viewMCCCMgr {
	return &viewMCCCMgr{
		cm:            cm,
		segCache:      make(map[segCacheKey]*segMCCCEntry),
		partitions:    make(map[int64]*partitionCoWState),
		partitionRefs: make(map[int64]int),
	}
}

type partitionPreparedMCCC struct {
	viewMCCC         map[int64]map[int32]int64
	nonZeroClusters  int64
	totalVisibleRows int64
	segmentMCCC      map[int64]map[int32]int64
	emptyBitset      []byte
	fallbackGroups   map[int64]bool
	pinnedSegs       []*segMCCCEntry
}

// preparePartition synchronously loads uncached normal Vector L2 segment MCLV footers via 16 KiB
// two-step adaptive tail reads, isolates corrupt/unknown-cid groups into FallbackGroups without
// blocking QueryView readiness, and builds ViewMCCC via dirty-group subtract-removed + add-added CoW.
func (m *viewMCCCMgr) preparePartition(
	ctx context.Context,
	collectionID int64,
	partitionID int64,
	headBinding *HeadSnapshotBinding,
	resources []*datapb.StreamingNodeClusterResource,
) (*partitionPreparedMCCC, error) {
	snap := headBinding.Snapshot
	fieldID := snap.GetScope().GetFieldId()
	specialGroupID := clusterutil.FindUniqueNullGroupID(snap)

	var pinnedSegs []*segMCCCEntry
	releasePinnedOnAbort := func() {
		m.ReleaseSegments(pinnedSegs)
	}

	type uncachedTask struct {
		res *datapb.StreamingNodeClusterResource
		key segCacheKey
	}

	currSegEntries := make(map[int64]*segMCCCEntry, len(resources))
	fallbackGroups := make(map[int64]bool)
	var uncached []uncachedTask

	m.mu.Lock()
	for _, res := range resources {
		if res == nil || res.GetClusterGroupId() <= 0 || res.GetNumRows() <= 0 {
			continue
		}
		gid := res.GetClusterGroupId()
		if gid == specialGroupID {
			// Pure-NULL is_null_group segment has 0 MCLV by contract.
			continue
		}
		key := makeSegCacheKey(res)
		if cached, ok := m.segCache[key]; ok {
			if cached.groupID != gid || cached.numRows != res.GetNumRows() {
				fallbackGroups[gid] = true
				continue
			}
			cached.refs++
			pinnedSegs = append(pinnedSegs, cached)
			currSegEntries[res.GetSegmentId()] = cached
			continue
		}
		uncached = append(uncached, uncachedTask{res: res, key: key})
	}
	m.mu.Unlock()

	if len(uncached) > 0 {
		type loadOutcome struct {
			task  uncachedTask
			entry *segMCCCEntry
			err   error
		}
		outcomes := make([]loadOutcome, len(uncached))
		sem := make(chan struct{}, min(mclvLoadConcurrency, len(uncached)))
		var wg sync.WaitGroup
		for i, task := range uncached {
			if err := ctx.Err(); err != nil {
				wg.Wait()
				releasePinnedOnAbort()
				return nil, err
			}
			sem <- struct{}{}
			wg.Add(1)
			go func(idx int, t uncachedTask) {
				defer wg.Done()
				defer func() { <-sem }()
				entry, loadErr := m.loadSingleSegmentMCLV(ctx, collectionID, fieldID, t.key, t.res)
				outcomes[idx] = loadOutcome{task: t, entry: entry, err: loadErr}
			}(i, task)
		}
		wg.Wait()
		if err := ctx.Err(); err != nil {
			releasePinnedOnAbort()
			return nil, err
		}

		m.mu.Lock()
		for _, out := range outcomes {
			res := out.task.res
			gid := res.GetClusterGroupId()
			if out.err != nil || out.entry == nil {
				mlog.Warn(ctx, "isolated cluster group into FallbackGroups due to MCLV footer failure",
					mlog.FieldCollectionID(collectionID),
					mlog.Int64("partitionID", partitionID),
					mlog.FieldSegmentID(res.GetSegmentId()),
					mlog.Int64("clusterGroupID", gid),
					mlog.Err(out.err),
				)
				fallbackGroups[gid] = true
				continue
			}
			entry := out.entry
			if existing, ok := m.segCache[out.task.key]; ok {
				entry = existing
			} else {
				m.segCache[out.task.key] = entry
			}
			entry.refs++
			pinnedSegs = append(pinnedSegs, entry)
			currSegEntries[res.GetSegmentId()] = entry
		}
		m.mu.Unlock()
	}

	// Validate all segment non-zero cids against the pinned snapshot topology.
	for _, entry := range currSegEntries {
		gid := entry.groupID
		knownForGroup := headBinding.KnownClusters[gid]
		if len(knownForGroup) == 0 {
			fallbackGroups[gid] = true
			continue
		}
		for cid, cnt := range entry.counts {
			if cnt > 0 {
				if _, known := knownForGroup[cid]; !known {
					fallbackGroups[gid] = true
					break
				}
			}
		}
	}

	// Dirty-group subtract-removed + add-added Copy-on-Write against previous ready state for this partition.
	m.mu.Lock()
	prev := m.partitions[partitionID]
	dirtyGroups := make(map[int64]bool)
	removedByGroup := make(map[int64][]*segMCCCEntry)
	addedByGroup := make(map[int64][]*segMCCCEntry)
	liveSegsByGroup := make(map[int64][]*segMCCCEntry)

	for _, entry := range currSegEntries {
		liveSegsByGroup[entry.groupID] = append(liveSegsByGroup[entry.groupID], entry)
	}
	if prev != nil {
		for segID, prevEntry := range prev.segEntries {
			currEntry, stillVisible := currSegEntries[segID]
			if !stillVisible || currEntry != prevEntry {
				dirtyGroups[prevEntry.groupID] = true
				removedByGroup[prevEntry.groupID] = append(removedByGroup[prevEntry.groupID], prevEntry)
			}
		}
	}
	for segID, currEntry := range currSegEntries {
		var prevEntry *segMCCCEntry
		if prev != nil {
			prevEntry = prev.segEntries[segID]
		}
		if prevEntry == nil || prevEntry != currEntry {
			dirtyGroups[currEntry.groupID] = true
			addedByGroup[currEntry.groupID] = append(addedByGroup[currEntry.groupID], currEntry)
		}
	}

	nextGroupMCCC := make(map[int64]*GroupMCCC, len(liveSegsByGroup))
	for gid, groupSegs := range liveSegsByGroup {
		if prev != nil && !dirtyGroups[gid] {
			if prevGroup := prev.groupMCCC[gid]; prevGroup != nil {
				// Unchanged group: share immutable *GroupMCCC pointer with 0 allocations!
				nextGroupMCCC[gid] = prevGroup
				continue
			}
		}

		var counts map[int32]int64
		underflow := false
		if prev != nil && prev.groupMCCC[gid] != nil {
			counts = maps.Clone(prev.groupMCCC[gid].Counts)
			if counts == nil {
				counts = make(map[int32]int64)
			}
			for _, rem := range removedByGroup[gid] {
				for cid, cnt := range rem.counts {
					nextVal := counts[cid] - cnt
					if nextVal < 0 {
						underflow = true
						break
					}
					if nextVal == 0 {
						delete(counts, cid)
					} else {
						counts[cid] = nextVal
					}
				}
				if underflow {
					break
				}
			}
			if !underflow {
				for _, add := range addedByGroup[gid] {
					for cid, cnt := range add.counts {
						if cnt > 0 {
							counts[cid] += cnt
						}
					}
				}
			}
		} else {
			underflow = true
		}

		if underflow {
			counts = make(map[int32]int64)
			for _, segEntry := range groupSegs {
				for cid, cnt := range segEntry.counts {
					if cnt > 0 {
						counts[cid] += cnt
					}
				}
			}
		}
		nextGroupMCCC[gid] = &GroupMCCC{Counts: counts}
	}

	m.partitions[partitionID] = &partitionCoWState{
		segEntries: maps.Clone(currSegEntries),
		groupMCCC:  nextGroupMCCC,
	}
	m.partitionRefs[partitionID]++
	m.mu.Unlock()

	viewMCCC := make(map[int64]map[int32]int64, len(nextGroupMCCC))
	var nonZeroClusters int64
	var totalVisibleRows int64
	for gid, g := range nextGroupMCCC {
		viewMCCC[gid] = g.Counts
		if !fallbackGroups[gid] {
			for _, cnt := range g.Counts {
				if cnt > 0 {
					nonZeroClusters++
					totalVisibleRows += cnt
				}
			}
		}
	}
	if len(fallbackGroups) > 0 {
		for _, res := range resources {
			if res != nil && res.GetNumRows() > 0 && fallbackGroups[res.GetClusterGroupId()] {
				totalVisibleRows += res.GetNumRows()
			}
		}
	}

	segmentMCCC := make(map[int64]map[int32]int64, len(currSegEntries))
	for segID, entry := range currSegEntries {
		if !fallbackGroups[entry.groupID] {
			segmentMCCC[segID] = entry.counts
		}
	}

	emptyBitset, _ := clusterquery.BuildEmptyClusterBitset(headBinding.Topology, viewMCCC, fallbackGroups)
	var fbMap map[int64]bool
	if len(fallbackGroups) > 0 {
		fbMap = fallbackGroups
	}

	return &partitionPreparedMCCC{
		viewMCCC:         viewMCCC,
		nonZeroClusters:  nonZeroClusters,
		totalVisibleRows: totalVisibleRows,
		segmentMCCC:      segmentMCCC,
		emptyBitset:      emptyBitset,
		fallbackGroups:   fbMap,
		pinnedSegs:       pinnedSegs,
	}, nil
}

func (m *viewMCCCMgr) loadSingleSegmentMCLV(
	ctx context.Context,
	collectionID int64,
	fieldID int64,
	key segCacheKey,
	res *datapb.StreamingNodeClusterResource,
) (*segMCCCEntry, error) {
	if m.cm == nil {
		return nil, merr.WrapErrParameterInvalidMsg("MCLV chunk manager is nil")
	}
	readCtx, cancel := context.WithTimeout(ctx, mclvLoadTimeout)
	defer cancel()

	var mclvPath string
	var fileSize int64

	if res.GetManifestPath() != "" {
		paths, rows, sizes, err := packed.NewStatsResolver(res.GetManifestPath(), packed.CreateStorageConfig()).
			VectorClusterLogsWithSizesCtx(readCtx, fieldID, m.cm.RootPath(), collectionID, res.GetPartitionId(), res.GetSegmentId())
		if err != nil {
			return nil, err
		}
		if len(paths) != 1 {
			return nil, merr.WrapErrDataIntegrityMsg(
				"segment %d expected 1 V3 cluster.%d MCLV file, got %d",
				res.GetSegmentId(), fieldID, len(paths),
			)
		}
		if len(rows) == 1 && rows[0] != res.GetNumRows() {
			return nil, merr.WrapErrDataIntegrityMsg(
				"segment %d V3 MCLV row count %d != expected %d",
				res.GetSegmentId(), rows[0], res.GetNumRows(),
			)
		}
		mclvPath = paths[0]
		if len(sizes) == 1 {
			fileSize = sizes[0]
		}
	} else {
		if res.GetMclvLogId() <= 0 {
			return nil, merr.WrapErrDataIntegrityMsg("normal Vector L2 segment %d missing mclv_log_id", res.GetSegmentId())
		}
		mclvPath = metautil.BuildVectorClusterLogPath(
			m.cm.RootPath(),
			collectionID,
			res.GetPartitionId(),
			res.GetSegmentId(),
			fieldID,
			res.GetMclvLogId(),
		)
		fileSize = res.GetMclvFileSize()
	}

	if fileSize <= 0 {
		sz, err := m.cm.Size(readCtx, mclvPath)
		if err != nil {
			return nil, err
		}
		fileSize = sz
	}

	start := time.Now()
	footerGroupID, footerRows, entries, rtt, err := clusterparquet.ReadMCLVSummaryTwoStep(
		readCtx,
		fileSize,
		clusterutil.DefaultMCLVTailReadBytes,
		clusterparquet.NewChunkRangeReadFunc(m.cm, mclvPath),
	)
	nodeID := paramtable.GetStringNodeID()
	metrics.ClusterSNMCLVSummaryReadLatencyMs.WithLabelValues(nodeID).Observe(float64(time.Since(start).Microseconds()) / 1000.0)
	if rtt == 1 || rtt == 2 {
		metrics.ClusterSNMCLVTailReadTotal.WithLabelValues(nodeID, strconv.Itoa(rtt)).Inc()
	}
	if err != nil {
		return nil, err
	}
	if footerGroupID != res.GetClusterGroupId() {
		return nil, merr.WrapErrDataIntegrityMsg(
			"segment %d MCLV group_id %d != expected %d",
			res.GetSegmentId(), footerGroupID, res.GetClusterGroupId(),
		)
	}
	if footerRows != res.GetNumRows() {
		return nil, merr.WrapErrDataIntegrityMsg(
			"segment %d MCLV footer rows %d != expected %d",
			res.GetSegmentId(), footerRows, res.GetNumRows(),
		)
	}

	counts := make(map[int32]int64, len(entries))
	var sum int64
	for _, e := range entries {
		if e.ClusterID <= 0 || e.RowCount == 0 {
			return nil, merr.WrapErrDataIntegrityMsg("invalid MCLV summary entry cid=%d cnt=%d", e.ClusterID, e.RowCount)
		}
		counts[e.ClusterID] += int64(e.RowCount)
		sum += int64(e.RowCount)
	}
	if sum != res.GetNumRows() {
		return nil, merr.WrapErrDataIntegrityMsg(
			"segment %d MCLV summary sum %d != expected %d",
			res.GetSegmentId(), sum, res.GetNumRows(),
		)
	}

	return &segMCCCEntry{
		key:     key,
		groupID: res.GetClusterGroupId(),
		numRows: res.GetNumRows(),
		counts:  counts,
	}, nil
}

// Release decrements partition ownership and segment refs for a retired view, evicting
// offline segments from segCache and reclaiming dropped/unloaded partition CoW state
// from m.partitions once the last view referencing a partition retires.
func (m *viewMCCCMgr) Release(partitionIDs []int64, entries []*segMCCCEntry) {
	if m == nil || (len(partitionIDs) == 0 && len(entries) == 0) {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, entry := range entries {
		if entry == nil {
			continue
		}
		entry.refs--
		if entry.refs <= 0 {
			if m.segCache[entry.key] == entry {
				delete(m.segCache, entry.key)
			}
		}
	}
	for _, partID := range partitionIDs {
		if m.partitionRefs == nil {
			continue
		}
		next := m.partitionRefs[partID] - 1
		if next <= 0 {
			delete(m.partitionRefs, partID)
			delete(m.partitions, partID)
		} else {
			m.partitionRefs[partID] = next
		}
	}
}

// ReleaseSegments decrements refs on retired view segments and purges offline segments whose refs hit 0.
func (m *viewMCCCMgr) ReleaseSegments(entries []*segMCCCEntry) {
	m.Release(nil, entries)
}

func (m *viewMCCCMgr) Close() {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.segCache = nil
	m.partitions = nil
	m.partitionRefs = nil
}

type clusterResourceModuleBuilder struct {
	client       datapb.DataCoordClient
	futureClient *syncutil.Future[types.MixCoordClient]
	chunkManager storage.ChunkManager
}

func NewClusterResourceModuleBuilder(
	client datapb.DataCoordClient,
	chunkManager storage.ChunkManager,
) QueryRuntimeModuleBuilder {
	return &clusterResourceModuleBuilder{
		client:       client,
		chunkManager: chunkManager,
	}
}

func NewFutureClusterResourceModuleBuilder(
	client *syncutil.Future[types.MixCoordClient],
	chunkManager storage.ChunkManager,
) QueryRuntimeModuleBuilder {
	return &clusterResourceModuleBuilder{
		futureClient: client,
		chunkManager: chunkManager,
	}
}

func (b *clusterResourceModuleBuilder) NewRuntime() (QueryRuntimeModule, error) {
	prepareSem := make(chan struct{}, 1)
	prepareSem <- struct{}{}
	return &clusterViewModule{
		client:       b.client,
		futureClient: b.futureClient,
		heads:        newHeadSnapshotCache(b.chunkManager, 0, 0),
		mccc:         newViewMCCCMgr(b.chunkManager),
		prepareSem:   prepareSem,
	}, nil
}

type fallbackGroupKey struct {
	partitionID int64
	groupID     int64
}

type clusterViewEpochKey struct {
	schemaVersion    int32
	streamingVersion int64
	compactVersion   int64
	loadInfoVersion  uint64
}

type clusterEpochState struct {
	samples         []*sampleFilter
	key             clusterViewEpochKey
	degraded        bool
	pinned          *clusterquery.PinnedClusterView
	viewFallbackSet map[fallbackGroupKey]struct{}
	pinnedHeads     []*HeadSnapshotBinding
	pinnedParts     []int64
	pinnedSegs      []*segMCCCEntry

	// Protected by clusterViewModule.mu:
	refs int
}

// schemaMayHaveClusterResources reports whether a collection schema can ever hold
// an explicit clustering key, an implicit partition-key clustering key, or an
// implicit dense-float-vector clustering key—independent of dynamic runtime toggles
// so persisted implicit clustering keys are never missed.
func schemaMayHaveClusterResources(schema *schemapb.CollectionSchema) bool {
	if schema == nil {
		return true
	}
	for _, f := range schema.GetFields() {
		if f == nil {
			continue
		}
		if f.GetIsClusteringKey() || f.GetIsPartitionKey() {
			return true
		}
		switch f.GetDataType() {
		case schemapb.DataType_FloatVector, schemapb.DataType_Float16Vector, schemapb.DataType_BFloat16Vector:
			return true
		}
	}
	return false
}

// clusterViewModule implements QueryRuntimeModule + QueryViewResourceModule, mirroring BM25 idf
// while completing 100% of snapshot/HeadIndex/MCLV/CoW preparation synchronously during Preparing -> Up.
type clusterViewModule struct {
	client       datapb.DataCoordClient
	futureClient *syncutil.Future[types.MixCoordClient]
	heads        *headSnapshotCache
	mccc         *viewMCCCMgr

	prepareSemOnce sync.Once
	prepareSem     chan struct{}

	mu                     sync.Mutex
	closed                 bool
	capture                func(*viewpb.QueryViewMeta, func(walview.VChannelWALView)) bool
	captureWithContext     func(context.Context, *viewpb.QueryViewMeta, func(walview.VChannelWALView)) bool
	initialSchema          *schemapb.CollectionSchema
	loadPartitions         map[uint64][]int64
	loadPartitionRefs      map[uint64]int
	latestLoadInfoVer      uint64
	sampleCache            map[sampleCacheKey]*sampleFilter
	activeEpoch            *clusterEpochState
	hasLastRPC             bool
	lastRPCKey             clusterViewEpochKey
	lastClusterStats       []*clusteringpb.ClusterSnapshotRef
	lastClusterResources   []*datapb.StreamingNodeClusterResource
	activeViewFallbacks    map[*clusterViewBinding]map[fallbackGroupKey]struct{}
	reportedFallbackGroups int
	reportedNodeID         string
}

func (m *clusterViewModule) Prepare(ctx context.Context, view walview.VChannelWALView) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	m.capture = view.CaptureQueryView
	m.captureWithContext = view.CaptureQueryViewWithContext
	if view.CaptureReadSchema != nil {
		m.captureWithContext = view.CaptureReadSchema
	} else if view.CaptureQueryMetadata != nil {
		m.captureWithContext = view.CaptureQueryMetadata
	}
	m.initialSchema = view.Schema
	if view.LoadInfoVersion > 0 && view.PartitionIDs != nil {
		if m.loadPartitions == nil {
			m.loadPartitions = make(map[uint64][]int64)
		}
		m.loadPartitions[view.LoadInfoVersion] = slices.Clone(view.PartitionIDs)
		m.latestLoadInfoVer = view.LoadInfoVersion
		m.pruneLoadPartitionsLocked()
	}
	m.mu.Unlock()
	return nil
}

func (m *clusterViewModule) acquirePrepare(ctx context.Context) (func(), error) {
	m.prepareSemOnce.Do(func() {
		if m.prepareSem == nil {
			m.prepareSem = make(chan struct{}, 1)
			m.prepareSem <- struct{}{}
		}
	})
	select {
	case <-m.prepareSem:
		return func() { m.prepareSem <- struct{}{} }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (m *clusterViewModule) pruneLoadPartitionsLocked() {
	for v := range m.loadPartitions {
		if v != m.latestLoadInfoVer && (m.loadPartitionRefs == nil || m.loadPartitionRefs[v] <= 0) {
			delete(m.loadPartitions, v)
		}
	}
}

func (m *clusterViewModule) PreparePartitions(_ context.Context, meta *viewpb.QueryViewMeta, partitionIDs []int64) error {
	if ver := meta.GetLoadInfoVersion(); ver > 0 && partitionIDs != nil {
		m.mu.Lock()
		if !m.closed {
			if m.loadPartitions == nil {
				m.loadPartitions = make(map[uint64][]int64)
			}
			m.loadPartitions[ver] = slices.Clone(partitionIDs)
			m.latestLoadInfoVer = ver
			m.pruneLoadPartitionsLocked()
		}
		m.mu.Unlock()
	}
	return nil
}

func (m *clusterViewModule) recordLoadPartitions(version uint64, partitionIDs []int64) {
	if version == 0 || partitionIDs == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return
	}
	hasActiveRef := m.loadPartitionRefs != nil && m.loadPartitionRefs[version] > 0
	if m.latestLoadInfoVer == 0 || (hasActiveRef && (m.loadPartitionRefs == nil || m.loadPartitionRefs[m.latestLoadInfoVer] <= 0)) {
		m.latestLoadInfoVer = version
	}
	if version == m.latestLoadInfoVer || hasActiveRef {
		if m.loadPartitions == nil {
			m.loadPartitions = make(map[uint64][]int64)
		}
		m.loadPartitions[version] = slices.Clone(partitionIDs)
	}
	m.pruneLoadPartitionsLocked()
}

func (m *clusterViewModule) getLoadPartitions(version uint64) ([]int64, bool) {
	if version == 0 {
		return nil, false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	parts, ok := m.loadPartitions[version]
	if !ok {
		return nil, false
	}
	return slices.Clone(parts), true
}

func (m *clusterViewModule) cacheLastRPC(
	key clusterViewEpochKey,
	stats []*clusteringpb.ClusterSnapshotRef,
	resources []*datapb.StreamingNodeClusterResource,
) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return
	}
	m.hasLastRPC = true
	m.lastRPCKey = key
	m.lastClusterStats = stats
	m.lastClusterResources = resources
}

func (m *clusterViewModule) acquireSampleFilter(
	snapshot *clusteringpb.ClusterStatsSnapshot,
	schema *schemapb.CollectionSchema,
	compressed []byte,
) *sampleFilter {
	sampleFile := snapshot.GetVector().GetScalarSampleFile()
	key := sampleCacheKey{
		sampleFile:    sampleFile,
		schemaVersion: schema.GetVersion(),
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil
	}
	if sampleFile != "" && m.sampleCache != nil {
		if existing, ok := m.sampleCache[key]; ok && existing != nil && !existing.isUnavailable() {
			existing.refs++
			return existing
		}
	}
	sf := &sampleFilter{
		key:        key,
		snapshot:   snapshot,
		schema:     schema,
		compressed: compressed,
		refs:       1,
	}
	if sampleFile != "" {
		if m.sampleCache == nil {
			m.sampleCache = make(map[sampleCacheKey]*sampleFilter)
		}
		m.sampleCache[key] = sf
	}
	return sf
}

func (m *clusterViewModule) releaseSampleFilters(samples []*sampleFilter) {
	if len(samples) == 0 {
		return
	}
	var toClose []*sampleFilter
	m.mu.Lock()
	for _, s := range samples {
		if s == nil {
			continue
		}
		s.refs--
		if s.refs <= 0 {
			if m.sampleCache != nil && m.sampleCache[s.key] == s {
				delete(m.sampleCache, s.key)
			}
			toClose = append(toClose, s)
		}
	}
	m.mu.Unlock()
	for _, s := range toClose {
		s.close()
	}
}

func (m *clusterViewModule) releaseLoadInfoRef(ver uint64) {
	if ver == 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.loadPartitionRefs == nil {
		return
	}
	next := m.loadPartitionRefs[ver] - 1
	if next <= 0 {
		delete(m.loadPartitionRefs, ver)
		if ver != m.latestLoadInfoVer && m.loadPartitions != nil {
			delete(m.loadPartitions, ver)
		}
	} else {
		m.loadPartitionRefs[ver] = next
	}
}

func (m *clusterViewModule) releaseEpoch(ep *clusterEpochState) {
	if ep == nil {
		return
	}
	m.mu.Lock()
	ep.refs--
	last := ep.refs <= 0
	if last && m.activeEpoch == ep {
		m.activeEpoch = nil
	}
	m.mu.Unlock()
	if last {
		m.releaseSampleFilters(ep.samples)
		m.mccc.Release(ep.pinnedParts, ep.pinnedSegs)
		for _, h := range ep.pinnedHeads {
			m.heads.Release(h)
		}
	}
}

func (*clusterViewModule) ApplyLiveEvent(context.Context, walview.VChannelResourceEvent) error {
	return nil
}
func (*clusterViewModule) Advance(qviews.DataVersion) {}

func (m *clusterViewModule) syncFallbackGaugeLocked(nodeID string) {
	var newCount int
	if len(m.activeViewFallbacks) == 1 {
		for _, fbSet := range m.activeViewFallbacks {
			newCount = len(fbSet)
		}
	} else if len(m.activeViewFallbacks) > 1 {
		union := make(map[fallbackGroupKey]struct{})
		for _, fbSet := range m.activeViewFallbacks {
			for k := range fbSet {
				union[k] = struct{}{}
			}
		}
		newCount = len(union)
	}
	if m.reportedNodeID == "" {
		m.reportedNodeID = nodeID
	}
	targetNodeID := m.reportedNodeID
	if targetNodeID == "" {
		targetNodeID = paramtable.GetStringNodeID()
		m.reportedNodeID = targetNodeID
	}
	delta := newCount - m.reportedFallbackGroups
	m.reportedFallbackGroups = newCount
	if delta != 0 {
		metrics.ClusterSNFallbackGroups.WithLabelValues(targetNodeID).Add(float64(delta))
	}
}

func (m *clusterViewModule) registerViewFallbacks(b *clusterViewBinding, fbSet map[fallbackGroupKey]struct{}) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return false
	}
	if m.activeViewFallbacks == nil {
		m.activeViewFallbacks = make(map[*clusterViewBinding]map[fallbackGroupKey]struct{})
	}
	m.activeViewFallbacks[b] = fbSet
	m.syncFallbackGaugeLocked(paramtable.GetStringNodeID())
	return true
}

func (m *clusterViewModule) unregisterViewFallbacks(b *clusterViewBinding) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.activeViewFallbacks == nil {
		return
	}
	if _, existed := m.activeViewFallbacks[b]; !existed {
		return
	}
	delete(m.activeViewFallbacks, b)
	m.syncFallbackGaugeLocked(paramtable.GetStringNodeID())
}

func (m *clusterViewModule) Close() {
	m.mu.Lock()
	m.closed = true
	m.capture = nil
	m.captureWithContext = nil
	m.initialSchema = nil
	m.loadPartitions = nil
	m.loadPartitionRefs = nil
	m.latestLoadInfoVer = 0
	var cachedSamples []*sampleFilter
	for _, sf := range m.sampleCache {
		if sf != nil {
			cachedSamples = append(cachedSamples, sf)
		}
	}
	m.sampleCache = nil
	m.activeEpoch = nil
	m.hasLastRPC = false
	m.lastClusterStats = nil
	m.lastClusterResources = nil
	clear(m.activeViewFallbacks)
	m.syncFallbackGaugeLocked(paramtable.GetStringNodeID())
	m.mu.Unlock()
	for _, sf := range cachedSamples {
		sf.close()
	}
	m.heads.Close()
	m.mccc.Close()
}

func (m *clusterViewModule) resolveClient(ctx context.Context) (datapb.DataCoordClient, error) {
	if m.client != nil {
		return m.client, nil
	}
	if m.futureClient == nil {
		return nil, nil
	}
	return m.futureClient.GetWithContext(ctx)
}

func (m *clusterViewModule) BindView(meta *viewpb.QueryViewMeta) QueryViewResource {
	ver := meta.GetLoadInfoVersion()
	if ver > 0 {
		m.mu.Lock()
		if !m.closed {
			if m.loadPartitionRefs == nil {
				m.loadPartitionRefs = make(map[uint64]int)
			}
			m.loadPartitionRefs[ver]++
			m.latestLoadInfoVer = ver
			m.pruneLoadPartitionsLocked()
		}
		m.mu.Unlock()
	}
	return &clusterViewBinding{
		module:          m,
		meta:            meta,
		loadInfoVersion: ver,
	}
}

type clusterViewBinding struct {
	module          *clusterViewModule
	meta            *viewpb.QueryViewMeta
	loadInfoVersion uint64

	mu       sync.Mutex
	prepared bool
	released bool
	pinned   *clusterquery.PinnedClusterView
	epoch    *clusterEpochState
}

func (b *clusterViewBinding) pinnedView() *clusterquery.PinnedClusterView {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.pinned
}

func (b *clusterViewBinding) markPreparedEmpty() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.released {
		return context.Canceled
	}
	b.prepared = true
	return nil
}

func (b *clusterViewBinding) Prepare(ctx context.Context, _ LoadInfoProvider) error {
	b.mu.Lock()
	if b.released {
		b.mu.Unlock()
		return context.Canceled
	}
	if b.prepared {
		b.mu.Unlock()
		return nil
	}
	b.mu.Unlock()

	releasePrepare, err := b.module.acquirePrepare(ctx)
	if err != nil {
		return err
	}
	defer releasePrepare()

	b.mu.Lock()
	if b.released {
		b.mu.Unlock()
		return context.Canceled
	}
	if b.prepared {
		b.mu.Unlock()
		return nil
	}
	b.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return err
	}

	b.module.mu.Lock()
	closed := b.module.closed
	capture := b.module.capture
	captureWithContext := b.module.captureWithContext
	initialSchema := b.module.initialSchema
	b.module.mu.Unlock()
	if closed {
		return context.Canceled
	}

	var captured walview.VChannelWALView
	var hasCaptured bool
	base := walview.VChannelWALView{
		CaptureQueryView:            capture,
		CaptureQueryViewWithContext: captureWithContext,
	}
	if capture != nil || captureWithContext != nil {
		hasCaptured = base.Capture(ctx, b.meta, func(v walview.VChannelWALView) {
			captured = v
		})
	}
	schema := captured.Schema
	if schema == nil && initialSchema != nil &&
		(b.meta.GetSchemaVersion() == 0 || initialSchema.GetVersion() == b.meta.GetSchemaVersion()) {
		schema = initialSchema
	}
	if schema != nil && !schemaMayHaveClusterResources(schema) {
		return b.markPreparedEmpty()
	}
	dv := b.meta.GetVersion().GetDataVersion()
	if dv.GetCompactVersion() == 0 && dv.GetStreamingVersion() <= 1 {
		return b.markPreparedEmpty()
	}

	client, err := b.module.resolveClient(ctx)
	if err != nil {
		return err
	}
	if client == nil {
		return b.markPreparedEmpty()
	}

	epochKey := clusterViewEpochKey{
		schemaVersion:    b.meta.GetSchemaVersion(),
		streamingVersion: dv.GetStreamingVersion(),
		compactVersion:   dv.GetCompactVersion(),
		loadInfoVersion:  b.meta.GetLoadInfoVersion(),
	}

	// Reuse the live prepared epoch state across pure StreamingVersion bumps (flushes never
	// mutate ClusterStats or create ClusterGroupId > 0 segments; all cluster changes advance
	// CompactVersion or LoadInfoVersion).
	b.module.mu.Lock()
	if b.module.closed {
		b.module.mu.Unlock()
		return context.Canceled
	}
	if ep := b.module.activeEpoch; ep != nil && ep.key == epochKey && ep.refs > 0 && !ep.degraded {
		ep.refs++
		b.module.mu.Unlock()

		b.mu.Lock()
		if b.released || !b.module.registerViewFallbacks(b, ep.viewFallbackSet) {
			b.mu.Unlock()
			b.module.releaseEpoch(ep)
			return context.Canceled
		}
		b.epoch = ep
		b.pinned = ep.pinned
		b.prepared = true
		b.mu.Unlock()
		return nil
	}
	hasCachedRPC := b.module.hasLastRPC && b.module.lastRPCKey == epochKey
	selectedRefs := b.module.lastClusterStats
	clusterResources := b.module.lastClusterResources
	b.module.mu.Unlock()

	if !hasCachedRPC {
		metaLoadVer := b.meta.GetLoadInfoVersion()
		var partitionIDs []int64
		reqLoadInfoVersion := metaLoadVer
		hasLocalPartitions := false

		if metaLoadVer > 0 {
			if hasCaptured && captured.PartitionIDs != nil {
				partitionIDs = slices.Clone(captured.PartitionIDs)
				hasLocalPartitions = true
				b.module.recordLoadPartitions(metaLoadVer, partitionIDs)
			} else if cachedParts, ok := b.module.getLoadPartitions(metaLoadVer); ok {
				partitionIDs = cachedParts
				hasLocalPartitions = true
			}
		}
		if hasLocalPartitions {
			if len(partitionIDs) == 0 {
				b.module.cacheLastRPC(epochKey, nil, nil)
				return b.markPreparedEmpty()
			}
			// PartitionIds are already resolved locally; zero LoadInfoVersion so MixCoord
			// skips its redundant GetQueryViewLoadInfo metastore lookup.
			reqLoadInfoVersion = 0
		}

		targetDV := qviews.FromProtoDataVersion(b.meta.GetVersion().GetDataVersion())
		resp, err := client.GetStreamingNodeQueryViewResources(ctx, &datapb.GetStreamingNodeQueryViewResourcesRequest{
			CollectionId:    b.meta.GetCollectionId(),
			Vchannel:        b.meta.GetVchannel(),
			DataVersion:     b.meta.GetVersion().GetDataVersion(),
			PartitionIds:    partitionIDs,
			LoadInfoVersion: reqLoadInfoVersion,
		})
		if rpcErr := merr.CheckRPCCall(resp, err); rpcErr != nil {
			if ctx.Err() != nil || retryablePreparationError(rpcErr) {
				return rpcErr
			}
			// Non-retryable RPC error fails open so QueryView readiness is not permanently bricked.
			mlog.Warn(ctx, "cluster query view resource fetch failed; falling back to unclustered scan",
				mlog.FieldCollectionID(b.meta.GetCollectionId()),
				mlog.FieldVChannel(b.meta.GetVchannel()),
				mlog.Err(rpcErr),
			)
			return b.markPreparedEmpty()
		}

		if resp.GetCollectionId() != b.meta.GetCollectionId() ||
			resp.GetVchannel() != b.meta.GetVchannel() ||
			resp.GetDataVersion() == nil ||
			!qviews.FromProtoDataVersion(resp.GetDataVersion()).EQ(targetDV) {
			return merr.WrapErrServiceInternalMsg(
				"cluster resource response mismatch for collection=%d vchannel=%s dataVersion=%s",
				b.meta.GetCollectionId(), b.meta.GetVchannel(), targetDV.String(),
			)
		}

		selectedRefs = clusterquery.SelectSnapshotRefs(resp.GetClusterStats(), b.meta.GetCollectionId(), b.meta.GetVchannel())
		clusterResources = make([]*datapb.StreamingNodeClusterResource, 0, len(resp.GetClusterResources()))
		for _, res := range resp.GetClusterResources() {
			if res == nil || res.GetSegmentId() <= 0 || res.GetClusterGroupId() <= 0 {
				continue
			}
			clusterResources = append(clusterResources, res)
		}
		b.module.cacheLastRPC(epochKey, selectedRefs, clusterResources)
	}

	resourcesByPart := make(map[int64][]*datapb.StreamingNodeClusterResource)
	segmentsMap := make(map[int64]clusterquery.Segment, len(clusterResources))
	for _, res := range clusterResources {
		if res == nil || res.GetSegmentId() <= 0 || res.GetClusterGroupId() <= 0 {
			continue
		}
		segmentsMap[res.GetSegmentId()] = clusterquery.Segment{
			ID:        res.GetSegmentId(),
			Partition: res.GetPartitionId(),
			Group:     res.GetClusterGroupId(),
			Rows:      res.GetNumRows(),
			IndexType: res.GetIndexType(),
		}
		resourcesByPart[res.GetPartitionId()] = append(resourcesByPart[res.GetPartitionId()], res)
	}

	if len(selectedRefs) == 0 && len(segmentsMap) == 0 {
		return b.markPreparedEmpty()
	}

	var acquiredHeads []*HeadSnapshotBinding
	var samples []*sampleFilter
	var acquiredParts []int64
	var acquiredSegs []*segMCCCEntry
	abortCleanup := func() {
		b.module.releaseSampleFilters(samples)
		b.module.mccc.Release(acquiredParts, acquiredSegs)
		for _, h := range acquiredHeads {
			b.module.heads.Release(h)
		}
	}

	partBindings := make(map[int64]*clusterquery.Binding, len(selectedRefs))
	var viewFallbackSet map[fallbackGroupKey]struct{}
	skippedAnyPartition := false

	for _, ref := range selectedRefs {
		if err := ctx.Err(); err != nil {
			abortCleanup()
			return err
		}
		partID := ref.GetScope().GetPartitionId()
		headBinding, loadErr := b.module.heads.Acquire(ctx, ref)
		if loadErr != nil {
			if ctx.Err() != nil {
				abortCleanup()
				return ctx.Err()
			}
			// Fail-Open: omit this partition's cluster view and report SN Ready.
			mlog.Warn(ctx, "failed to load partition cluster snapshot during Preparing->Up; partition falls back to full scan",
				mlog.FieldCollectionID(b.meta.GetCollectionId()),
				mlog.Int64("partitionID", partID),
				mlog.String("snapshotPath", ref.GetPath()),
				mlog.Err(loadErr),
			)
			skippedAnyPartition = true
			continue
		}
		acquiredHeads = append(acquiredHeads, headBinding)

		if clusterutil.IsScalarSnapshot(headBinding.Snapshot) {
			partBindings[partID] = &clusterquery.Binding{
				Snapshot: headBinding.Snapshot,
			}
			continue
		}

		preparedMCCC, mcccErr := b.module.mccc.preparePartition(
			ctx,
			b.meta.GetCollectionId(),
			partID,
			headBinding,
			resourcesByPart[partID],
		)
		if mcccErr != nil {
			abortCleanup()
			return mcccErr
		}
		acquiredParts = append(acquiredParts, partID)
		acquiredSegs = append(acquiredSegs, preparedMCCC.pinnedSegs...)
		for gid := range preparedMCCC.fallbackGroups {
			if viewFallbackSet == nil {
				viewFallbackSet = make(map[fallbackGroupKey]struct{}, len(preparedMCCC.fallbackGroups))
			}
			viewFallbackSet[fallbackGroupKey{partitionID: partID, groupID: gid}] = struct{}{}
		}

		partBindings[partID] = &clusterquery.Binding{
			Snapshot:           headBinding.Snapshot,
			Topology:           headBinding.Topology,
			Head:               headBinding.Head,
			ViewMCCC:           preparedMCCC.viewMCCC,
			NonZeroClusters:    preparedMCCC.nonZeroClusters,
			TotalVisibleRows:   preparedMCCC.totalVisibleRows,
			SegmentMCCC:        preparedMCCC.segmentMCCC,
			EmptyClusterBitset: preparedMCCC.emptyBitset,
			FallbackGroups:     preparedMCCC.fallbackGroups,
		}
		if len(headBinding.sample) > 0 && schema != nil && (b.meta.GetSchemaVersion() == 0 || b.meta.GetSchemaVersion() == schema.GetVersion()) {
			if filter := b.module.acquireSampleFilter(headBinding.Snapshot, schema, headBinding.sample); filter != nil {
				samples = append(samples, filter)
				partBindings[partID].EstimatePassRatio = filter.estimate
			}
		}
	}

	if err := ctx.Err(); err != nil {
		abortCleanup()
		return err
	}

	pinnedView := &clusterquery.PinnedClusterView{
		Partitions: partBindings,
		Segments:   segmentsMap,
	}
	ep := &clusterEpochState{
		key:             epochKey,
		degraded:        skippedAnyPartition || len(viewFallbackSet) > 0,
		pinned:          pinnedView,
		viewFallbackSet: viewFallbackSet,
		pinnedHeads:     acquiredHeads,
		samples:         samples,
		pinnedParts:     acquiredParts,
		pinnedSegs:      acquiredSegs,
		refs:            1,
	}

	b.mu.Lock()
	if b.released {
		b.mu.Unlock()
		abortCleanup()
		return context.Canceled
	}
	if !b.module.registerViewFallbacks(b, viewFallbackSet) {
		b.mu.Unlock()
		abortCleanup()
		return context.Canceled
	}
	b.module.mu.Lock()
	if !b.module.closed {
		b.module.activeEpoch = ep
	}
	b.module.mu.Unlock()
	b.epoch = ep
	b.pinned = pinnedView
	b.prepared = true
	b.mu.Unlock()
	return nil
}

func (b *clusterViewBinding) Release() {
	b.mu.Lock()
	if b.released {
		b.mu.Unlock()
		return
	}
	b.released = true
	ep := b.epoch
	b.epoch = nil
	b.pinned = nil
	b.mu.Unlock()

	b.module.unregisterViewFallbacks(b)
	b.module.releaseEpoch(ep)
	b.module.releaseLoadInfoRef(b.loadInfoVersion)
}
