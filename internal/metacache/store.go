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

// Package metacache provides a centralized, in-memory store for segment and
// collection metadata that is shared across coordinators when running in
// MixCoord mode. It exposes a read-only MetaView (consumed by QueryCoord)
// and a read-write MetaStore (consumed by DataCoord) backed by the same
// underlying data, avoiding metadata duplication between coordinators.
package metacache

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// CollectionInfo is an immutable snapshot of one collection, published by
// the CollectionSource. It shares its slices and maps with RootCoord's
// model, which RootCoord replaces rather than modifies: callers must not
// modify any field, and copy one before handing it to code that may.
// Schema.Fields, and the Fields of each Schema.StructArrayFields entry,
// hold RootCoord's own field schemas (model.Field), shared with its
// model and with other views: clone the schema (typeutil.Clone) before
// modifying any field in it.
type CollectionInfo struct {
	ID     int64
	Schema *schemapb.CollectionSchema
	// State distinguishes live collections, both unavailable restore states
	// and tombstones awaiting removal.
	State etcdpb.CollectionState
	// Partitions lists Created partitions only; DroppingPartitions lists
	// the ones dropped but not yet removed.
	Partitions         []int64
	DroppingPartitions []int64
	// PartitionIDsByName maps partition names to IDs over Partitions and
	// DroppingPartitions, as RootCoord's internal ShowPartitions lists them.
	// RootCoord frees a name once its partition starts dropping, so a live
	// partition may share it with a Dropping one; the live one wins.
	PartitionIDsByName map[string]int64
	VChannelNames      []string
	// LastTruncateTimeTicks holds the most recent completed local cut per shard.
	LastTruncateTimeTicks map[string]uint64
	// Properties holds the collection properties in RootCoord's order,
	// as describe reports them.
	Properties     []*commonpb.KeyValuePair
	DatabaseName   string
	DatabaseID     int64
	StartPositions []*commonpb.KeyDataPair
	CreatedAt      uint64
	// UpdateTimestamp is the time of the collection's last metadata change.
	UpdateTimestamp  uint64
	ShardsNum        int32
	ConsistencyLevel commonpb.ConsistencyLevel
	// schemaFlags caches immutable schema-derived booleans (external, text-match,
	// JSON) computed via CacheSchemaFlags on publication.
	schemaFlags uint8
}

const (
	collectionSchemaFlagsCached uint8 = 1 << iota
	collectionSchemaFlagExternal
	collectionSchemaFlagHasTextMatch
	collectionSchemaFlagHasJSON
)

// CacheSchemaFlags precomputes schema-derived flags for this CollectionInfo
// snapshot. Callers that construct or replace Schema before publishing the
// snapshot should call CacheSchemaFlags.
func (c *CollectionInfo) CacheSchemaFlags() {
	if c == nil {
		return
	}
	flags := collectionSchemaFlagsCached
	if c.Schema != nil {
		if typeutil.IsExternalCollection(c.Schema) {
			flags |= collectionSchemaFlagExternal
		}
		for _, field := range c.Schema.GetFields() {
			if typeutil.IsTextMatchEnabled(field) {
				flags |= collectionSchemaFlagHasTextMatch
			}
			if typeutil.IsJSONType(field.GetDataType()) {
				flags |= collectionSchemaFlagHasJSON
			}
		}
		for _, structField := range c.Schema.GetStructArrayFields() {
			for _, field := range structField.GetFields() {
				if typeutil.IsTextMatchEnabled(field) {
					flags |= collectionSchemaFlagHasTextMatch
				}
				if typeutil.IsJSONType(field.GetDataType()) {
					flags |= collectionSchemaFlagHasJSON
				}
			}
		}
	}
	c.schemaFlags = flags
}

// DatabaseInfo is the database metadata RootCoord publishes alongside its
// collections.
type DatabaseInfo struct {
	ID         int64
	Name       string
	Properties []*commonpb.KeyValuePair
}

// IsCreated reports whether the collection is publicly visible.
func (c *CollectionInfo) IsCreated() bool {
	return c != nil && c.State == etcdpb.CollectionState_CollectionCreated
}

func (c *CollectionInfo) IsRestoring() bool {
	return c != nil && c.State == etcdpb.CollectionState_CollectionRestoring
}

func (c *CollectionInfo) IsRestoreFailed() bool {
	return c != nil && c.State == etcdpb.CollectionState_CollectionRestoreFailed
}

// IsDropped is the GC predicate for an authoritative collection view.
// An unpublished restore still owns its checkpoints and local data.
func (c *CollectionInfo) IsDropped() bool {
	return c == nil || c.State == etcdpb.CollectionState_CollectionDropping || c.State == etcdpb.CollectionState_CollectionDropped
}

// LivePartitionID returns the ID of the Created partition named name. It
// does not return a Dropping partition, whose data is about to be removed.
func (c *CollectionInfo) LivePartitionID(name string) (int64, bool) {
	id, ok := c.PartitionIDsByName[name]
	if !ok || !slices.Contains(c.Partitions, id) {
		return 0, false
	}
	return id, true
}

// IsExternal returns true when the collection schema references an external source or spec.
func (c *CollectionInfo) IsExternal() bool {
	if c == nil || c.Schema == nil {
		return false
	}
	if c.schemaFlags&collectionSchemaFlagsCached != 0 {
		return c.schemaFlags&collectionSchemaFlagExternal != 0
	}
	return typeutil.IsExternalCollection(c.Schema)
}

// HasTextMatchField returns true when any field in the collection schema has text match enabled.
func (c *CollectionInfo) HasTextMatchField() bool {
	if c == nil || c.Schema == nil {
		return false
	}
	if c.schemaFlags&collectionSchemaFlagsCached != 0 {
		return c.schemaFlags&collectionSchemaFlagHasTextMatch != 0
	}
	for _, field := range c.Schema.GetFields() {
		if typeutil.IsTextMatchEnabled(field) {
			return true
		}
	}
	for _, structField := range c.Schema.GetStructArrayFields() {
		for _, field := range structField.GetFields() {
			if typeutil.IsTextMatchEnabled(field) {
				return true
			}
		}
	}
	return false
}

// HasJSONField returns true when any field in the collection schema has JSON data type.
func (c *CollectionInfo) HasJSONField() bool {
	if c == nil || c.Schema == nil {
		return false
	}
	if c.schemaFlags&collectionSchemaFlagsCached != 0 {
		return c.schemaFlags&collectionSchemaFlagHasJSON != 0
	}
	for _, field := range c.Schema.GetFields() {
		if typeutil.IsJSONType(field.GetDataType()) {
			return true
		}
	}
	for _, structField := range c.Schema.GetStructArrayFields() {
		for _, field := range structField.GetFields() {
			if typeutil.IsJSONType(field.GetDataType()) {
				return true
			}
		}
	}
	return false
}

// MetaView is the read-only view over the metacache, used by components
// that only need to observe metadata (e.g. QueryCoord).
type MetaView interface {
	// Segments — read
	GetSegment(segmentID int64) (*datapb.SegmentInfo, bool)
	GetSegmentsByIDs(segmentIDs []int64) map[int64]*datapb.SegmentInfo
	GetAllSegments() map[int64]*datapb.SegmentInfo
	RangeAllSegments(fn func(*datapb.SegmentInfo) bool)
	GetSegments(collectionID int64) map[int64]*datapb.SegmentInfo
	GetSegmentsByChannel(channel string) map[int64]*datapb.SegmentInfo

	// Collections — read
	GetCollection(collectionID int64) (*CollectionInfo, bool)
	GetCollections() []*CollectionInfo
	GetCollectionIDs() []int64
	GetCollectionByName(dbName, name string) (*CollectionInfo, bool)
	GetDatabase(dbName string) (*DatabaseInfo, bool)
}

// MetaStore is the read-write metacache interface, used by components that
// own metadata mutation (e.g. DataCoord). MetaStore owns the catalog and
// provides all functionality directly — no catalog accessor is exposed.
type MetaStore interface {
	MetaView

	// Segments — write (in-memory only). Each top-level SegmentInfo handed
	// to PutSegment, LoadSegments or ApplySegments must not be visible to
	// readers yet: the store may rewrite its fields in place. Its nested
	// messages may be shared and are never written.
	PutSegment(segment *datapb.SegmentInfo)
	RemoveSegment(segmentID int64)
	LoadSegments(segments []*datapb.SegmentInfo)
	// ApplySegments installs puts and removes removes as one write: a read of
	// several segments observes all of it or none of it, and a point read sees
	// the segments it keeps or adds before those it retires or removes. hook,
	// if not nil, runs before the write becomes visible to such reads.
	ApplySegments(puts []*datapb.SegmentInfo, removes []int64, hook func())
	// ViewCollection runs read while no segment write of collectionID is in
	// flight. read must only use GetSegment.
	ViewCollection(collectionID int64, read func())

	// Collections — write. Only while the store's own Collections
	// is current (standalone DataCoord, tests); once SetCollectionSource
	// installs RootCoord's, RootCoord owns collections and these panic.
	PutCollection(info *CollectionInfo)
	RemoveCollection(collectionID int64)

	// Collections are owned by the CollectionSource; the store forwards
	// reads to it. SetCollectionSource switches reads and hook relays to
	// source; it must be called before source changes any collection,
	// since events source fires before then are not relayed. MixCoord
	// installs RootCoord's MetaTable after RootCoord Init, before Start.
	SetCollectionSource(source CollectionSource)
	CollectionSource() CollectionSource
	// OnCollectionAdded / OnCollectionRemoved / OnCollectionDropping /
	// OnCollectionAltered register fn for the events of whichever source
	// is current, so they survive SetCollectionSource.
	OnCollectionAdded(fn func(collectionID int64))
	OnCollectionRemoved(fn func(collectionID int64))
	OnCollectionDropping(fn func(collectionID int64))
	OnCollectionAltered(fn func(old, updated *CollectionInfo))

	// Channel checkpoints (includes timestamp comparison, logging, metrics)
	UpdateChannelCheckpoint(ctx context.Context, vChannel string, pos *msgpb.MsgPosition) error
	UpdateChannelCheckpoints(ctx context.Context, positions []*msgpb.MsgPosition) error
	MarkChannelCheckpointDropped(ctx context.Context, channel string) error
	DropChannelCheckpoint(ctx context.Context, vChannel string) error
	GetChannelCheckpoint(vChannel string) *msgpb.MsgPosition
	GetChannelCheckpoints() map[string]*msgpb.MsgPosition
	LoadChannelCheckpoints(checkpoints map[string]*msgpb.MsgPosition)

	// Channel lifecycle
	MarkChannelAdded(ctx context.Context, channel string) error
	ChannelExists(ctx context.Context, channel string) (bool, error)
	RemoveDroppedChannelFlags(ctx context.Context) (int, error)

	// GC
	GcConfirm(ctx context.Context, collectionID, partitionID typeutil.UniqueID) bool

	// Loading
	StartRecoveryRead(ctx context.Context, collectionIDs []int64) *RecoveryRead
	LoadFromCatalog(ctx context.Context, collectionIDs []int64, normalize SegmentNormalizer) error
	LoadFromRecovery(ctx context.Context, normalize SegmentNormalizer, read *RecoveryRead) error
}

type metaStore struct {
	// mu guards collections and checkpoints; segments has its own locking.
	mu      sync.RWMutex
	catalog metastore.GenericCatalog

	segments atomic.Pointer[segmentTable]

	// Collection reads forward to source, without holding mu.
	source atomic.Pointer[collectionSourceBox]
	// CollectionHooks relays the current source's collection events.
	CollectionHooks

	// Channel checkpoints
	checkpoints map[string]*msgpb.MsgPosition

	// chunkManagerRootPath is the root that loaded segments' text index log
	// paths are rebuilt under.
	chunkManagerRootPath string

	// prunable caches the prunable null-count fields per collection (see
	// prunableNullCountFields).
	prunable typeutil.ConcurrentMap[int64, *prunableEntry]
}

// NewMetaStore creates an empty, ready-to-use MetaStore that owns the
// given catalog.
// Its collections come from a Collections until
// SetCollectionSource replaces it.
// MetaStoreOption configures a MetaStore.
type MetaStoreOption func(*metaStore)

// WithChunkManagerRootPath sets the root of the persistent chunk manager,
// which the text index log paths of loaded segments are rebuilt under. It
// must be the root the chunk manager is built with.
func WithChunkManagerRootPath(rootPath string) MetaStoreOption {
	return func(s *metaStore) { s.chunkManagerRootPath = rootPath }
}

func NewMetaStore(catalog metastore.GenericCatalog, opts ...MetaStoreOption) MetaStore {
	s := &metaStore{
		catalog:     catalog,
		checkpoints: make(map[string]*msgpb.MsgPosition),
	}
	for _, opt := range opts {
		opt(s)
	}
	s.segments.Store(newSegmentTable())
	s.OnCollectionRemoved(func(collectionID int64) {
		s.prunable.Remove(collectionID)
	})
	s.SetCollectionSource(NewCollections())
	return s
}

// collectionSourceBox lets an interface value sit in an atomic.Pointer.
type collectionSourceBox struct {
	CollectionSource
}

// InternalCatalog returns the catalog for sub-meta initialization.
// This is NOT part of the MetaStore interface — only available on the
// concrete type. Sub-metas (indexMeta, analyzeMeta, etc.) need direct
// catalog access for their own specialized operations.
func (s *metaStore) InternalCatalog() metastore.GenericCatalog {
	return s.catalog
}

// --- Segment read methods ---

func (s *metaStore) GetSegment(segmentID int64) (*datapb.SegmentInfo, bool) {
	return s.segments.Load().get(segmentID)
}

func (s *metaStore) GetSegmentsByIDs(segmentIDs []int64) map[int64]*datapb.SegmentInfo {
	return s.segments.Load().byIDs(segmentIDs)
}

func (s *metaStore) GetAllSegments() map[int64]*datapb.SegmentInfo {
	return s.segments.Load().all()
}

func (s *metaStore) RangeAllSegments(fn func(*datapb.SegmentInfo) bool) {
	s.segments.Load().rangeAll(fn)
}

func (s *metaStore) GetSegments(collectionID int64) map[int64]*datapb.SegmentInfo {
	return s.segments.Load().collection(collectionID)
}

func (s *metaStore) GetSegmentsByChannel(channel string) map[int64]*datapb.SegmentInfo {
	return s.segments.Load().channel(channel)
}

func (s *metaStore) ViewCollection(collectionID int64, read func()) {
	s.segments.Load().view(collectionID, read)
}

// --- Segment write methods (in-memory) ---

// PutSegment inserts or replaces a segment and emits the matching
// DataCoordNumSegments change. Like ApplySegments and LoadSegments, it
// normalizes segment in place (see normalizeSegment), so segment must not be
// visible to readers yet; its nested messages may be shared and are never
// written.
func (s *metaStore) PutSegment(segment *datapb.SegmentInfo) {
	s.normalizeSegment(segment)
	s.segments.Load().apply([]*datapb.SegmentInfo{segment}, nil, nil, true)
}

// RemoveSegment deletes a segment and decrements DataCoordNumSegments.
func (s *metaStore) RemoveSegment(segmentID int64) {
	s.segments.Load().apply(nil, []int64{segmentID}, nil, true)
}

func (s *metaStore) ApplySegments(puts []*datapb.SegmentInfo, removes []int64, hook func()) {
	for _, segment := range puts {
		s.normalizeSegment(segment)
	}
	s.segments.Load().apply(puts, removes, hook, true)
}

func (s *metaStore) LoadSegments(segments []*datapb.SegmentInfo) {
	for _, segment := range segments {
		s.normalizeSegment(segment)
	}
	s.segments.Load().apply(segments, nil, nil, false)
}

func segmentMetricTransition(old, updated *datapb.SegmentInfo) {
	oldLabels := segMetricLabels(old)
	newLabels := segMetricLabels(updated)
	if oldLabels != newLabels {
		metrics.DataCoordNumSegments.WithLabelValues(oldLabels[:]...).Dec()
		metrics.DataCoordNumSegments.WithLabelValues(newLabels[:]...).Inc()
	}
}

func sortLabel(sorted bool) string {
	if sorted {
		return "sorted"
	}
	return "unsorted"
}

const (
	segFormatLegacy  = "legacy"
	segFormatUnknown = "unknown"
	segFormatMixed   = "mixed"
)

func segFormatLabel(seg *datapb.SegmentInfo) string {
	if seg == nil {
		return segFormatUnknown
	}
	// Match DataCoord's SegmentInfo.EnsureStats: derive stats from the
	// binlogs when the segment carries none.
	stats := seg.GetStats()
	if stats == nil {
		stats = storage.BuildStatsFromFieldBinlogs(seg.GetBinlogs(), seg.GetStatslogs(), seg.GetBm25Statslogs(), seg.GetDeltalogs())
	}
	formats := stats.GetFormats()
	if len(formats) == 0 {
		if seg.GetStorageVersion() < storage.StorageV2 {
			return segFormatLegacy
		}
		return segFormatUnknown
	}
	if len(formats) > 1 {
		return segFormatMixed
	}
	if formats[0] == "" || formats[0] == storage.FormatUnknown {
		return segFormatUnknown
	}
	return formats[0]
}

func segMetricLabels(seg *datapb.SegmentInfo) [5]string {
	return [5]string{
		seg.GetState().String(),
		seg.GetLevel().String(),
		sortLabel(seg.GetIsSorted()),
		fmt.Sprint(seg.GetStorageVersion()),
		segFormatLabel(seg),
	}
}

// --- Collection methods ---

func (s *metaStore) SetCollectionSource(source CollectionSource) {
	box := &collectionSourceBox{source}
	// A source cannot drop a callback, so a replaced source keeps calling
	// these; they relay only while box is current.
	source.OnCollectionAdded(func(collectionID int64) {
		if s.source.Load() == box {
			s.NotifyAdded(collectionID)
		}
	})
	source.OnCollectionRemoved(func(collectionID int64) {
		if s.source.Load() == box {
			s.NotifyRemoved(collectionID)
		}
	})
	source.OnCollectionDropping(func(collectionID int64) {
		if s.source.Load() == box {
			s.NotifyDropping(collectionID)
		}
	})
	source.OnCollectionAltered(func(old, updated *CollectionInfo) {
		if s.source.Load() == box {
			s.NotifyAltered(old, updated)
		}
	})
	s.source.Store(box)
}

func (s *metaStore) PutCollection(info *CollectionInfo) {
	s.collections().Put(info)
}

func (s *metaStore) RemoveCollection(collectionID int64) {
	s.collections().Remove(collectionID)
}

func (s *metaStore) collections() *Collections {
	mem, ok := s.CollectionSource().(*Collections)
	if !ok {
		panic("metacache: collections are owned by the installed CollectionSource")
	}
	return mem
}

func (s *metaStore) CollectionSource() CollectionSource {
	return s.source.Load().CollectionSource
}

func (s *metaStore) GetCollection(collectionID int64) (*CollectionInfo, bool) {
	return s.CollectionSource().GetCollection(collectionID)
}

func (s *metaStore) GetCollections() []*CollectionInfo {
	return s.CollectionSource().GetCollections()
}

func (s *metaStore) GetCollectionIDs() []int64 {
	return s.CollectionSource().GetCollectionIDs()
}

// GetCollectionByName and GetDatabase take an empty dbName as the default
// database, as RootCoord's describes do.
func (s *metaStore) GetCollectionByName(dbName, name string) (*CollectionInfo, bool) {
	return s.CollectionSource().GetCollectionByName(defaultDBName(dbName), name)
}

func (s *metaStore) GetDatabase(dbName string) (*DatabaseInfo, bool) {
	return s.CollectionSource().GetDatabase(defaultDBName(dbName))
}

func defaultDBName(dbName string) string {
	if dbName == "" {
		return util.DefaultDBName
	}
	return dbName
}

// GetDatabaseOrNotFound returns database dbName from view, with a miss
// reported as ErrDatabaseNotFound.
func GetDatabaseOrNotFound(view MetaView, dbName string) (*DatabaseInfo, error) {
	db, ok := view.GetDatabase(dbName)
	if !ok {
		return nil, merr.WrapErrDatabaseNotFound(dbName)
	}
	return db, nil
}

// --- Channel checkpoint methods ---

// UpdateChannelCheckpoint saves a channel checkpoint if it is newer than the
// existing one. The timestamp comparison is done under RLock and the catalog
// write happens outside the lock to avoid holding it during I/O. This leaves
// a narrow TOCTOU window where two concurrent updates for the same channel
// could both pass the comparison and write; the last writer wins. In practice
// this is benign — checkpoint regression on a single channel is self-healing
// on the next update — and matches the original DC meta behavior.
// validChannelCheckpoint reports whether a position may be persisted. A
// WoodPecker WAL position carries no msgID, so it is exempt from that check —
// the datanode-side updater applies the same exemption.
func validChannelCheckpoint(pos *msgpb.MsgPosition) bool {
	if pos == nil || pos.GetChannelName() == "" {
		return false
	}
	return pos.GetMsgID() != nil || pos.GetWALName() == commonpb.WALName_WoodPecker
}

// checkpointAdvances reports whether pos moves the channel checkpoint forward.
// A position sharing the previous timestamp but carrying a different msgID
// still advances it: several messages can share one tick.
func checkpointAdvances(old, pos *msgpb.MsgPosition) bool {
	if old == nil {
		return true
	}
	if old.GetTimestamp() != pos.GetTimestamp() {
		return old.GetTimestamp() < pos.GetTimestamp()
	}
	return !bytes.Equal(old.GetMsgID(), pos.GetMsgID())
}

func (s *metaStore) UpdateChannelCheckpoint(ctx context.Context, vChannel string, pos *msgpb.MsgPosition) error {
	// Same validity rule as the batch path, so the two cannot drift.
	if pos == nil || (pos.GetMsgID() == nil && pos.GetWALName() != commonpb.WALName_WoodPecker) {
		return merr.WrapErrServiceInternalMsg("channelCP is nil, vChannel=%s", vChannel)
	}

	s.mu.RLock()
	oldPosition := s.checkpoints[vChannel]
	if !checkpointAdvances(oldPosition, pos) {
		s.mu.RUnlock()
		return nil
	}
	s.mu.RUnlock()

	if err := s.catalog.Update(ctx, metastore.SaveChannelCheckpoint(vChannel, pos)); err != nil {
		return err
	}
	s.mu.Lock()
	s.checkpoints[vChannel] = pos
	s.mu.Unlock()

	ts, _ := tsoutil.ParseTS(pos.Timestamp)
	mlog.Info(ctx, "UpdateChannelCheckpoint done",
		mlog.String("vChannel", vChannel),
		mlog.Uint64("ts", pos.GetTimestamp()),
		mlog.ByteString("msgID", pos.GetMsgID()),
		mlog.Time("time", ts))
	metrics.DataCoordCheckpointUnixSeconds.WithLabelValues(fmt.Sprint(paramtable.GetNodeID()), vChannel).
		Set(float64(ts.Unix()))
	return nil
}

func (s *metaStore) UpdateChannelCheckpoints(ctx context.Context, positions []*msgpb.MsgPosition) error {
	s.mu.RLock()
	// One position per channel, the last accepted, so the write saves each
	// checkpoint key once.
	var toUpdates []*msgpb.MsgPosition
	indexOf := make(map[string]int)
	for _, pos := range positions {
		if !validChannelCheckpoint(pos) {
			mlog.Warn(ctx, "illegal channel cp", mlog.Any("pos", pos))
			continue
		}
		if !checkpointAdvances(s.checkpoints[pos.GetChannelName()], pos) {
			continue
		}
		if i, ok := indexOf[pos.GetChannelName()]; ok {
			toUpdates[i] = pos
			continue
		}
		indexOf[pos.GetChannelName()] = len(toUpdates)
		toUpdates = append(toUpdates, pos)
	}
	s.mu.RUnlock()

	if len(toUpdates) == 0 {
		return nil
	}

	if err := s.catalog.Update(ctx, saveChannelCheckpoints(toUpdates)...); err != nil {
		return err
	}

	s.mu.Lock()
	for _, pos := range toUpdates {
		s.checkpoints[pos.GetChannelName()] = pos
	}
	s.mu.Unlock()

	nodeID := fmt.Sprint(paramtable.GetNodeID())
	for _, pos := range toUpdates {
		channel := pos.GetChannelName()
		ts, _ := tsoutil.ParseTS(pos.Timestamp)
		mlog.Info(ctx, "UpdateChannelCheckpoint done",
			mlog.String("channel", channel),
			mlog.Uint64("ts", pos.GetTimestamp()),
			mlog.Time("time", ts))
		metrics.DataCoordCheckpointUnixSeconds.WithLabelValues(nodeID, channel).Set(float64(ts.Unix()))
	}
	return nil
}

func (s *metaStore) MarkChannelCheckpointDropped(ctx context.Context, channel string) error {
	cp := &msgpb.MsgPosition{
		ChannelName: channel,
		Timestamp:   funcutil.DroppedChannelCheckpointTimestamp,
	}

	if err := s.catalog.Update(ctx, metastore.SaveChannelCheckpoint(channel, cp)); err != nil {
		return err
	}

	s.mu.Lock()
	s.checkpoints[channel] = cp
	s.mu.Unlock()

	metrics.DataCoordCheckpointUnixSeconds.DeleteLabelValues(fmt.Sprint(paramtable.GetNodeID()), channel)
	return nil
}

func (s *metaStore) DropChannelCheckpoint(ctx context.Context, vChannel string) error {
	if err := s.catalog.Update(ctx, metastore.DropChannelCheckpoint(vChannel)); err != nil {
		return err
	}
	s.mu.Lock()
	delete(s.checkpoints, vChannel)
	s.mu.Unlock()

	metrics.DataCoordCheckpointUnixSeconds.DeleteLabelValues(fmt.Sprint(paramtable.GetNodeID()), vChannel)
	mlog.Info(ctx, "DropChannelCheckpoint done", mlog.String("vChannel", vChannel))
	return nil
}

func (s *metaStore) GetChannelCheckpoint(vChannel string) *msgpb.MsgPosition {
	s.mu.RLock()
	defer s.mu.RUnlock()
	cp, ok := s.checkpoints[vChannel]
	if !ok {
		return nil
	}
	return proto.Clone(cp).(*msgpb.MsgPosition)
}

func (s *metaStore) GetChannelCheckpoints() map[string]*msgpb.MsgPosition {
	s.mu.RLock()
	defer s.mu.RUnlock()
	result := make(map[string]*msgpb.MsgPosition, len(s.checkpoints))
	for ch, cp := range s.checkpoints {
		result[ch] = proto.Clone(cp).(*msgpb.MsgPosition)
	}
	return result
}

func (s *metaStore) LoadChannelCheckpoints(checkpoints map[string]*msgpb.MsgPosition) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for ch, pos := range checkpoints {
		s.checkpoints[ch] = pos
	}
}

// --- Channel lifecycle methods ---

func (s *metaStore) MarkChannelAdded(ctx context.Context, channel string) error {
	if err := s.catalog.Update(ctx, metastore.MarkChannelAdded(channel)); err != nil {
		mlog.Error(ctx, "failed to mark channel added", mlog.String("channel", channel), mlog.Err(err))
		return err
	}
	mlog.Info(ctx, "NON remove flag tombstone added", mlog.String("channel", channel))
	return nil
}

func (s *metaStore) ChannelExists(ctx context.Context, channel string) (bool, error) {
	return metastore.ChannelExists(ctx, s.catalog, channel)
}

func (s *metaStore) RemoveDroppedChannelFlags(ctx context.Context) (int, error) {
	return metastore.RemoveDroppedChannelFlags(ctx, s.catalog)
}

// --- File resource methods ---

// --- GC ---

// GcConfirm reports whether GC removed every segment of the collection, or
// of the partition unless partitionID is common.AllPartitionsID. It reads
// the store, not the catalog: DataCoord is the only writer of segments and
// removes one from the catalog before the store, and the store loads every
// segment of a collection RootCoord has not removed yet, Dropping ones
// included.
func (s *metaStore) GcConfirm(_ context.Context, collectionID, partitionID typeutil.UniqueID) bool {
	return !s.segments.Load().has(collectionID, partitionID)
}

// --- Loading ---

// SegmentNormalizer validates and rewrites a segment loaded from the catalog
// before it enters the store. It returns the segment to install, which may be
// the input itself. The store then rewrites the returned segment and its
// nested messages in place, so they must not be shared with anything else.
// It runs concurrently across collections, so it must be safe for concurrent
// use.
type SegmentNormalizer func(segment *datapb.SegmentInfo) (*datapb.SegmentInfo, error)

// StartRecoveryRead starts a bounded recovery read using this store's catalog
// and chunk manager root path.
func (s *metaStore) StartRecoveryRead(ctx context.Context, collectionIDs []int64) *RecoveryRead {
	return StartRecoveryRead(ctx, s.catalog, s.chunkManagerRootPath, collectionIDs)
}

// LoadFromCatalog loads segments and channel checkpoints. A non-nil normalize
// runs on every segment first; if it fails, no segment is installed.
func (s *metaStore) LoadFromCatalog(ctx context.Context, collectionIDs []int64, normalize SegmentNormalizer) error {
	return s.loadFromCatalog(ctx, collectionIDs, normalize, nil)
}

// LoadFromRecovery installs a single startup read after validation succeeds.
func (s *metaStore) LoadFromRecovery(ctx context.Context, normalize SegmentNormalizer, read *RecoveryRead) error {
	return s.loadFromCatalog(ctx, nil, normalize, read)
}

func (s *metaStore) loadFromCatalog(ctx context.Context, collectionIDs []int64, normalize SegmentNormalizer, read *RecoveryRead) error {
	record := timerecord.NewTimeRecorder("metaStore")
	if read != nil {
		defer read.abort()
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	// A failed startup attempt can be retried on this same MetaStore.
	s.segments.Store(newSegmentTable())
	s.mu.Lock()
	s.checkpoints = make(map[string]*msgpb.MsgPosition)
	s.mu.Unlock()

	var (
		normalizedSegments [][]*datapb.SegmentInfo
		err                error
	)
	if read == nil {
		normalizedSegments, err = s.loadCatalogSegments(ctx, collectionIDs, normalize)
	} else {
		normalizedSegments, err = s.consumeRecoverySegments(ctx, normalize, read)
	}
	if err != nil {
		return err
	}

	var channelCPs map[string]*msgpb.MsgPosition
	if read == nil {
		channelCPs, err = metastore.ListChannelCheckpoints(ctx, s.catalog)
	} else {
		channelCPs, err = read.awaitCheckpoints(ctx)
	}
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	for _, segments := range normalizedSegments {
		if len(segments) > 0 {
			s.segments.Load().apply(segments, nil, nil, false)
		}
	}
	s.emitSegmentMetrics()

	s.mu.Lock()
	for vChannel, pos := range channelCPs {
		pos.ChannelName = vChannel
		s.checkpoints[vChannel] = pos
	}
	s.mu.Unlock()
	s.emitCheckpointMetrics()

	mlog.Info(ctx, "metaStore LoadFromCatalog done",
		mlog.Int("numSegments", s.segments.Load().len()),
		mlog.Int("numCheckpoints", len(channelCPs)),
		mlog.Duration("duration", record.ElapseSpan()))
	return nil
}

func (s *metaStore) loadCatalogSegments(ctx context.Context, collectionIDs []int64, normalize SegmentNormalizer) ([][]*datapb.SegmentInfo, error) {
	normalizedSegments := make([][]*datapb.SegmentInfo, len(collectionIDs))
	if len(collectionIDs) == 0 {
		return normalizedSegments, nil
	}

	pool := conc.NewPool[any](max(1, paramtable.Get().MetaStoreCfg.ReadConcurrency.GetAsInt()))
	defer pool.Release()
	futures := make([]*conc.Future[any], 0, len(collectionIDs))
	for i, id := range collectionIDs {
		if ctx.Err() != nil {
			break
		}
		futures = append(futures, pool.Submit(func() (any, error) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			segments, err := metastore.ListSegments(ctx, s.catalog, id, s.chunkManagerRootPath)
			if err != nil {
				return nil, err
			}
			normalized, err := s.normalizeCollectionSegments(ctx, id, segments, normalize)
			if err != nil {
				return nil, err
			}
			normalizedSegments[i] = normalized
			return nil, nil
		}))
	}
	if err := conc.BlockOnAll(futures...); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return normalizedSegments, nil
}

func (s *metaStore) consumeRecoverySegments(ctx context.Context, normalize SegmentNormalizer, read *RecoveryRead) ([][]*datapb.SegmentInfo, error) {
	normalizedSegments := make([][]*datapb.SegmentInfo, read.numCollections)
	if read.numCollections > 0 {
		consumeCtx, cancelConsume := context.WithCancel(ctx)
		defer cancelConsume()

		var (
			errOnce     sync.Once
			consumerErr error
			wg          sync.WaitGroup
		)
		setErr := func(err error) {
			if err == nil {
				return
			}
			errOnce.Do(func() {
				consumerErr = err
				cancelConsume()
				read.abort()
			})
		}

		workers := min(max(1, paramtable.Get().MetaStoreCfg.ReadConcurrency.GetAsInt()), read.numCollections)
		wg.Add(workers)
		for range workers {
			go func() {
				defer wg.Done()
				for {
					var (
						entry collectionSegmentRecords
						ok    bool
					)
					select {
					case entry, ok = <-read.records:
						if !ok {
							return
						}
					case <-consumeCtx.Done():
						read.abort()
						return
					case <-read.done():
						return
					}

					normalized, err := s.normalizeCollectionSegments(consumeCtx, entry.id, entry.segments, normalize)
					if err != nil {
						setErr(err)
						return
					}
					if consumeCtx.Err() != nil {
						read.abort()
						return
					}
					normalizedSegments[entry.index] = normalized
					read.releasePermit()
				}
			}()
		}
		wg.Wait()

		if consumerErr != nil {
			return nil, consumerErr
		}
		if err := ctx.Err(); err != nil {
			read.abort()
			return nil, err
		}
	}

	if err := read.awaitSegmentsErr(ctx); err != nil {
		return nil, err
	}
	if err := read.err(); err != nil {
		return nil, err
	}
	return normalizedSegments, nil
}

func (s *metaStore) normalizeCollectionSegments(ctx context.Context, collectionID int64, segments []*datapb.SegmentInfo, normalize SegmentNormalizer) ([]*datapb.SegmentInfo, error) {
	coll, _ := s.GetCollection(collectionID)
	vchannels := vchannelsOf(coll)
	var prunable map[int64]struct{}
	prunableLoaded := false
	var preserveCollBinlogs bool
	preserveLoaded := false
	for j, segment := range segments {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if normalize != nil {
			normalized, err := normalize(segment)
			if err != nil {
				return nil, err
			}
			segment = normalized
			segments[j] = normalized
		}
		if !prunableLoaded && len(segment.GetStats().GetNullCounts()) > 0 {
			prunable, prunableLoaded = s.prunableFieldsOf(collectionID, coll), true
		}
		preserveBinlogs := true
		if qualifiesForV3BinlogClear(segment) {
			if !preserveLoaded {
				preserveCollBinlogs, preserveLoaded = preserveCollectionV3Binlogs(coll), true
			}
			preserveBinlogs = preserveCollBinlogs
		}
		normalizeWith(segment, vchannels, prunable, preserveBinlogs, false)
	}
	return segments, nil
}

func (s *metaStore) emitSegmentMetrics() {
	metrics.DataCoordNumSegments.Reset()
	s.segments.Load().rangeAllUnlocked(func(segment *datapb.SegmentInfo) {
		labels := segMetricLabels(segment)
		metrics.DataCoordNumSegments.WithLabelValues(labels[:]...).Inc()

		if segment.State == commonpb.SegmentState_Flushed {
			stats := segment.GetStats()
			metrics.FlushedSegmentFileNum.WithLabelValues(metrics.InsertFileLabel).Observe(float64(stats.GetInsertBinlogCount()))

			statFileNum := 0
			for _, fieldBinlog := range segment.GetStatslogs() {
				statFileNum += len(fieldBinlog.GetBinlogs())
			}
			metrics.FlushedSegmentFileNum.WithLabelValues(metrics.StatFileLabel).Observe(float64(statFileNum))

			metrics.FlushedSegmentFileNum.WithLabelValues(metrics.DeleteFileLabel).Observe(float64(stats.GetDeltaBinlogCount()))
		}
	})
}

func (s *metaStore) emitCheckpointMetrics() {
	s.mu.RLock()
	defer s.mu.RUnlock()

	nodeID := fmt.Sprint(paramtable.GetNodeID())
	for vChannel, pos := range s.checkpoints {
		if !funcutil.IsDroppedChannelCheckpoint(pos) {
			ts, _ := tsoutil.ParseTS(pos.Timestamp)
			metrics.DataCoordCheckpointUnixSeconds.WithLabelValues(nodeID, vChannel).
				Set(float64(ts.Unix()))
		}
	}
}

// saveChannelCheckpoints returns the actions that save positions, each
// under its own channel.
func saveChannelCheckpoints(positions []*msgpb.MsgPosition) []metastore.UpdateAction {
	actions := make([]metastore.UpdateAction, 0, len(positions))
	for _, pos := range positions {
		actions = append(actions, metastore.SaveChannelCheckpoint(pos.GetChannelName(), pos))
	}
	return actions
}
