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

package metastore

import (
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

// ActionType classifies the intent of an UpdateAction.
type ActionType int

const (
	// ActionAdd creates a new entry; the whole object is persisted.
	ActionAdd ActionType = iota + 1
	// ActionUpdate changes an existing entry (as opposed to creating or
	// physically removing one - e.g. marking a segment Dropped flips a field,
	// it does not remove keys).
	//
	// Current semantics are full-value replace/upsert: the implementation
	// re-encodes the whole record from the supplied object, so the caller must
	// pass the complete already-mutated value. This is always safe today
	// because every caller holds the authoritative in-memory object under the
	// single-writer meta lock and supplies it whole.
	//
	// ActionUpdate is a placeholder for a future partial-update (mutator) API:
	// a transactional read-modify-write that applies a func(current) to a clone
	// at the apply site, so a caller could touch only the fields it changes
	// (see the SegmentEntry note on the deferred mutator field). Until such a
	// caller exists, treat ActionUpdate as replace, not patch.
	ActionUpdate
	// ActionDelete physically removes an entry's keys from the store (e.g.
	// collection drop; reserved for future segment GC).
	ActionDelete
)

// SegmentEntry targets a single segment.
//
// For ActionAdd, Segment is the full new segment: its record and its binlog
// KVs are persisted. For ActionUpdate, Segment is the segment's new value and
// only its record is rewritten; AlterEncoding selects which legacy encoding
// the record rewrite reproduces (see below).
//
// Under the single-writer meta lock the caller holds the authoritative
// in-memory value and supplies the already-mutated segment directly, so no
// mutator callback is needed. If we ever want a transactional
// read-modify-write - a remote catalog that reads the current value and
// applies the change server-side, or an in-process mutation that must observe
// the latest persisted value - SegmentEntry will need a mutator field
// (func(*datapb.SegmentInfo)) applied to a clone at the apply site. It is
// intentionally omitted until such a caller exists.
type SegmentEntry struct {
	Segment *datapb.SegmentInfo
	// Binlogs carries per-segment binlog increments for an ActionUpdate with
	// AlterEncoding (the legacy AlterSegments encoding). Compaction's
	// AlterSegment leaves it nil (a retirement rewrite); flush and batch
	// publication compose it so binlogs persist atomically with the segment
	// record and the corresponding DataView or segment change group.
	Binlogs []BinlogsIncrement
	// AlterEncoding selects the legacy AlterSegments key/value encoding for an
	// ActionUpdate instead of the record-only SaveDroppedSegmentsInBatch
	// encoding. It matters only for a Dropped segment: AlterSegments also
	// writes the per-field binlog KVs that GC needs when the segment predates
	// binlog-prefix persistence (the handleDroppedSegment compat write).
	// Compaction sets it (via AlterSegment) to retire its compactFrom inputs
	// byte-identically to the legacy catalog.AlterSegments path; channel drop
	// leaves it false (via UpdateSegment) so an unbounded batch of dropped
	// segments avoids a per-segment prefix-existence read.
	AlterEncoding bool
}

// SegmentIndexEntry targets a single segment's index-task metadata record for
// deletion. Only the record identity is read.
type SegmentIndexEntry struct {
	SegmentIndex *model.SegmentIndex
}

// ChannelEntry targets a channel's removal tombstone.
type ChannelEntry struct {
	Channel string
}

// CollectionEntry targets a collection and its children.
type CollectionEntry struct {
	Collection *model.Collection
}

// RefreshTaskEntry targets a single external-collection-refresh task. For an
// ActionAdd, Task is the full task and its record is persisted; for an
// ActionDelete, TaskID identifies the task record to remove.
type RefreshTaskEntry struct {
	Task   *datapb.ExternalCollectionRefreshTask
	TaskID int64
}

// RefreshJobEntry targets an external-collection-refresh job. The job is the
// failover anchor for its tasks: a SaveRefreshJob action must be composed
// after every AddRefreshTask action for the job (so a persisted job records
// only persisted tasks), and a DropRefreshJob action after every
// DropRefreshTask action, so the job lands last either way. For an
// ActionUpdate, Job is the full job and its record is persisted; for an
// ActionDelete, JobID identifies the job record to remove.
type RefreshJobEntry struct {
	Job   *datapb.ExternalCollectionRefreshJob
	JobID int64
}

// PartitionStatsEntry targets a partition-stats info. For an ActionAdd, Info
// is persisted as a new stats record (compose it before the
// SavePartitionStatsVersion that repoints the current version to it). For an
// ActionDelete, Info's record is removed; that removal is the commit marker
// for a partition-stats-and-analyze-task cleanup and must be composed last,
// after the analyze task removal and any current-version rollback for the
// same drop.
type PartitionStatsEntry struct {
	Info *datapb.PartitionStatsInfo
}

// PartitionStatsVersionEntry targets a channel-partition's current
// partition-stats version pointer.
type PartitionStatsVersionEntry struct {
	CollectionID int64
	PartitionID  int64
	VChannel     string
	Version      int64
}

// DataViewEntry targets a persisted DataView snapshot. An ActionAdd writes the
// snapshot under its immutable version key; the entry is composed into a
// catalog.Update together with the SegmentMeta actions of the same mutation so
// both catalogs commit atomically (flush). Only ActionAdd is wired.
type DataViewEntry struct {
	DataView *viewpb.DataViewOfCollection
}

// ClusterDeltaLedgerEntry targets a ClusterScope's pure inline double-buffered
// delta ledger (or a collection/partition prefix for ActionDelete when PrefixOnly is set).
type ClusterDeltaLedgerEntry struct {
	Scope          *clusteringpb.ClusterScope
	Ledger         *clusteringpb.ClusterDeltaLedgerProto
	ExpectedLedger *clusteringpb.ClusterDeltaLedgerProto // non-nil when ConditionalCAS == true and key must match
	ConditionalCAS bool                                  // if true: ExpectedLedger==nil -> predicates.KeyNotExist(key); ExpectedLedger!=nil -> predicates.ValueEqual(key, expectedBytes)
	CollectionID   int64
	PartitionID    int64
	PrefixOnly     bool
}

// UpdateAction is a single composable write against a metastore catalog,
// applied via that catalog's composite Update. Entry is what to write: a
// value of a registered ModelType, a Subtree, or a typed entry
// (SegmentEntry, CollectionEntry, ...) of a type not migrated yet. A catalog
// rejects, before any write, an entry it does not recognize for its own
// metadata domain or a Type it does not support.
//
// For a value of a ModelType, found by the value's Go type, the action says
// only how to write: the type owns the coordinate and encoding. ActionAdd
// and ActionUpdate store the value at its coordinate (both replace the
// record); ActionDelete removes that one record. An ActionDelete of a
// Subtree removes every record under a prefix. An Update that fits the
// backend's txn limit is one atomic txn. Over the limit it is split into
// chunks in the order given, except that the commit-marked ops of the typed
// entries not migrated yet land in one final txn (see kv/txn.Commit); a
// value of a model type is never a commit marker, so a write that must land
// last goes in a later Update.
//
// Cond guards the action's own record (see Condition); the zero value is
// unconditional.
type UpdateAction struct {
	Type  ActionType
	Entry any
	Cond  Condition
}

// If returns a copy of a guarded by c.
func (a UpdateAction) If(c Condition) UpdateAction {
	a.Cond = c
	return a
}

// ConditionKind is the kind of a Condition.
type ConditionKind int

const (
	// CondNone is the zero Condition: the action is unconditional.
	CondNone ConditionKind = iota
	// CondNotExist holds when the record does not exist.
	CondNotExist
	// CondUnchangedSince holds when the record exists and has not changed
	// after Condition.Revision.
	CondUnchangedSince
)

// Condition guards one action of an Update: the Update applies only when the
// condition of every action holds, checked in the store in the same txn as
// the writes, and otherwise fails with an error matching
// predicates.ErrNotMet (pkg/kv/predicates) and writes nothing. An Update
// with any condition is always one txn: one that does not fit fails without
// writing.
//
// NotExist is accepted by an ActionAdd of a model type value;
// UnchangedSince by an ActionUpdate or ActionDelete of one. A Subtree and
// the typed entries of types not migrated yet accept no condition.
type Condition struct {
	Kind     ConditionKind
	Revision Revision
}

// NotExist returns a Condition that holds when the record does not exist: a
// create that must not overwrite.
func NotExist() Condition {
	return Condition{Kind: CondNotExist}
}

// UnchangedSince returns a Condition that holds when the record exists and
// has not changed after revision, a Get revision or a List revision: a
// read-modify-write of the record read at revision. A record deleted after
// the read has changed, so it is neither written back nor deleted again.
// revision must be positive.
func UnchangedSince(revision Revision) Condition {
	return Condition{Kind: CondUnchangedSince, Revision: revision}
}

// Subtree is the Entry of an ActionDelete that removes every record of Type
// under Coordinate, a prefix of at least one and fewer than Type.Depth
// components. It removes every key under the prefix, whatever its value, so
// a corrupt record does not block the cleanup. It is for cascading cleanup
// after the parent is dead and takes no Condition: a store keeps no revision
// for a prefix.
type Subtree struct {
	Type       *ModelType
	Coordinate []string
}

// AddSegment returns an UpdateAction that persists seg as a new segment
// (record plus its binlog KVs).
func AddSegment(seg *datapb.SegmentInfo) UpdateAction {
	return UpdateAction{Type: ActionAdd, Entry: SegmentEntry{Segment: seg}}
}

// UpdateSegment returns an UpdateAction that persists a change to an existing
// segment's record using the record-only SaveDroppedSegmentsInBatch encoding.
// seg is the new value; the caller sets the desired fields (e.g. State =
// Dropped) before calling. Only the segment record is rewritten - binlog KVs
// are untouched, and no prefix-existence read is issued (safe for an unbounded
// batch, e.g. dropping every segment on a channel). See SegmentEntry for why
// there is no mutator callback. Use AlterSegment instead when the legacy
// AlterSegments GC-compat behavior is required.
func UpdateSegment(seg *datapb.SegmentInfo) UpdateAction {
	return UpdateAction{Type: ActionUpdate, Entry: SegmentEntry{Segment: seg}}
}

// DropSegmentIndex returns an UpdateAction that removes a segment index
// metadata record, identified by segIdx's (collection, partition, segment,
// build) key. Pair it with a segment action to make the retraction of an index
// artifact from the manifest and the removal of its metadata one atomic write,
// so no reader can observe an index record whose artifact the visible manifest
// revision no longer carries.
func DropSegmentIndex(segIdx *model.SegmentIndex) UpdateAction {
	return UpdateAction{Type: ActionDelete, Entry: SegmentIndexEntry{SegmentIndex: segIdx}}
}

// SaveSegmentIndex restores a catalog record atomically with the segment
// manifest revision that relinquishes its artifact metadata to etcd.
func SaveSegmentIndex(segIdx *model.SegmentIndex) UpdateAction {
	return UpdateAction{Type: ActionUpdate, Entry: SegmentIndexEntry{SegmentIndex: segIdx}}
}

// AlterSegment returns an UpdateAction that rewrites an existing segment's
// record using the legacy AlterSegments encoding. For a Dropped segment it
// additionally persists the GC-compat binlog KVs a pre-binlog-prefix segment
// needs (the handleDroppedSegment compat write), so it stays byte-identical to
// catalog.AlterSegments. Compaction uses it to retire its compactFrom inputs;
// prefer UpdateSegment for the record-only batch-drop case, which avoids the
// per-segment prefix-existence read this path performs.
func AlterSegment(seg *datapb.SegmentInfo) UpdateAction {
	return UpdateAction{Type: ActionUpdate, Entry: SegmentEntry{Segment: seg, AlterEncoding: true}}
}

// DropChannelFlag returns an UpdateAction that deletes the removal flag of a
// dropped channel.
func DropChannelFlag(channel string) UpdateAction {
	return UpdateAction{Type: ActionDelete, Entry: ChannelEntry{Channel: channel}}
}

// SaveDataView returns an UpdateAction that persists a DataView snapshot under
// its immutable version key, composable into the same catalog.Update as the
// SegmentMeta actions of a mutation so both catalogs commit atomically.
func SaveDataView(dataView *viewpb.DataViewOfCollection) UpdateAction {
	return UpdateAction{Type: ActionAdd, Entry: DataViewEntry{DataView: dataView}}
}

// CreateCollection returns an UpdateAction that creates coll.
func CreateCollection(coll *model.Collection) UpdateAction {
	return UpdateAction{Type: ActionAdd, Entry: CollectionEntry{Collection: coll}}
}

// DropCollection returns an UpdateAction that drops coll.
func DropCollection(coll *model.Collection) UpdateAction {
	return UpdateAction{Type: ActionDelete, Entry: CollectionEntry{Collection: coll}}
}

// AddRefreshTask returns an UpdateAction that persists task as a new external-
// collection-refresh task record.
func AddRefreshTask(task *datapb.ExternalCollectionRefreshTask) UpdateAction {
	return UpdateAction{Type: ActionAdd, Entry: RefreshTaskEntry{Task: task}}
}

// SaveRefreshJob returns an UpdateAction that persists job's record (an
// upsert). Compose it after every AddRefreshTask action for the job, so the
// job - the failover anchor - is written last as the commit marker.
func SaveRefreshJob(job *datapb.ExternalCollectionRefreshJob) UpdateAction {
	return UpdateAction{Type: ActionUpdate, Entry: RefreshJobEntry{Job: job}}
}

// DropRefreshTask returns an UpdateAction that removes an external-collection
// -refresh task.
func DropRefreshTask(taskID int64) UpdateAction {
	return UpdateAction{Type: ActionDelete, Entry: RefreshTaskEntry{TaskID: taskID}}
}

// DropRefreshJob returns an UpdateAction that removes an external-collection
// -refresh job. Compose it after every DropRefreshTask action for the job, so
// the job - the failover anchor - is removed last.
func DropRefreshJob(jobID int64) UpdateAction {
	return UpdateAction{Type: ActionDelete, Entry: RefreshJobEntry{JobID: jobID}}
}

// AddPartitionStats returns an UpdateAction that persists info as a new
// partition-stats info record. Compose it before the SavePartitionStatsVersion
// action that repoints the current version to it, so the version pointer - the
// commit marker of a clustering-compaction completion - is written last.
func AddPartitionStats(info *datapb.PartitionStatsInfo) UpdateAction {
	return UpdateAction{Type: ActionAdd, Entry: PartitionStatsEntry{Info: info}}
}

// DropPartitionStats returns an UpdateAction that removes a partition-stats
// info. Compose it last in a partition-stats cleanup, after DropAnalyzeTask
// and any SavePartitionStatsVersion rollback for the same drop, so it serves
// as the commit marker.
func DropPartitionStats(info *datapb.PartitionStatsInfo) UpdateAction {
	return UpdateAction{Type: ActionDelete, Entry: PartitionStatsEntry{Info: info}}
}

// SavePartitionStatsVersion returns an UpdateAction that repoints a
// channel-partition's current partition-stats version.
func SavePartitionStatsVersion(collectionID, partitionID int64, vchannel string, version int64) UpdateAction {
	return UpdateAction{Type: ActionUpdate, Entry: PartitionStatsVersionEntry{
		CollectionID: collectionID,
		PartitionID:  partitionID,
		VChannel:     vchannel,
		Version:      version,
	}}
}

// SaveClusterDeltaLedger returns a commit-marked UpdateAction that persists a
// ClusterScope's pure inline double-buffered delta ledger atomically with its DataView.
func SaveClusterDeltaLedger(scope *clusteringpb.ClusterScope, ledger *clusteringpb.ClusterDeltaLedgerProto) UpdateAction {
	return UpdateAction{Type: ActionUpdate, Entry: ClusterDeltaLedgerEntry{Scope: scope, Ledger: ledger}}
}

// SaveClusterDeltaLedgerCAS returns a conditional UpdateAction guarded by an Etcd
// transaction predicate (KeyNotExist when expected == nil, ValueEqual when expected != nil)
// so DataView + ClusterDeltaLedger execute in one atomic non-chunked transaction.
func SaveClusterDeltaLedgerCAS(scope *clusteringpb.ClusterScope, expected, next *clusteringpb.ClusterDeltaLedgerProto) UpdateAction {
	return UpdateAction{
		Type: ActionUpdate,
		Entry: ClusterDeltaLedgerEntry{
			Scope:          scope,
			Ledger:         next,
			ExpectedLedger: expected,
			ConditionalCAS: true,
		},
	}
}

// DeleteClusterDeltaLedger returns a commit-marked UpdateAction that removes a
// ClusterScope's delta ledger record.
func DeleteClusterDeltaLedger(scope *clusteringpb.ClusterScope) UpdateAction {
	return UpdateAction{Type: ActionDelete, Entry: ClusterDeltaLedgerEntry{Scope: scope}}
}

// DeleteCollectionClusterDeltaLedgers removes all cluster delta ledgers under collectionID.
func DeleteCollectionClusterDeltaLedgers(collectionID int64) UpdateAction {
	return UpdateAction{Type: ActionDelete, Entry: ClusterDeltaLedgerEntry{CollectionID: collectionID, PrefixOnly: true}}
}

// DeletePartitionClusterDeltaLedgers removes all cluster delta ledgers under (collectionID, partitionID).
func DeletePartitionClusterDeltaLedgers(collectionID, partitionID int64) UpdateAction {
	return UpdateAction{Type: ActionDelete, Entry: ClusterDeltaLedgerEntry{CollectionID: collectionID, PartitionID: partitionID, PrefixOnly: true}}
}
