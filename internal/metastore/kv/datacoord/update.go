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

package datacoord

import (
	"context"
	"strconv"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/txn"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Update applies a composite set of UpdateActions as a single write. Each
// action is dispatched on its (Entry, Type) into a kv encoding, accumulated
// into a txn.Builder, and committed via txn.Commit - atomically when the op
// count fits the store's txn op limit, else via the caller-ordered chunked
// fallback.
//
// The segment encoding is chosen by action type: an ActionAdd writes the
// segment record plus its binlog KVs (a new segment); an ActionUpdate writes
// the segment record, record-only by default, or via the legacy AlterSegments
// encoding (record + GC-compat binlog KVs for a dropped pre-prefix segment)
// when SegmentEntry.AlterEncoding is set. Entries this catalog does not own,
// or Type/Entry combinations it does not implement, are a caller programming
// error and are rejected with a ServiceInternal error and no write.
//
// An action's Condition guards its own record (model.go applyCondition);
// only model type values accept one. An Update with a condition commits in
// one txn, and an unmet condition fails it with an error matching
// predicates.ErrNotMet.
func (kc *Catalog) Update(ctx context.Context, actions ...metastore.UpdateAction) error {
	_, revisioned := kc.MetaKv.(revisionLoader)
	directLedgerCommit := containsDirectClusterDeltaLedgerCommit(actions)
	b := txn.New()
	for _, action := range actions {
		// Values of registered model types and subtrees are generic
		// (model.go); only the types not migrated yet keep a case below.
		if generic, err := applyGeneric(b, action, revisioned); generic {
			if err != nil {
				return err
			}
			continue
		}
		if action.Cond.Kind != metastore.CondNone {
			return merr.WrapErrServiceInternalMsg("datacoord catalog: entry %T takes no condition", action.Entry)
		}
		switch e := action.Entry.(type) {
		case metastore.SegmentEntry:
			if err := kc.applySegmentEntry(ctx, b, action.Type, e, directLedgerCommit || publishesSegmentVersion(e.Segment, actions)); err != nil {
				return err
			}
		case metastore.SegmentIndexEntry:
			if e.SegmentIndex == nil {
				return merr.WrapErrServiceInternalMsg("datacoord catalog: nil segment index in UpdateAction")
			}
			key := BuildSegmentIndexKey(
				e.SegmentIndex.CollectionID,
				e.SegmentIndex.PartitionID,
				e.SegmentIndex.SegmentID,
				e.SegmentIndex.BuildID,
			)
			switch action.Type {
			case metastore.ActionUpdate:
				value, err := proto.Marshal(model.MarshalSegmentIndexModel(e.SegmentIndex))
				if err != nil {
					return merr.Wrap(err, "encode restored segment index")
				}
				b.Save(key, string(value))
			case metastore.ActionDelete:
				// Remove, not CommitRemove: an action set containing a segment
				// index entry never takes the ordered fallback path (see
				// containsSegmentIndexUpdate below), so there is no visibility
				// point to mark.
				b.Remove(key)
			default:
				return unsupportedAction(action)
			}
		case metastore.ChannelEntry:
			if action.Type != metastore.ActionDelete {
				return unsupportedAction(action)
			}
			// CommitRemove keeps the flag delete last, so any earlier ops in
			// this composite write land before it on the ordered fallback path.
			b.CommitRemove(buildChannelRemovePath(e.Channel))
		case metastore.RefreshTaskEntry:
			switch action.Type {
			case metastore.ActionAdd:
				// Same encoding as catalog.SaveExternalCollectionRefreshTask.
				if e.Task == nil {
					return merr.WrapErrServiceInternalMsg("datacoord catalog: nil refresh task in UpdateAction")
				}
				value, err := proto.Marshal(e.Task)
				if err != nil {
					return err
				}
				b.Save(buildExternalCollectionRefreshTaskKey(e.Task.GetTaskId()), string(value))
			case metastore.ActionDelete:
				b.Remove(buildExternalCollectionRefreshTaskKey(e.TaskID))
			default:
				return unsupportedAction(action)
			}
		case metastore.RefreshJobEntry:
			switch action.Type {
			case metastore.ActionUpdate:
				// Same encoding as catalog.SaveExternalCollectionRefreshJob.
				// CommitSave marks the job save as the visibility point: the
				// job is the failover anchor for its tasks, so every
				// RefreshTaskEntry save above must land before it on the
				// ordered fallback path.
				if e.Job == nil {
					return merr.WrapErrServiceInternalMsg("datacoord catalog: nil refresh job in UpdateAction")
				}
				value, err := proto.Marshal(e.Job)
				if err != nil {
					return err
				}
				b.CommitSave(buildExternalCollectionRefreshJobKey(e.Job.GetJobId()), string(value))
			case metastore.ActionDelete:
				// CommitRemove marks the job removal as the visibility point:
				// the job is the failover anchor for its tasks, so every
				// RefreshTaskEntry removal above must land before it on the
				// ordered fallback path.
				b.CommitRemove(buildExternalCollectionRefreshJobKey(e.JobID))
			default:
				return unsupportedAction(action)
			}
		case metastore.DataViewEntry:
			if action.Type != metastore.ActionAdd {
				return unsupportedAction(action)
			}
			if e.DataView == nil || e.DataView.GetDataVersion() == nil {
				return merr.WrapErrServiceInternalMsg("datacoord catalog: nil DataView or DataVersion in UpdateAction")
			}
			key := buildDataViewVersionKey(
				e.DataView.GetCollectionId(),
				e.DataView.GetDataVersion().GetStreamingVersion(),
				e.DataView.GetDataVersion().GetCompactVersion(),
			)
			value, err := proto.Marshal(e.DataView)
			if err != nil {
				return err
			}
			// The snapshot key is immutable per version; a new version always
			// writes a fresh key, so the write is idempotent-safe. CommitSave
			// marks the DataView key as the visibility point of the whole
			// composite write: in the over-limit fallback, every SegmentMeta op
			// recorded before it is flushed first and the DataView lands in the
			// final txn, so a visible DataView implies its SegmentMeta
			// is committed.
			b.CommitSave(key, string(value))
		case metastore.ClusterDeltaLedgerEntry:
			switch action.Type {
			case metastore.ActionUpdate:
				if e.Ledger == nil || e.PrefixOnly {
					return merr.WrapErrServiceInternalMsg("datacoord catalog: nil cluster delta ledger in UpdateAction")
				}
				key, err := buildClusterDeltaLedgerKey(e.Scope)
				if err != nil {
					return err
				}
				value, err := proto.MarshalOptions{Deterministic: true}.Marshal(e.Ledger)
				if err != nil {
					return err
				}
				if e.ConditionalCAS {
					if e.ExpectedLedger != nil {
						expectedValue, err := proto.MarshalOptions{Deterministic: true}.Marshal(e.ExpectedLedger)
						if err != nil {
							return err
						}
						b.Require(predicates.ValueEqual(key, string(expectedValue)))
					} else {
						b.Require(predicates.KeyNotExist(key))
					}
				}
				// CommitSave ensures the ledger update lands in the exact same final
				// atomic Etcd transaction as DataViewEntry (and when ConditionalCAS is
				// true, b.Require forces txn.Commit into single-txn CommitWithoutFallback).
				b.CommitSave(key, string(value))
			case metastore.ActionDelete:
				if e.PrefixOnly {
					if e.ConditionalCAS {
						return merr.WrapErrServiceInternalMsg("datacoord catalog: prefix cluster delta ledger delete cannot carry ConditionalCAS")
					}
					var (
						prefix string
						err    error
					)
					if e.PartitionID > 0 {
						prefix, err = buildClusterDeltaLedgerPartitionPrefix(e.CollectionID, e.PartitionID)
					} else {
						prefix, err = buildClusterDeltaLedgerCollectionPrefix(e.CollectionID)
					}
					if err != nil {
						return err
					}
					b.RemovePrefix(prefix)
				} else {
					key, err := buildClusterDeltaLedgerKey(e.Scope)
					if err != nil {
						return err
					}
					if e.ConditionalCAS {
						if e.ExpectedLedger != nil {
							expectedValue, err := proto.MarshalOptions{Deterministic: true}.Marshal(e.ExpectedLedger)
							if err != nil {
								return err
							}
							b.Require(predicates.ValueEqual(key, string(expectedValue)))
						} else {
							b.Require(predicates.KeyNotExist(key))
						}
					}
					b.CommitRemove(key)
				}
			default:
				return unsupportedAction(action)
			}
		case metastore.PartitionStatsVersionEntry:
			if action.Type != metastore.ActionUpdate {
				return unsupportedAction(action)
			}
			b.CommitSave(buildCurrentPartitionStatsVersionPath(e.CollectionID, e.PartitionID, e.VChannel),
				strconv.FormatInt(e.Version, 10))
		case metastore.PartitionStatsEntry:
			if e.Info == nil {
				return merr.WrapErrServiceInternalMsg("datacoord catalog: nil partition stats info in UpdateAction")
			}
			switch action.Type {
			case metastore.ActionAdd:
				// Same encoding as catalog.SavePartitionStatsInfo: clone, then
				// buildPartitionStatsInfoKv. In a clustering publication
				// bundle the stats info is a preparatory write; the version
				// pointer joins the group and DataView in the final commit set.
				cloned := proto.Clone(e.Info).(*datapb.PartitionStatsInfo)
				k, v, err := buildPartitionStatsInfoKv(cloned)
				if err != nil {
					return err
				}
				b.Save(k, v)
			case metastore.ActionDelete:
				// CommitRemove marks the partition-stats info removal as the
				// visibility point for a partition-stats-and-analyze-task
				// cleanup: the analyze task removal and any
				// PartitionStatsVersionEntry rollback above must land before it
				// on the ordered fallback path.
				b.CommitRemove(buildPartitionStatsInfoPath(e.Info))
			default:
				return unsupportedAction(action)
			}
		default:
			return merr.WrapErrServiceInternalMsg("datacoord catalog cannot apply entry %T", action.Entry)
		}
	}
	if containsSegmentIndexUpdate(actions) {
		// A segment index removal and the segment manifest pointer that
		// publishes or retracts its artifact must land together. Refuse a
		// chunked fallback that could expose only half of the transition.
		return txn.CommitWithoutFallback(ctx, kc.MetaKv, b)
	}
	return txn.Commit(ctx, kc.MetaKv, b)
}

func containsSegmentIndexUpdate(actions []metastore.UpdateAction) bool {
	for _, action := range actions {
		if _, ok := action.Entry.(metastore.SegmentIndexEntry); ok {
			return true
		}
	}
	return false
}

// containsDirectClusterDeltaLedgerCommit detects a non-staged compaction commit
// that updates segment records alongside a ClusterDeltaLedgerEntry without a
// DataViewEntry. Keeping the new/retired segment records in the final commit set
// alongside the ledger CommitSave guarantees segment replacement and delta
// accounting never split across chunked transactions above MaxTxnOps.
func containsDirectClusterDeltaLedgerCommit(actions []metastore.UpdateAction) bool {
	hasLedger := false
	for _, action := range actions {
		if _, ok := action.Entry.(metastore.DataViewEntry); ok {
			return false
		}
		if e, ok := action.Entry.(metastore.ClusterDeltaLedgerEntry); ok && action.Type == metastore.ActionUpdate && !e.PrefixOnly {
			hasLedger = true
		}
	}
	return hasLedger
}

// publishesSegmentVersion identifies a first Flush publication. Later compaction
// views must not pull all previously published segment records into the final txn.
func publishesSegmentVersion(segment *datapb.SegmentInfo, actions []metastore.UpdateAction) bool {
	if segment.GetSealedAtDataVersion() == nil {
		return false
	}
	for _, action := range actions {
		if entry, ok := action.Entry.(metastore.DataViewEntry); ok &&
			entry.DataView.GetCollectionId() == segment.GetCollectionID() &&
			proto.Equal(entry.DataView.GetDataVersion(), segment.GetSealedAtDataVersion()) {
			return true
		}
	}
	return false
}

// applySegmentEntry stages the kv writes for a segment action.
//   - ActionAdd    -> segment record + its binlog KVs (a new segment).
//   - ActionUpdate -> segment record rewrite; the caller supplies the
//     already-mutated segment value. AlterEncoding selects the encoding:
//     false -> record-only (SaveDroppedSegmentsInBatch), true -> the legacy
//     AlterSegments encoding, which for a Dropped segment also writes the
//     handleDroppedSegment GC-compat binlog KVs.
//   - anything else (e.g. ActionDelete: physical segment removal) is not
//     wired yet and is rejected.
func (kc *Catalog) applySegmentEntry(ctx context.Context, b *txn.Builder, t metastore.ActionType, e metastore.SegmentEntry, publishesVersion bool) error {
	if e.Segment == nil {
		return merr.WrapErrServiceInternalMsg("datacoord catalog: nil segment in UpdateAction")
	}
	// A durable first-publication binding must never precede its DataView.
	// Keep just the segment record (not its potentially large binlog set) in
	// the final atomic transaction with the DataView on the chunked path.
	save := b.Save
	if publishesVersion {
		segmentKey := buildSegmentPath(e.Segment.GetCollectionID(), e.Segment.GetPartitionID(), e.Segment.GetID())
		save = func(key, value string) {
			if key == segmentKey {
				b.CommitSave(key, value)
			} else {
				b.Save(key, value)
			}
		}
	}
	switch t {
	case metastore.ActionAdd:
		// C26: honor the caller's increments (including DroppedBinlogFieldIDs
		// removals) instead of silently overwriting them with a default; a
		// dropped binlog field whose removal is omitted would be resurrected by
		// the prefix scan in listBinlogs on restart. Fall back to the full
		// segment increment only when none is supplied.
		increments := e.Binlogs
		if len(increments) == 0 {
			increments = []metastore.BinlogsIncrement{{Segment: e.Segment}}
		}
		kvs, removals, err := kc.buildAlterSegmentsKvs(ctx,
			[]*datapb.SegmentInfo{e.Segment},
			increments)
		if err != nil {
			return err
		}
		for k, v := range kvs {
			save(k, v)
		}
		for _, k := range removals {
			b.Remove(k)
		}
	case metastore.ActionUpdate:
		if e.AlterEncoding {
			// Legacy AlterSegments encoding. A nil binlog increment persists no
			// new binlog KVs (the segment is being retired, not extended); for a
			// Dropped segment buildAlterSegmentsKvs still emits the
			// handleDroppedSegment GC-compat write when the segment predates
			// binlog-prefix persistence, keeping compaction's compactFrom
			// retirement byte-identical to catalog.AlterSegments.
			kvs, removals, err := kc.buildAlterSegmentsKvs(ctx, []*datapb.SegmentInfo{e.Segment}, e.Binlogs)
			if err != nil {
				return err
			}
			for k, v := range kvs {
				save(k, v)
			}
			for _, k := range removals {
				b.Remove(k)
			}
			return nil
		}
		kvs, err := buildDroppedSegmentKvs([]*datapb.SegmentInfo{e.Segment})
		if err != nil {
			return err
		}
		for k, v := range kvs {
			save(k, v)
		}
		if len(e.Binlogs) > 0 {
			// C26: the record-only (non-AlterEncoding) ActionUpdate persists no
			// binlog KVs and cannot honor DroppedBinlogFieldIDs removals —
			// silently dropping them would resurrect zombie binlog entries.
			// Reject per the Update contract ("reject what you cannot
			// implement") instead of losing the removals without an error.
			return merr.WrapErrServiceInternalMsg(
				"datacoord catalog: binlog increments are not supported on a record-only segment update; use AlterEncoding")
		}
	default:
		return merr.WrapErrServiceInternalMsg("datacoord catalog cannot apply action type %v to a segment", t)
	}
	return nil
}

func unsupportedAction(action metastore.UpdateAction) error {
	return merr.WrapErrServiceInternalMsg("datacoord catalog cannot apply action type %v to entry %T", action.Type, action.Entry)
}
