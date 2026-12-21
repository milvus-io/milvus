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

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/txn"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Update applies UpdateActions as a single write: atomically when the op
// count fits the store's txn op limit, else via the caller-ordered chunked
// fallback (txn.Commit). Every entry is a value of a registered model type
// or a Subtree (model.go); any other entry, or a Type the entry does not
// support, is a caller programming error, rejected with a ServiceInternal
// error and no write.
//
// An action's Condition guards its own record (model.go applyCondition).
// An Update with a condition commits in one txn, and an unmet condition
// fails it with an error matching predicates.ErrNotMet.
func (kc *Catalog) Update(ctx context.Context, actions ...metastore.UpdateAction) error {
	return kc.update(ctx, false, actions)
}

// UpdateAtomic is Update without the chunked fallback: it commits actions in
// one txn, or fails without writing when they do not fit.
func (kc *Catalog) UpdateAtomic(ctx context.Context, actions ...metastore.UpdateAction) error {
	return kc.update(ctx, true, actions)
}

func (kc *Catalog) update(ctx context.Context, atomic bool, actions []metastore.UpdateAction) error {
	_, revisioned := kc.MetaKv.(revisionLoader)
	directLedgerCommit := containsDirectClusterDeltaLedgerCommit(actions)
	b := txn.New()
	for _, action := range actions {
		if e, ok := action.Entry.(metastore.ClusterDeltaLedgerEntry); ok {
			if err := applyClusterDeltaLedgerAction(b, action, e); err != nil {
				return err
			}
			continue
		}
		if directLedgerCommit && action.Cond.Kind == metastore.CondNone && (action.Type == metastore.ActionAdd || action.Type == metastore.ActionUpdate) {
			if seg, ok := action.Entry.(*datapb.SegmentInfo); ok {
				if err := applyCommitMarkedSegmentRecord(b, seg); err != nil {
					return err
				}
				continue
			}
		}
		if err := applyAction(b, action, revisioned); err != nil {
			return err
		}
	}
	if atomic {
		return txn.CommitWithoutFallback(ctx, kc.MetaKv, b)
	}
	return txn.Commit(ctx, kc.MetaKv, b)
}

func applyCommitMarkedSegmentRecord(b *txn.Builder, seg *datapb.SegmentInfo) error {
	coord, err := coordinateOf(metastore.SegmentType, seg)
	if err != nil {
		return err
	}
	key, err := recordKey(metastore.SegmentType, coord)
	if err != nil {
		return err
	}
	value, err := metastore.SegmentType.Marshal(seg)
	if err != nil {
		return merr.Wrapf(err, "marshal %s %q", metastore.SegmentType.Root, key)
	}
	b.CommitSave(key, string(value))
	return nil
}

func applyClusterDeltaLedgerAction(b *txn.Builder, action metastore.UpdateAction, e metastore.ClusterDeltaLedgerEntry) error {
	if action.Cond.Kind != metastore.CondNone {
		return merr.WrapErrServiceInternalMsg("datacoord catalog: entry %T takes no condition", action.Entry)
	}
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
		// atomic Etcd transaction as DataView (and when ConditionalCAS is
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
		return merr.WrapErrServiceInternalMsg("datacoord catalog cannot apply action type %v to entry %T", action.Type, action.Entry)
	}
	return nil
}

// containsDirectClusterDeltaLedgerCommit detects a non-staged compaction commit
// that updates segment records alongside a ClusterDeltaLedgerEntry without a
// DataViewOfCollection. Keeping the new/retired segment records in the final
// commit set alongside the ledger CommitSave guarantees segment replacement and
// delta accounting never split across chunked transactions above MaxTxnOps.
func containsDirectClusterDeltaLedgerCommit(actions []metastore.UpdateAction) bool {
	hasLedger := false
	for _, action := range actions {
		if _, ok := action.Entry.(*viewpb.DataViewOfCollection); ok {
			return false
		}
		if e, ok := action.Entry.(metastore.ClusterDeltaLedgerEntry); ok && action.Type == metastore.ActionUpdate && !e.PrefixOnly {
			hasLedger = true
		}
	}
	return hasLedger
}
