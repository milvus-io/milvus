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
	// at the apply site, so a caller could touch only the fields it changes.
	// Until such a caller exists, treat ActionUpdate as replace, not patch.
	ActionUpdate
	// ActionDelete physically removes an entry's keys from the store (e.g.
	// collection drop; reserved for future segment GC).
	ActionDelete
)

// CollectionEntry targets a collection and its children.
type CollectionEntry struct {
	Collection *model.Collection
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
// (CollectionEntry, ...) of a type not migrated yet. A catalog
// rejects, before any write, an entry it does not recognize for its own
// metadata domain or a Type it does not support.
//
// For a value of a ModelType, found by the value's Go type, the action says
// only how to write: the type owns the coordinate and encoding. ActionAdd
// and ActionUpdate store the value at its coordinate (both replace the
// record); ActionDelete removes that one record. An ActionDelete of a
// Subtree removes every record under a prefix. An Update that fits the
// backend's txn limit is one atomic txn. Over the limit it is split into
// chunks in the order given; UpdateAtomic fails instead. A write that must
// become visible together with others, after them, goes in a later
// UpdateAtomic.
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

// CreateCollection returns an UpdateAction that creates coll.
func CreateCollection(coll *model.Collection) UpdateAction {
	return UpdateAction{Type: ActionAdd, Entry: CollectionEntry{Collection: coll}}
}

// DropCollection returns an UpdateAction that drops coll.
func DropCollection(coll *model.Collection) UpdateAction {
	return UpdateAction{Type: ActionDelete, Entry: CollectionEntry{Collection: coll}}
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
