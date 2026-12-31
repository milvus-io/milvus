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

package meta

import (
	"cmp"
	"context"
	"slices"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/util/lock"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func (m *Meta) requireGenericSplitCatalog() (metastore.GenericCatalog, error) {
	if m.Catalog == nil {
		return nil, merr.Wrap(merr.ErrServiceUnimplemented, "datacoord catalog does not support shard split")
	}
	return m.Catalog, nil
}

func (m *Meta) LockShardSplit(collection int64) func() {
	m.splitLocksOnce.Do(func() { m.splitLocks = lock.NewKeyLock[int64]() })
	m.splitLocks.Lock(collection)
	return func() { m.splitLocks.Unlock(collection) }
}

// ActiveShardSplits returns clones of all active split tasks across collections.
func (m *Meta) ActiveShardSplits() []*datapb.ShardSplitTaskInfo {
	m.splitMu.RLock()
	defer m.splitMu.RUnlock()
	var tasks []*datapb.ShardSplitTaskInfo
	for _, bySource := range m.activeShardSplits {
		for _, t := range bySource {
			tasks = append(tasks, proto.CloneOf(t))
		}
	}
	slices.SortFunc(tasks, func(a, b *datapb.ShardSplitTaskInfo) int {
		return cmp.Compare(a.GetTaskId(), b.GetTaskId())
	})
	return tasks
}

// ActiveShardSplitsOfCollection returns clones of active split tasks for
// collection ordered by TaskId.
func (m *Meta) ActiveShardSplitsOfCollection(collection int64) []*datapb.ShardSplitTaskInfo {
	m.splitMu.RLock()
	bySource := m.activeShardSplits[collection]
	if len(bySource) == 0 {
		m.splitMu.RUnlock()
		return nil
	}
	tasks := make([]*datapb.ShardSplitTaskInfo, 0, len(bySource))
	for _, t := range bySource {
		tasks = append(tasks, proto.CloneOf(t))
	}
	m.splitMu.RUnlock()
	slices.SortFunc(tasks, func(a, b *datapb.ShardSplitTaskInfo) int {
		return cmp.Compare(a.GetTaskId(), b.GetTaskId())
	})
	return tasks
}

// ActiveShardSplit returns the earliest active split task on collection, or nil
// when none is active. Multiple active per-source entries do not fail closed.
func (m *Meta) ActiveShardSplit(_ context.Context, collection int64) (*datapb.ShardSplitTaskInfo, error) {
	tasks := m.ActiveShardSplitsOfCollection(collection)
	if len(tasks) == 0 {
		return nil, nil
	}
	return tasks[0], nil
}

// ActiveShardSplitBySource returns a clone of the active split task for
// (collection, source), or nil when that shard has no active split.
func (m *Meta) ActiveShardSplitBySource(collection int64, source string) *datapb.ShardSplitTaskInfo {
	m.splitMu.RLock()
	defer m.splitMu.RUnlock()
	if bySource := m.activeShardSplits[collection]; bySource != nil {
		return proto.CloneOf(bySource[source])
	}
	return nil
}

// HasActiveShardSplit reports whether collection has at least one active split.
func (m *Meta) HasActiveShardSplit(collection int64) bool {
	m.splitMu.RLock()
	n := len(m.activeShardSplits[collection])
	m.splitMu.RUnlock()
	return n > 0
}

// HasKnownShardSplitRecords reports whether collection has active or historical
// persisted shard split records requiring catalog cleanup on drop.
func (m *Meta) HasKnownShardSplitRecords(collection int64) bool {
	m.splitMu.RLock()
	_, known := m.knownSplitCollections[collection]
	active := len(m.activeShardSplits[collection]) > 0
	m.splitMu.RUnlock()
	return known || active
}

func shardInfoOf(c *CollectionInfo, vchannel string) (*etcdpb.CollectionShardInfo, bool) {
	if c == nil {
		return nil, false
	}
	for i, ch := range c.VChannelNames {
		if ch == vchannel {
			if i < len(c.ShardInfos) {
				return c.ShardInfos[i], true
			}
			return nil, true
		}
	}
	return nil, false
}

func shardStateOf(c *CollectionInfo, vchannel string) (etcdpb.ShardState, bool) {
	info, found := shardInfoOf(c, vchannel)
	if !found || info == nil {
		return etcdpb.ShardState_ShardNormal, found
	}
	return info.GetState(), true
}

// IsShardSplitSource reports whether (collectionID, vchannel) is the source
// shard of an active split (either in DataCoord task meta or published routing).
func (m *Meta) IsShardSplitSource(collectionID int64, vchannel string) bool {
	m.splitMu.RLock()
	bySource := m.activeShardSplits[collectionID]
	_, active := bySource[vchannel]
	m.splitMu.RUnlock()
	if active {
		return true
	}
	state, ok := shardStateOf(m.GetCollection(collectionID), vchannel)
	return ok && (state == etcdpb.ShardState_ShardSplitSourcePreparing || state == etcdpb.ShardState_ShardFenced)
}

func (m *Meta) HasActiveOrHistoricalShardSplit(collectionID int64) bool {
	if m.HasActiveShardSplit(collectionID) {
		return true
	}
	if c := m.GetCollection(collectionID); c != nil && c.ShardModulus > 0 {
		return true
	}
	return false
}

// IncomingShardSplitTarget validates segment allocation/flush split-target
// metadata while the caller holds LockShardSplit(collectionID).
func (m *Meta) IncomingShardSplitTarget(_ context.Context, collectionID int64, source, target string) (string, error) {
	c, err := m.GetCollectionOrNotFound(collectionID)
	if err != nil {
		return "", err
	}
	if !c.IsCreated() {
		return "", merr.WrapErrCollectionNotFound(collectionID)
	}
	task := m.ActiveShardSplitBySource(collectionID, source)
	if task != nil && slices.Contains(task.GetTargetVchannels(), target) {
		if task.GetState() >= datapb.ShardSplitTaskState_ShardSplitRetiringSource {
			return "", merr.WrapErrDataIntegrityMsg("late source segment after drain completion of shard split %d", task.GetTaskId())
		}
		return target, nil
	}
	state, found := shardStateOf(c, source)
	if found && (state == etcdpb.ShardState_ShardRetired ||
		(state == etcdpb.ShardState_ShardFenced && (task == nil || task.GetState() >= datapb.ShardSplitTaskState_ShardSplitRetiringSource))) {
		return "", merr.WrapErrDataIntegrityMsg("new segment on retired split source %s", source)
	}
	if target == "" {
		return "", nil
	}
	if task == nil && found {
		if state == etcdpb.ShardState_ShardNormal {
			return "", merr.WrapErrServiceNotReadyMsg("awaiting PrepareShardSplit acknowledgement on %s", source)
		}
		if state == etcdpb.ShardState_ShardSplitSourcePreparing {
			targetInfo, targetFound := shardInfoOf(c, target)
			if targetFound && targetInfo.GetState() == etcdpb.ShardState_ShardSplitTargetPreparing &&
				targetInfo.GetSplitSourceVchannel() == source {
				return "", merr.WrapErrServiceNotReadyMsg("awaiting PrepareShardSplit acknowledgement on %s", source)
			}
		}
	}
	return "", merr.WrapErrDataIntegrityMsg("unexpected split target %s for source %s", target, source)
}

func (m *Meta) CheckShardSplitOperation(_ context.Context, collection int64, op string) error {
	tasks := m.ActiveShardSplitsOfCollection(collection)
	if len(tasks) == 0 {
		return nil
	}
	if op == "DropCollection" {
		return nil
	}
	if c := m.GetCollection(collection); c != nil && c.IsCreated() {
		switch op {
		case "CreatePartition", "CreateIndex", "DropIndex", "AlterIndex":
			switching := slices.ContainsFunc(tasks, func(t *datapb.ShardSplitTaskInfo) bool {
				return t.GetState() == datapb.ShardSplitTaskState_ShardSplitSwitching
			})
			if !switching {
				return nil
			}
		}
	}
	t := tasks[0]
	return merr.WrapErrServiceNotReadyMsg("collection %d is splitting (task %d, %s): retry %s", collection, t.GetTaskId(), t.GetState(), op)
}

func (m *Meta) GetShardSplitTask(ctx context.Context, collection, taskID int64) (*datapb.ShardSplitTaskInfo, error) {
	if m.Catalog == nil {
		return nil, nil
	}
	task, _, err := metastore.GetShardSplitTask(ctx, m.Catalog, collection, taskID)
	if errors.Is(err, merr.ErrIoKeyNotFound) {
		return nil, nil
	}
	return task, err
}

// RecoverShardSplits rebuilds active split tasks from GenericCatalog before
// DataCoord starts serving or garbage collecting views. Dropped collections are
// swept from catalog storage when isDropped reports true.
func (m *Meta) RecoverShardSplits(ctx context.Context, isDropped func(context.Context, int64) (bool, error)) error {
	if m.Catalog == nil {
		return nil
	}
	tasks, err := metastore.ListValues[*datapb.ShardSplitTaskInfo](ctx, m.Catalog, metastore.ShardSplitTaskType, nil)
	if err != nil {
		return err
	}
	actives, err := metastore.ListValues[*metastore.ShardSplitActive](ctx, m.Catalog, metastore.ShardSplitActiveType, nil)
	if err != nil {
		return err
	}

	droppedCache := make(map[int64]bool)
	checkDropped := func(collID int64) (bool, error) {
		if isDropped == nil {
			return false, nil
		}
		if dropped, ok := droppedCache[collID]; ok {
			return dropped, nil
		}
		dropped, err := isDropped(ctx, collID)
		if err != nil {
			return false, err
		}
		droppedCache[collID] = dropped
		if dropped {
			if err := m.Catalog.UpdateAtomic(ctx,
				metastore.DropCollectionShardSplitActives(collID),
				metastore.DropCollectionShardSplitTasks(collID),
			); err != nil {
				return false, err
			}
		}
		return dropped, nil
	}

	known := make(map[int64]struct{})
	activePtrs := make(map[int64]map[string]int64)
	for _, a := range actives {
		dropped, err := checkDropped(a.CollectionID)
		if err != nil {
			return err
		}
		if dropped {
			continue
		}
		known[a.CollectionID] = struct{}{}
		bySource := activePtrs[a.CollectionID]
		if bySource == nil {
			bySource = make(map[string]int64)
			activePtrs[a.CollectionID] = bySource
		}
		bySource[a.SourceVChannel] = a.TaskID
	}

	recovered := make(map[int64]map[string]*datapb.ShardSplitTaskInfo)
	matchedPtrs := make(map[int64]map[string]struct{})
	for _, t := range tasks {
		collID := t.GetCollectionId()
		dropped, err := checkDropped(collID)
		if err != nil {
			return err
		}
		if dropped {
			continue
		}
		known[collID] = struct{}{}
		if t.GetState() == datapb.ShardSplitTaskState_ShardSplitDone {
			continue
		}
		src := t.GetSourceVchannel()
		ptrTaskID, hasPtr := activePtrs[collID][src]
		if !hasPtr || ptrTaskID != t.GetTaskId() {
			return merr.WrapErrDataIntegrityMsg("active split pointer for (%d, %s) differs from task %d", collID, src, t.GetTaskId())
		}
		if recovered[collID] == nil {
			recovered[collID] = make(map[string]*datapb.ShardSplitTaskInfo)
			matchedPtrs[collID] = make(map[string]struct{})
		}
		recovered[collID][src] = proto.CloneOf(t)
		matchedPtrs[collID][src] = struct{}{}
	}
	for collID, bySource := range activePtrs {
		for src, taskID := range bySource {
			if _, ok := matchedPtrs[collID][src]; !ok {
				return merr.WrapErrDataIntegrityMsg("dangling active split pointer for (%d, %s) -> task %d", collID, src, taskID)
			}
		}
	}

	m.splitMu.Lock()
	m.activeShardSplits = recovered
	m.knownSplitCollections = known
	m.splitMu.Unlock()
	return nil
}

func (m *Meta) setInMemoryShardSplitLocked(next *datapb.ShardSplitTaskInfo) {
	collID := next.GetCollectionId()
	src := next.GetSourceVchannel()
	m.splitMu.Lock()
	defer m.splitMu.Unlock()
	if m.knownSplitCollections == nil {
		m.knownSplitCollections = make(map[int64]struct{})
	}
	m.knownSplitCollections[collID] = struct{}{}
	if next.GetState() == datapb.ShardSplitTaskState_ShardSplitDone {
		if bySource := m.activeShardSplits[collID]; bySource != nil {
			delete(bySource, src)
			if len(bySource) == 0 {
				delete(m.activeShardSplits, collID)
			}
		}
		return
	}
	if m.activeShardSplits == nil {
		m.activeShardSplits = make(map[int64]map[string]*datapb.ShardSplitTaskInfo)
	}
	if m.activeShardSplits[collID] == nil {
		m.activeShardSplits[collID] = make(map[string]*datapb.ShardSplitTaskInfo)
	}
	m.activeShardSplits[collID][src] = proto.CloneOf(next)
}

// SaveShardSplitTask persists an atomic CAS split-task creation or state
// transition via GenericCatalog, reconciling ambiguous RPC responses via direct
// task readback.
func (m *Meta) SaveShardSplitTask(ctx context.Context, old, next *datapb.ShardSplitTaskInfo) error {
	cat, err := m.requireGenericSplitCatalog()
	if err != nil {
		return err
	}
	if next == nil || next.GetSourceVchannel() == "" {
		return merr.WrapErrParameterInvalidMsg("shard split task %d missing source vchannel", next.GetTaskId())
	}
	collID := next.GetCollectionId()
	src := next.GetSourceVchannel()
	defer m.LockShardSplit(collID)()

	var actions []metastore.UpdateAction
	if old == nil {
		if cur := m.ActiveShardSplitBySource(collID, src); cur != nil {
			if proto.Equal(cur, next) {
				return nil
			}
			return merr.WrapErrServiceNotReadyMsg("shard (%d, %s) already has active split task %d", collID, src, cur.GetTaskId())
		}
		actions = append(actions, metastore.AddShardSplitTask(next))
		if next.GetState() != datapb.ShardSplitTaskState_ShardSplitDone {
			actions = append(actions, metastore.AddShardSplitActive(collID, src, next.GetTaskId()))
		}
	} else {
		if old.GetCollectionId() != collID || old.GetTaskId() != next.GetTaskId() || old.GetSourceVchannel() != src {
			return merr.WrapErrParameterInvalidMsg("shard split CAS identity mismatch for task %d", next.GetTaskId())
		}
		persisted, taskRev, err := metastore.GetShardSplitTask(ctx, cat, collID, next.GetTaskId())
		if err != nil {
			return err
		}
		if proto.Equal(persisted, next) {
			m.setInMemoryShardSplitLocked(next)
			return nil
		}
		if !proto.Equal(persisted, old) {
			return merr.WrapErrServiceNotReadyMsg("shard split task %d changed concurrently", next.GetTaskId())
		}
		activeRec, activeRev, err := metastore.GetShardSplitActive(ctx, cat, collID, src)
		if err != nil {
			return err
		}
		if activeRec.TaskID != old.GetTaskId() {
			return merr.WrapErrDataIntegrityMsg("active split pointer for (%d, %s) points to %d, want %d", collID, src, activeRec.TaskID, old.GetTaskId())
		}
		taskAct := metastore.SaveShardSplitTask(next)
		if taskRev > 0 {
			taskAct = taskAct.If(metastore.UnchangedSince(taskRev))
		}
		var activeAct metastore.UpdateAction
		if next.GetState() == datapb.ShardSplitTaskState_ShardSplitDone {
			activeAct = metastore.DropShardSplitActive(collID, src)
		} else {
			activeAct = metastore.SaveShardSplitActive(collID, src, next.GetTaskId())
		}
		if activeRev > 0 {
			activeAct = activeAct.If(metastore.UnchangedSince(activeRev))
		}
		actions = append(actions, taskAct, activeAct)
	}

	if err := cat.UpdateAtomic(ctx, actions...); err != nil {
		// Reconcile ambiguous RPC timeout where the transaction actually committed.
		persisted, _, loadErr := metastore.GetShardSplitTask(ctx, cat, collID, next.GetTaskId())
		if loadErr != nil || !proto.Equal(persisted, next) {
			return err
		}
		if next.GetState() != datapb.ShardSplitTaskState_ShardSplitDone {
			activeRec, _, activeErr := metastore.GetShardSplitActive(ctx, cat, collID, src)
			if activeErr != nil || activeRec.TaskID != next.GetTaskId() {
				return err
			}
		}
	}
	m.setInMemoryShardSplitLocked(next)
	return nil
}

// HydrateShardSplitTask reconciles in-memory split state from GenericCatalog
// when a retrying ACK callback finds the task record already persisted after an
// earlier ambiguous commit and failed readback.
func (m *Meta) HydrateShardSplitTask(ctx context.Context, collection, taskID int64) error {
	cat, err := m.requireGenericSplitCatalog()
	if err != nil {
		return err
	}
	defer m.LockShardSplit(collection)()

	persisted, _, err := metastore.GetShardSplitTask(ctx, cat, collection, taskID)
	if err != nil {
		return err
	}
	src := persisted.GetSourceVchannel()
	if persisted.GetState() == datapb.ShardSplitTaskState_ShardSplitDone {
		m.setInMemoryShardSplitLocked(persisted)
		return nil
	}
	if cur := m.ActiveShardSplitBySource(collection, src); cur != nil && cur.GetTaskId() != taskID {
		return merr.WrapErrDataIntegrityMsg(
			"shard (%d, %s) already has active split task %d when hydrating %d",
			collection, src, cur.GetTaskId(), taskID,
		)
	}
	activeRec, _, err := metastore.GetShardSplitActive(ctx, cat, collection, src)
	if err != nil {
		if errors.Is(err, merr.ErrIoKeyNotFound) {
			return merr.WrapErrDataIntegrityMsg("missing active split pointer for (%d, %s) task %d", collection, src, taskID)
		}
		return err
	}
	if activeRec.TaskID != taskID {
		return merr.WrapErrDataIntegrityMsg("active split pointer for (%d, %s) points to %d, want %d", collection, src, activeRec.TaskID, taskID)
	}
	m.setInMemoryShardSplitLocked(persisted)
	return nil
}

// CleanupDroppedShardSplit removes active pointers and task records for a
// dropped collection, skipping catalog I/O when the collection never split.
func (m *Meta) CleanupDroppedShardSplit(ctx context.Context, collection int64) error {
	if !m.HasKnownShardSplitRecords(collection) {
		return nil
	}
	defer m.LockShardSplit(collection)()
	if !m.HasKnownShardSplitRecords(collection) {
		return nil
	}
	if m.Catalog != nil {
		if err := m.Catalog.UpdateAtomic(ctx,
			metastore.DropCollectionShardSplitActives(collection),
			metastore.DropCollectionShardSplitTasks(collection),
		); err != nil {
			return err
		}
	}
	m.splitMu.Lock()
	delete(m.activeShardSplits, collection)
	delete(m.knownSplitCollections, collection)
	m.splitMu.Unlock()
	return nil
}
