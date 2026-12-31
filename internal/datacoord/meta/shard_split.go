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
	"context"
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/util/lock"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func (m *Meta) SplitCatalog() (metastore.ShardSplitCatalog, bool) {
	sc, ok := m.Catalog.(metastore.ShardSplitCatalog)
	return sc, ok
}

func (m *Meta) requireSplitCatalog() (metastore.ShardSplitCatalog, error) {
	sc, ok := m.SplitCatalog()
	if !ok {
		return nil, merr.Wrap(merr.ErrServiceUnimplemented, "datacoord catalog does not support shard split")
	}
	return sc, nil
}

func (m *Meta) LockShardSplit(collection int64) func() {
	m.splitLocksOnce.Do(func() { m.splitLocks = lock.NewKeyLock[int64]() })
	m.splitLocks.Lock(collection)
	return func() { m.splitLocks.Unlock(collection) }
}

// ActiveShardSplits returns the published roots rebuilt by RecoverShardSplits.
func (m *Meta) ActiveShardSplits() []*datapb.ShardSplitTaskInfo {
	m.splitMu.RLock()
	defer m.splitMu.RUnlock()
	tasks := make([]*datapb.ShardSplitTaskInfo, 0, len(m.activeShardSplits))
	for _, t := range m.activeShardSplits {
		tasks = append(tasks, proto.CloneOf(t))
	}
	return tasks
}

// ActionableShardSplits returns clones of active split tasks that match match
// without cloning parked tasks.
func (m *Meta) ActionableShardSplits(match func(*datapb.ShardSplitTaskInfo) bool) []*datapb.ShardSplitTaskInfo {
	m.splitMu.RLock()
	defer m.splitMu.RUnlock()
	if len(m.activeShardSplits) == 0 {
		return nil
	}
	var tasks []*datapb.ShardSplitTaskInfo
	for _, t := range m.activeShardSplits {
		if match(t) {
			tasks = append(tasks, proto.CloneOf(t))
		}
	}
	return tasks
}

// IsShardSplitSource reports whether (collectionID, vchannel) is the source
// shard of an active or quarantined shard split.
func (m *Meta) IsShardSplitSource(collectionID int64, vchannel string) bool {
	m.splitMu.RLock()
	defer m.splitMu.RUnlock()
	if _, quarantined := m.quarantinedShardSplits[collectionID]; quarantined {
		return true
	}
	t := m.activeShardSplits[collectionID]
	return t != nil && t.GetSourceVchannel() == vchannel
}

// QuarantinedShardSplits returns collection IDs whose in-memory split state
// requires catalog reconciliation after an ambiguous persistence error.
func (m *Meta) QuarantinedShardSplits() []int64 {
	m.splitMu.RLock()
	defer m.splitMu.RUnlock()
	if len(m.quarantinedShardSplits) == 0 {
		return nil
	}
	colls := make([]int64, 0, len(m.quarantinedShardSplits))
	for collID := range m.quarantinedShardSplits {
		colls = append(colls, collID)
	}
	return colls
}

func (m *Meta) HasActiveOrHistoricalShardSplit(collectionID int64) bool {
	m.splitMu.RLock()
	_, active := m.activeShardSplits[collectionID]
	_, quarantined := m.quarantinedShardSplits[collectionID]
	m.splitMu.RUnlock()
	if active || quarantined {
		return true
	}
	if c := m.GetCollection(collectionID); c != nil && c.ShardModulus > 0 {
		return true
	}
	return false
}

// IncomingShardSplitTarget validates segment allocation/flush split-target
// metadata while the caller holds LockShardSplit(collectionID).
func (m *Meta) IncomingShardSplitTarget(ctx context.Context, collectionID int64, source, target string) (string, error) {
	c, err := m.GetCollectionOrNotFound(collectionID)
	if err != nil {
		return "", err
	}
	if !c.IsCreated() {
		return "", merr.WrapErrCollectionNotFound(collectionID)
	}
	task, err := m.activeShardSplitLocked(ctx, collectionID)
	if err != nil {
		return "", err
	}
	if task.GetSourceVchannel() == source && slices.Contains(task.GetTargetVchannels(), target) {
		if task.GetState() >= datapb.ShardSplitTaskState_ShardSplitRetiringSource {
			return "", merr.WrapErrDataIntegrityMsg("late source segment after drain completion of shard split %d", task.GetTaskId())
		}
		return target, nil
	}
	for i, ch := range c.VChannelNames {
		if ch != source {
			continue
		}
		var state etcdpb.ShardState
		if i < len(c.ShardInfos) {
			state = c.ShardInfos[i].GetState()
		}
		switch state {
		case etcdpb.ShardState_ShardRetired:
			return "", merr.WrapErrDataIntegrityMsg("new segment on retired split source %s", source)
		case etcdpb.ShardState_ShardFenced:
			if task == nil || task.GetState() >= datapb.ShardSplitTaskState_ShardSplitRetiringSource {
				return "", merr.WrapErrDataIntegrityMsg("new segment on retired split source %s", source)
			}
		case etcdpb.ShardState_ShardSplitSourcePreparing:
			// Local routing publication may precede replica task installation.
			if target != "" && slices.Contains(c.VChannelNames, target) {
				return "", merr.WrapErrServiceNotReadyMsg("awaiting PrepareShardSplit acknowledgement on %s", source)
			}
		case etcdpb.ShardState_ShardNormal:
			if target != "" {
				return "", merr.WrapErrServiceNotReadyMsg("awaiting PrepareShardSplit acknowledgement on %s", source)
			}
		}
	}
	if target != "" {
		return "", merr.WrapErrDataIntegrityMsg("unexpected split target %s for source %s", target, source)
	}
	return "", nil
}

func (m *Meta) CheckShardSplitOperation(ctx context.Context, collection int64, op string) error {
	t, err := m.ActiveShardSplit(ctx, collection)
	if err != nil || t == nil {
		return err
	}
	if op == "DropCollection" {
		return nil
	}
	if c := m.GetCollection(collection); c != nil && c.IsCreated() {
		switch op {
		case "CreatePartition", "CreateIndex", "DropIndex", "AlterIndex":
			if t.GetState() != datapb.ShardSplitTaskState_ShardSplitSwitching {
				return nil
			}
		}
	}
	return merr.WrapErrServiceNotReadyMsg("collection %d is splitting (task %d, %s): retry %s", collection, t.GetTaskId(), t.GetState(), op)
}

func (m *Meta) ActiveShardSplit(ctx context.Context, collection int64) (*datapb.ShardSplitTaskInfo, error) {
	m.splitMu.RLock()
	_, quarantined := m.quarantinedShardSplits[collection]
	if !quarantined {
		t := m.activeShardSplits[collection]
		m.splitMu.RUnlock()
		return proto.CloneOf(t), nil
	}
	m.splitMu.RUnlock()

	defer m.LockShardSplit(collection)()
	return m.activeShardSplitLocked(ctx, collection)
}

// activeShardSplitLocked returns the active split task for collection while
// the caller already holds LockShardSplit(collection).
func (m *Meta) activeShardSplitLocked(ctx context.Context, collection int64) (*datapb.ShardSplitTaskInfo, error) {
	m.splitMu.RLock()
	_, quarantined := m.quarantinedShardSplits[collection]
	if !quarantined {
		t := m.activeShardSplits[collection]
		m.splitMu.RUnlock()
		return proto.CloneOf(t), nil
	}
	m.splitMu.RUnlock()

	sc, err := m.requireSplitCatalog()
	if err != nil {
		return nil, err
	}
	persisted, err := m.reconcileActiveShardSplitLocked(ctx, sc, collection)
	if err != nil {
		return nil, err
	}
	if persisted == nil || persisted.GetState() == datapb.ShardSplitTaskState_ShardSplitDone {
		return nil, nil
	}
	return proto.CloneOf(persisted), nil
}

func (m *Meta) GetShardSplitTask(ctx context.Context, collection, taskID int64) (*datapb.ShardSplitTaskInfo, error) {
	sc, ok := m.SplitCatalog()
	if !ok {
		return nil, nil
	}
	return sc.GetShardSplitTask(ctx, collection, taskID)
}

// RecoverShardSplits installs active split task roots before DataCoord starts
// serving or garbage collecting views. When isDropped is provided, any task
// records belonging to dropped collections are swept from catalog storage.
func (m *Meta) RecoverShardSplits(ctx context.Context, isDropped func(context.Context, int64) (bool, error)) error {
	sc, ok := m.SplitCatalog()
	if !ok {
		return nil
	}
	tasks, err := sc.ListShardSplitTasks(ctx)
	if err != nil {
		return err
	}
	droppedCache := make(map[int64]bool)
	recovered := make(map[int64]*datapb.ShardSplitTaskInfo)
	for _, t := range tasks {
		collID := t.GetCollectionId()
		if isDropped != nil {
			dropped, checked := droppedCache[collID]
			if !checked {
				var checkErr error
				dropped, checkErr = isDropped(ctx, collID)
				if checkErr != nil {
					return checkErr
				}
				droppedCache[collID] = dropped
				if dropped {
					if err := sc.DropCollectionShardSplitTasks(ctx, collID); err != nil {
						return err
					}
				}
			}
			if dropped {
				continue
			}
		}
		if t.GetState() == datapb.ShardSplitTaskState_ShardSplitDone {
			continue
		}
		active, err := sc.ActiveShardSplit(ctx, collID)
		if err != nil {
			return err
		}
		if !proto.Equal(active, t) {
			return merr.WrapErrDataIntegrityMsg("active split pointer differs from task %d", t.GetTaskId())
		}
		recovered[collID] = t
	}
	m.splitMu.Lock()
	m.activeShardSplits = recovered
	m.quarantinedShardSplits = nil
	m.splitMu.Unlock()
	return nil
}

func (m *Meta) reconcileActiveShardSplitLocked(ctx context.Context, sc metastore.ShardSplitCatalog, collection int64) (*datapb.ShardSplitTaskInfo, error) {
	persisted, err := sc.ActiveShardSplit(ctx, collection)
	if err != nil {
		return nil, err
	}
	m.splitMu.Lock()
	if persisted == nil || persisted.GetState() == datapb.ShardSplitTaskState_ShardSplitDone {
		delete(m.activeShardSplits, collection)
	} else {
		if m.activeShardSplits == nil {
			m.activeShardSplits = make(map[int64]*datapb.ShardSplitTaskInfo)
		}
		m.activeShardSplits[collection] = proto.CloneOf(persisted)
	}
	delete(m.quarantinedShardSplits, collection)
	m.splitMu.Unlock()
	return persisted, nil
}

func (m *Meta) reconcileAfterSaveErrorLocked(ctx context.Context, sc metastore.ShardSplitCatalog, collection int64) (*datapb.ShardSplitTaskInfo, error) {
	persisted, loadErr := m.reconcileActiveShardSplitLocked(ctx, sc, collection)
	if loadErr != nil {
		m.splitMu.Lock()
		if m.quarantinedShardSplits == nil {
			m.quarantinedShardSplits = make(map[int64]struct{})
		}
		m.quarantinedShardSplits[collection] = struct{}{}
		m.splitMu.Unlock()
		return nil, loadErr
	}
	return persisted, nil
}

// SaveShardSplitTask persists a CAS split-task transition, reconciling memory
// state and quarantining on ambiguous I/O.
func (m *Meta) SaveShardSplitTask(ctx context.Context, old, next *datapb.ShardSplitTaskInfo) error {
	sc, err := m.requireSplitCatalog()
	if err != nil {
		return err
	}
	collID := next.GetCollectionId()
	defer m.LockShardSplit(collID)()
	if old == nil {
		m.splitMu.RLock()
		cur := m.activeShardSplits[collID]
		m.splitMu.RUnlock()
		if cur != nil && cur.GetTaskId() != next.GetTaskId() {
			return merr.WrapErrServiceNotReadyMsg("collection %d already has active shard split task %d", collID, cur.GetTaskId())
		}
	}
	if err := sc.SaveShardSplitTask(ctx, old, next); err != nil {
		persisted, loadErr := m.reconcileAfterSaveErrorLocked(ctx, sc, collID)
		if loadErr == nil && ((next.GetState() == datapb.ShardSplitTaskState_ShardSplitDone && persisted == nil) || proto.Equal(persisted, next)) {
			return nil
		}
		return err
	}
	m.splitMu.Lock()
	delete(m.quarantinedShardSplits, collID)
	if next.GetState() == datapb.ShardSplitTaskState_ShardSplitDone {
		delete(m.activeShardSplits, collID)
	} else {
		if m.activeShardSplits == nil {
			m.activeShardSplits = make(map[int64]*datapb.ShardSplitTaskInfo)
		}
		m.activeShardSplits[collID] = proto.CloneOf(next)
	}
	m.splitMu.Unlock()
	return nil
}

// DropUnbroadcastShardSplit removes a local Preparing task that was never
// broadcast to the WAL (e.g., after primary demotion or superseded by a new
// primary's committed PrepareShardSplit).
func (m *Meta) DropUnbroadcastShardSplit(ctx context.Context, t *datapb.ShardSplitTaskInfo) error {
	if t == nil || t.GetState() != datapb.ShardSplitTaskState_ShardSplitPreparing {
		return nil
	}
	sc, err := m.requireSplitCatalog()
	if err != nil {
		return err
	}
	collID := t.GetCollectionId()
	defer m.LockShardSplit(collID)()
	if err := sc.DropShardSplitTask(ctx, t); err != nil {
		_, _ = m.reconcileAfterSaveErrorLocked(ctx, sc, collID)
		return err
	}
	m.splitMu.Lock()
	delete(m.activeShardSplits, collID)
	delete(m.quarantinedShardSplits, collID)
	m.splitMu.Unlock()
	return nil
}

// CleanupDroppedShardSplit removes the active split task and historical
// records after a collection is confirmed dropping or dropped.
func (m *Meta) CleanupDroppedShardSplit(ctx context.Context, collection int64) error {
	sc, ok := m.SplitCatalog()
	if !ok {
		m.splitMu.Lock()
		delete(m.activeShardSplits, collection)
		delete(m.quarantinedShardSplits, collection)
		m.splitMu.Unlock()
		return nil
	}
	defer m.LockShardSplit(collection)()
	if err := sc.DropCollectionShardSplitTasks(ctx, collection); err != nil {
		return err
	}
	m.splitMu.Lock()
	delete(m.activeShardSplits, collection)
	delete(m.quarantinedShardSplits, collection)
	m.splitMu.Unlock()
	return nil
}
