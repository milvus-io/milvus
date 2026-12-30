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
	var tasks []*datapb.ShardSplitTaskInfo
	m.activeShardSplits.Range(func(_, value any) bool {
		tasks = append(tasks, proto.CloneOf(value.(*datapb.ShardSplitTaskInfo)))
		return true
	})
	return tasks
}

func (m *Meta) HasActiveOrHistoricalShardSplit(collectionID int64) bool {
	if _, ok := m.activeShardSplits.Load(collectionID); ok {
		return true
	}
	if _, ok := m.quarantinedShardSplits.Load(collectionID); ok {
		return true
	}
	if c := m.GetCollection(collectionID); c != nil && (c.ShardModulus > 0 || len(c.ShardInfos) > 0) {
		return true
	}
	return false
}

// IncomingShardSplitTarget validates segment allocation/flush split-target
// metadata under the collection lifecycle lock.
func (m *Meta) IncomingShardSplitTarget(ctx context.Context, collectionID int64, source, target string) (string, error) {
	task, err := m.ActiveShardSplit(ctx, collectionID)
	if err != nil {
		return "", err
	}
	if task.GetSourceVchannel() == source && slices.Contains(task.GetTargetVchannels(), target) {
		switch {
		case task.GetCollectionDropping():
			return "", merr.WrapErrCollectionNotFound(collectionID)
		case task.GetState() >= datapb.ShardSplitTaskState_ShardSplitRetiringSource:
			return "", merr.WrapErrDataIntegrityMsg("late source segment after drain completion of shard split %d", task.GetTaskId())
		default:
			return target, nil
		}
	}
	c, err := m.GetCollectionOrNotFound(collectionID)
	if err != nil {
		return "", err
	}
	for i, ch := range c.VChannelNames {
		if ch != source || len(c.ShardInfos) == 0 {
			continue
		}
		switch c.ShardInfos[i].GetState() {
		case etcdpb.ShardState_ShardRetired:
			return "", merr.WrapErrDataIntegrityMsg("new segment on retired split source %s", source)
		case etcdpb.ShardState_ShardFenced:
			if task == nil || task.GetState() >= datapb.ShardSplitTaskState_ShardSplitRetiringSource {
				return "", merr.WrapErrDataIntegrityMsg("new segment on retired split source %s", source)
			}
		case etcdpb.ShardState_ShardSplitSourcePreparing:
			// Local routing publication may precede replica task installation.
			if slices.Contains(c.VChannelNames, target) {
				return "", merr.WrapErrServiceNotReadyMsg("awaiting PrepareShardSplit acknowledgement on %s", source)
			}
		}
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
	if !t.GetCollectionDropping() {
		switch op {
		case "CreatePartition", "CreateIndex", "DropIndex", "AlterIndex", "Import":
			if t.GetState() != datapb.ShardSplitTaskState_ShardSplitSwitching {
				return nil
			}
		}
	}
	return merr.WrapErrServiceNotReadyMsg("collection %d is splitting (task %d, %s): retry %s", collection, t.GetTaskId(), t.GetState(), op)
}

// BeginDroppedShardSplit preempts the split only after the ordinary Drop has
// reached its replayable WAL acknowledgement. A failed admission has no effect.
func (m *Meta) BeginDroppedShardSplit(ctx context.Context, collection int64) error {
	t, err := m.ActiveShardSplit(ctx, collection)
	if err != nil || t == nil || t.GetCollectionDropping() {
		return err
	}
	n := proto.CloneOf(t)
	n.CollectionDropping = true
	return m.SaveShardSplitTask(ctx, t, n)
}

func (m *Meta) ActiveShardSplit(ctx context.Context, collection int64) (*datapb.ShardSplitTaskInfo, error) {
	if _, quarantined := m.quarantinedShardSplits.Load(collection); quarantined {
		sc, err := m.requireSplitCatalog()
		if err != nil {
			return nil, err
		}
		persisted, err := m.reconcileActiveShardSplitLocked(ctx, sc, collection)
		if err != nil {
			return nil, err
		}
		m.quarantinedShardSplits.Delete(collection)
		if persisted == nil || persisted.GetState() == datapb.ShardSplitTaskState_ShardSplitDone {
			return nil, nil
		}
		return proto.CloneOf(persisted), nil
	}
	if value, ok := m.activeShardSplits.Load(collection); ok {
		return proto.CloneOf(value.(*datapb.ShardSplitTaskInfo)), nil
	}
	return nil, nil
}

func (m *Meta) GetShardSplitTask(ctx context.Context, collection, taskID int64) (*datapb.ShardSplitTaskInfo, error) {
	sc, ok := m.SplitCatalog()
	if !ok {
		return nil, nil
	}
	return sc.GetShardSplitTask(ctx, collection, taskID)
}

// RecoverShardSplits installs active split task roots before DataCoord starts
// serving or garbage collecting views.
func (m *Meta) RecoverShardSplits(ctx context.Context) error {
	sc, ok := m.SplitCatalog()
	if !ok {
		return nil
	}
	tasks, err := sc.ListShardSplitTasks(ctx)
	if err != nil {
		return err
	}
	for _, t := range tasks {
		if t.GetState() == datapb.ShardSplitTaskState_ShardSplitDone {
			continue
		}
		active, err := sc.ActiveShardSplit(ctx, t.GetCollectionId())
		if err != nil {
			return err
		}
		if !proto.Equal(active, t) {
			return merr.WrapErrDataIntegrityMsg("active split pointer differs from task %d", t.GetTaskId())
		}
		m.activeShardSplits.Store(t.GetCollectionId(), t)
	}
	return nil
}

func (m *Meta) ListShardSplitTasks(ctx context.Context) ([]*datapb.ShardSplitTaskInfo, error) {
	sc, ok := m.SplitCatalog()
	if !ok {
		return nil, nil
	}
	return sc.ListShardSplitTasks(ctx)
}

func (m *Meta) reconcileActiveShardSplitLocked(ctx context.Context, sc metastore.ShardSplitCatalog, collection int64) (*datapb.ShardSplitTaskInfo, error) {
	persisted, err := sc.ActiveShardSplit(ctx, collection)
	if err != nil {
		return nil, err
	}
	if persisted == nil || persisted.GetState() == datapb.ShardSplitTaskState_ShardSplitDone {
		m.activeShardSplits.Delete(collection)
		return persisted, nil
	}
	m.activeShardSplits.Store(collection, proto.CloneOf(persisted))
	return persisted, nil
}

func (m *Meta) reconcileAfterSaveErrorLocked(ctx context.Context, sc metastore.ShardSplitCatalog, collection int64) (*datapb.ShardSplitTaskInfo, error) {
	persisted, loadErr := m.reconcileActiveShardSplitLocked(ctx, sc, collection)
	if loadErr != nil {
		m.quarantinedShardSplits.Store(collection, struct{}{})
		return nil, loadErr
	}
	m.quarantinedShardSplits.Delete(collection)
	return persisted, nil
}

func (m *Meta) priorSplitTaskForTransitionLocked(ctx context.Context, sc metastore.ShardSplitCatalog, collection, taskID int64) (*datapb.ShardSplitTaskInfo, bool) {
	if val, ok := m.activeShardSplits.Load(collection); ok {
		return val.(*datapb.ShardSplitTaskInfo), true
	}
	if active, err := sc.ActiveShardSplit(ctx, collection); err == nil && active != nil {
		return active, true
	}
	if taskID != 0 {
		if existing, err := sc.GetShardSplitTask(ctx, collection, taskID); err == nil && existing != nil {
			return existing, false
		}
	}
	return nil, false
}

func (m *Meta) SaveShardSplitTask(ctx context.Context, old, next *datapb.ShardSplitTaskInfo) error {
	_, err := m.TrySaveShardSplitTask(ctx, old, next)
	return err
}

// saveSplitTaskLocked persists a CAS split-task transition, reconciling memory
// state and quarantining on ambiguous I/O.
func (m *Meta) saveSplitTaskLocked(
	ctx context.Context,
	sc metastore.ShardSplitCatalog,
	old, next *datapb.ShardSplitTaskInfo,
	alreadyApplied bool,
) (bool, error) {
	collID := next.GetCollectionId()
	if err := sc.SaveShardSplitTask(ctx, old, next); err != nil {
		persisted, loadErr := m.reconcileAfterSaveErrorLocked(ctx, sc, collID)
		if loadErr == nil && ((next.GetState() == datapb.ShardSplitTaskState_ShardSplitDone && persisted == nil) || proto.Equal(persisted, next)) {
			return !alreadyApplied, nil
		}
		return false, err
	}
	m.quarantinedShardSplits.Delete(collID)
	if next.GetState() == datapb.ShardSplitTaskState_ShardSplitDone {
		m.activeShardSplits.Delete(collID)
	} else if !proto.Equal(old, next) {
		m.activeShardSplits.Store(collID, proto.CloneOf(next))
	}
	return !alreadyApplied, nil
}

func (m *Meta) TrySaveShardSplitTask(ctx context.Context, old, next *datapb.ShardSplitTaskInfo) (bool, error) {
	sc, err := m.requireSplitCatalog()
	if err != nil {
		return false, err
	}
	collID := next.GetCollectionId()
	defer m.LockShardSplit(collID)()
	prev, hadActive := m.priorSplitTaskForTransitionLocked(ctx, sc, collID, next.GetTaskId())
	alreadyApplied := false
	if old == nil {
		alreadyApplied = prev != nil && prev.GetTaskId() == next.GetTaskId()
	} else if next.GetState() == datapb.ShardSplitTaskState_ShardSplitDone {
		alreadyApplied = !hadActive || prev.GetTaskId() != next.GetTaskId() || prev.GetState() == datapb.ShardSplitTaskState_ShardSplitDone
	} else {
		alreadyApplied = proto.Equal(prev, next) || (prev != nil && prev.GetTaskId() == next.GetTaskId() && prev.GetState() == next.GetState() && old.GetState() != next.GetState())
	}
	return m.saveSplitTaskLocked(ctx, sc, old, next, alreadyApplied)
}

// TryDropUnbroadcastShardSplit removes a local Preparing task that was never
// broadcast to the WAL (e.g., after primary demotion or superseded by a new
// primary's committed PrepareShardSplit).
func (m *Meta) TryDropUnbroadcastShardSplit(ctx context.Context, t *datapb.ShardSplitTaskInfo) (bool, error) {
	if t == nil || t.GetState() != datapb.ShardSplitTaskState_ShardSplitPreparing {
		return false, nil
	}
	sc, err := m.requireSplitCatalog()
	if err != nil {
		return false, err
	}
	collID := t.GetCollectionId()
	defer m.LockShardSplit(collID)()
	prev, hadActive := m.priorSplitTaskForTransitionLocked(ctx, sc, collID, t.GetTaskId())
	existed := hadActive && prev != nil && prev.GetTaskId() == t.GetTaskId()
	if err := sc.DropShardSplitTask(ctx, t); err != nil {
		_, _ = m.reconcileAfterSaveErrorLocked(ctx, sc, collID)
		return false, err
	}
	m.activeShardSplits.Delete(collID)
	m.quarantinedShardSplits.Delete(collID)
	return existed, nil
}

// CompleteDroppedShardSplit removes the active split task after DropCollection
// has finished acknowledging on the WAL, returning the dropped active task ID
// (or 0 if no active task existed).
func (m *Meta) CompleteDroppedShardSplit(ctx context.Context, collection int64) (int64, error) {
	sc, ok := m.SplitCatalog()
	if !ok {
		m.activeShardSplits.Delete(collection)
		return 0, nil
	}
	defer m.LockShardSplit(collection)()
	t, err := sc.ActiveShardSplit(ctx, collection)
	if err != nil {
		return 0, err
	}
	var droppedTaskID int64
	if t != nil {
		droppedTaskID = t.GetTaskId()
		if err := sc.DropShardSplitTask(ctx, t); err != nil {
			return 0, err
		}
	}
	if err := sc.DropCollectionShardSplitTasks(ctx, collection); err != nil {
		return 0, err
	}
	m.activeShardSplits.Delete(collection)
	m.quarantinedShardSplits.Delete(collection)
	return droppedTaskID, nil
}
