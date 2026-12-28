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

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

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
// metadata under the collection lifecycle lock. Residual <= T_switch segments
// on source S may continue flushing through Draining until RetiringSource.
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
		case "CreatePartition", "CreateIndex", "DropIndex", "AlterIndex":
			if t.GetState() != datapb.ShardSplitTaskState_ShardSplitSwitching {
				return nil
			}
		case "Import":
			if t.GetState() < datapb.ShardSplitTaskState_ShardSplitSwitching || t.GetState() >= datapb.ShardSplitTaskState_ShardSplitDraining {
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
