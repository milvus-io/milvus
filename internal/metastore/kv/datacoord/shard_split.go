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

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

func splitActiveKey(collection int64) string {
	return "datacoord-meta/shard-split-active/" + strconv.FormatInt(collection, 10)
}

func (kc *Catalog) ActiveShardSplit(ctx context.Context, collection int64) (*datapb.ShardSplitTaskInfo, error) {
	value, err := kc.MetaKv.Load(ctx, splitActiveKey(collection))
	if errors.Is(err, merr.ErrIoKeyNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	taskID, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return nil, merr.WrapErrDataIntegrityMsg("invalid active shard split for collection %d", collection)
	}
	raw, err := kc.MetaKv.Load(ctx, metautil.ShardSplitTaskKey(collection, taskID))
	if err != nil {
		return nil, err
	}
	task := &datapb.ShardSplitTaskInfo{}
	if err := proto.Unmarshal([]byte(raw), task); err != nil {
		return nil, err
	}
	return task, nil
}

func (kc *Catalog) GetShardSplitTask(ctx context.Context, collection, taskID int64) (*datapb.ShardSplitTaskInfo, error) {
	raw, err := kc.MetaKv.Load(ctx, metautil.ShardSplitTaskKey(collection, taskID))
	if errors.Is(err, merr.ErrIoKeyNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	task := &datapb.ShardSplitTaskInfo{}
	if err := proto.Unmarshal([]byte(raw), task); err != nil {
		return nil, err
	}
	return task, nil
}

func (kc *Catalog) ListShardSplitTasks(ctx context.Context) ([]*datapb.ShardSplitTaskInfo, error) {
	var tasks []*datapb.ShardSplitTaskInfo
	err := kc.MetaKv.WalkWithPrefix(ctx, metautil.ShardSplitTaskPrefix, kc.paginationSize, func(_, value []byte) error {
		task := &datapb.ShardSplitTaskInfo{}
		if err := proto.Unmarshal(value, task); err != nil {
			return err
		}
		tasks = append(tasks, task)
		return nil
	})
	return tasks, err
}

func (kc *Catalog) SaveShardSplitTask(ctx context.Context, previous, next *datapb.ShardSplitTaskInfo, view *viewpb.DataViewOfCollection) error {
	key := metautil.ShardSplitTaskKey(next.GetCollectionId(), next.GetTaskId())
	activeKey := splitActiveKey(next.GetCollectionId())
	id := strconv.FormatInt(next.GetTaskId(), 10)
	marshal := proto.MarshalOptions{Deterministic: true}
	raw, err := marshal.Marshal(next)
	if err != nil {
		return err
	}
	saves := map[string]string{key: string(raw)}
	var deletes []string
	var conditions []predicates.Predicate
	if previous == nil {
		conditions = []predicates.Predicate{predicates.KeyNotExist(key), predicates.KeyNotExist(activeKey)}
		saves[activeKey] = id
	} else {
		prior, err := marshal.Marshal(previous)
		if err != nil {
			return err
		}
		conditions = []predicates.Predicate{predicates.ValueEqual(key, string(prior)), predicates.ValueEqual(activeKey, id)}
		if next.GetState() == datapb.ShardSplitTaskState_ShardSplitDone {
			deletes = []string{activeKey}
		}
	}
	var viewKey, viewValue, viewChunkPrefix string
	if view != nil {
		viewKey, viewValue, viewChunkPrefix, err = kc.prepareDataView(ctx, view)
		if err != nil {
			return err
		}
		conditions = append(conditions, predicates.KeyNotExist(viewKey))
		saves[viewKey] = viewValue
	}
	if err = kc.MetaKv.MultiSaveAndRemove(ctx, saves, deletes, conditions...); err != nil {
		// An RPC may lose its response after the transaction commits. Only the
		// exact task root and, when paired, the corresponding view prove success.
		got, readErr := kc.MetaKv.Load(ctx, key)
		if readErr != nil || got != string(raw) {
			kc.cleanupOrphanViewChunks(ctx, viewKey, viewValue, viewChunkPrefix)
			return err
		}
		if view != nil {
			got, readErr = kc.MetaKv.Load(ctx, viewKey)
			if readErr != nil || got != viewValue {
				kc.cleanupOrphanViewChunks(ctx, viewKey, viewValue, viewChunkPrefix)
				return err
			}
		}
	}
	return nil
}

// DropShardSplitTask forgets a task only after collection drop has won
// admission. A concurrent new task can never lose its active pointer here.
func (kc *Catalog) DropShardSplitTask(ctx context.Context, t *datapb.ShardSplitTaskInfo) error {
	key := metautil.ShardSplitTaskKey(t.GetCollectionId(), t.GetTaskId())
	raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(t)
	if err != nil {
		return err
	}
	active := splitActiveKey(t.GetCollectionId())
	err = kc.MetaKv.MultiSaveAndRemove(ctx, nil, []string{key, active}, predicates.ValueEqual(key, string(raw)), predicates.ValueEqual(active, strconv.FormatInt(t.GetTaskId(), 10)))
	if err != nil {
		if _, loadErr := kc.MetaKv.Load(ctx, key); !errors.Is(loadErr, merr.ErrIoKeyNotFound) {
			return err
		}
	}
	return nil
}

// DropCollectionShardSplitTasks removes all terminal and historical split task
// records under the collection prefix after DropCollection has finished.
func (kc *Catalog) DropCollectionShardSplitTasks(ctx context.Context, collection int64) error {
	prefix := metautil.ShardSplitTaskPrefix + strconv.FormatInt(collection, 10) + "/"
	return kc.MetaKv.RemoveWithPrefix(ctx, prefix)
}
