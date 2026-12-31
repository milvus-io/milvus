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
	"strings"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

func splitActiveKey(collection int64, sourceVChannel string) string {
	return metautil.ShardSplitActiveKey(collection, sourceVChannel)
}

func (kc *Catalog) ActiveShardSplit(ctx context.Context, collection int64) (*datapb.ShardSplitTaskInfo, error) {
	keys, values, err := kc.MetaKv.LoadWithPrefix(ctx, metautil.ShardSplitActiveCollectionPrefix(collection))
	if err != nil {
		return nil, err
	}
	if len(values) == 0 {
		return nil, nil
	}
	if len(values) > 1 {
		return nil, merr.WrapErrDataIntegrityMsg("multiple active shard splits (%d) for collection %d", len(values), collection)
	}
	taskID, err := strconv.ParseInt(values[0], 10, 64)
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
	if expectedKey := splitActiveKey(collection, task.GetSourceVchannel()); keys[0] != expectedKey && !strings.HasSuffix(keys[0], "/"+expectedKey) {
		return nil, merr.WrapErrDataIntegrityMsg("active shard split key %q does not match task source %q", keys[0], task.GetSourceVchannel())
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

func (kc *Catalog) SaveShardSplitTask(ctx context.Context, previous, next *datapb.ShardSplitTaskInfo) error {
	if next.GetSourceVchannel() == "" {
		return merr.WrapErrParameterInvalidMsg("shard split task %d missing source vchannel", next.GetTaskId())
	}
	key := metautil.ShardSplitTaskKey(next.GetCollectionId(), next.GetTaskId())
	activeKey := splitActiveKey(next.GetCollectionId(), next.GetSourceVchannel())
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
	if err = kc.MetaKv.MultiSaveAndRemove(ctx, saves, deletes, conditions...); err != nil {
		// An RPC may lose its response after the transaction commits. Only the
		// exact task root proves success.
		got, readErr := kc.MetaKv.Load(ctx, key)
		if readErr != nil || got != string(raw) {
			return err
		}
	}
	return nil
}

// DropShardSplitTask forgets a task only after collection drop has won
// admission or an unbroadcast Preparing task is cleaned up.
func (kc *Catalog) DropShardSplitTask(ctx context.Context, t *datapb.ShardSplitTaskInfo) error {
	key := metautil.ShardSplitTaskKey(t.GetCollectionId(), t.GetTaskId())
	raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(t)
	if err != nil {
		return err
	}
	active := splitActiveKey(t.GetCollectionId(), t.GetSourceVchannel())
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
	if err := kc.MetaKv.RemoveWithPrefix(ctx, metautil.ShardSplitActiveCollectionPrefix(collection)); err != nil {
		return err
	}
	prefix := metautil.ShardSplitTaskPrefix + strconv.FormatInt(collection, 10) + "/"
	return kc.MetaKv.RemoveWithPrefix(ctx, prefix)
}
