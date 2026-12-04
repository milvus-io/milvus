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
	"encoding/json"
	"path"
	"slices"
	"strconv"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const splitSeedGCPrefix = "datacoord-meta/shard-split-seed-gc"

func seedGCRecord(t *datapb.ShardSplitTaskInfo) *metastore.ShardSplitSeedGC {
	return &metastore.ShardSplitSeedGC{CollectionID: t.GetCollectionId(), TaskID: t.GetTaskId(), Source: t.GetSourceVchannel(), Targets: slices.Clone(t.GetTargetVchannels()), Fence: t.GetFenceTimeTick()}
}

func seedGCKey(r *metastore.ShardSplitSeedGC) string {
	return path.Join(splitSeedGCPrefix, strconv.FormatInt(r.CollectionID, 10), strconv.FormatInt(r.TaskID, 10))
}

func stageSplitSeedGC(saves map[string]string, r *metastore.ShardSplitSeedGC) error {
	raw, err := json.Marshal(r)
	if err != nil {
		return err
	}
	saves[seedGCKey(r)] = string(raw)
	return nil
}

func (kc *Catalog) ListShardSplitSeedGC(ctx context.Context, collection int64) ([]*metastore.ShardSplitSeedGC, error) {
	prefix := splitSeedGCPrefix
	if collection != 0 {
		prefix = path.Join(prefix, strconv.FormatInt(collection, 10))
	}
	var records []*metastore.ShardSplitSeedGC
	err := kc.MetaKv.WalkWithPrefix(ctx, prefix+"/", kc.paginationSize, func(key, value []byte) error {
		var r metastore.ShardSplitSeedGC
		if err := json.Unmarshal(value, &r); err != nil {
			return err
		}
		if r.CollectionID <= 0 || r.TaskID <= 0 || r.Source == "" || len(r.Targets) != 2 || path.Base(string(key)) != strconv.FormatInt(r.TaskID, 10) || path.Base(path.Dir(string(key))) != strconv.FormatInt(r.CollectionID, 10) {
			return merr.WrapErrDataIntegrityMsg("invalid shard split seed GC record at %s", key)
		}
		records = append(records, &r)
		return nil
	})
	return records, err
}

// Called under the collection split lock after all local Drop ACKs. Checkpoint
// each small receipt independently before removing the active task root.
func (kc *Catalog) RecordDroppedShardSplitSeeds(ctx context.Context, collection int64, active *datapb.ShardSplitTaskInfo, ticks map[string]uint64) error {
	records, err := kc.ListShardSplitSeedGC(ctx, collection)
	if err != nil {
		return err
	}
	if active != nil && !slices.ContainsFunc(records, func(r *metastore.ShardSplitSeedGC) bool { return r.TaskID == active.TaskId }) {
		records = append(records, seedGCRecord(active))
	}
	for _, r := range records {
		// The previous Drop attempt may have removed the active task root
		// before removing its pages. The receipt retains their exact identity.
		if r.Dropped && (active == nil || r.TaskID != active.TaskId) {
			if err := kc.dropSeedAdoptionPages(ctx, r); err != nil {
				return err
			}
		}
		r.Dropped = true
		if r.DropTicks == nil {
			r.DropTicks = make(map[string]uint64)
		}
		for _, ch := range append(slices.Clone(r.Targets), r.Source) {
			if tick := ticks[ch]; tick != 0 && r.DropTicks[ch] == 0 {
				r.DropTicks[ch] = tick
			}
		}
		saves := make(map[string]string)
		if err := stageSplitSeedGC(saves, r); err != nil {
			return err
		}
		if err := kc.MetaKv.MultiSave(ctx, saves); err != nil {
			return err
		}
	}
	return nil
}

func (kc *Catalog) FinishShardSplitSeedGC(ctx context.Context, r *metastore.ShardSplitSeedGC) error {
	// A scan can overtake the retry of the original Drop acknowledgement.
	if r.Dropped {
		if err := kc.dropSeedAdoptionPages(ctx, r); err != nil {
			return err
		}
	}
	raw, err := json.Marshal(r)
	if err != nil {
		return err
	}
	key := seedGCKey(r)
	return kc.MetaKv.MultiSaveAndRemove(ctx, nil, []string{key}, predicates.ValueEqual(key, string(raw)))
}

func (kc *Catalog) dropSeedAdoptionPages(ctx context.Context, r *metastore.ShardSplitSeedGC) error {
	return kc.DropAdoption(ctx, &datapb.ShardSplitTaskInfo{CollectionId: r.CollectionID, TaskId: r.TaskID})
}
