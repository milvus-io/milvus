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
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strconv"
	"strings"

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

func (kc *Catalog) ListShardSplitTasks(ctx context.Context) ([]*datapb.ShardSplitTaskInfo, error) {
	var tasks []*datapb.ShardSplitTaskInfo
	err := kc.MetaKv.WalkWithPrefix(ctx, metautil.ShardSplitTaskPrefix, kc.paginationSize, func(key, value []byte) error {
		if strings.Contains(string(key), "/adopt-chunk/") {
			return nil
		}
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
	if next.GetState() == datapb.ShardSplitTaskState_ShardSplitDone {
		if err := stageSplitSeedGC(saves, seedGCRecord(next)); err != nil {
			return err
		}
	}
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
		switch next.GetState() {
		case datapb.ShardSplitTaskState_ShardSplitDone, datapb.ShardSplitTaskState_ShardSplitAborted:
			deletes = []string{activeKey}
		}
	}
	var viewKey, viewValue string
	if view != nil {
		viewKey, viewValue, err = kc.prepareDataView(ctx, view)
		if err != nil {
			return err
		}
		conditions = append(conditions, predicates.KeyNotExist(viewKey))
		saves[viewKey] = viewValue
	}
	if err = kc.MetaKv.MultiSaveAndRemove(ctx, saves, deletes, conditions...); err != nil {
		// An RPC may lose its response after the transaction commits. Only the
		// exact task root and, for adoption, the corresponding view prove success.
		got, readErr := kc.MetaKv.Load(ctx, key)
		if readErr != nil || got != string(raw) {
			return err
		}
		if view != nil {
			got, readErr = kc.MetaKv.Load(ctx, viewKey)
			if readErr != nil || got != viewValue {
				return err
			}
		}
	}
	return nil
}

func adoptionChunkPrefix(t *datapb.ShardSplitTaskInfo) string {
	return metautil.ShardSplitTaskKey(t.GetCollectionId(), t.GetTaskId()) + "/adopt-chunk/"
}

// StageAdoption writes only immutable pages. A failed or racing prepare cannot
// change any pages named by a committed root, even for the same task ID.
func (kc *Catalog) StageAdoption(ctx context.Context, t *datapb.ShardSplitTaskInfo, chunks []*datapb.ShardSplitAdoptChunk) (string, error) {
	digest := sha256.New()
	pages := make([][]byte, len(chunks))
	for i, chunk := range chunks {
		blob, err := proto.MarshalOptions{Deterministic: true}.Marshal(chunk)
		if err != nil {
			return "", err
		}
		if len(blob) > viewPageBytes {
			return "", merr.Wrapf(merr.ErrServiceResourceInsufficient, "split adoption page %d exceeds metadata budget", i)
		}
		part := sha256.Sum256(blob)
		digest.Write(part[:])
		pages[i] = blob
	}
	hash := hex.EncodeToString(digest.Sum(nil))
	prefix := adoptionChunkPrefix(t) + hash + "/"
	for i, page := range pages {
		if err := kc.MetaKv.Save(ctx, prefix+strconv.Itoa(i), string(page)); err != nil {
			return "", err
		}
	}
	return hash, nil
}

func (kc *Catalog) ReadAdoption(ctx context.Context, t *datapb.ShardSplitTaskInfo) ([]*datapb.ShardSplitAdoptChunk, error) {
	var chunks []*datapb.ShardSplitAdoptChunk
	digest := sha256.New()
	prefix := adoptionChunkPrefix(t) + t.GetAdoptManifestChecksum() + "/"
	for i := uint32(0); i < t.GetAdoptChunkCount(); i++ {
		value, err := kc.MetaKv.Load(ctx, prefix+strconv.FormatUint(uint64(i), 10))
		if err != nil {
			return nil, err
		}
		part := sha256.Sum256([]byte(value))
		digest.Write(part[:])
		chunk := &datapb.ShardSplitAdoptChunk{}
		if err := proto.Unmarshal([]byte(value), chunk); err != nil {
			return nil, err
		}
		if chunk.GetChunkIndex() != i {
			return nil, merr.WrapErrDataIntegrityMsg("wrong adoption page %d for task %d", i, t.GetTaskId())
		}
		chunks = append(chunks, chunk)
	}
	if t.GetAdoptManifestChecksum() != hex.EncodeToString(digest.Sum(nil)) {
		return nil, merr.WrapErrDataIntegrityMsg("adoption checksum mismatch for task %d", t.GetTaskId())
	}
	return chunks, nil
}

func (kc *Catalog) DropAdoption(ctx context.Context, t *datapb.ShardSplitTaskInfo) error {
	return kc.MetaKv.RemoveWithPrefix(ctx, adoptionChunkPrefix(t))
}

func patchSplitOwner(s *datapb.SegmentInfo, t *datapb.ShardSplitTaskInfo, target string, base *datapb.ShardSplitSegmentBase) (bool, error) {
	if s.GetInsertChannel() != t.GetSourceVchannel() {
		return false, nil
	}
	if s.GetCollectionID() != t.GetCollectionId() || base == nil || s.GetDataVersion() != base.GetDataVersion() || s.GetManifestPath() != base.GetManifestPath() || s.GetSplitTargetVchannel() != target {
		return false, merr.WrapErrDataIntegrityMsg("source segment %d no longer matches committed adoption %d", s.GetID(), t.GetTaskId())
	}
	s.InsertChannel = target
	s.SplitTargetVchannel = ""
	return true, nil
}

// PatchAdoptionSegment reads the canonical row, preserves every unrelated
// field and compares its exact bytes in the metadata transaction.
func (kc *Catalog) PatchAdoptionSegment(ctx context.Context, t *datapb.ShardSplitTaskInfo, id, partition int64, target string, base *datapb.ShardSplitSegmentBase) error {
	key := buildSegmentPath(t.GetCollectionId(), partition, id)
	raw, err := kc.MetaKv.Load(ctx, key)
	if errors.Is(err, merr.ErrIoKeyNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	s := &datapb.SegmentInfo{}
	if err := proto.Unmarshal([]byte(raw), s); err != nil {
		return err
	}
	applied, err := patchSplitOwner(s, t, target, base)
	if err != nil || !applied {
		return err
	}
	value, err := proto.Marshal(s)
	if err != nil {
		return err
	}
	return kc.MetaKv.MultiSaveAndRemove(ctx, map[string]string{key: string(value)}, nil, predicates.ValueEqual(key, raw))
}

func (kc *Catalog) restoreAdoption(ctx context.Context, collection int64, segments []*datapb.SegmentInfo) error {
	// Once Cleaning has rewritten all rows there is no overlay to replay.
	if !slices.ContainsFunc(segments, func(s *datapb.SegmentInfo) bool { return s.GetSplitTargetVchannel() != "" }) {
		return nil
	}
	t, err := kc.ActiveShardSplit(ctx, collection)
	if err != nil || t == nil {
		return err
	}
	switch t.GetState() {
	case datapb.ShardSplitTaskState_ShardSplitActivating, datapb.ShardSplitTaskState_ShardSplitCleaning:
	default:
		return nil
	}
	chunks, err := kc.ReadAdoption(ctx, t)
	if err != nil {
		return err
	}
	byID := make(map[int64]*datapb.SegmentInfo, len(segments))
	for _, s := range segments {
		byID[s.GetID()] = s
	}
	for _, c := range chunks {
		for target, ids := range c.GetAdoptedSegmentIds() {
			for _, id := range ids.GetValues() {
				if s := byID[id]; s != nil {
					if _, err := patchSplitOwner(s, t, target, c.GetSegmentBases()[id]); err != nil {
						return err
					}
				}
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
	return kc.DropAdoption(ctx, t)
}
