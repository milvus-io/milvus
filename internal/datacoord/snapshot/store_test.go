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

package snapshot

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metastore"
	kvdatacoord "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	snapshotio "github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
	"github.com/milvus-io/milvus/pkg/v3/storagev2"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// The catalog DataCoord builds must keep the MetaKV payload capability;
// without it the store silently falls back to object storage.
var _ snapshotPayloadCatalog = (*kvdatacoord.Catalog)(nil)

type memSnapshotCatalog struct {
	metastore.GenericCatalog
	mu               sync.Mutex
	infos            map[string]*datapb.SnapshotInfo
	payloads         map[string][]byte
	saveErrOnce      error
	saveCommit       bool // simulate ambiguous error where backend actually committed
	onSavePayload    func()
	dropErrOnce      error
	dropCommit       bool // simulate ambiguous delete error where backend actually deleted
	walkErrOnce      error
	loadErrRemaining int
	loadPayloadCnt   int
	saveSnapshotCnt  int
	onLoadPayload    func(ctx context.Context) error
	onWalkItem       func(ctx context.Context, idx int) error
	onSaveCAS        func(ctx context.Context, expected, updated *datapb.SnapshotInfo) error
	walkCount        int
	walkCursors      []string
}

func newMemSnapshotCatalog() *memSnapshotCatalog {
	return &memSnapshotCatalog{
		infos:    make(map[string]*datapb.SnapshotInfo),
		payloads: make(map[string][]byte),
	}
}

func memKey(collectionID, snapshotID int64) string {
	return fmt.Sprintf("%d/%d", collectionID, snapshotID)
}

func (c *memSnapshotCatalog) Update(ctx context.Context, actions ...metastore.UpdateAction) error {
	for _, action := range actions {
		info := action.Entry.(*datapb.SnapshotInfo)
		if action.Type == metastore.ActionDelete {
			if err := c.DropSnapshot(ctx, info.GetCollectionId(), info.GetId()); err != nil {
				return err
			}
			continue
		}
		if err := c.SaveSnapshot(ctx, info); err != nil {
			return err
		}
	}
	return nil
}

func (c *memSnapshotCatalog) List(ctx context.Context, _ *metastore.ModelType, _ []string, _ metastore.ListOptions) (metastore.ListResult, error) {
	infos, err := c.ListSnapshots(ctx)
	if err != nil {
		return metastore.ListResult{}, err
	}
	res := metastore.ListResult{Values: make([]any, 0, len(infos))}
	for _, info := range infos {
		res.Values = append(res.Values, info)
	}
	return res, nil
}

func (c *memSnapshotCatalog) SaveSnapshot(_ context.Context, snapshot *datapb.SnapshotInfo) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.saveSnapshotCnt++
	c.infos[memKey(snapshot.GetCollectionId(), snapshot.GetId())] = proto.Clone(snapshot).(*datapb.SnapshotInfo)
	return nil
}

func (c *memSnapshotCatalog) SaveSnapshotIfNotExists(ctx context.Context, snapshot *datapb.SnapshotInfo) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.saveSnapshotCnt++
	key := memKey(snapshot.GetCollectionId(), snapshot.GetId())
	if _, exists := c.infos[key]; exists {
		return errors.Mark(merr.WrapErrIoFailedReason("key already exists"), predicates.ErrNotMet)
	}
	c.infos[key] = proto.Clone(snapshot).(*datapb.SnapshotInfo)
	return nil
}

func (c *memSnapshotCatalog) DropSnapshot(_ context.Context, collectionID, snapshotID int64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.infos, memKey(collectionID, snapshotID))
	return nil
}

func (c *memSnapshotCatalog) DropSnapshotCAS(ctx context.Context, expected *datapb.SnapshotInfo) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	key := memKey(expected.GetCollectionId(), expected.GetId())
	current, ok := c.infos[key]
	if !ok || !proto.Equal(current, expected) {
		return errors.Mark(merr.WrapErrIoFailedReason("snapshot CAS mismatch"), predicates.ErrNotMet)
	}
	delete(c.infos, key)
	return nil
}

func (c *memSnapshotCatalog) ListSnapshots(_ context.Context) ([]*datapb.SnapshotInfo, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]*datapb.SnapshotInfo, 0, len(c.infos))
	for _, info := range c.infos {
		out = append(out, proto.Clone(info).(*datapb.SnapshotInfo))
	}
	return out, nil
}

func (c *memSnapshotCatalog) LoadSnapshot(ctx context.Context, collectionID, snapshotID int64) (*datapb.SnapshotInfo, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.loadErrRemaining > 0 {
		c.loadErrRemaining--
		return nil, false, errors.New("tikv read unavailable")
	}
	info, ok := c.infos[memKey(collectionID, snapshotID)]
	if !ok {
		return nil, false, nil
	}
	return proto.Clone(info).(*datapb.SnapshotInfo), true, nil
}

func (c *memSnapshotCatalog) SaveSnapshotWithPayload(ctx context.Context, snapshot *datapb.SnapshotInfo, payload []byte) error {
	c.mu.Lock()
	hook := c.onSavePayload
	c.onSavePayload = nil
	c.mu.Unlock()
	if hook != nil {
		hook()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	key := memKey(snapshot.GetCollectionId(), snapshot.GetId())
	if c.saveErrOnce != nil {
		err := c.saveErrOnce
		c.saveErrOnce = nil
		if c.saveCommit {
			c.infos[key] = proto.Clone(snapshot).(*datapb.SnapshotInfo)
			c.payloads[key] = append([]byte(nil), payload...)
		}
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, exists := c.infos[key]; exists {
		return errors.Mark(merr.WrapErrIoFailedReason("key already exists"), predicates.ErrNotMet)
	}
	c.infos[key] = proto.Clone(snapshot).(*datapb.SnapshotInfo)
	c.payloads[key] = append([]byte(nil), payload...)
	return nil
}

func (c *memSnapshotCatalog) SaveSnapshotCAS(ctx context.Context, expected, updated *datapb.SnapshotInfo) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	hook := c.onSaveCAS
	c.mu.Unlock()
	if hook != nil {
		if err := hook(ctx, expected, updated); err != nil {
			return err
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	key := memKey(updated.GetCollectionId(), updated.GetId())
	cur, ok := c.infos[key]
	if !ok || !proto.Equal(cur, expected) {
		return errors.Mark(merr.WrapErrIoFailedReason("failed to execute transaction"), predicates.ErrNotMet)
	}
	c.saveSnapshotCnt++
	c.infos[key] = proto.Clone(updated).(*datapb.SnapshotInfo)
	return nil
}

func (c *memSnapshotCatalog) LoadSnapshotPayload(ctx context.Context, collectionID, snapshotID int64) ([]byte, bool, error) {
	c.mu.Lock()
	hook := c.onLoadPayload
	c.loadPayloadCnt++
	c.mu.Unlock()
	if hook != nil {
		if err := hook(ctx); err != nil {
			return nil, false, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	p, ok := c.payloads[memKey(collectionID, snapshotID)]
	if !ok {
		return nil, false, nil
	}
	return append([]byte(nil), p...), true, nil
}

func (c *memSnapshotCatalog) SnapshotPayloadKeyBytes(collectionID, snapshotID int64) int {
	return 3 * len(memKey(collectionID, snapshotID))
}

func (c *memSnapshotCatalog) WalkSnapshotPayloads(ctx context.Context, after string, fn func(collectionID, snapshotID int64, value []byte) error) (string, error) {
	if err := ctx.Err(); err != nil {
		return after, err
	}
	c.mu.Lock()
	c.walkCount++
	c.walkCursors = append(c.walkCursors, after)
	if c.walkErrOnce != nil {
		err := c.walkErrOnce
		c.walkErrOnce = nil
		c.mu.Unlock()
		return after, err
	}
	keys := make([]string, 0, len(c.payloads))
	values := make(map[string][]byte)
	for k, v := range c.payloads {
		if k > after {
			keys = append(keys, k)
			values[k] = slices.Clone(v)
		}
	}
	onWalkItem := c.onWalkItem
	c.mu.Unlock()
	slices.Sort(keys)
	for i, key := range keys {
		if onWalkItem != nil {
			if err := onWalkItem(ctx, i); err != nil {
				return after, err
			}
		}
		var cid, sid int64
		_, _ = fmt.Sscanf(key, "%d/%d", &cid, &sid)
		if err := fn(cid, sid, values[key]); err != nil {
			return after, err
		}
		after = key
	}
	return after, nil
}

func (c *memSnapshotCatalog) DropSnapshotWithPayloadCAS(_ context.Context, expected *datapb.SnapshotInfo) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	key := memKey(expected.GetCollectionId(), expected.GetId())
	cur, ok := c.infos[key]
	if !ok || !proto.Equal(cur, expected) {
		return merr.WrapErrIoFailedReason("failed to execute transaction")
	}
	if c.dropErrOnce != nil {
		err := c.dropErrOnce
		c.dropErrOnce = nil
		if c.dropCommit {
			delete(c.infos, key)
			delete(c.payloads, key)
		}
		return err
	}
	delete(c.infos, key)
	delete(c.payloads, key)
	return nil
}

func (c *memSnapshotCatalog) DropSnapshotPayload(_ context.Context, collectionID, snapshotID int64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.payloads, memKey(collectionID, snapshotID))
	return nil
}

func newTestSmallSnapshotData(collectionID, snapshotID int64, name string) *snapshotstorage.SnapshotData {
	return &snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{
			Id:           snapshotID,
			CollectionId: collectionID,
			Name:         name,
			Description:  "small",
		},
		Collection: &datapb.CollectionDescription{
			NumShards: 1,
		},
		Segments: []*datapb.SegmentDescription{
			{
				SegmentId:      1000 + snapshotID,
				PartitionId:    1,
				NumOfRows:      10,
				StorageVersion: storage.StorageV2,
			},
		},
	}
}

func TestHybridSnapshotStore_SaveLoadDropZeroS3(t *testing.T) {
	paramtable.Init()
	oldEnable := paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("true")
	defer paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(oldEnable)
	oldMax := paramtable.Get().DataCoordCfg.SnapshotSmallSnapshotMaxBytes.SwapTempValue("524288")
	defer paramtable.Get().DataCoordCfg.SnapshotSmallSnapshotMaxBytes.SwapTempValue(oldMax)
	oldTotal := paramtable.Get().DataCoordCfg.SnapshotSmallSnapshotMaxTotalBytes.SwapTempValue("0")
	defer paramtable.Get().DataCoordCfg.SnapshotSmallSnapshotMaxTotalBytes.SwapTempValue(oldTotal)

	ctx := context.Background()
	cat := newMemSnapshotCatalog()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	sm, err := NewSnapshotMeta(ctx, cat, cm)
	require.NoError(t, err)
	defer sm.Close()

	data := newTestSmallSnapshotData(100, 1, "snap1")
	require.NoError(t, sm.SaveSnapshot(ctx, data))

	info, err := sm.GetSnapshot(ctx, 100, "snap1")
	require.NoError(t, err)
	require.Equal(t, datapb.SnapshotStorageMode_SnapshotStorageModeMetaKV, info.GetStorageMode())
	require.Empty(t, info.GetS3Location())
	require.Greater(t, info.GetMetakvPayloadBytes(), int64(0))
	require.False(t, info.GetS3Materialized())

	// Zero S3 files written.
	_, metaPath := snapshotstorage.GetSnapshotPaths(cm.RootPath(), 100, 1)
	exist, err := cm.Exist(ctx, metaPath)
	require.NoError(t, err)
	require.False(t, exist)

	// Load directly from MetaKV.
	loaded, err := sm.ReadSnapshotData(ctx, 100, "snap1", true)
	require.NoError(t, err)
	require.Equal(t, int64(1), loaded.SnapshotInfo.GetId())
	require.Len(t, loaded.Segments, 1)
	require.Equal(t, int64(1001), loaded.Segments[0].GetSegmentId())

	// Drop unmaterialized MetaKV snapshot removes both keys with zero S3 I/O.
	require.NoError(t, sm.DropSnapshot(ctx, 100, "snap1"))
	_, ok, err := cat.LoadSnapshot(ctx, 100, 1)
	require.NoError(t, err)
	require.False(t, ok)
	_, ok, err = cat.LoadSnapshotPayload(ctx, 100, 1)
	require.NoError(t, err)
	require.False(t, ok)
	require.Zero(t, sm.getStore().used)
}

func TestHybridSnapshotStore_EnsureS3LocationMaterializesReadOnlyCopyAndPreservesMetaKV(t *testing.T) {
	paramtable.Init()
	oldEnable := paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("true")
	defer paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(oldEnable)

	ctx := context.Background()
	cat := newMemSnapshotCatalog()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	sm, err := NewSnapshotMeta(ctx, cat, cm)
	require.NoError(t, err)
	defer sm.Close()

	require.NoError(t, sm.SaveSnapshot(ctx, newTestSmallSnapshotData(100, 2, "snap2")))
	pinID, _, err := sm.PinSnapshot(ctx, 100, "snap2", 3600)
	require.NoError(t, err)

	info, err := sm.GetSnapshot(ctx, 100, "snap2")
	require.NoError(t, err)
	loc, err := sm.EnsureSnapshotS3Location(ctx, info)
	require.NoError(t, err)
	require.NotEmpty(t, loc)

	// S3 copy exists, while MetaKV remains the fixed authoritative backend with payload and pin intact.
	exist, err := cm.Exist(ctx, loc)
	require.NoError(t, err)
	require.True(t, exist)

	materialized, err := sm.GetSnapshot(ctx, 100, "snap2")
	require.NoError(t, err)
	require.Equal(t, datapb.SnapshotStorageMode_SnapshotStorageModeMetaKV, materialized.GetStorageMode())
	require.Empty(t, materialized.GetS3Location())
	require.True(t, materialized.GetS3Materialized())
	require.Contains(t, materialized.GetPinIds(), pinID)

	_, payloadExists, err := cat.LoadSnapshotPayload(ctx, 100, 2)
	require.NoError(t, err)
	require.True(t, payloadExists)

	// Second call hits deterministic metadata.json existence fast-path without re-reading payload.
	cat.mu.Lock()
	readsBefore := cat.loadPayloadCnt
	cat.mu.Unlock()
	loc2, err := sm.EnsureSnapshotS3Location(ctx, materialized)
	require.NoError(t, err)
	require.Equal(t, loc, loc2)
	cat.mu.Lock()
	require.Equal(t, readsBefore, cat.loadPayloadCnt)
	cat.mu.Unlock()

	// Unpin and drop cleans up both S3 copy and MetaKV keys and releases budget.
	_, _, active, err := sm.UnpinSnapshot(ctx, pinID)
	require.NoError(t, err)
	require.Equal(t, 0, active)
	require.NoError(t, sm.DropSnapshot(ctx, 100, "snap2"))

	exist, err = cm.Exist(ctx, loc)
	require.NoError(t, err)
	require.False(t, exist)
	_, ok, err := cat.LoadSnapshot(ctx, 100, 2)
	require.NoError(t, err)
	require.False(t, ok)
	_, ok, err = cat.LoadSnapshotPayload(ctx, 100, 2)
	require.NoError(t, err)
	require.False(t, ok)
	require.Zero(t, sm.getStore().used)
}

func TestHybridSnapshotStore_OversizeAndTxnCeilingFallback(t *testing.T) {
	paramtable.Init()
	oldEnable := paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("true")
	defer paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(oldEnable)

	ctx := context.Background()
	cat := newMemSnapshotCatalog()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	sm, err := NewSnapshotMeta(ctx, cat, cm)
	require.NoError(t, err)
	defer sm.Close()

	// Payload oversize falls back to S3.
	oldMax := paramtable.Get().DataCoordCfg.SnapshotSmallSnapshotMaxBytes.SwapTempValue("16")
	require.NoError(t, sm.SaveSnapshot(ctx, newTestSmallSnapshotData(100, 3, "big")))
	paramtable.Get().DataCoordCfg.SnapshotSmallSnapshotMaxBytes.SwapTempValue(oldMax)

	bigInfo, err := sm.GetSnapshot(ctx, 100, "big")
	require.NoError(t, err)
	require.Equal(t, datapb.SnapshotStorageMode_SnapshotStorageModeObjectStorage, bigInfo.GetStorageMode())
	require.NotEmpty(t, bigInfo.GetS3Location())

	// Combined transaction size exceeding the 1 MiB backend-safe ceiling falls back to S3
	// even if smallSnapshotMaxBytes is misconfigured above the ceiling.
	oldMax = paramtable.Get().DataCoordCfg.SnapshotSmallSnapshotMaxBytes.SwapTempValue("2097152")
	defer paramtable.Get().DataCoordCfg.SnapshotSmallSnapshotMaxBytes.SwapTempValue(oldMax)
	hugeInfoData := newTestSmallSnapshotData(100, 4, "huge-info")
	hugeInfoData.SnapshotInfo.Description = strings.Repeat("x", maxMetaKVSnapshotTxnBytes/2+4096)
	require.NoError(t, sm.SaveSnapshot(ctx, hugeInfoData))

	hugeInfo, err := sm.GetSnapshot(ctx, 100, "huge-info")
	require.NoError(t, err)
	require.Equal(t, datapb.SnapshotStorageMode_SnapshotStorageModeObjectStorage, hugeInfo.GetStorageMode())
	require.NotEmpty(t, hugeInfo.GetS3Location())
}

func TestHybridSnapshotStore_SaveAmbiguousCommitReconcilesWithCanceledCtxAndPreventsDuplicates(t *testing.T) {
	paramtable.Init()
	oldEnable := paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("true")
	defer paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(oldEnable)

	ctx := context.Background()
	cat := newMemSnapshotCatalog()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	sm, err := NewSnapshotMeta(ctx, cat, cm)
	require.NoError(t, err)
	defer sm.Close()

	// Case 1: Backend committed while caller ctx cancels in flight during
	// SaveSnapshotWithPayload. Reconciliation uses WithoutCancel(ctx) and succeeds
	// immediately without leaking budget.
	saveCtx, cancel := context.WithCancel(ctx)
	cat.onSavePayload = cancel
	cat.saveErrOnce = context.Canceled
	cat.saveCommit = true
	require.NoError(t, sm.SaveSnapshot(saveCtx, newTestSmallSnapshotData(100, 5, "reconciled")))
	recInfo, err := sm.GetSnapshot(ctx, 100, "reconciled")
	require.NoError(t, err)
	require.Equal(t, int64(5), recInfo.GetId())
	require.Equal(t, datapb.SnapshotStorageMode_SnapshotStorageModeMetaKV, recInfo.GetStorageMode())

	// Case 2: Backend committed, AND immediate reconcile read fails. Budget AND
	// GC segment/buildID protection stay held BEFORE retry arrives; retry on the
	// same pre-allocated snapshotID with different segment/build sets and payload
	// size adopts the committed snapshot's exact refs and exact byte budget.
	cat.saveErrOnce = errors.New("tikv undetermined commit")
	cat.saveCommit = true
	cat.loadErrRemaining = 1
	unresolvedData := newTestSmallSnapshotData(100, 6, "dedup")
	unresolvedData.SnapshotInfo.CompactionExpireTime = uint64(time.Now().Add(time.Hour).Unix())
	unresolvedData.Segments = []*datapb.SegmentDescription{{
		SegmentId:  6001,
		IndexFiles: []*indexpb.IndexFilePathInfo{{BuildID: 6002}},
	}}
	unresolvedData.SegmentIDs = []int64{6001}
	unresolvedData.BuildIDs = []int64{6002}
	err = sm.SaveSnapshot(ctx, unresolvedData)
	require.Error(t, err)
	require.Greater(t, sm.getStore().used, int64(0))
	require.True(t, sm.IsSegmentGCBlocked(100, 6001), "pending protection must keep candidate segment protected from GC")
	require.True(t, sm.IsBuildIDGCBlocked(100, 6002), "pending protection must keep candidate buildID protected from GC")
	require.True(t, sm.IsSegmentCompactionProtected(6001), "pending protection must preserve compaction protection TTL")
	// Even a concurrent protection rebuild must preserve pending GC and compaction protection.
	sm.RebuildAllSegmentProtection()
	require.True(t, sm.IsSegmentGCBlocked(100, 6001))
	require.True(t, sm.IsBuildIDGCBlocked(100, 6002))
	require.True(t, sm.IsSegmentCompactionProtected(6001))

	retryData := newTestSmallSnapshotData(100, 6, "dedup")
	retryData.SnapshotInfo.Description = "longer description producing different payload byte size on retry"
	retryData.Segments = []*datapb.SegmentDescription{{
		SegmentId:  6099,
		IndexFiles: []*indexpb.IndexFilePathInfo{{BuildID: 6098}},
	}}
	retryData.SegmentIDs = []int64{6099}
	retryData.BuildIDs = []int64{6098}
	require.NoError(t, sm.SaveSnapshot(ctx, retryData))
	require.Equal(t, int64(6), retryData.SnapshotInfo.GetId())
	require.Equal(t, []int64{6001}, retryData.SegmentIDs, "CAS adoption must populate committed SegmentIDs")
	require.Equal(t, []int64{6002}, retryData.BuildIDs, "CAS adoption must populate committed BuildIDs")

	adopted, err := sm.GetSnapshot(ctx, 100, "dedup")
	require.NoError(t, err)
	require.Equal(t, int64(6), adopted.GetId())
	require.Equal(t, recInfo.GetMetakvPayloadBytes()+adopted.GetMetakvPayloadBytes(), sm.getStore().used, "CAS adoption must calibrate MetaKV budget to persisted payload size")

	sm.RebuildAllSegmentProtection()
	require.True(t, sm.IsSegmentGCBlocked(100, 6001))
	require.True(t, sm.IsBuildIDGCBlocked(100, 6002))
	require.False(t, sm.IsSegmentGCBlocked(100, 6099), "retry attempt's uncommitted segment must not replace committed refs")
	require.False(t, sm.IsBuildIDGCBlocked(100, 6098), "retry attempt's uncommitted build must not replace committed refs")
}

func TestHybridSnapshotStore_FastDropAmbiguousErrorCannotBeResurrectedByUnpin(t *testing.T) {
	paramtable.Init()
	oldEnable := paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("true")
	defer paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(oldEnable)

	ctx := context.Background()
	cat := newMemSnapshotCatalog()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	sm, err := NewSnapshotMeta(ctx, cat, cm)
	require.NoError(t, err)
	defer sm.Close()

	require.NoError(t, sm.SaveSnapshot(ctx, newTestSmallSnapshotData(100, 8, "snap8")))
	pinID, _, err := sm.PinSnapshot(ctx, 100, "snap8", 3600)
	require.NoError(t, err)

	// Mark the pin expired so DropSnapshot is allowed to proceed while pinID is
	// still present in SnapshotInfo (matching the concurrent Unpin/GC race window).
	info, err := sm.GetSnapshot(ctx, 100, "snap8")
	require.NoError(t, err)
	expired := cloneSnapshotInfo(info)
	expired.PinExpireAtMs[pinID] = time.Now().Add(-time.Minute).UnixMilli()
	require.NoError(t, cat.SaveSnapshot(ctx, expired))
	sm.pinMu.Lock()
	sm.swapSnapshotInfoLocked(info, expired)
	sm.pinMu.Unlock()

	// Fast-drop commits (deleting both info and payload) while returning timeout,
	// and the immediate reconcile LoadSnapshot also fails so memory stays stale.
	cat.dropErrOnce = errors.New("tikv undetermined delete")
	cat.dropCommit = true
	cat.loadErrRemaining = 1

	require.Error(t, sm.DropSnapshot(ctx, 100, "snap8"))

	// Subsequent UnpinSnapshot uses SaveSnapshotCAS, which must be rejected by
	// ValueEqual, reconcile absence, evict memory, release budget, and NEVER resurrect.
	_, _, active, err := sm.UnpinSnapshot(ctx, pinID)
	require.NoError(t, err)
	require.Equal(t, 0, active)

	_, infoExists, err := cat.LoadSnapshot(ctx, 100, 8)
	require.NoError(t, err)
	require.False(t, infoExists, "dropped snapshot must never be resurrected by stale Unpin")
	_, payloadExists, err := cat.LoadSnapshotPayload(ctx, 100, 8)
	require.NoError(t, err)
	require.False(t, payloadExists)
	require.Zero(t, sm.getStore().used)
}

func TestHybridSnapshotStore_DeletingCleanupAmbiguousErrorReleasesBudget(t *testing.T) {
	paramtable.Init()
	oldEnable := paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("true")
	defer paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(oldEnable)

	ctx := context.Background()
	cat := newMemSnapshotCatalog()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	sm, err := NewSnapshotMeta(ctx, cat, cm)
	require.NoError(t, err)
	defer sm.Close()

	require.NoError(t, sm.SaveSnapshot(ctx, newTestSmallSnapshotData(100, 9, "snap9")))
	info, err := sm.GetSnapshot(ctx, 100, "snap9")
	require.NoError(t, err)
	_, err = sm.EnsureSnapshotS3Location(ctx, info)
	require.NoError(t, err)
	require.Greater(t, sm.getStore().used, int64(0))

	// Simulate DropSnapshotWithPayloadCAS committing on backend while returning a timeout.
	cat.dropErrOnce = errors.New("rpc timeout")
	cat.dropCommit = true

	require.NoError(t, sm.DropSnapshot(ctx, 100, "snap9"))
	require.Zero(t, sm.getStore().used, "reconciled committed delete must release MetaKV budget")
}

func TestHybridSnapshotStore_RestartWalkRetryAndOrphanCleanup(t *testing.T) {
	paramtable.Init()
	oldEnable := paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("true")
	defer paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(oldEnable)
	oldInterval := paramtable.Get().DataCoordCfg.SnapshotRefIndexLoadInterval.SwapTempValue("20ms")
	defer paramtable.Get().DataCoordCfg.SnapshotRefIndexLoadInterval.SwapTempValue(oldInterval)

	ctx := context.Background()
	cat := newMemSnapshotCatalog()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	sm1, err := NewSnapshotMeta(ctx, cat, cm)
	require.NoError(t, err)
	require.NoError(t, sm1.SaveSnapshot(ctx, newTestSmallSnapshotData(100, 10, "snap10")))
	sm1.Close()
	cat.walkCount = 0
	cat.walkCursors = nil

	// Inject an orphan payload with no matching SnapshotInfo, plus a live
	// catalog-committed MetaKV snapshot not yet in SnapshotID2Info.
	cat.payloads[memKey(100, 999)] = []byte("orphan")
	cat.infos[memKey(100, 888)] = &datapb.SnapshotInfo{
		Id: 888, CollectionId: 100, Name: "concurrent-new",
		State:       datapb.SnapshotState_SnapshotStateCommitted,
		StorageMode: datapb.SnapshotStorageMode_SnapshotStorageModeMetaKV,
	}
	cat.payloads[memKey(100, 888)] = []byte("live-concurrent")

	// First WalkSnapshotPayloads fails transiently; scanned must stay false so the
	// next tick retries batch walk and runs orphan cleanup instead of falling back forever.
	cat.walkErrOnce = errors.New("transient etcd scan timeout")

	sm2, err := NewSnapshotMeta(ctx, cat, cm)
	require.NoError(t, err)
	defer sm2.Close()

	require.Eventually(t, func() bool {
		ref, ok := sm2.SnapshotID2RefIndex.Get(10)
		return ok && ref.IsLoaded() && ref.ContainsSegment(1010) && sm2.getStore().scanned.Load()
	}, 5*time.Second, 10*time.Millisecond)

	cat.mu.Lock()
	walkCount := cat.walkCount
	cat.mu.Unlock()
	require.GreaterOrEqual(t, walkCount, 2, "batch walk must retry after transient startup failure")
	require.True(t, sm2.getStore().scanned.Load())

	_, orphanExists, err := cat.LoadSnapshotPayload(ctx, 100, 999)
	require.NoError(t, err)
	require.False(t, orphanExists)

	_, liveExists, err := cat.LoadSnapshotPayload(ctx, 100, 888)
	require.NoError(t, err)
	require.True(t, liveExists)
}

func TestHybridSnapshotStore_ConcurrentMaterializeAndDrop_NoPinBlockAndNoOrphanS3Objects(t *testing.T) {
	paramtable.Init()
	oldEnable := paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("true")
	defer paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(oldEnable)

	ctx := context.Background()
	cat := newMemSnapshotCatalog()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	sm, err := NewSnapshotMeta(ctx, cat, cm)
	require.NoError(t, err)
	defer sm.Close()

	require.NoError(t, sm.SaveSnapshot(ctx, newTestSmallSnapshotData(100, 12, "snap12")))
	info, err := sm.GetSnapshot(ctx, 100, "snap12")
	require.NoError(t, err)

	// Pause Materialize right after Step 1 (S3Materialized persisted, pinLock released).
	inMaterialize := make(chan struct{})
	releaseMaterialize := make(chan struct{})
	var hookOnce sync.Once
	cat.onLoadPayload = func(opCtx context.Context) error {
		hookOnce.Do(func() {
			close(inMaterialize)
		})
		select {
		case <-releaseMaterialize:
			return nil
		case <-opCtx.Done():
			return opCtx.Err()
		}
	}

	materializeDone := make(chan error, 1)
	go func() {
		_, mErr := sm.EnsureSnapshotS3Location(ctx, info)
		materializeDone <- mErr
	}()

	<-inMaterialize

	// 1. Pin and Unpin on the same snapshot must NOT be blocked by in-flight S3 I/O.
	pinID, active, err := sm.PinSnapshot(ctx, 100, "snap12", 3600)
	require.NoError(t, err)
	require.Equal(t, 1, active)
	_, _, active, err = sm.UnpinSnapshot(ctx, pinID)
	require.NoError(t, err)
	require.Equal(t, 0, active)

	// 2. A concurrent caller whose ctx expires must return immediately instead of waiting 60s.
	shortCtx, shortCancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer shortCancel()
	_, err = sm.EnsureSnapshotS3Location(shortCtx, info)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	// 3. Concurrent unpinned DropSnapshot cancels the in-flight Materialize, waits
	// for it to exit, and leaves zero catalog records and zero orphan S3 objects.
	require.NoError(t, sm.DropSnapshot(ctx, 100, "snap12"))
	require.ErrorIs(t, <-materializeDone, context.Canceled)
	cat.mu.Lock()
	cat.onLoadPayload = nil
	cat.mu.Unlock()

	_, infoExists, err := cat.LoadSnapshot(ctx, 100, 12)
	require.NoError(t, err)
	require.False(t, infoExists)
	_, payloadExists, err := cat.LoadSnapshotPayload(ctx, 100, 12)
	require.NoError(t, err)
	require.False(t, payloadExists)
	require.Zero(t, sm.getStore().used)

	manifestDir, metadataPath := snapshotstorage.GetSnapshotPaths(cm.RootPath(), 100, 12)
	metaExist, err := cm.Exist(ctx, metadataPath)
	require.NoError(t, err)
	require.False(t, metaExist, "metadata.json must not be leaked after concurrent Materialize+Drop")
	var files []string
	err = cm.WalkWithPrefix(ctx, manifestDir+"/", true, func(obj *storage.ChunkObjectInfo) bool {
		files = append(files, obj.FilePath)
		return true
	})
	require.NoError(t, err)
	require.Empty(t, files, "segment manifests must not be leaked after concurrent Materialize+Drop")
}

func TestHybridSnapshotStore_CleanupDeletingDeferredWhileMaterializing(t *testing.T) {
	paramtable.Init()
	oldEnable := paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("true")
	defer paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(oldEnable)

	ctx := context.Background()
	cat := newMemSnapshotCatalog()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	sm, err := NewSnapshotMeta(ctx, cat, cm)
	require.NoError(t, err)
	defer sm.Close()

	require.NoError(t, sm.SaveSnapshot(ctx, newTestSmallSnapshotData(100, 13, "snap13")))
	info, err := sm.GetSnapshot(ctx, 100, "snap13")
	require.NoError(t, err)

	// Hold Materialize active even after cancel until explicitly released, simulating
	// an in-flight S3 PUT that has not yet unwound when GC ticks.
	inMaterialize := make(chan struct{})
	releaseMaterialize := make(chan struct{})
	var hookOnce sync.Once
	cat.onLoadPayload = func(opCtx context.Context) error {
		hookOnce.Do(func() {
			close(inMaterialize)
		})
		<-releaseMaterialize
		return opCtx.Err()
	}

	materializeDone := make(chan error, 1)
	go func() {
		_, mErr := sm.EnsureSnapshotS3Location(ctx, info)
		materializeDone <- mErr
	}()

	<-inMaterialize

	// Mark DELETING in catalog as DropSnapshot would before waiting on the gate.
	deletingInfo := cloneSnapshotInfo(info)
	deletingInfo.State = datapb.SnapshotState_SnapshotStateDeleting
	deletingInfo.S3Materialized = true
	require.NoError(t, cat.SaveSnapshot(ctx, deletingInfo))

	// GC CleanupDeletingSnapshot must defer while Materialize is still active,
	// retaining the DELETING record, payload, and budget reservation.
	cleaned, err := sm.CleanupDeletingSnapshot(ctx, deletingInfo, func(context.Context) error {
		t.Fatal("S3 cleanup raced with materialization")
		return nil
	})
	require.NoError(t, err)
	require.False(t, cleaned)
	require.True(t, sm.CancelAndCheckMaterializing(13))
	_, infoExists, err := cat.LoadSnapshot(ctx, 100, 13)
	require.NoError(t, err)
	require.True(t, infoExists, "DELETING record must stay durable while materialization is active")
	require.Greater(t, sm.getStore().used, int64(0))

	// Release Materialize; once the writer exits, GC cleanup succeeds and releases budget + gate.
	close(releaseMaterialize)
	require.ErrorIs(t, <-materializeDone, context.Canceled)
	cat.mu.Lock()
	cat.onLoadPayload = nil
	cat.mu.Unlock()

	require.False(t, sm.CancelAndCheckMaterializing(13))
	cleaned, err = sm.CleanupDeletingSnapshot(ctx, deletingInfo, nil)
	require.NoError(t, err)
	require.True(t, cleaned)
	_, infoExists, err = cat.LoadSnapshot(ctx, 100, 13)
	require.NoError(t, err)
	require.False(t, infoExists)
	_, payloadExists, err := cat.LoadSnapshotPayload(ctx, 100, 13)
	require.NoError(t, err)
	require.False(t, payloadExists)
	require.Zero(t, sm.getStore().used)
}

type notFoundRemoveChunkManager struct {
	storage.ChunkManager
}

func (m *notFoundRemoveChunkManager) Remove(_ context.Context, filePath string) error {
	return merr.WrapErrIoKeyNotFound(filePath, "BlobNotFound")
}

func (m *notFoundRemoveChunkManager) RemoveWithPrefix(_ context.Context, prefix string) error {
	return merr.WrapErrIoKeyNotFound(prefix, "BlobNotFound")
}

func TestHybridSnapshotStore_DeleteMaterializedIgnoresNotFound(t *testing.T) {
	paramtable.Init()
	oldEnable := paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("true")
	defer paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(oldEnable)

	ctx := context.Background()
	cat := newMemSnapshotCatalog()
	baseCM := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	cm := &notFoundRemoveChunkManager{ChunkManager: baseCM}
	sm, err := NewSnapshotMeta(ctx, cat, cm)
	require.NoError(t, err)
	defer sm.Close()

	require.NoError(t, sm.SaveSnapshot(ctx, newTestSmallSnapshotData(100, 14, "snap14")))
	info, err := sm.GetSnapshot(ctx, 100, "snap14")
	require.NoError(t, err)

	// Mark S3Materialized=true without any S3 objects (e.g., materialize crashed after Step 1).
	marked := cloneSnapshotInfo(info)
	marked.S3Materialized = true
	require.NoError(t, cat.SaveSnapshot(ctx, marked))
	sm.SnapshotID2Info.Insert(14, marked)

	// Azure BlobNotFound (merr.ErrIoKeyNotFound) on Remove/RemoveWithPrefix must NOT leak MetaKV records or budget.
	require.NoError(t, sm.DropSnapshot(ctx, 100, "snap14"))
	_, infoExists, err := cat.LoadSnapshot(ctx, 100, 14)
	require.NoError(t, err)
	require.False(t, infoExists)
	_, payloadExists, err := cat.LoadSnapshotPayload(ctx, 100, 14)
	require.NoError(t, err)
	require.False(t, payloadExists)
	require.Zero(t, sm.getStore().used)
}

func TestHybridSnapshotStore_LoadMetadataBatch_WalkTimeoutFallsBackPerKey(t *testing.T) {
	paramtable.Init()
	oldEnable := paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("true")
	defer paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(oldEnable)
	oldTimeout := paramtable.Get().DataCoordCfg.SnapshotRefIndexLoadTimeout.SwapTempValue("50ms")
	defer paramtable.Get().DataCoordCfg.SnapshotRefIndexLoadTimeout.SwapTempValue(oldTimeout)
	oldMinWalk := payloadWalkMinTimeout
	payloadWalkMinTimeout = 50 * time.Millisecond
	defer func() { payloadWalkMinTimeout = oldMinWalk }()

	ctx := context.Background()
	cat := newMemSnapshotCatalog()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	sm1, err := NewSnapshotMeta(ctx, cat, cm)
	require.NoError(t, err)
	require.NoError(t, sm1.SaveSnapshot(ctx, newTestSmallSnapshotData(100, 20, "snap20")))
	require.NoError(t, sm1.SaveSnapshot(ctx, newTestSmallSnapshotData(100, 21, "snap21")))
	sm1.Close()
	cat.walkCount = 0
	cat.walkCursors = nil

	// Plant an orphan payload sorted before (100, 20) so it is observed before the
	// walk times out and must be enqueued for background orphan cleanup.
	cat.mu.Lock()
	cat.payloads[memKey(100, 1)] = []byte("orphan")
	cat.payloads[memKey(100, 99)] = []byte("suffix orphan")
	cat.mu.Unlock()

	// Stall on the second walked item until walkCtx expires so WalkSnapshotPayloads
	// times out partway through. LoadMetadataBatch must enqueue observed orphans,
	// fall back to per-key loads and resume from the last visited key next tick.
	cat.onWalkItem = func(walkCtx context.Context, idx int) error {
		if idx == 1 {
			<-walkCtx.Done()
			return walkCtx.Err()
		}
		return nil
	}

	oldInterval := paramtable.Get().DataCoordCfg.SnapshotRefIndexLoadInterval.SwapTempValue("20ms")
	defer paramtable.Get().DataCoordCfg.SnapshotRefIndexLoadInterval.SwapTempValue(oldInterval)

	sm2, err := NewSnapshotMeta(ctx, cat, cm)
	require.NoError(t, err)
	defer sm2.Close()

	require.Eventually(t, func() bool {
		ref20, ok20 := sm2.SnapshotID2RefIndex.Get(20)
		ref21, ok21 := sm2.SnapshotID2RefIndex.Get(21)
		cat.mu.Lock()
		_, orphanExists := cat.payloads[memKey(100, 1)]
		cat.mu.Unlock()
		return ok20 && ref20.IsLoaded() && ref20.ContainsSegment(1020) &&
			ok21 && ref21.IsLoaded() && ref21.ContainsSegment(1021) &&
			!orphanExists && sm2.getStore().scanned.Load()
	}, 5*time.Second, 10*time.Millisecond)

	cat.mu.Lock()
	cursors := slices.Clone(cat.walkCursors)
	loadPayloadCnt := cat.loadPayloadCnt
	_, suffixExists := cat.payloads[memKey(100, 99)]
	cat.mu.Unlock()
	require.Equal(t, []string{"", "100/1", "100/20", "100/21"}, cursors)
	require.False(t, suffixExists)
	require.Equal(t, 2, loadPayloadCnt, "the two remaining snapshots must load via per-key fallback")
	require.True(t, sm2.getStore().scanned.Load())
}

func TestHybridSnapshotStore_CASReconcileDeletingNeverCachesDeleting(t *testing.T) {
	paramtable.Init()
	oldEnable := paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("true")
	defer paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(oldEnable)

	ctx := context.Background()
	cat := newMemSnapshotCatalog()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	sm, err := NewSnapshotMeta(ctx, cat, cm)
	require.NoError(t, err)
	defer sm.Close()

	// Case 1: Non-drop writer (PinSnapshot) reconciles against a durable Deleting record.
	// It must evict the snapshot from live memory without releasing MetaKV budget yet.
	require.NoError(t, sm.SaveSnapshot(ctx, newTestSmallSnapshotData(100, 30, "snap30")))
	info30, err := sm.GetSnapshot(ctx, 100, "snap30")
	require.NoError(t, err)
	deleting30 := cloneSnapshotInfo(info30)
	deleting30.State = datapb.SnapshotState_SnapshotStateDeleting
	deleting30.S3Materialized = true
	require.NoError(t, cat.SaveSnapshot(ctx, deleting30))

	_, _, err = sm.PinSnapshot(ctx, 100, "snap30", 3600)
	require.ErrorIs(t, err, merr.ErrSnapshotNotFound)
	_, cached := sm.SnapshotID2Info.Get(30)
	require.False(t, cached, "Deleting snapshot must never be swapped back into SnapshotID2Info")
	_, err = sm.GetSnapshot(ctx, 100, "snap30")
	require.ErrorIs(t, err, merr.ErrSnapshotNotFound)
	require.Equal(t, info30.GetMetakvPayloadBytes(), sm.getStore().used, "budget must remain reserved until Deleting record is removed from MetaKV")

	// GC cleanup later removes the Deleting record and releases budget.
	cleaned, err := sm.CleanupDeletingSnapshot(ctx, deleting30, nil)
	require.NoError(t, err)
	require.True(t, cleaned)
	require.Zero(t, sm.getStore().used)

	// Case 2: DropSnapshot fast-path CAS reconciles against a durable Deleting record
	// (with S3Materialized=true from a prior attempt). It must finish eviction & cleanup.
	require.NoError(t, sm.SaveSnapshot(ctx, newTestSmallSnapshotData(100, 31, "snap31")))
	info31, err := sm.GetSnapshot(ctx, 100, "snap31")
	require.NoError(t, err)
	deleting31 := cloneSnapshotInfo(info31)
	deleting31.State = datapb.SnapshotState_SnapshotStateDeleting
	deleting31.S3Materialized = true
	require.NoError(t, cat.SaveSnapshot(ctx, deleting31))

	require.NoError(t, sm.DropSnapshot(ctx, 100, "snap31"))
	_, cached = sm.SnapshotID2Info.Get(31)
	require.False(t, cached)
	_, infoExists, err := cat.LoadSnapshot(ctx, 100, 31)
	require.NoError(t, err)
	require.False(t, infoExists)
	_, payloadExists, err := cat.LoadSnapshotPayload(ctx, 100, 31)
	require.NoError(t, err)
	require.False(t, payloadExists)
	require.Zero(t, sm.getStore().used)
}

func TestHybridSnapshotStore_ReconcileUnresolvedSave_RejectsMissingOrCorruptPayload(t *testing.T) {
	paramtable.Init()
	oldEnable := paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("true")
	defer paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(oldEnable)

	ctx := context.Background()

	t.Run("missing payload", func(t *testing.T) {
		cat := newMemSnapshotCatalog()
		cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
		sm, err := NewSnapshotMeta(ctx, cat, cm)
		require.NoError(t, err)
		defer sm.Close()

		cat.saveErrOnce = errors.New("ambiguous commit")
		cat.saveCommit = true
		cat.loadErrRemaining = 1
		require.Error(t, sm.SaveSnapshot(ctx, newTestSmallSnapshotData(100, 40, "snap40")))

		// Remove payload so durable state has SnapshotInfo without payload.
		require.NoError(t, cat.DropSnapshotPayload(ctx, 100, 40))

		err = sm.SaveSnapshot(ctx, newTestSmallSnapshotData(100, 40, "snap40"))
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
		_, cached := sm.SnapshotID2Info.Get(40)
		require.False(t, cached)
	})

	t.Run("corrupt payload", func(t *testing.T) {
		cat := newMemSnapshotCatalog()
		cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
		sm, err := NewSnapshotMeta(ctx, cat, cm)
		require.NoError(t, err)
		defer sm.Close()

		cat.saveErrOnce = errors.New("ambiguous commit")
		cat.saveCommit = true
		cat.loadErrRemaining = 1
		require.Error(t, sm.SaveSnapshot(ctx, newTestSmallSnapshotData(100, 42, "snap42")))

		// Corrupt payload bytes in catalog.
		cat.mu.Lock()
		cat.payloads[memKey(100, 42)] = []byte("not-a-valid-proto")
		cat.mu.Unlock()

		err = sm.SaveSnapshot(ctx, newTestSmallSnapshotData(100, 42, "snap42"))
		require.Error(t, err)
		_, cached := sm.SnapshotID2Info.Get(42)
		require.False(t, cached)
	})
}

func TestDropSnapshotReconcilesOrphanMetaKVPayload(t *testing.T) {
	ctx := t.Context()
	paramtable.Init()
	oldEnable := paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("true")
	defer paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(oldEnable)

	cat := newMemSnapshotCatalog()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	sm, err := NewSnapshotMeta(ctx, cat, cm)
	require.NoError(t, err)
	defer sm.Close()

	require.NoError(t, sm.SaveSnapshot(ctx, newTestSmallSnapshotData(100, 50, "orphan_drop")))

	// Simulate an externally deleted SnapshotInfo record with a lingering MetaKV payload.
	cat.mu.Lock()
	delete(cat.infos, memKey(100, 50))
	cat.mu.Unlock()

	require.NoError(t, sm.DropSnapshot(ctx, 100, "orphan_drop"))
	_, cached := sm.SnapshotID2Info.Get(50)
	require.False(t, cached, "cached info must be evicted after reconciling orphan payload")
	_, payloadExists, err := cat.LoadSnapshotPayload(ctx, 100, 50)
	require.NoError(t, err)
	require.False(t, payloadExists, "orphan MetaKV payload must be deleted instead of looping ErrNotMet")
}

func TestHybridSnapshotStore_MaterializeRejectsMismatchedPayloadIdentity(t *testing.T) {
	ctx := t.Context()
	paramtable.Init()
	oldEnable := paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("true")
	defer paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(oldEnable)

	cat := newMemSnapshotCatalog()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	sm, err := NewSnapshotMeta(ctx, cat, cm)
	require.NoError(t, err)
	defer sm.Close()

	require.NoError(t, sm.SaveSnapshot(ctx, newTestSmallSnapshotData(100, 1, "snap1")))
	require.NoError(t, sm.SaveSnapshot(ctx, newTestSmallSnapshotData(100, 2, "snap2")))

	// Corrupt snap1's payload slot with snap2's valid payload bytes and matching size.
	cat.mu.Lock()
	snap2Payload := append([]byte(nil), cat.payloads[memKey(100, 2)]...)
	cat.payloads[memKey(100, 1)] = snap2Payload
	cat.infos[memKey(100, 1)].MetakvPayloadBytes = int64(len(snap2Payload))
	cat.mu.Unlock()
	cached, ok := sm.SnapshotID2Info.Get(1)
	require.True(t, ok)
	updated := cloneSnapshotInfo(cached)
	updated.MetakvPayloadBytes = int64(len(snap2Payload))
	sm.SnapshotID2Info.Insert(1, updated)

	_, err = sm.EnsureSnapshotS3Location(ctx, updated)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)

	_, snap1Meta := snapshotstorage.GetSnapshotPaths(cm.RootPath(), 100, 1)
	_, snap2Meta := snapshotstorage.GetSnapshotPaths(cm.RootPath(), 100, 2)
	exist1, err := cm.Exist(ctx, snap1Meta)
	require.NoError(t, err)
	require.False(t, exist1)
	exist2, err := cm.Exist(ctx, snap2Meta)
	require.NoError(t, err)
	require.False(t, exist2, "mismatched payload must never be published to another snapshot's S3 path")
}

func TestHybridSnapshotStore_OrphanCleanupRetriesAfterLiveSnapshotsLoaded(t *testing.T) {
	ctx := t.Context()
	paramtable.Init()
	oldEnable := paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("true")
	defer paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(oldEnable)
	oldInterval := paramtable.Get().DataCoordCfg.SnapshotRefIndexLoadInterval.SwapTempValue("20ms")
	defer paramtable.Get().DataCoordCfg.SnapshotRefIndexLoadInterval.SwapTempValue(oldInterval)

	cat := newMemSnapshotCatalog()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	sm1, err := NewSnapshotMeta(ctx, cat, cm)
	require.NoError(t, err)
	require.NoError(t, sm1.SaveSnapshot(ctx, newTestSmallSnapshotData(100, 1, "live")))
	sm1.Close()
	cat.walkCount = 0
	cat.walkCursors = nil

	// Inject an orphan payload and fail its first catalog verification transiently
	// while the live snapshot loads cleanly on tick 1.
	cat.mu.Lock()
	cat.payloads[memKey(100, 999)] = []byte("orphan")
	cat.loadErrRemaining = 1
	cat.mu.Unlock()

	sm2, err := NewSnapshotMeta(ctx, cat, cm)
	require.NoError(t, err)
	defer sm2.Close()

	require.Eventually(t, func() bool {
		ref, ok := sm2.SnapshotID2RefIndex.Get(1)
		if !ok || !ref.IsLoaded() {
			return false
		}
		_, orphanExists, loadErr := cat.LoadSnapshotPayload(ctx, 100, 999)
		return loadErr == nil && !orphanExists
	}, 5*time.Second, 10*time.Millisecond, "failed orphan cleanup must be retried on subsequent loader tick after live snapshots finish loading")

	require.True(t, sm2.getStore().scanned.Load())
	cat.mu.Lock()
	walkCount := cat.walkCount
	cat.mu.Unlock()
	require.Equal(t, 1, walkCount, "orphan retry must not re-walk the full MetaKV prefix")
}

func TestHybridSnapshotStore_ObjectStorageFallbackKeyNotExistAdoptsCommittedMetaKV(t *testing.T) {
	ctx := t.Context()
	paramtable.Init()
	oldEnable := paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("true")
	defer paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(oldEnable)

	cat := newMemSnapshotCatalog()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	sm, err := NewSnapshotMeta(ctx, cat, cm)
	require.NoError(t, err)
	defer sm.Close()

	// Attempt 1 commits MetaKV on snapshotID=50, returns ambiguous error, and immediate load fails.
	cat.saveErrOnce = errors.New("etcd timeout")
	cat.saveCommit = true
	cat.loadErrRemaining = 1
	first := newTestSmallSnapshotData(100, 50, "fallback_cas")
	first.Segments = []*datapb.SegmentDescription{{
		SegmentId:  7101,
		IndexFiles: []*indexpb.IndexFilePathInfo{{BuildID: 7102}},
	}}
	first.SegmentIDs = []int64{7101}
	first.BuildIDs = []int64{7102}
	require.Error(t, sm.SaveSnapshot(ctx, first))

	// Operator disables small-snapshot optimization before retry, forcing Attempt 2
	// onto the ObjectStorage 2PC path with the same pre-allocated snapshotID=50.
	paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("false")

	retry := newTestSmallSnapshotData(100, 50, "fallback_cas")
	retry.Segments = []*datapb.SegmentDescription{{SegmentId: 7999}}
	retry.SegmentIDs = []int64{7999}
	require.NoError(t, sm.SaveSnapshot(ctx, retry))

	// Phase 1 KeyNotExist CAS must NOT overwrite COMMITTED MetaKV with PENDING ObjectStorage.
	persisted, exists, err := cat.LoadSnapshot(ctx, 100, 50)
	require.NoError(t, err)
	require.True(t, exists)
	require.Equal(t, datapb.SnapshotState_SnapshotStateCommitted, persisted.GetState())
	require.Equal(t, datapb.SnapshotStorageMode_SnapshotStorageModeMetaKV, persisted.GetStorageMode())
	require.Equal(t, persisted.GetMetakvPayloadBytes(), sm.getStore().used)

	sm.RebuildAllSegmentProtection()
	require.True(t, sm.IsSegmentGCBlocked(100, 7101))
	require.True(t, sm.IsBuildIDGCBlocked(100, 7102))
	require.False(t, sm.IsSegmentGCBlocked(100, 7999))
}

func TestHybridSnapshotStore_PendingObjectStorageResumesIdempotently(t *testing.T) {
	ctx := t.Context()
	paramtable.Init()
	oldEnable := paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("false")
	defer paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(oldEnable)

	cat := newMemSnapshotCatalog()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	sm, err := NewSnapshotMeta(ctx, cat, cm)
	require.NoError(t, err)
	defer sm.Close()

	// Simulate prior Phase 1 leaving PENDING in catalog on snapshotID=51.
	require.NoError(t, cat.SaveSnapshotIfNotExists(ctx, &datapb.SnapshotInfo{
		Id:               51,
		CollectionId:     100,
		Name:             "resume_pending",
		State:            datapb.SnapshotState_SnapshotStatePending,
		StorageMode:      datapb.SnapshotStorageMode_SnapshotStorageModeObjectStorage,
		PendingStartTime: time.Now().UnixMilli(),
	}))

	// Retry on the same snapshotID=51 sees existing PENDING under KeyNotExist CAS
	// and resumes idempotently into S3 write + Phase 2 commit.
	require.NoError(t, sm.SaveSnapshot(ctx, newTestSmallSnapshotData(100, 51, "resume_pending")))
	committed, err := sm.GetSnapshot(ctx, 100, "resume_pending")
	require.NoError(t, err)
	require.Equal(t, datapb.SnapshotState_SnapshotStateCommitted, committed.GetState())
	require.NotEmpty(t, committed.GetS3Location())
}

func TestHybridSnapshotStore_RefIndexRejectsMismatchedPayloadSegments(t *testing.T) {
	ctx := t.Context()
	paramtable.Init()
	oldEnable := paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("true")
	defer paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(oldEnable)

	cat := newMemSnapshotCatalog()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	sm1, err := NewSnapshotMeta(ctx, cat, cm)
	require.NoError(t, err)

	snap := newTestSmallSnapshotData(100, 70, "corrupt_refs")
	snap.Segments = []*datapb.SegmentDescription{{
		SegmentId:  9001,
		IndexFiles: []*indexpb.IndexFilePathInfo{{BuildID: 9002}},
	}}
	snap.SegmentIDs = []int64{9001}
	snap.BuildIDs = []int64{9002}
	require.NoError(t, sm1.SaveSnapshot(ctx, snap))
	sm1.Close()

	// Tamper with payload.SegmentIds while keeping metadata_json unchanged so the
	// wrapper summary disagrees with the authoritative metadata JSON.
	cat.mu.Lock()
	raw := cat.payloads[memKey(100, 70)]
	var payload datapb.SnapshotMetaKVPayload
	require.NoError(t, proto.Unmarshal(raw, &payload))
	payload.SegmentIds = []int64{9999}
	tampered, err := proto.Marshal(&payload)
	require.NoError(t, err)
	cat.payloads[memKey(100, 70)] = tampered
	cat.infos[memKey(100, 70)].MetakvPayloadBytes = int64(len(tampered))
	cat.mu.Unlock()

	sm2, err := NewSnapshotMeta(ctx, cat, cm)
	require.NoError(t, err)
	sm2.Close()

	info, err := sm2.GetSnapshot(ctx, 100, "corrupt_refs")
	require.NoError(t, err)
	_, err = sm2.getStore().loadRefMetadata(ctx, info)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)

	// LoadMetadataBatch must also reject the tampered payload rather than marking
	// RefIndex loaded with forged SegmentIDs.
	var batchCalls int
	var batchData *snapshotstorage.SnapshotData
	var batchErr error
	sm2.getStore().LoadMetadataBatch(ctx, []*datapb.SnapshotInfo{info}, func(snapshotKey) bool { return true }, func(snapshotID int64, data *snapshotstorage.SnapshotData, err error) {
		batchCalls++
		batchData = data
		batchErr = err
	})
	require.Equal(t, 1, batchCalls)
	require.Nil(t, batchData)
	require.ErrorIs(t, batchErr, merr.ErrDataIntegrity)

	// Also verify format version mismatch between payload wrapper and metadata JSON is rejected.
	cat.mu.Lock()
	var verPayload datapb.SnapshotMetaKVPayload
	require.NoError(t, proto.Unmarshal(raw, &verPayload))
	verPayload.FormatVersion = int32(snapshotstorage.SnapshotFormatVersion) - 1
	tamperedVer, err := proto.Marshal(&verPayload)
	require.NoError(t, err)
	cat.payloads[memKey(100, 70)] = tamperedVer
	cat.infos[memKey(100, 70)].MetakvPayloadBytes = int64(len(tamperedVer))
	cat.mu.Unlock()

	infoVer := cloneSnapshotInfo(info)
	infoVer.MetakvPayloadBytes = int64(len(tamperedVer))
	_, err = sm2.getStore().loadRefMetadata(ctx, infoVer)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}

func TestHybridSnapshotStore_PendingGCCannotDeleteConcurrentlyCommittedSnapshot(t *testing.T) {
	ctx := t.Context()
	paramtable.Init()
	oldEnable := paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("false")
	defer paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(oldEnable)

	cat := newMemSnapshotCatalog()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	sm, err := NewSnapshotMeta(ctx, cat, cm)
	require.NoError(t, err)
	defer sm.Close()

	// Seed a stale PENDING record listed by GC before WAL replay arrives.
	stalePending := &datapb.SnapshotInfo{
		Id:               81,
		CollectionId:     100,
		Name:             "gc_vs_replay",
		State:            datapb.SnapshotState_SnapshotStatePending,
		StorageMode:      datapb.SnapshotStorageMode_SnapshotStorageModeObjectStorage,
		PendingStartTime: time.Now().Add(-2 * time.Hour).UnixMilli(),
	}
	require.NoError(t, cat.SaveSnapshot(ctx, stalePending))

	listed, err := sm.GetPendingSnapshots(ctx, time.Hour)
	require.NoError(t, err)
	require.Len(t, listed, 1)

	// WAL replays the same pre-allocated snapshotID=81 and commits to S3 + catalog.
	require.NoError(t, sm.SaveSnapshot(ctx, newTestSmallSnapshotData(100, 81, "gc_vs_replay")))
	committed, err := sm.GetSnapshot(ctx, 100, "gc_vs_replay")
	require.NoError(t, err)
	require.Equal(t, datapb.SnapshotState_SnapshotStateCommitted, committed.GetState())

	// GC runs TryCleanupPendingSnapshot with its previously listed stale PENDING entry;
	// it must re-check catalog under opLocks, skip S3 deletion, and preserve catalog.
	s3Deleted := false
	cleaned, err := sm.TryCleanupPendingSnapshot(ctx, listed[0], time.Hour, func(context.Context) error {
		s3Deleted = true
		return nil
	})
	require.NoError(t, err)
	require.False(t, cleaned)
	require.False(t, s3Deleted, "GC must not delete S3 files of a concurrently committed snapshot")

	stillCommitted, exists, err := cat.LoadSnapshot(ctx, 100, 81)
	require.NoError(t, err)
	require.True(t, exists)
	require.Equal(t, datapb.SnapshotState_SnapshotStateCommitted, stillCommitted.GetState())
	metaExists, err := cm.Exist(ctx, stillCommitted.GetS3Location())
	require.NoError(t, err)
	require.True(t, metaExists)
}

func TestHybridSnapshotStore_MetaKVTimeoutNotExistsRetainsProtectionAndBudget(t *testing.T) {
	ctx := t.Context()
	paramtable.Init()
	oldEnable := paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("true")
	defer paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(oldEnable)

	cat := newMemSnapshotCatalog()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	sm, err := NewSnapshotMeta(ctx, cat, cm)
	require.NoError(t, err)
	defer sm.Close()

	// Case 1: Timeout error with immediate LoadSnapshot returning !exists (in-flight Raft
	// proposal not yet applied). Budget and GC/compaction protection must be retained.
	cat.saveErrOnce = context.DeadlineExceeded
	cat.saveCommit = false
	first := newTestSmallSnapshotData(100, 82, "timeout_inflight")
	first.SnapshotInfo.CompactionExpireTime = uint64(time.Now().Add(time.Hour).Unix())
	first.Segments = []*datapb.SegmentDescription{{
		SegmentId:  8201,
		IndexFiles: []*indexpb.IndexFilePathInfo{{BuildID: 8202}},
	}}
	first.SegmentIDs = []int64{8201}
	first.BuildIDs = []int64{8202}
	require.Error(t, sm.SaveSnapshot(ctx, first))
	require.Greater(t, sm.getStore().used, int64(0), "unknown timeout outcome must retain reserved MetaKV budget")
	require.True(t, sm.IsSegmentGCBlocked(100, 8201))
	require.True(t, sm.IsBuildIDGCBlocked(100, 8202))
	require.True(t, sm.IsSegmentCompactionProtected(8201))

	// Case 2: Definite predicates.ErrNotMet with !exists confirms non-commit and
	// releases budget and protection cleanly.
	cat.saveErrOnce = errors.Mark(merr.WrapErrIoFailedReason("cas not met"), predicates.ErrNotMet)
	cat.saveCommit = false
	second := newTestSmallSnapshotData(100, 83, "definite_not_met")
	second.Segments = []*datapb.SegmentDescription{{
		SegmentId:  8301,
		IndexFiles: []*indexpb.IndexFilePathInfo{{BuildID: 8302}},
	}}
	second.SegmentIDs = []int64{8301}
	second.BuildIDs = []int64{8302}
	budgetBefore := sm.getStore().used
	require.Error(t, sm.SaveSnapshot(ctx, second))
	require.Equal(t, budgetBefore, sm.getStore().used, "definite ErrNotMet + !exists must release budget")
	require.False(t, sm.IsSegmentGCBlocked(100, 8301))
	require.False(t, sm.IsBuildIDGCBlocked(100, 8302))
}

func TestHybridSnapshotStore_GCDeletingBlocksConcurrentRematerialization(t *testing.T) {
	ctx := t.Context()
	paramtable.Init()
	oldEnable := paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("true")
	defer paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(oldEnable)

	cat := newMemSnapshotCatalog()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	sm, err := NewSnapshotMeta(ctx, cat, cm)
	require.NoError(t, err)
	defer sm.Close()

	require.NoError(t, sm.SaveSnapshot(ctx, newTestSmallSnapshotData(100, 20, "mat_drop")))
	info, err := sm.GetSnapshot(ctx, 100, "mat_drop")
	require.NoError(t, err)

	// Materialize the snapshot to S3 first so S3Materialized=true.
	metadataPath, err := sm.EnsureSnapshotS3Location(ctx, info)
	require.NoError(t, err)
	exist, err := cm.Exist(ctx, metadataPath)
	require.NoError(t, err)
	require.True(t, exist)

	// Simulate DropSnapshot's CAS persisting Deleting in catalog while returning
	// an ambiguous error + failed reconcile, leaving stale Committed in memory.
	staleCommitted, err := sm.GetSnapshot(ctx, 100, "mat_drop")
	require.NoError(t, err)
	require.True(t, staleCommitted.GetS3Materialized())
	deletingInCatalog := cloneSnapshotInfo(staleCommitted)
	deletingInCatalog.State = datapb.SnapshotState_SnapshotStateDeleting
	require.NoError(t, cat.SaveSnapshot(ctx, deletingInCatalog))

	// Re-publication must be blocked throughout the locked S3 cleanup.
	cleaned, err := sm.CleanupDeletingSnapshot(ctx, deletingInCatalog, func(cleanCtx context.Context) error {
		manifestDir, _ := snapshotstorage.GetSnapshotPaths(cm.RootPath(), 100, 20)
		require.NoError(t, cm.RemoveWithPrefix(cleanCtx, manifestDir+"/"))
		require.NoError(t, cm.Remove(cleanCtx, metadataPath))
		_, err := sm.EnsureSnapshotS3Location(ctx, staleCommitted)
		require.ErrorIs(t, err, merr.ErrSnapshotNotFound)
		exist, err := cm.Exist(ctx, metadataPath)
		require.NoError(t, err)
		require.False(t, exist)
		return nil
	})
	require.NoError(t, err)
	require.True(t, cleaned)
	sm.getStore().gateMu.Lock()
	_, gateRemains := sm.getStore().gates[20]
	sm.getStore().gateMu.Unlock()
	require.False(t, gateRemains, "drop gate must be cleaned up after MetaKV records are deleted")
}

func TestSnapshotManager_CreateSnapshotWithID_IdempotentReplayAfterRestart(t *testing.T) {
	ctx := t.Context()
	paramtable.Init()
	oldEnable := paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("true")
	defer paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(oldEnable)

	cat := newMemSnapshotCatalog()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	sm1, err := NewSnapshotMeta(ctx, cat, cm)
	require.NoError(t, err)
	require.NoError(t, sm1.SaveSnapshot(ctx, newTestSmallSnapshotData(100, 55, "replay_after_restart")))
	sm1.Close()

	// Fresh SnapshotMeta + Manager simulates a DataCoord restart with empty in-memory maps.
	sm2, err := NewSnapshotMeta(ctx, cat, cm)
	require.NoError(t, err)
	defer sm2.Close()
	mgr := NewSnapshotManager(nil, sm2, nil, nil, nil, nil, nil, nil)

	// Replaying the same WAL message (same pre-allocated snapshotID=55) succeeds idempotently.
	gotID, err := mgr.CreateSnapshotWithID(ctx, 55, 100, "replay_after_restart", "", 0, nil)
	require.NoError(t, err)
	require.Equal(t, int64(55), gotID)

	// A local-only generation cannot satisfy a replicated ACK with the same ID.
	header := &message.CreateSnapshotMessageHeader{CollectionId: 100, SnapshotId: 55, Name: "replay_after_restart"}
	_, err = mgr.CreateSnapshotFromAck(ctx, header, nil, nil, true)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	gotID, err = mgr.CreateSnapshotFromAck(ctx, header, nil, nil, false)
	require.NoError(t, err)
	require.Equal(t, header.GetSnapshotId(), gotID)

	// An independent request with a different snapshotID for the same name must still fail.
	_, err = mgr.CreateSnapshotWithID(ctx, 56, 100, "replay_after_restart", "", 0, nil)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
}

func TestHybridSnapshotStore_DeleteReturnsCleanupError(t *testing.T) {
	ctx := t.Context()
	paramtable.Init()
	cat := newMemSnapshotCatalog()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	sm, err := NewSnapshotMeta(ctx, cat, cm)
	require.NoError(t, err)
	defer sm.Close()

	// Exercise the catalog failure after a successful object deletion.
	data := newTestSmallSnapshotData(100, 60, "drop_err")
	metadataPath, err := sm.writer.Save(ctx, data)
	require.NoError(t, err)
	info := data.SnapshotInfo
	info.State = datapb.SnapshotState_SnapshotStateDeleting
	info.S3Location = metadataPath
	defer mockey.Mock((*memSnapshotCatalog).DropSnapshotCAS).Return(merr.ErrIoFailed).Build().UnPatch()
	require.ErrorIs(t, sm.getStore().Delete(ctx, info), merr.ErrIoFailed)
}

func TestHybridSnapshotStore_ObjectStorageCommittedSaveReconcilesOnAmbiguousError(t *testing.T) {
	ctx := t.Context()
	paramtable.Init()
	oldEnable := paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("false")
	defer paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(oldEnable)

	cat := newMemSnapshotCatalog()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	sm, err := NewSnapshotMeta(ctx, cat, cm)
	require.NoError(t, err)
	defer sm.Close()

	// Wrap SaveSnapshot so the Pending write succeeds, while the final Committed
	// write persists Committed in catalog but returns ErrIoFailed (timeout).
	origCat := cat
	saveCount := 0
	committedCat := &ambiguousObjectStoreCatalog{
		memSnapshotCatalog: origCat,
		onSaveSnapshot: func(ctx context.Context, info *datapb.SnapshotInfo) error {
			saveCount++
			if err := origCat.SaveSnapshot(ctx, info); err != nil {
				return err
			}
			if info.GetState() == datapb.SnapshotState_SnapshotStateCommitted {
				return merr.ErrIoFailed
			}
			return nil
		},
	}
	sm2, err := NewSnapshotMeta(ctx, committedCat, cm)
	require.NoError(t, err)
	defer sm2.Close()

	data := newTestSmallSnapshotData(100, 30, "obj_reconcile")
	require.NoError(t, sm2.SaveSnapshot(ctx, data))
	require.Equal(t, 1, saveCount)
	require.Equal(t, 2, origCat.saveSnapshotCnt)
	got, err := sm2.GetSnapshot(ctx, 100, "obj_reconcile")
	require.NoError(t, err)
	require.Equal(t, int64(30), got.GetId())
	require.Equal(t, datapb.SnapshotState_SnapshotStateCommitted, got.GetState())

	// Subcase 2: Object-storage Committed write AND immediate LoadSnapshot both fail.
	// Compaction + GC protection stay active before retry; retry on the same
	// pre-allocated snapshotID=31 with different generated buildIDs adopts
	// snapshot 31 with its ORIGINAL committed references.
	origCat.loadErrRemaining = 1
	data1 := newTestSmallSnapshotData(100, 31, "obj_unresolved_retry")
	data1.SnapshotInfo.CompactionExpireTime = uint64(time.Now().Add(time.Hour).Unix())
	data1.Segments = []*datapb.SegmentDescription{{
		SegmentId:  9101,
		IndexFiles: []*indexpb.IndexFilePathInfo{{BuildID: 9102}},
	}}
	data1.SegmentIDs = []int64{9101}
	data1.BuildIDs = []int64{9102}
	require.Error(t, sm2.SaveSnapshot(ctx, data1))
	require.True(t, sm2.IsSegmentGCBlocked(100, 9101))
	require.True(t, sm2.IsBuildIDGCBlocked(100, 9102))
	require.True(t, sm2.IsSegmentCompactionProtected(9101))

	retryData := newTestSmallSnapshotData(100, 31, "obj_unresolved_retry")
	retryData.Segments = []*datapb.SegmentDescription{{
		SegmentId:  9201,
		IndexFiles: []*indexpb.IndexFilePathInfo{{BuildID: 9202}},
	}}
	retryData.SegmentIDs = []int64{9201}
	retryData.BuildIDs = []int64{9202}
	require.NoError(t, sm2.SaveSnapshot(ctx, retryData))
	require.Equal(t, int64(31), retryData.SnapshotInfo.GetId())
	// Retry cleared pending protection and rebuilt global protection automatically.
	require.True(t, sm2.IsSegmentGCBlocked(100, 9101), "adopted object-storage snapshot must retain original committed segment GC protection")
	require.True(t, sm2.IsBuildIDGCBlocked(100, 9102), "adopted object-storage snapshot must retain original committed buildID GC protection")
	require.False(t, sm2.IsBuildIDGCBlocked(100, 9202), "discarded retry buildID must not replace committed snapshot references")
}

type ambiguousObjectStoreCatalog struct {
	*memSnapshotCatalog
	onSaveSnapshot func(ctx context.Context, info *datapb.SnapshotInfo) error
}

func (c *ambiguousObjectStoreCatalog) SaveSnapshot(ctx context.Context, info *datapb.SnapshotInfo) error {
	return c.onSaveSnapshot(ctx, info)
}

func (c *ambiguousObjectStoreCatalog) SaveSnapshotCAS(ctx context.Context, expected, updated *datapb.SnapshotInfo) error {
	if err := c.memSnapshotCatalog.SaveSnapshotCAS(ctx, expected, updated); err != nil {
		return err
	}
	if updated.GetState() == datapb.SnapshotState_SnapshotStateCommitted {
		// Delegate to onSaveSnapshot for counting / ambiguous error injection,
		// rolling back the double-increment on saveSnapshotCnt first.
		c.mu.Lock()
		c.saveSnapshotCnt--
		c.mu.Unlock()
		return c.onSaveSnapshot(ctx, updated)
	}
	return nil
}

func TestHybridSnapshotStore_PendingGCUsesCASBeforeDeleteS3(t *testing.T) {
	ctx := t.Context()
	paramtable.Init()
	oldEnable := paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("false")
	defer paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(oldEnable)

	t.Run("delayed Phase 2 commit wins CAS and GC never deletes S3", func(t *testing.T) {
		cat := newMemSnapshotCatalog()
		cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
		sm, err := NewSnapshotMeta(ctx, cat, cm)
		require.NoError(t, err)
		defer sm.Close()

		data := newTestSmallSnapshotData(100, 71, "pending_cas_commit_wins")
		metadataPath, err := sm.writer.Save(ctx, data)
		require.NoError(t, err)
		pending := cloneSnapshotInfo(data.SnapshotInfo)
		pending.State = datapb.SnapshotState_SnapshotStatePending
		pending.StorageMode = datapb.SnapshotStorageMode_SnapshotStorageModeObjectStorage
		pending.PendingStartTime = time.Now().Add(-time.Hour).UnixMilli()
		require.NoError(t, cat.SaveSnapshot(ctx, pending))

		// Simulate a delayed Phase 2 commit landing in etcd right before GC's
		// PENDING -> DELETING CAS executes.
		var committedOnce sync.Once
		cat.onSaveCAS = func(_ context.Context, expected, updated *datapb.SnapshotInfo) error {
			if updated.GetState() == datapb.SnapshotState_SnapshotStateDeleting {
				committedOnce.Do(func() {
					committed := cloneSnapshotInfo(expected)
					committed.State = datapb.SnapshotState_SnapshotStateCommitted
					committed.S3Location = metadataPath
					cat.mu.Lock()
					cat.infos[memKey(100, 71)] = committed
					cat.mu.Unlock()
				})
			}
			return nil
		}

		deleteCalled := false
		cleaned, err := sm.TryCleanupPendingSnapshot(ctx, pending, time.Minute, func(context.Context) error {
			deleteCalled = true
			return nil
		})
		require.NoError(t, err)
		require.False(t, cleaned)
		require.False(t, deleteCalled, "GC must not delete S3 files when PENDING -> DELETING CAS loses to delayed commit")

		got, exists, err := cat.LoadSnapshot(ctx, 100, 71)
		require.NoError(t, err)
		require.True(t, exists)
		require.Equal(t, datapb.SnapshotState_SnapshotStateCommitted, got.GetState())
		metaExists, err := cm.Exist(ctx, metadataPath)
		require.NoError(t, err)
		require.True(t, metaExists)
	})

	t.Run("GC claims DELETING before deleting S3 and blocks delayed Phase 2 commit", func(t *testing.T) {
		cat := newMemSnapshotCatalog()
		cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
		sm, err := NewSnapshotMeta(ctx, cat, cm)
		require.NoError(t, err)
		defer sm.Close()

		data := newTestSmallSnapshotData(100, 72, "pending_cas_gc_wins")
		metadataPath, err := sm.writer.Save(ctx, data)
		require.NoError(t, err)
		pending := cloneSnapshotInfo(data.SnapshotInfo)
		pending.State = datapb.SnapshotState_SnapshotStatePending
		pending.StorageMode = datapb.SnapshotStorageMode_SnapshotStorageModeObjectStorage
		pending.PendingStartTime = time.Now().Add(-time.Hour).UnixMilli()
		require.NoError(t, cat.SaveSnapshot(ctx, pending))

		sm.recordPendingProtection(72, 0, []int64{1072}, []int64{2072})
		require.True(t, sm.IsSegmentGCBlocked(100, 1072))
		require.True(t, sm.IsBuildIDGCBlocked(100, 2072))
		deleteCalled := false
		cleaned, err := sm.TryCleanupPendingSnapshot(ctx, pending, time.Minute, func(opCtx context.Context) error {
			deleteCalled = true
			require.False(t, sm.IsSegmentGCBlocked(100, 1072))
			require.False(t, sm.IsBuildIDGCBlocked(100, 2072))
			// Before S3 deletion begins, catalog must already be in DELETING state.
			cur, exists, loadErr := cat.LoadSnapshot(opCtx, 100, 72)
			require.NoError(t, loadErr)
			require.True(t, exists)
			require.Equal(t, datapb.SnapshotState_SnapshotStateDeleting, cur.GetState())

			// A delayed Phase 2 CAS from the original PENDING record must fail.
			delayedCommit := cloneSnapshotInfo(pending)
			delayedCommit.State = datapb.SnapshotState_SnapshotStateCommitted
			delayedCommit.S3Location = metadataPath
			casErr := cat.SaveSnapshotCAS(opCtx, pending, delayedCommit)
			require.True(t, errors.Is(casErr, predicates.ErrNotMet), "%v", casErr)
			return nil
		})
		require.NoError(t, err)
		require.True(t, cleaned)
		require.True(t, deleteCalled)

		_, exists, err := cat.LoadSnapshot(ctx, 100, 72)
		require.NoError(t, err)
		require.False(t, exists)
	})
}

func TestHybridSnapshotStore_RetryClearsSupersededCandidateProtection(t *testing.T) {
	ctx := t.Context()
	paramtable.Init()
	oldEnable := paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("true")
	defer paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(oldEnable)

	cat := newMemSnapshotCatalog()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	sm, err := NewSnapshotMeta(ctx, cat, cm)
	require.NoError(t, err)
	defer sm.Close()

	// Attempt 1 fails ambiguously without committing; candidate A segments/builds stay protected.
	cat.saveErrOnce = merr.ErrIoFailed
	cat.saveCommit = false
	candA := newTestSmallSnapshotData(100, 73, "superseded_retry")
	candA.Segments = []*datapb.SegmentDescription{{
		SegmentId:  7101,
		IndexFiles: []*indexpb.IndexFilePathInfo{{BuildID: 7102}},
	}}
	candA.SegmentIDs = []int64{7101}
	candA.BuildIDs = []int64{7102}
	require.Error(t, sm.SaveSnapshot(ctx, candA))
	require.True(t, sm.IsSegmentGCBlocked(100, 7101))
	require.True(t, sm.IsBuildIDGCBlocked(100, 7102))

	// Attempt 2 retries same snapshotID with candidate B (post-compaction segments) and commits.
	// Superseded candidate A protection must be removed automatically without manual rebuild.
	candB := newTestSmallSnapshotData(100, 73, "superseded_retry")
	candB.Segments = []*datapb.SegmentDescription{{
		SegmentId:  7201,
		IndexFiles: []*indexpb.IndexFilePathInfo{{BuildID: 7202}},
	}}
	candB.SegmentIDs = []int64{7201}
	candB.BuildIDs = []int64{7202}
	require.NoError(t, sm.SaveSnapshot(ctx, candB))
	require.True(t, sm.IsSegmentGCBlocked(100, 7201))
	require.True(t, sm.IsBuildIDGCBlocked(100, 7202))
	require.False(t, sm.IsSegmentGCBlocked(100, 7101), "superseded candidate A segment must not remain GC-blocked")
	require.False(t, sm.IsBuildIDGCBlocked(100, 7102), "superseded candidate A buildID must not remain GC-blocked")
}

func TestHybridSnapshotStore_RetrySmallerCandidateRetainsLargerReservation(t *testing.T) {
	ctx := t.Context()
	paramtable.Init()
	oldEnable := paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("true")
	defer paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(oldEnable)

	cat := newMemSnapshotCatalog()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	sm, err := NewSnapshotMeta(ctx, cat, cm)
	require.NoError(t, err)
	defer sm.Close()

	// Build a larger candidate A and a smaller candidate B for snapshotID=74.
	large := newTestSmallSnapshotData(100, 74, "budget_retry")
	large.SnapshotInfo.Description = strings.Repeat("x", 1024)
	small := newTestSmallSnapshotData(100, 74, "budget_retry")

	// Attempt 1 commits large payload in catalog, but returns an ambiguous error and fails readback.
	cat.saveErrOnce = merr.ErrIoFailed
	cat.saveCommit = true
	cat.loadErrRemaining = 1
	require.Error(t, sm.SaveSnapshot(ctx, large))
	largeBytes := sm.getStore().used
	require.Greater(t, largeBytes, int64(1024))

	// Set total budget equal to largeBytes + 100 so no second snapshot can steal
	// budget unless snapshot 74 prematurely shrinks its reservation.
	limit := largeBytes + 100
	oldBudget := paramtable.Get().DataCoordCfg.SnapshotSmallSnapshotMaxTotalBytes.SwapTempValue(fmt.Sprintf("%d", limit))
	defer paramtable.Get().DataCoordCfg.SnapshotSmallSnapshotMaxTotalBytes.SwapTempValue(oldBudget)

	// Attempt 2 retries with smaller candidate B: before catalog confirms outcome,
	// reservation must stay at largeBytes (cannot be stolen by another snapshot).
	observedDuringRetry := int64(0)
	otherReserved := true
	cat.onSavePayload = func() {
		observedDuringRetry = sm.getStore().used
		otherReserved = sm.getStore().reserve(999, 200)
	}
	require.NoError(t, sm.SaveSnapshot(ctx, small))
	require.Equal(t, largeBytes, observedDuringRetry, "smaller retry must not shrink pending reservation before confirmation")
	require.False(t, otherReserved, "another snapshot must not claim unconfirmed reservation diff")
	require.Equal(t, largeBytes, sm.getStore().used, "adopted larger snapshot must retain exact committed byte count")

	// Subcase 2: When Attempt 1 did NOT commit, a smaller Attempt 2 retains largeBytes
	// during the write and settles down to exact smaller bytes once committed.
	oldBudget2 := paramtable.Get().DataCoordCfg.SnapshotSmallSnapshotMaxTotalBytes.SwapTempValue("0")
	defer paramtable.Get().DataCoordCfg.SnapshotSmallSnapshotMaxTotalBytes.SwapTempValue(oldBudget2)
	large2 := newTestSmallSnapshotData(100, 75, "budget_settle")
	large2.SnapshotInfo.Description = strings.Repeat("y", 1024)
	small2 := newTestSmallSnapshotData(100, 75, "budget_settle")
	cat.saveErrOnce = merr.ErrIoFailed
	cat.saveCommit = false
	require.Error(t, sm.SaveSnapshot(ctx, large2))
	large2Reserved := sm.getStore().charged[75]
	require.Greater(t, large2Reserved, int64(1024))

	var duringWrite int64
	cat.onSavePayload = func() {
		duringWrite = sm.getStore().charged[75]
	}
	require.NoError(t, sm.SaveSnapshot(ctx, small2))
	require.Equal(t, large2Reserved, duringWrite)
	require.Less(t, sm.getStore().charged[75], large2Reserved, "confirmed smaller commit must settle exact bytes")
}

type stubSnapshotAllocator struct {
	allocator.Allocator
	mu    sync.Mutex
	next  int64
	calls int
}

func (a *stubSnapshotAllocator) AllocID(_ context.Context) (int64, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.calls++
	id := a.next
	a.next++
	return id, nil
}

type stubGenSnapshotHandler struct {
	meta.Handler
	gen func(ctx context.Context, collectionID int64) (*snapshotstorage.SnapshotData, error)
}

func (h *stubGenSnapshotHandler) GenSnapshot(ctx context.Context, collectionID int64, _ []*msgpb.MsgPosition) (*snapshotstorage.SnapshotData, error) {
	return h.gen(ctx, collectionID)
}

func TestSnapshotManager_LegacyCreateSnapshotReusesIDOnRetry(t *testing.T) {
	ctx := t.Context()
	paramtable.Init()
	oldEnable := paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("true")
	defer paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(oldEnable)

	cat := newMemSnapshotCatalog()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	sm, err := NewSnapshotMeta(ctx, cat, cm)
	require.NoError(t, err)
	defer sm.Close()

	alloc := &stubSnapshotAllocator{next: 500}
	handler := &stubGenSnapshotHandler{
		gen: func(_ context.Context, collectionID int64) (*snapshotstorage.SnapshotData, error) {
			return newTestSmallSnapshotData(collectionID, 0, ""), nil
		},
	}
	mgr := NewSnapshotManager(nil, sm, nil, alloc, handler, nil, nil, nil)

	// Attempt 1 (legacy CreateSnapshot without pre-allocated header snapshot_id):
	// MetaKV write times out without committing, leaving budget + pending protection on ID 500.
	cat.saveErrOnce = merr.ErrIoFailed
	cat.saveCommit = false
	_, err = mgr.CreateSnapshot(ctx, 100, "legacy_snap", "", 0, nil)
	require.Error(t, err)
	require.Equal(t, 1, alloc.calls)
	require.Greater(t, sm.getStore().charged[500], int64(0))

	// Attempt 2 retries the legacy WAL message: must reuse ID 500 without allocating a new ID,
	// leaving zero orphaned budget or pending protection.
	gotID, err := mgr.CreateSnapshot(ctx, 100, "legacy_snap", "", 0, nil)
	require.NoError(t, err)
	require.Equal(t, int64(500), gotID)
	require.Equal(t, 1, alloc.calls, "legacy retry must reuse previously allocated snapshotID")
	require.Len(t, sm.getStore().charged, 1)
	require.Empty(t, sm.pendingProtections)
	_, hasPending := mgr.getLegacyPendingID(100, "legacy_snap")
	require.False(t, hasPending)
}

func TestHybridSnapshotStore_ObjectRetryFencesDelayedCommit(t *testing.T) {
	paramtable.Init()
	cfg := &paramtable.Get().DataCoordCfg
	old := cfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("false")
	defer cfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(old)

	for _, tc := range []struct {
		name       string
		winner     datapb.SnapshotState
		wantWrites int
		wantErr    error
	}{
		{"refresh wins", datapb.SnapshotState_SnapshotStatePending, 1, nil},
		{"delayed commit wins", datapb.SnapshotState_SnapshotStateCommitted, 0, nil},
		{"cleanup wins", datapb.SnapshotState_SnapshotStateDeleting, 0, predicates.ErrNotMet},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			cat := newMemSnapshotCatalog()
			sm := CreateTestSnapshotMeta(t)
			sm.catalog = cat
			defer sm.Close()
			first := newTestSmallSnapshotData(100, 51, "fenced")
			first.SegmentIDs, first.BuildIDs = []int64{1051}, []int64{101}
			pending := cloneSnapshotInfo(first.SnapshotInfo)
			pending.State = datapb.SnapshotState_SnapshotStatePending
			// Simulate clock skew so a wall-clock-only refresh would go backwards.
			pending.PendingStartTime = time.Now().Add(time.Hour).UnixMilli()
			require.NoError(t, cat.SaveSnapshot(ctx, pending))
			delayed := cloneSnapshotInfo(pending)
			delayed.State = datapb.SnapshotState_SnapshotStateCommitted
			path, err := sm.writer.Save(ctx, first)
			require.NoError(t, err)
			delayed.S3Location = path

			var refresh *datapb.SnapshotInfo
			cat.onSaveCAS = func(ctx context.Context, expected, updated *datapb.SnapshotInfo) error {
				if updated.GetState() != datapb.SnapshotState_SnapshotStatePending {
					return nil
				}
				require.True(t, proto.Equal(pending, expected))
				require.Equal(t, pending.GetPendingStartTime()+1, updated.GetPendingStartTime())
				refresh = cloneSnapshotInfo(updated)
				if tc.winner != datapb.SnapshotState_SnapshotStatePending {
					winner := cloneSnapshotInfo(delayed)
					winner.State = tc.winner
					return cat.SaveSnapshotCAS(ctx, pending, winner)
				}
				return nil
			}
			writes := 0
			var save func(*snapshotstorage.SnapshotWriter, context.Context, *snapshotstorage.SnapshotData) (string, error)
			defer mockey.Mock((*snapshotstorage.SnapshotWriter).Save).Origin(&save).To(
				func(w *snapshotstorage.SnapshotWriter, ctx context.Context, data *snapshotstorage.SnapshotData) (string, error) {
					writes++
					current, ok, err := cat.LoadSnapshot(ctx, 100, 51)
					require.NoError(t, err)
					require.True(t, ok)
					require.True(t, proto.Equal(refresh, current))
					err = cat.SaveSnapshotCAS(ctx, pending, delayed)
					require.True(t, errors.Is(err, predicates.ErrNotMet), "%v", err)
					return save(w, ctx, data)
				}).Build().UnPatch()

			retry := newTestSmallSnapshotData(100, 51, "fenced")
			retry.Segments[0].SegmentId = 2051
			retry.BuildIDs = []int64{201}
			err = sm.SaveSnapshot(ctx, retry)
			require.True(t, errors.Is(err, tc.wantErr), "got %v, want %v", err, tc.wantErr)
			require.NotNil(t, refresh)
			require.Equal(t, tc.wantWrites, writes)
			if tc.wantErr != nil {
				return
			}
			committed, exists, err := cat.LoadSnapshot(ctx, 100, 51)
			require.NoError(t, err)
			require.True(t, exists)
			require.Equal(t, datapb.SnapshotState_SnapshotStateCommitted, committed.GetState())
			if tc.wantWrites == 0 {
				require.True(t, proto.Equal(delayed, committed))
				require.Equal(t, []int64{1051}, retry.SegmentIDs)
				require.Equal(t, []int64{101}, retry.BuildIDs)
			} else {
				require.Equal(t, refresh.GetPendingStartTime(), committed.GetPendingStartTime())
				require.Equal(t, []int64{2051}, retry.SegmentIDs)
				require.Equal(t, []int64{201}, retry.BuildIDs)
			}
		})
	}
}

func TestHybridSnapshotStore_StaleDeletingScanPreservesReusedID(t *testing.T) {
	paramtable.Init()
	ctx := t.Context()
	cat := newMemSnapshotCatalog()
	sm := CreateTestSnapshotMeta(t)
	sm.catalog = cat
	defer sm.Close()
	stale := &datapb.SnapshotInfo{
		Id: 91, CollectionId: 100, Name: "old",
		State: datapb.SnapshotState_SnapshotStateDeleting, S3Materialized: true,
		StorageMode: datapb.SnapshotStorageMode_SnapshotStorageModeMetaKV,
	}
	deleteS3 := func(context.Context) error {
		t.Fatal("stale cleanup touched S3")
		return nil
	}
	cat.loadErrRemaining = 1
	cleaned, err := sm.CleanupDeletingSnapshot(ctx, stale, deleteS3)
	require.Error(t, err)
	require.False(t, cleaned)
	cleaned, err = sm.CleanupDeletingSnapshot(ctx, stale, deleteS3)
	require.NoError(t, err)
	require.False(t, cleaned)

	reused := cloneSnapshotInfo(stale)
	reused.Name = "new"
	for _, state := range []datapb.SnapshotState{datapb.SnapshotState_SnapshotStateDeleting, datapb.SnapshotState_SnapshotStateCommitted} {
		reused.State = state
		require.NoError(t, cat.SaveSnapshot(ctx, reused))
		if state == datapb.SnapshotState_SnapshotStateCommitted {
			InsertTestSnapshot(sm, reused, []int64{92}, []int64{93})
		}
		cleaned, err = sm.CleanupDeletingSnapshot(ctx, stale, deleteS3)
		require.NoError(t, err)
		require.False(t, cleaned)
		current, exists, err := cat.LoadSnapshot(ctx, 100, 91)
		require.NoError(t, err)
		require.True(t, exists)
		require.True(t, proto.Equal(reused, current))
	}
	got, err := sm.GetSnapshot(ctx, 100, "new")
	require.NoError(t, err)
	require.Same(t, reused, got)
	require.Empty(t, sm.getStore().gates)
}

func TestHybridSnapshotStore_RestartOrphansWithoutLiveMetaKV(t *testing.T) {
	paramtable.Init()
	for _, tc := range []struct {
		name       string
		withObject bool
	}{
		{"empty catalog", false},
		{"object storage only", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			cat := newMemSnapshotCatalog()
			cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
			if tc.withObject {
				data := newTestSmallSnapshotData(100, 90, "object")
				location, err := snapshotstorage.NewSnapshotWriter(cm).Save(ctx, data)
				require.NoError(t, err)
				data.SnapshotInfo.S3Location = location
				data.SnapshotInfo.State = datapb.SnapshotState_SnapshotStateCommitted
				require.NoError(t, cat.SaveSnapshot(ctx, data.SnapshotInfo))
			}
			cat.payloads[memKey(100, 99)] = []byte("orphan")
			sm, err := NewSnapshotMeta(ctx, cat, cm)
			require.NoError(t, err)
			defer sm.Close()
			require.Eventually(t, sm.getStore().scanned.Load, 5*time.Second, 10*time.Millisecond)
			_, exists, err := cat.LoadSnapshotPayload(ctx, 100, 99)
			require.NoError(t, err)
			require.False(t, exists)
		})
	}
}

func TestHybridSnapshotStore_TransactionCeilingIncludesRootedKeys(t *testing.T) {
	paramtable.Init()
	cfg := &paramtable.Get().DataCoordCfg
	old := cfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("true")
	defer cfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(old)
	oldMax := cfg.SnapshotSmallSnapshotMaxBytes.SwapTempValue("1048576")
	defer cfg.SnapshotSmallSnapshotMaxBytes.SwapTempValue(oldMax)
	oldTotal := cfg.SnapshotSmallSnapshotMaxTotalBytes.SwapTempValue("0")
	defer cfg.SnapshotSmallSnapshotMaxTotalBytes.SwapTempValue(oldTotal)

	for _, tc := range []struct {
		name   string
		excess int
		mode   datapb.SnapshotStorageMode
	}{
		{"exactly 1 MiB", 0, datapb.SnapshotStorageMode_SnapshotStorageModeMetaKV},
		{"one byte over", 1, datapb.SnapshotStorageMode_SnapshotStorageModeObjectStorage},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			cat := newMemSnapshotCatalog()
			sm := CreateTestSnapshotMeta(t)
			sm.catalog = cat
			defer sm.Close()
			data := newTestSmallSnapshotData(100, 95, "ceiling")
			data.Segments = nil
			data.SnapshotInfo.Description = strings.Repeat("x", maxMetaKVSnapshotTxnBytes/2-4096)
			info := cloneSnapshotInfo(data.SnapshotInfo)
			info.State = datapb.SnapshotState_SnapshotStateCommitted
			prepared := *data
			prepared.SnapshotInfo = info
			prepared.GCReferences = &datapb.SnapshotGCReferences{}
			payload, fits, err := sm.writer.PrepareSnapshotPayload(ctx, &prepared, maxMetaKVSnapshotTxnBytes)
			require.NoError(t, err)
			require.True(t, fits)
			info.StorageMode = datapb.SnapshotStorageMode_SnapshotStorageModeMetaKV
			info.MetakvPayloadBytes = int64(proto.Size(payload))
			keyBytes := maxMetaKVSnapshotTxnBytes - metaKVSnapshotTxnFraming - proto.Size(info) - proto.Size(payload) + tc.excess
			require.Positive(t, keyBytes)
			defer mockey.Mock((*memSnapshotCatalog).SnapshotPayloadKeyBytes).Return(keyBytes).Build().UnPatch()

			require.NoError(t, sm.SaveSnapshot(ctx, data))
			require.Equal(t, tc.mode, data.SnapshotInfo.GetStorageMode())
			require.Equal(t, data.SnapshotInfo.GetMetakvPayloadBytes(), sm.getStore().used)
			_, exists := cat.payloads[memKey(100, 95)]
			require.Equal(t, tc.mode == datapb.SnapshotStorageMode_SnapshotStorageModeMetaKV, exists)
		})
	}
}

func TestHybridSnapshotStore_DeletingCleanupChecksCASAfterS3(t *testing.T) {
	ctx := t.Context()
	for _, mode := range []datapb.SnapshotStorageMode{
		datapb.SnapshotStorageMode_SnapshotStorageModeObjectStorage,
		datapb.SnapshotStorageMode_SnapshotStorageModeMetaKV,
	} {
		t.Run(mode.String(), func(t *testing.T) {
			cat := newMemSnapshotCatalog()
			sm := CreateTestSnapshotMeta(t)
			sm.catalog = cat
			defer sm.Close()
			stale := &datapb.SnapshotInfo{
				Id: 97, CollectionId: 100, State: datapb.SnapshotState_SnapshotStateDeleting,
				StorageMode: mode, S3Materialized: mode == datapb.SnapshotStorageMode_SnapshotStorageModeMetaKV,
			}
			require.NoError(t, cat.SaveSnapshot(ctx, stale))
			replacement := cloneSnapshotInfo(stale)
			replacement.State = datapb.SnapshotState_SnapshotStateCommitted
			cleaned, err := sm.CleanupDeletingSnapshot(ctx, stale, func(ctx context.Context) error {
				require.False(t, sm.getStore().opLocks.TryLock(stale.Id), "S3 cleanup must hold the save lock")
				// Simulate another catalog writer outside this coordinator.
				return cat.SaveSnapshot(ctx, replacement)
			})
			require.Error(t, err)
			require.False(t, cleaned)
			got, exists, err := cat.LoadSnapshot(ctx, 100, 97)
			require.NoError(t, err)
			require.True(t, exists)
			require.True(t, proto.Equal(replacement, got))
		})
	}
}

func TestHybridSnapshotStore_OrphanCleanupDefersConcurrentSave(t *testing.T) {
	ctx := t.Context()
	cat := newMemSnapshotCatalog()
	sm := CreateTestSnapshotMeta(t)
	sm.catalog = cat
	defer sm.Close()
	store := sm.getStore()
	orphan := snapshotKey{collectionID: 100, snapshotID: 98}
	cat.payloads[memKey(100, 98)] = []byte("payload")
	store.opLocks.Lock(98)
	remaining := store.cleanupOrphanPayloads(ctx, time.Second, []snapshotKey{orphan})
	store.opLocks.Unlock(98)
	require.Equal(t, []snapshotKey{orphan}, remaining)

	require.NoError(t, cat.SaveSnapshot(ctx, &datapb.SnapshotInfo{
		Id: 98, CollectionId: 100, State: datapb.SnapshotState_SnapshotStateCommitted,
		StorageMode: datapb.SnapshotStorageMode_SnapshotStorageModeMetaKV,
	}))
	require.Empty(t, store.cleanupOrphanPayloads(ctx, time.Second, remaining))
	_, exists, err := cat.LoadSnapshotPayload(ctx, 100, 98)
	require.NoError(t, err)
	require.True(t, exists)
}

func (c *memSnapshotCatalog) ReplaceSnapshotCAS(ctx context.Context, legacy, retiring, pending, committed *datapb.SnapshotInfo, payload []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	oldKey, key := memKey(legacy.GetCollectionId(), legacy.GetId()), memKey(committed.GetCollectionId(), committed.GetId())
	if !proto.Equal(c.infos[oldKey], legacy) || !proto.Equal(c.infos[key], pending) {
		return predicates.ErrNotMet
	}
	err := c.saveErrOnce
	c.saveErrOnce = nil
	if err == nil || c.saveCommit {
		c.infos[oldKey] = cloneSnapshotInfo(retiring)
		c.infos[key] = cloneSnapshotInfo(committed)
		if payload != nil {
			c.payloads[key] = slices.Clone(payload)
		}
	}
	return err
}

func TestHybridSnapshotCDCReplacement(t *testing.T) {
	paramtable.Init()
	enable := &paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize
	for _, oldKV := range []bool{false, true} {
		for _, newKV := range []bool{false, true} {
			for _, pinned := range []bool{false, true} {
				t.Run(fmt.Sprintf("oldKV=%t/newKV=%t/pinned=%t", oldKV, newKV, pinned), func(t *testing.T) {
					ctx := t.Context()
					cat := newMemSnapshotCatalog()
					cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
					sm, err := NewSnapshotMeta(ctx, cat, cm)
					require.NoError(t, err)
					t.Cleanup(sm.Close)
					defer enable.SwapTempValue(enable.SwapTempValue(fmt.Sprint(oldKV)))
					old := newTestSmallSnapshotData(100, 10, "cut")
					old.Segments[0].ManifestPath = storagev2.MarshalManifestPath(cm.RootPath()+"/old", 1)
					require.NoError(t, sm.SaveSnapshot(ctx, old))
					if pinned {
						_, _, err = sm.PinSnapshotWithID(ctx, 100, 10, "cut", 0, 91)
						require.NoError(t, err)
					}
					enable.SwapTempValue(fmt.Sprint(newKV))
					newData := func(rev int64) *snapshotstorage.SnapshotData {
						data := newTestSmallSnapshotData(100, 11, "cut")
						data.SnapshotInfo.Replicable = true
						data.Segments[0].ManifestPath = storagev2.MarshalManifestPath(cm.RootPath()+"/new", rev)
						return data
					}
					// No durable handoff, followed by a lost response to a committed handoff.
					cat.saveErrOnce = merr.ErrServiceUnavailable
					require.ErrorIs(t, sm.saveSnapshot(ctx, newData(1), 10), merr.ErrServiceUnavailable)
					visible, err := sm.GetSnapshot(ctx, 100, "cut")
					require.NoError(t, err)
					require.EqualValues(t, 10, visible.GetId())
					cat.saveErrOnce, cat.saveCommit = context.DeadlineExceeded, true
					winner := newData(2)
					require.NoError(t, sm.saveSnapshot(ctx, winner, 10))
					require.Equal(t, newKV, winner.SnapshotInfo.GetStorageMode() == datapb.SnapshotStorageMode_SnapshotStorageModeMetaKV)
					require.Empty(t, sm.pendingProtections)
					visible, err = sm.GetSnapshot(ctx, 100, "cut")
					require.NoError(t, err)
					require.EqualValues(t, 11, visible.GetId())
					items, err := sm.ListSnapshots(ctx, 100, 0)
					require.NoError(t, err)
					require.Len(t, items, 1)
					paths, _, ready := sm.RetainedManifests()
					require.True(t, ready)
					require.Equal(t, []string{winner.Segments[0].ManifestPath}, paths[1011])
					require.Equal(t, pinned, sm.IsSegmentGCBlocked(100, 1010))
					expected := winner.SnapshotInfo.GetMetakvPayloadBytes()
					if pinned {
						expected += old.SnapshotInfo.GetMetakvPayloadBytes()
						require.Equal(t, []string{old.Segments[0].ManifestPath}, paths[1010])
						_, err = sm.ReadSnapshotDataByPin(ctx, 100, "cut", false, 91)
						require.NoError(t, err)
					}
					require.Equal(t, expected, sm.getStore().used)
					_, exists, err := cat.LoadSnapshot(ctx, 100, 10)
					require.NoError(t, err)
					require.Equal(t, pinned, exists)
					_, exists, err = cat.LoadSnapshotPayload(ctx, 100, 10)
					require.NoError(t, err)
					require.Equal(t, pinned && oldKV, exists)
					// A retry with different candidate data must retain the persisted revision.
					retry := newData(3)
					require.NoError(t, sm.SaveSnapshot(ctx, retry))
					paths, _, ready = sm.RetainedManifests()
					require.True(t, ready)
					require.Equal(t, []string{winner.Segments[0].ManifestPath}, paths[1011])
					require.Equal(t, expected, sm.getStore().used)
				})
			}
		}
	}
}

func TestHybridSnapshotCDCDeletingPin(t *testing.T) {
	paramtable.Init()
	enable := &paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize
	for _, mode := range []string{"object", "walk", "fallback", "export"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			defer enable.SwapTempValue(enable.SwapTempValue(fmt.Sprint(mode != "object")))
			cat := newMemSnapshotCatalog()
			cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
			sm, err := NewSnapshotMeta(ctx, cat, cm)
			require.NoError(t, err)
			t.Cleanup(sm.Close)
			sm.getStore().writer = snapshotstorage.NewSnapshotWriter(cm, snapshotstorage.WithInlineV3MetadataProvider(func() bool { return true }))
			data := newTestSmallSnapshotData(100, 1, "cut")
			seg := data.Segments[0]
			seg.StorageVersion, seg.SegmentLevel, seg.ManifestHasIndex = storage.StorageV3, datapb.SegmentLevel_L1, proto.Bool(false)
			seg.ChannelName = "chan_100v0"
			seg.ManifestPath = storagev2.MarshalManifestPath(cm.RootPath()+"/insert_log/100/1/1001", 2)
			require.NoError(t, sm.SaveSnapshot(ctx, data))
			_, _, err = sm.PinSnapshotWithID(ctx, 100, 1, "cut", 0, 90)
			require.NoError(t, err)
			if mode == "fallback" {
				names, err := sm.DropSnapshotsByCollection(ctx, 100)
				require.NoError(t, err)
				require.Equal(t, []string{"cut"}, names)
			} else {
				require.NoError(t, sm.DropSnapshot(ctx, 100, "cut"))
			}
			sm.Close()
			if mode == "fallback" {
				cat.walkErrOnce = context.DeadlineExceeded
			}
			sm, err = NewSnapshotMeta(ctx, cat, cm)
			require.NoError(t, err)
			t.Cleanup(sm.Close)
			_, err = sm.GetSnapshot(ctx, 100, "cut")
			require.ErrorIs(t, err, merr.ErrSnapshotNotFound)
			require.Eventually(t, func() bool {
				paths, _, ready := sm.RetainedManifests()
				return ready && slices.Equal(paths[1001], []string{seg.ManifestPath})
			}, 5*time.Second, 10*time.Millisecond)
			cat.mu.Lock()
			perKey := cat.loadPayloadCnt
			cat.mu.Unlock()
			require.Equal(t, mode == "fallback", perKey > 0)
			require.True(t, sm.IsPinActive(90))
			info, err := sm.snapshotForPin(ctx, 100, "cut", 90)
			require.NoError(t, err)
			require.Equal(t, datapb.SnapshotState_SnapshotStateDeleting, info.GetState())
			loaded, err := sm.ReadSnapshotDataByID(ctx, 100, "cut", false, 1)
			require.NoError(t, err)
			require.Len(t, loaded.StorageManifests, 1)
			require.NotNil(t, loaded.StorageManifests[0].GetSegmentMeta())
			_, metadata := snapshotstorage.GetSnapshotPaths(cm.RootPath(), 100, 1)
			calls := 0
			remove := func(ctx context.Context) error { calls++; return cm.Remove(ctx, metadata) }
			done, err := sm.CleanupDeletingSnapshot(ctx, info, remove)
			require.NoError(t, err)
			require.False(t, done)
			require.Zero(t, calls)
			if mode == "export" {
				job := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{JobId: 1, CollectionId: 100, SnapshotName: "cut", PinId: 90, TargetS3Path: "s3://bucket/export", State: datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting, DeadlineTime: uint64(time.Now().Add(time.Minute).UnixMilli())}}
				exporter, _ := newSnapshotExportTestManager(t, ctx, newSnapshotExportCatalogFake(job), &Manager{snapshotMeta: sm})
				defer exporter.Close()
				prepared, err := exporter.prepareWorkerRequest(ctx, job)
				require.NoError(t, err)
				require.Equal(t, metadata, prepared.record.GetCopyRequest().GetSnapshotMetadataPath())
				require.FileExists(t, metadata)
			}
			_, _, _, err = sm.UnpinSnapshot(ctx, 90)
			require.NoError(t, err)
			current, ok := sm.SnapshotID2Info.Get(1)
			require.True(t, ok)
			done, err = sm.CleanupDeletingSnapshot(ctx, current, remove)
			require.NoError(t, err)
			require.True(t, done)
			require.Equal(t, mode == "object" || mode == "export", calls == 1)
			require.NoFileExists(t, metadata)
			require.False(t, sm.IsSegmentGCBlocked(100, 1001))
			require.False(t, sm.SnapshotID2RefIndex.Contain(1))
			require.Zero(t, sm.getStore().used)
			_, exists, err := cat.LoadSnapshotPayload(ctx, 100, 1)
			require.NoError(t, err)
			require.False(t, exists)
		})
	}
}

func TestHybridSnapshotCDCGCAfterAmbiguousReplacement(t *testing.T) {
	paramtable.Init()
	enable := &paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize
	defer enable.SwapTempValue(enable.SwapTempValue("false"))
	ctx := t.Context()
	cat := newMemSnapshotCatalog()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	sm, err := NewSnapshotMeta(ctx, cat, cm)
	require.NoError(t, err)
	t.Cleanup(sm.Close)
	old := newTestSmallSnapshotData(100, 10, "cut")
	require.NoError(t, sm.SaveSnapshot(ctx, old))
	enable.SwapTempValue("true")
	next := newTestSmallSnapshotData(100, 11, "cut")
	next.SnapshotInfo.Replicable = true
	cat.saveErrOnce, cat.saveCommit, cat.loadErrRemaining = context.DeadlineExceeded, true, 1
	require.Error(t, sm.saveSnapshot(ctx, next, 10))
	_, _, ready := sm.RetainedManifests()
	require.False(t, ready)

	// The transaction landed, but its response and immediate read both failed.
	// The GC scan wins the race with replay.
	retired, found, err := cat.LoadSnapshot(ctx, 100, 10)
	require.NoError(t, err)
	require.True(t, found)
	done, err := sm.CleanupDeletingSnapshot(ctx, retired, func(ctx context.Context) error {
		return sm.writer.Drop(ctx, retired.GetS3Location())
	})
	require.NoError(t, err)
	require.True(t, done)
	require.Empty(t, sm.GetActiveCollectionIDs())
	require.Zero(t, sm.totalSnapshots)
	require.NoError(t, sm.SaveSnapshot(ctx, next))
	visible, err := sm.GetSnapshot(ctx, 100, "cut")
	require.NoError(t, err)
	require.EqualValues(t, 11, visible.GetId())
	require.EqualValues(t, 1, sm.totalSnapshots)
	require.Equal(t, visible.GetMetakvPayloadBytes(), sm.getStore().used)
	_, _, ready = sm.RetainedManifests()
	require.True(t, ready)
}

func TestHybridSnapshotSaveOversizeFallbackReusesInlineVerifyCache(t *testing.T) {
	paramtable.Init()
	enable := &paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize
	maxBytesCfg := &paramtable.Get().DataCoordCfg.SnapshotSmallSnapshotMaxBytes
	defer enable.SwapTempValue(enable.SwapTempValue("true"))
	defer maxBytesCfg.SwapTempValue(maxBytesCfg.SwapTempValue("8000"))

	ctx := t.Context()
	cat := newMemSnapshotCatalog()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	sm, err := NewSnapshotMeta(ctx, cat, cm)
	require.NoError(t, err)
	t.Cleanup(sm.Close)

	const totalSegments = 48
	var reads atomic.Int64
	sm.getStore().writer = snapshotstorage.NewSnapshotWriter(
		cm,
		snapshotstorage.WithInlineV3MetadataProvider(func() bool { return true }),
		snapshotstorage.WithInlineV3ManifestStatsReader(func(_ context.Context, _ string, _ *indexpb.StorageConfig) (map[int64]*datapb.TextIndexStats, map[int64]*datapb.JsonKeyStats, error) {
			reads.Add(1)
			return map[int64]*datapb.TextIndexStats{
				11: {FieldID: 11, BuildID: 1, Version: 1},
			}, nil, nil
		}),
	)

	data := newTestSmallSnapshotData(100, 77, "oversize_fallback")
	data.Segments = make([]*datapb.SegmentDescription, 0, totalSegments)
	data.SegmentIDs = make([]int64, 0, totalSegments)
	for i := 0; i < totalSegments; i++ {
		segID := int64(2000 + i)
		data.SegmentIDs = append(data.SegmentIDs, segID)
		data.Segments = append(data.Segments, &datapb.SegmentDescription{
			SegmentId:        segID,
			PartitionId:      1,
			SegmentLevel:     datapb.SegmentLevel_L1,
			ChannelName:      "chan_100v0",
			StorageVersion:   storage.StorageV3,
			ManifestHasIndex: proto.Bool(false),
			ManifestPath:     storagev2.MarshalManifestPath(fmt.Sprintf("v3/seg-%04d", segID), 2),
			TextIndexFiles: map[int64]*datapb.TextIndexStats{
				11: {FieldID: 11, BuildID: 9000 + int64(i), Version: 1},
			},
		})
	}

	require.NoError(t, sm.SaveSnapshot(ctx, data))
	saved, err := sm.GetSnapshot(ctx, 100, "oversize_fallback")
	require.NoError(t, err)
	require.Equal(t, datapb.SnapshotStorageMode_SnapshotStorageModeObjectStorage, saved.GetStorageMode(),
		"oversize snapshot must fall back from MetaKV to object storage")
	require.EqualValues(t, totalSegments, reads.Load(),
		"hybridSnapshotStore.Save must verify each eligible normalized V3 segment once across MetaKV fallback and S3 Save")
}

// Simulate a V6 snapshot created before gc_references was introduced.
func makeLegacySnapshot(t *testing.T, cm storage.ChunkManager, info *datapb.SnapshotInfo) *datapb.SnapshotMetadata {
	t.Helper()
	raw, err := cm.Read(t.Context(), info.GetS3Location())
	require.NoError(t, err)
	metadata, err := snapshotio.ParseSnapshotMetadata(raw)
	require.NoError(t, err)
	require.NotNil(t, metadata.GcReferences)
	metadata.GcReferences = nil
	raw, err = snapshotio.MarshalSnapshotMetadata(metadata)
	require.NoError(t, err)
	require.NoError(t, cm.Write(t.Context(), info.GetS3Location(), raw))
	return metadata
}

func TestHybridSnapshotStore_MetaKVReloadAndAdoptionProtectCompactedDeltalogs(t *testing.T) {
	paramtable.Init()
	ctx := t.Context()

	t.Run("metakv batch walk and per-key fallback recover deltalog owners", func(t *testing.T) {
		oldEnable := paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("true")
		defer paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(oldEnable)

		cat := newMemSnapshotCatalog()
		cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
		sm1, err := NewSnapshotMeta(ctx, cat, cm)
		require.NoError(t, err)

		// Snapshot 101: has compacted deltalog owned by segment 1011 plus an L0 all-partitions (-1) deltalog owned by 1013.
		withDelta := newTestSmallSnapshotData(100, 101, "metakv_delta")
		withDelta.Segments = []*datapb.SegmentDescription{{
			SegmentId:      1010,
			PartitionId:    1,
			NumOfRows:      10,
			StorageVersion: storage.StorageV2,
			Deltalogs: []*datapb.FieldBinlog{{
				Binlogs: []*datapb.Binlog{
					{LogID: 1, LogPath: cm.RootPath() + "/delta_log/100/1/1011/1"},
					{LogID: 2, LogPath: cm.RootPath() + "/delta_log/100/-1/1013/2"},
				},
			}},
		}}
		require.NoError(t, sm1.SaveSnapshot(ctx, withDelta))

		// Snapshot 102: zero manifests (empty segments) exercises fast path len(payload.Manifests) == 0.
		emptySnap := newTestSmallSnapshotData(100, 102, "metakv_empty")
		emptySnap.Segments = nil
		require.NoError(t, sm1.SaveSnapshot(ctx, emptySnap))
		sm1.Close()

		// Batch walk reload.
		sm2, err := NewSnapshotMeta(ctx, cat, cm)
		require.NoError(t, err)
		defer sm2.Close()
		require.Eventually(t, func() bool {
			r1, ok1 := sm2.SnapshotID2RefIndex.Get(101)
			r2, ok2 := sm2.SnapshotID2RefIndex.Get(102)
			return ok1 && r1.IsLoaded() && ok2 && r2.IsLoaded() && !sm2.IsSegmentGCBlocked(100, 1099)
		}, 5*time.Second, 10*time.Millisecond)
		require.True(t, sm2.IsSegmentGCBlocked(100, 1010))
		require.True(t, sm2.IsSegmentGCBlocked(100, 1011))
		require.True(t, sm2.IsSegmentGCBlocked(100, 1013))
		require.False(t, sm2.IsSegmentGCBlocked(100, 1012))

		// Per-key fallback via loadRefMetadata.
		info101, err := sm2.GetSnapshot(ctx, 100, "metakv_delta")
		require.NoError(t, err)
		refData, err := sm2.getStore().loadRefMetadata(ctx, info101)
		require.NoError(t, err)
		require.Equal(t, []int64{1010}, refData.SegmentIDs)
		require.Equal(t, []int64{1011, 1013}, refData.GCReferences.GetExtraSegmentIds())
		require.ElementsMatch(t, []int64{1010, 1011, 1013}, refData.GCSegmentIDs)

		// Unrecognized deltalog path in MetaKV payload fails closed and keeps collection GC-blocked.
		bad := newTestSmallSnapshotData(200, 103, "metakv_bad_delta")
		bad.Segments = []*datapb.SegmentDescription{{
			SegmentId:      2010,
			PartitionId:    1,
			NumOfRows:      10,
			StorageVersion: storage.StorageV2,
			Deltalogs: []*datapb.FieldBinlog{{
				Binlogs: []*datapb.Binlog{{LogID: 1, LogPath: cm.RootPath() + "/custom/200/1/2011/1"}},
			}},
		}}
		bad.GCSegmentIDs = []int64{2010}
		require.ErrorIs(t, sm2.SaveSnapshot(ctx, bad), merr.ErrDataIntegrity)
		// Bypass the new writer's validation to simulate a legacy payload.
		_, _, _, err = sm2.getStore().Save(ctx, bad, nil)
		require.NoError(t, err)

		sm3, err := NewSnapshotMeta(ctx, cat, cm)
		require.NoError(t, err)
		defer sm3.Close()
		require.Eventually(t, func() bool {
			r, ok := sm3.SnapshotID2RefIndex.Get(103)
			return ok && r.IsFailed()
		}, 5*time.Second, 10*time.Millisecond)
		require.True(t, sm3.IsSegmentGCBlocked(200, 2999), "unrecognized deltalog owner must keep collection GC-blocked")
		info103, err := sm3.GetSnapshot(ctx, 200, "metakv_bad_delta")
		require.NoError(t, err)
		_, err = sm3.getStore().loadRefMetadata(ctx, info103)
		require.ErrorIs(t, err, merr.ErrDataIntegrity)

		// Missing manifests in MetaKV payload (metadata declares ManifestList while payload.Manifests is empty)
		// must fail closed instead of taking a zero-manifest fast path.
		cat.mu.Lock()
		raw101 := cat.payloads[memKey(100, 101)]
		var truncated datapb.SnapshotMetaKVPayload
		require.NoError(t, proto.Unmarshal(raw101, &truncated))
		truncated.Manifests = nil
		encodedTruncated, err := proto.Marshal(&truncated)
		require.NoError(t, err)
		cat.payloads[memKey(100, 101)] = encodedTruncated
		infoTruncated := cloneSnapshotInfo(info101)
		infoTruncated.MetakvPayloadBytes = int64(len(encodedTruncated))
		cat.infos[memKey(100, 101)] = infoTruncated
		cat.mu.Unlock()
		_, err = sm2.getStore().loadRefMetadata(ctx, infoTruncated)
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
	})

	t.Run("object storage adoption defers unloaded refindex on manifest read failure", func(t *testing.T) {
		oldEnable := paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("false")
		defer paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(oldEnable)

		cat := newMemSnapshotCatalog()
		cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
		cat.loadErrRemaining = 1
		ambCat := &ambiguousObjectStoreCatalog{
			memSnapshotCatalog: cat,
			onSaveSnapshot: func(ctx context.Context, info *datapb.SnapshotInfo) error {
				if err := cat.SaveSnapshot(ctx, info); err != nil {
					return err
				}
				if info.GetState() == datapb.SnapshotState_SnapshotStateCommitted {
					return merr.ErrIoFailed
				}
				return nil
			},
		}
		// Construct SnapshotMeta without starting the background loader goroutine so
		// the test deterministically drives loadUnloadedRefIndexes after unpatching.
		sm := CreateTestSnapshotMeta(t)
		sm.catalog = ambCat
		sm.chunkManager = cm
		sm.reader = snapshotstorage.NewSnapshotReader(cm)
		sm.writer = snapshotstorage.NewSnapshotWriter(cm)
		defer sm.Close()

		attempt1 := newTestSmallSnapshotData(300, 71, "adopt_defer")
		attempt1.Segments = []*datapb.SegmentDescription{{
			SegmentId:      7001,
			PartitionId:    1,
			NumOfRows:      10,
			StorageVersion: storage.StorageV2,
			Deltalogs: []*datapb.FieldBinlog{{
				Binlogs: []*datapb.Binlog{{LogID: 1, LogPath: cm.RootPath() + "/delta_log/300/1/7011/1"}},
			}},
		}}
		attempt1.GCSegmentIDs = []int64{7001, 7011}
		require.Error(t, sm.SaveSnapshot(ctx, attempt1))

		// Simulate reconcile timeout when reading manifests during retry adoption.
		func() {
			failRead := mockey.Mock((*snapshotstorage.SnapshotReader).ReadSnapshot).Return(nil, context.DeadlineExceeded).Build()
			defer failRead.UnPatch()

			attempt2 := newTestSmallSnapshotData(300, 71, "adopt_defer")
			attempt2.Segments = []*datapb.SegmentDescription{{
				SegmentId:      7099,
				PartitionId:    1,
				NumOfRows:      10,
				StorageVersion: storage.StorageV2,
			}}
			attempt2.GCSegmentIDs = []int64{7099}
			require.NoError(t, sm.SaveSnapshot(ctx, attempt2))
		}()

		ref, ok := sm.SnapshotID2RefIndex.Get(71)
		require.True(t, ok)
		require.False(t, ref.IsLoaded(), "deferred adoption must keep RefIndex unloaded")
		require.True(t, sm.IsSegmentGCBlocked(300, 7011), "unloaded RefIndex must keep committed deltalog owner protected")
		require.True(t, sm.IsSegmentGCBlocked(300, 7099), "unloaded RefIndex must fail-closed block collection GC")
		require.True(t, sm.IsSegmentGCBlocked(300, 7888), "unloaded RefIndex must block unrelated collection segments until loaded")

		// Once S3 recovers, background loader converges to exact committed segment + deltalog owner protection.
		require.True(t, sm.loadUnloadedRefIndexes())
		sm.RebuildAllSegmentProtection()
		require.True(t, ref.IsLoaded())
		require.True(t, sm.IsSegmentGCBlocked(300, 7001))
		require.True(t, sm.IsSegmentGCBlocked(300, 7011))
		require.False(t, sm.IsSegmentGCBlocked(300, 7099))
		require.False(t, sm.IsSegmentGCBlocked(300, 7888))
	})

	t.Run("resumable manifest scan converges across per-tick timeouts", func(t *testing.T) {
		oldEnable := paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("false")
		defer paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(oldEnable)
		oldBatchSize := objectRefScanBatchSize
		objectRefScanBatchSize = 2
		defer func() { objectRefScanBatchSize = oldBatchSize }()

		cat := newMemSnapshotCatalog()
		cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
		sm := CreateTestSnapshotMeta(t)
		sm.catalog = cat
		sm.chunkManager = cm
		sm.pinLocks = typeutil.NewConcurrentMap[UniqueID, *sync.Mutex]()
		sm.pinID2SnapshotID = typeutil.NewConcurrentMap[int64, UniqueID]()
		sm.reader = snapshotstorage.NewSnapshotReader(cm)
		sm.writer = snapshotstorage.NewSnapshotWriter(cm)
		defer sm.Close()

		data := newTestSmallSnapshotData(310, 81, "resumable_scan")
		data.Segments = []*datapb.SegmentDescription{
			{
				SegmentId:      8001,
				PartitionId:    1,
				NumOfRows:      10,
				StorageVersion: storage.StorageV2,
				Deltalogs: []*datapb.FieldBinlog{{
					Binlogs: []*datapb.Binlog{{LogID: 1, LogPath: cm.RootPath() + "/delta_log/310/1/8101/1"}},
				}},
			},
			{
				SegmentId:      8002,
				PartitionId:    1,
				NumOfRows:      10,
				StorageVersion: storage.StorageV2,
				Deltalogs: []*datapb.FieldBinlog{{
					Binlogs: []*datapb.Binlog{{LogID: 2, LogPath: cm.RootPath() + "/delta_log/310/-1/8102/2"}},
				}},
			},
			{
				SegmentId:      8003,
				PartitionId:    1,
				NumOfRows:      10,
				StorageVersion: storage.StorageV3,
				ManifestPath:   cm.RootPath() + "/insert_log/310/1/8003@1",
				Deltalogs: []*datapb.FieldBinlog{{
					Binlogs: []*datapb.Binlog{
						{LogID: 3, LogPath: ""}, // V3 pathless L0 placeholder bound via StorageManifests
						{LogID: 4, LogPath: cm.RootPath() + "/insert_log/310/1/8103/_delta/4"},
					},
				}},
			},
			{
				SegmentId:      8004,
				PartitionId:    1,
				NumOfRows:      10,
				StorageVersion: storage.StorageV2,
			},
			{
				SegmentId:      8005,
				PartitionId:    1,
				NumOfRows:      10,
				StorageVersion: storage.StorageV2,
				Deltalogs: []*datapb.FieldBinlog{{
					Binlogs: []*datapb.Binlog{{LogID: 5, LogPath: cm.RootPath() + "/delta_log/310/1/8105/5"}},
				}},
			},
		}
		data.GCSegmentIDs = []int64{8001, 8002, 8003, 8004, 8005, 8101, 8102, 8103, 8105}
		require.NoError(t, sm.SaveSnapshot(ctx, data))
		makeLegacySnapshot(t, cm, data.SnapshotInfo)

		// Simulate restart with a fresh SnapshotMeta.
		sm2 := CreateTestSnapshotMeta(t)
		sm2.catalog = cat
		sm2.chunkManager = cm
		sm2.reader = snapshotstorage.NewSnapshotReader(cm)
		sm2.writer = snapshotstorage.NewSnapshotWriter(cm)
		defer sm2.Close()
		require.NoError(t, sm2.reload(ctx))
		sm2.RebuildAllSegmentProtection()

		ref, ok := sm2.SnapshotID2RefIndex.Get(81)
		require.True(t, ok)
		require.False(t, ref.IsLoaded())

		// Each individual manifest GET succeeds, while each tick's total budget
		// expires after 1 batch (2 manifests). Progress must persist across ticks
		// without re-reading already verified manifests.
		var readPaths []string
		var batchesThisTick int
		var originRead func(*snapshotstorage.SnapshotReader, context.Context, []string, int) ([]*datapb.SegmentDescription, error)
		func() {
			patch := mockey.Mock((*snapshotstorage.SnapshotReader).ReadSegmentManifests).Origin(&originRead).To(
				func(r *snapshotstorage.SnapshotReader, callCtx context.Context, paths []string, formatVersion int) ([]*datapb.SegmentDescription, error) {
					if batchesThisTick >= 1 {
						return nil, context.DeadlineExceeded
					}
					batchesThisTick++
					readPaths = append(readPaths, paths...)
					return originRead(r, callCtx, paths, formatVersion)
				}).Build()
			defer patch.UnPatch()

			// Tick 1: reads manifests [0:2], times out before [2:4].
			batchesThisTick = 0
			require.True(t, sm2.loadUnloadedRefIndexes())
			sm2.RebuildAllSegmentProtection()
			require.False(t, ref.IsLoaded())
			require.Len(t, readPaths, 2)
			require.True(t, sm2.IsSegmentGCBlocked(310, 8999), "collection GC must stay blocked while scan is in progress")

			// Tick 2: resumes at [2:4], times out before [4:5].
			batchesThisTick = 0
			require.True(t, sm2.loadUnloadedRefIndexes())
			sm2.RebuildAllSegmentProtection()
			require.False(t, ref.IsLoaded())
			require.Len(t, readPaths, 4)
			require.True(t, sm2.IsSegmentGCBlocked(310, 8999))

			// Tick 3: resumes at [4:5] and completes.
			batchesThisTick = 0
			require.True(t, sm2.loadUnloadedRefIndexes())
			sm2.RebuildAllSegmentProtection()
		}()

		require.True(t, ref.IsLoaded())
		require.Len(t, readPaths, 5, "every manifest must be read exactly once across resumable ticks")
		for _, expected := range []int64{8001, 8002, 8003, 8004, 8005, 8101, 8102, 8103, 8105} {
			require.True(t, sm2.IsSegmentGCBlocked(310, expected), "expected segment %d protected", expected)
		}
		require.False(t, sm2.IsSegmentGCBlocked(310, 8999), "unrelated segment must be unblocked after scan completes")

		// Scan state must be cleared once complete.
		sm2.getStore().refScanMu.Lock()
		_, hasScan := sm2.getStore().refScans[81]
		sm2.getStore().refScanMu.Unlock()
		require.False(t, hasScan)
	})

	t.Run("resumable manifest scan cleans state on drop and fails closed on mismatch", func(t *testing.T) {
		oldEnable := paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("false")
		defer paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(oldEnable)
		oldBatchSize := objectRefScanBatchSize
		objectRefScanBatchSize = 1
		defer func() { objectRefScanBatchSize = oldBatchSize }()

		cat := newMemSnapshotCatalog()
		cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
		sm := CreateTestSnapshotMeta(t)
		sm.catalog = cat
		sm.chunkManager = cm
		sm.pinLocks = typeutil.NewConcurrentMap[UniqueID, *sync.Mutex]()
		sm.pinID2SnapshotID = typeutil.NewConcurrentMap[int64, UniqueID]()
		sm.reader = snapshotstorage.NewSnapshotReader(cm)
		sm.writer = snapshotstorage.NewSnapshotWriter(cm)
		defer sm.Close()

		data := newTestSmallSnapshotData(311, 82, "resumable_drop")
		data.Segments = []*datapb.SegmentDescription{
			{SegmentId: 8201, PartitionId: 1, NumOfRows: 10, StorageVersion: storage.StorageV2},
			{SegmentId: 8202, PartitionId: 1, NumOfRows: 10, StorageVersion: storage.StorageV2},
		}
		require.NoError(t, sm.SaveSnapshot(ctx, data))
		makeLegacySnapshot(t, cm, data.SnapshotInfo)

		sm2 := CreateTestSnapshotMeta(t)
		sm2.catalog = cat
		sm2.chunkManager = cm
		sm2.reader = snapshotstorage.NewSnapshotReader(cm)
		sm2.writer = snapshotstorage.NewSnapshotWriter(cm)
		defer sm2.Close()
		require.NoError(t, sm2.reload(ctx))
		sm2.RebuildAllSegmentProtection()

		// Pause after batch 1 so refScans holds partial state, then drop the snapshot.
		var originRead func(*snapshotstorage.SnapshotReader, context.Context, []string, int) ([]*datapb.SegmentDescription, error)
		func() {
			calls := 0
			patch := mockey.Mock((*snapshotstorage.SnapshotReader).ReadSegmentManifests).Origin(&originRead).To(
				func(r *snapshotstorage.SnapshotReader, callCtx context.Context, paths []string, formatVersion int) ([]*datapb.SegmentDescription, error) {
					calls++
					if calls > 1 {
						return nil, context.DeadlineExceeded
					}
					return originRead(r, callCtx, paths, formatVersion)
				}).Build()
			defer patch.UnPatch()
			require.True(t, sm2.loadUnloadedRefIndexes())
		}()

		sm2.getStore().refScanMu.Lock()
		_, hasScan := sm2.getStore().refScans[82]
		sm2.getStore().refScanMu.Unlock()
		require.True(t, hasScan)

		require.NoError(t, sm2.DropSnapshot(ctx, 311, "resumable_drop"))
		sm2.getStore().refScanMu.Lock()
		_, hasScan = sm2.getStore().refScans[82]
		sm2.getStore().refScanMu.Unlock()
		require.False(t, hasScan, "dropping snapshot must release partial scan state")

		// Verify integrity validation rejects missing manifests when SegmentIDs is
		// non-empty and rejects unknown storage manifest mappings while keeping
		// collection GC fail-closed blocked.
		sm3 := CreateTestSnapshotMeta(t)
		sm3.catalog = cat
		sm3.chunkManager = cm
		sm3.reader = snapshotstorage.NewSnapshotReader(cm)
		sm3.writer = snapshotstorage.NewSnapshotWriter(cm)
		defer sm3.Close()

		sm3.SnapshotID2Info.Insert(83, &datapb.SnapshotInfo{
			Id: 83, CollectionId: 312, Name: "missing_manifests", S3Location: "s3://bucket/missing",
		})
		sm3.SnapshotID2RefIndex.Insert(83, NewSnapshotRefIndex())
		sm3.RebuildAllSegmentProtection()
		func() {
			patch := mockey.Mock((*snapshotstorage.SnapshotReader).ReadSnapshot).Return(&snapshotstorage.SnapshotData{
				SnapshotInfo: &datapb.SnapshotInfo{Id: 83, CollectionId: 312},
				SegmentIDs:   []int64{1000},
			}, nil).Build()
			defer patch.UnPatch()
			require.True(t, sm3.loadUnloadedRefIndexes())
		}()
		sm3.RebuildAllSegmentProtection()
		ref83, ok := sm3.SnapshotID2RefIndex.Get(83)
		require.True(t, ok)
		require.False(t, ref83.IsLoaded(), "non-empty SegmentIDs with zero manifests must fail closed")
		require.True(t, sm3.IsSegmentGCBlocked(312, 9999), "collection GC must stay blocked when manifests are missing")

		sm4 := CreateTestSnapshotMeta(t)
		sm4.catalog = cat
		sm4.chunkManager = cm
		sm4.reader = snapshotstorage.NewSnapshotReader(cm)
		sm4.writer = snapshotstorage.NewSnapshotWriter(cm)
		defer sm4.Close()
		sm4.SnapshotID2Info.Insert(84, &datapb.SnapshotInfo{
			Id: 84, CollectionId: 313, Name: "unknown_mapping", S3Location: "s3://bucket/unknown_mapping",
		})
		sm4.SnapshotID2RefIndex.Insert(84, NewSnapshotRefIndex())
		sm4.RebuildAllSegmentProtection()
		func() {
			patchMeta := mockey.Mock((*snapshotstorage.SnapshotReader).ReadSnapshot).Return(&snapshotstorage.SnapshotData{
				SnapshotInfo:  &datapb.SnapshotInfo{Id: 84, CollectionId: 313},
				SegmentIDs:    []int64{1000},
				ManifestPaths: []string{"s3://bucket/manifests/1000.avro"},
				StorageManifests: []*datapb.StorageV2SegmentManifest{{
					SegmentId: 9999,
					Manifest:  "root/insert_log/313/1/9999@1",
				}},
			}, nil).Build()
			defer patchMeta.UnPatch()
			patchAvro := mockey.Mock((*snapshotstorage.SnapshotReader).ReadSegmentManifests).Return(
				[]*datapb.SegmentDescription{{SegmentId: 1000}}, nil,
			).Build()
			defer patchAvro.UnPatch()
			require.True(t, sm4.loadUnloadedRefIndexes())
		}()
		sm4.RebuildAllSegmentProtection()
		ref84, ok := sm4.SnapshotID2RefIndex.Get(84)
		require.True(t, ok)
		require.False(t, ref84.IsLoaded(), "unknown storage manifest mapping must fail closed")
		require.True(t, sm4.IsSegmentGCBlocked(313, 8888))
		sm4.getStore().refScanMu.Lock()
		_, hasScan84 := sm4.getStore().refScans[84]
		sm4.getStore().refScanMu.Unlock()
		require.False(t, hasScan84, "integrity failure must clear scan state")

		// Verify validateScannedSegmentIDs edge cases directly.
		err := validateScannedSegmentIDs([]int64{1, 1}, typeutil.NewUniqueSet(1), typeutil.NewUniqueSet())
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
		err = validateScannedSegmentIDs([]int64{1, 2}, typeutil.NewUniqueSet(1), typeutil.NewUniqueSet())
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
		err = validateScannedSegmentIDs([]int64{1}, typeutil.NewUniqueSet(1, 2), typeutil.NewUniqueSet())
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
	})

	t.Run("resumable manifest scan shrinks batch on first-batch timeout and converges", func(t *testing.T) {
		oldEnable := paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("false")
		defer paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(oldEnable)
		oldBatchSize := objectRefScanBatchSize
		objectRefScanBatchSize = 4
		defer func() { objectRefScanBatchSize = oldBatchSize }()

		cat := newMemSnapshotCatalog()
		cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
		sm := CreateTestSnapshotMeta(t)
		sm.catalog = cat
		sm.chunkManager = cm
		sm.pinLocks = typeutil.NewConcurrentMap[UniqueID, *sync.Mutex]()
		sm.pinID2SnapshotID = typeutil.NewConcurrentMap[int64, UniqueID]()
		sm.reader = snapshotstorage.NewSnapshotReader(cm)
		sm.writer = snapshotstorage.NewSnapshotWriter(cm)
		defer sm.Close()

		data := newTestSmallSnapshotData(314, 85, "shrink_on_timeout")
		data.Segments = []*datapb.SegmentDescription{
			{
				SegmentId:      8501,
				PartitionId:    1,
				NumOfRows:      10,
				StorageVersion: storage.StorageV2,
				Deltalogs: []*datapb.FieldBinlog{{
					Binlogs: []*datapb.Binlog{{LogID: 1, LogPath: cm.RootPath() + "/delta_log/314/1/8601/1"}},
				}},
			},
			{SegmentId: 8502, PartitionId: 1, NumOfRows: 10, StorageVersion: storage.StorageV2},
			{SegmentId: 8503, PartitionId: 1, NumOfRows: 10, StorageVersion: storage.StorageV2},
			{
				SegmentId:      8504,
				PartitionId:    1,
				NumOfRows:      10,
				StorageVersion: storage.StorageV2,
				Deltalogs: []*datapb.FieldBinlog{{
					Binlogs: []*datapb.Binlog{{LogID: 2, LogPath: cm.RootPath() + "/delta_log/314/-1/8604/2"}},
				}},
			},
			{SegmentId: 8505, PartitionId: 1, NumOfRows: 10, StorageVersion: storage.StorageV2},
		}
		data.GCSegmentIDs = []int64{8501, 8502, 8503, 8504, 8505, 8601, 8604}
		require.NoError(t, sm.SaveSnapshot(ctx, data))
		makeLegacySnapshot(t, cm, data.SnapshotInfo)

		sm2 := CreateTestSnapshotMeta(t)
		sm2.catalog = cat
		sm2.chunkManager = cm
		sm2.reader = snapshotstorage.NewSnapshotReader(cm)
		sm2.writer = snapshotstorage.NewSnapshotWriter(cm)
		defer sm2.Close()
		require.NoError(t, sm2.reload(ctx))
		sm2.RebuildAllSegmentProtection()

		ref, ok := sm2.SnapshotID2RefIndex.Get(85)
		require.True(t, ok)

		// Any multi-file batch exceeds the per-tick deadline even on batch 0,
		// while single-file reads succeed (capped at 2 per tick). Batch size
		// must shrink 4 -> 2 -> 1 and converge without losing progress.
		var attemptedSizes []int
		var readPaths []string
		var successesThisTick int
		var originRead func(*snapshotstorage.SnapshotReader, context.Context, []string, int) ([]*datapb.SegmentDescription, error)
		func() {
			patch := mockey.Mock((*snapshotstorage.SnapshotReader).ReadSegmentManifests).Origin(&originRead).To(
				func(r *snapshotstorage.SnapshotReader, callCtx context.Context, paths []string, formatVersion int) ([]*datapb.SegmentDescription, error) {
					attemptedSizes = append(attemptedSizes, len(paths))
					if len(paths) > 1 || successesThisTick >= 2 {
						return nil, context.DeadlineExceeded
					}
					successesThisTick++
					readPaths = append(readPaths, paths...)
					return originRead(r, callCtx, paths, formatVersion)
				}).Build()
			defer patch.UnPatch()

			// Tick 1: tries 4 -> timeout -> shrinks to 2.
			successesThisTick = 0
			require.True(t, sm2.loadUnloadedRefIndexes())
			sm2.RebuildAllSegmentProtection()
			require.False(t, ref.IsLoaded())
			require.True(t, sm2.IsSegmentGCBlocked(314, 8999))

			// Tick 2: tries 2 -> timeout -> shrinks to 1.
			successesThisTick = 0
			require.True(t, sm2.loadUnloadedRefIndexes())
			sm2.RebuildAllSegmentProtection()
			require.False(t, ref.IsLoaded())
			require.True(t, sm2.IsSegmentGCBlocked(314, 8999))

			// Tick 3..5: reads single manifests (2, 2, 1) and converges.
			for tick := 0; tick < 3; tick++ {
				successesThisTick = 0
				require.True(t, sm2.loadUnloadedRefIndexes())
				sm2.RebuildAllSegmentProtection()
				if tick < 2 {
					require.False(t, ref.IsLoaded())
					require.True(t, sm2.IsSegmentGCBlocked(314, 8999))
				}
			}
		}()

		require.Equal(t, []int{4, 2, 1, 1, 1, 1, 1, 1, 1}, attemptedSizes)
		require.Len(t, readPaths, 5)
		require.True(t, ref.IsLoaded())
		for _, expected := range []int64{8501, 8502, 8503, 8504, 8505, 8601, 8604} {
			require.True(t, sm2.IsSegmentGCBlocked(314, expected), "expected segment %d protected", expected)
		}
		require.False(t, sm2.IsSegmentGCBlocked(314, 8999))
	})

	t.Run("drop racing between metadata read and scan registration does not leak refScans", func(t *testing.T) {
		oldEnable := paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("false")
		defer paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(oldEnable)

		cat := newMemSnapshotCatalog()
		cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
		sm := CreateTestSnapshotMeta(t)
		sm.catalog = cat
		sm.chunkManager = cm
		sm.pinLocks = typeutil.NewConcurrentMap[UniqueID, *sync.Mutex]()
		sm.pinID2SnapshotID = typeutil.NewConcurrentMap[int64, UniqueID]()
		sm.reader = snapshotstorage.NewSnapshotReader(cm)
		sm.writer = snapshotstorage.NewSnapshotWriter(cm)
		defer sm.Close()

		data := newTestSmallSnapshotData(315, 86, "drop_during_load")
		data.Segments = []*datapb.SegmentDescription{
			{SegmentId: 8601, PartitionId: 1, NumOfRows: 10, StorageVersion: storage.StorageV2},
		}
		require.NoError(t, sm.SaveSnapshot(ctx, data))
		makeLegacySnapshot(t, cm, data.SnapshotInfo)

		sm2 := CreateTestSnapshotMeta(t)
		sm2.catalog = cat
		sm2.chunkManager = cm
		sm2.reader = snapshotstorage.NewSnapshotReader(cm)
		sm2.writer = snapshotstorage.NewSnapshotWriter(cm)
		defer sm2.Close()
		require.NoError(t, sm2.reload(ctx))
		sm2.RebuildAllSegmentProtection()

		// Simulate DropSnapshot completing after ReadSnapshot(false) returns metadata
		// and before readObjectSnapshotReferences inserts progress into refScans.
		var originRead func(*snapshotstorage.SnapshotReader, context.Context, string, bool) (*snapshotstorage.SnapshotData, error)
		func() {
			patch := mockey.Mock((*snapshotstorage.SnapshotReader).ReadSnapshot).Origin(&originRead).To(
				func(r *snapshotstorage.SnapshotReader, callCtx context.Context, location string, includeSegments bool) (*snapshotstorage.SnapshotData, error) {
					metaData, err := originRead(r, callCtx, location, includeSegments)
					if err == nil {
						require.NoError(t, sm2.DropSnapshot(ctx, 315, "drop_during_load"))
					}
					return metaData, err
				}).Build()
			defer patch.UnPatch()
			sm2.loadUnloadedRefIndexes()
		}()

		_, exists := sm2.SnapshotID2RefIndex.Get(86)
		require.False(t, exists)
		sm2.getStore().refScanMu.Lock()
		_, leaked := sm2.getStore().refScans[86]
		sm2.getStore().refScanMu.Unlock()
		require.False(t, leaked, "stale refScans entry must be cleaned when snapshot drops mid-load")
	})

	t.Run("background GC cleanup clears refScans registered before DropSnapshotCAS completes", func(t *testing.T) {
		oldEnable := paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("false")
		defer paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(oldEnable)

		cat := newMemSnapshotCatalog()
		cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
		sm := CreateTestSnapshotMeta(t)
		sm.catalog = cat
		sm.chunkManager = cm
		sm.pinLocks = typeutil.NewConcurrentMap[UniqueID, *sync.Mutex]()
		sm.pinID2SnapshotID = typeutil.NewConcurrentMap[int64, UniqueID]()
		sm.reader = snapshotstorage.NewSnapshotReader(cm)
		sm.writer = snapshotstorage.NewSnapshotWriter(cm)
		defer sm.Close()

		data := newTestSmallSnapshotData(316, 87, "deleting_pin_gc")
		data.Segments = []*datapb.SegmentDescription{{
			SegmentId:      8701,
			PartitionId:    1,
			NumOfRows:      10,
			StorageVersion: storage.StorageV2,
			Deltalogs: []*datapb.FieldBinlog{{
				Binlogs: []*datapb.Binlog{{LogID: 1, LogPath: cm.RootPath() + "/delta_log/316/1/8711/1"}},
			}},
		}}
		data.GCSegmentIDs = []int64{8701, 8711}
		require.NoError(t, sm.SaveSnapshot(ctx, data))
		makeLegacySnapshot(t, cm, data.SnapshotInfo)

		// Pin the snapshot and retire it to DELETING while the pin is active.
		_, _, err := sm.PinSnapshotWithID(ctx, 316, 87, "deleting_pin_gc", 60, 9001)
		require.NoError(t, err)
		require.NoError(t, sm.DropSnapshot(ctx, 316, "deleting_pin_gc"))

		// Capture real metadata before GC removes S3 files so the loader can
		// simulate having read metadata.json prior to S3 deletion.
		deletingInfo, ok := sm.SnapshotID2Info.Get(87)
		require.True(t, ok)
		require.Equal(t, datapb.SnapshotState_SnapshotStateDeleting, deletingInfo.GetState())
		capturedMeta, err := sm.reader.ReadSnapshot(ctx, deletingInfo.GetS3Location(), false)
		require.NoError(t, err)
		require.NotEmpty(t, capturedMeta.ManifestPaths)

		// Restart with a fresh SnapshotMeta: pinned DELETING snapshot gets an unloaded RefIndex.
		sm2 := CreateTestSnapshotMeta(t)
		sm2.catalog = cat
		sm2.chunkManager = cm
		sm2.pinLocks = typeutil.NewConcurrentMap[UniqueID, *sync.Mutex]()
		sm2.pinID2SnapshotID = typeutil.NewConcurrentMap[int64, UniqueID]()
		sm2.reader = snapshotstorage.NewSnapshotReader(cm)
		sm2.writer = snapshotstorage.NewSnapshotWriter(cm)
		defer sm2.Close()
		require.NoError(t, sm2.reload(ctx))
		sm2.RebuildAllSegmentProtection()
		require.True(t, sm2.IsSegmentGCBlocked(316, 8701))
		require.True(t, sm2.IsSegmentGCBlocked(316, 8999))

		// Release the last pin so background GC can clean up the DELETING snapshot.
		_, _, activePins, err := sm2.UnpinSnapshot(ctx, 9001)
		require.NoError(t, err)
		require.Zero(t, activePins)
		unpinnedDeleting, ok := sm2.SnapshotID2Info.Get(87)
		require.True(t, ok)

		// Pause CleanupDeletingSnapshot inside DropSnapshotCAS (after S3 deletion
		// and deleteRecords's initial clearRefScan, before forgetSnapshot runs).
		inCAS := make(chan struct{})
		releaseCAS := make(chan struct{})
		var releaseOnce sync.Once
		unlockCAS := func() { releaseOnce.Do(func() { close(releaseCAS) }) }
		type cleanupRes struct {
			cleaned bool
			err     error
		}
		done := make(chan cleanupRes, 1)
		var originDropCAS func(*memSnapshotCatalog, context.Context, *datapb.SnapshotInfo) error
		func() {
			patchCAS := mockey.Mock((*memSnapshotCatalog).DropSnapshotCAS).Origin(&originDropCAS).To(
				func(c *memSnapshotCatalog, callCtx context.Context, expected *datapb.SnapshotInfo) error {
					close(inCAS)
					<-releaseCAS
					return originDropCAS(c, callCtx, expected)
				}).Build()
			defer patchCAS.UnPatch()
			defer unlockCAS()

			go func() {
				cleaned, cleanupErr := sm2.CleanupDeletingSnapshot(ctx, unpinnedDeleting, func(c context.Context) error {
					return sm2.writer.Drop(c, unpinnedDeleting.GetS3Location())
				})
				done <- cleanupRes{cleaned: cleaned, err: cleanupErr}
			}()

			select {
			case <-inCAS:
			case res := <-done:
				require.FailNowf(t, "CleanupDeletingSnapshot returned before entering DropSnapshotCAS", "cleaned=%v err=%v", res.cleaned, res.err)
			case <-time.After(10 * time.Second):
				require.FailNow(t, "timed out waiting for CleanupDeletingSnapshot to enter DropSnapshotCAS")
			}

			// While CAS is blocked, loader uses the pre-deletion metadata to register
			// progress into refScans, hits a transient I/O error before manifest scan
			// finishes (leaving progress cached), and executes its callback while the
			// original RefIndex is still installed.
			func() {
				patchMeta := mockey.Mock((*snapshotstorage.SnapshotReader).ReadSnapshot).Return(capturedMeta, nil).Build()
				defer patchMeta.UnPatch()
				patchManifests := mockey.Mock((*snapshotstorage.SnapshotReader).ReadSegmentManifests).Return(nil, merr.WrapErrIoFailed("simulated transient read failure", errors.New("temporary network error"))).Build()
				defer patchManifests.UnPatch()
				require.True(t, sm2.loadUnloadedRefIndexes())
			}()

			ref, stillInstalled := sm2.SnapshotID2RefIndex.Get(87)
			require.True(t, stillInstalled)
			require.True(t, ref.IsFailed())
			sm2.getStore().refScanMu.Lock()
			_, registeredDuringCAS := sm2.getStore().refScans[87]
			sm2.getStore().refScanMu.Unlock()
			require.True(t, registeredDuringCAS, "loader must have registered refScans before CAS completed")

			unlockCAS()
			res := <-done
			require.NoError(t, res.err)
			require.True(t, res.cleaned)
		}()

		_, refStillPresent := sm2.SnapshotID2RefIndex.Get(87)
		require.False(t, refStillPresent, "forgetSnapshot must remove RefIndex")
		_, infoStillPresent := sm2.SnapshotID2Info.Get(87)
		require.False(t, infoStillPresent, "forgetSnapshot must remove SnapshotInfo")
		sm2.getStore().refScanMu.Lock()
		_, leaked := sm2.getStore().refScans[87]
		sm2.getStore().refScanMu.Unlock()
		require.False(t, leaked, "forgetSnapshot must clear refScans registered before DropSnapshotCAS completed")
		require.False(t, sm2.IsSegmentGCBlocked(316, 8701))
		require.False(t, sm2.IsSegmentGCBlocked(316, 8711))
		require.False(t, sm2.IsSegmentGCBlocked(316, 8999))
	})

	t.Run("cross-batch duplicate segment clears stale scan state and recovers after repair", func(t *testing.T) {
		oldEnable := paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("false")
		defer paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(oldEnable)
		oldBatchSize := objectRefScanBatchSize
		objectRefScanBatchSize = 1
		defer func() { objectRefScanBatchSize = oldBatchSize }()

		cat := newMemSnapshotCatalog()
		cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
		sm := CreateTestSnapshotMeta(t)
		sm.catalog = cat
		sm.chunkManager = cm
		sm.pinLocks = typeutil.NewConcurrentMap[UniqueID, *sync.Mutex]()
		sm.pinID2SnapshotID = typeutil.NewConcurrentMap[int64, UniqueID]()
		sm.reader = snapshotstorage.NewSnapshotReader(cm)
		sm.writer = snapshotstorage.NewSnapshotWriter(cm)
		defer sm.Close()

		sm.SnapshotID2Info.Insert(88, &datapb.SnapshotInfo{
			Id: 88, CollectionId: 317, Name: "dup_cross_batch", S3Location: "s3://bucket/dup_cross_batch/metadata.json",
		})
		sm.SnapshotID2RefIndex.Insert(88, NewSnapshotRefIndex())
		sm.RebuildAllSegmentProtection()

		pathA := "s3://bucket/dup_cross_batch/8801.avro"
		pathB := "s3://bucket/dup_cross_batch/8802.avro"
		segA := &datapb.SegmentDescription{
			SegmentId:      8801,
			StorageVersion: storage.StorageV2,
			Deltalogs: []*datapb.FieldBinlog{{
				Binlogs: []*datapb.Binlog{{LogID: 1, LogPath: "root/delta_log/317/1/8811/1"}},
			}},
		}
		segB := &datapb.SegmentDescription{
			SegmentId:      8802,
			StorageVersion: storage.StorageV2,
			Deltalogs: []*datapb.FieldBinlog{{
				Binlogs: []*datapb.Binlog{{LogID: 2, LogPath: "root/delta_log/317/1/8812/2"}},
			}},
		}

		repaired := false
		var readOrder []string
		func() {
			patchMeta := mockey.Mock((*snapshotstorage.SnapshotReader).ReadSnapshot).Return(&snapshotstorage.SnapshotData{
				SnapshotInfo:  &datapb.SnapshotInfo{Id: 88, CollectionId: 317},
				SegmentIDs:    []int64{8801, 8802},
				ManifestPaths: []string{pathA, pathB},
			}, nil).Build()
			defer patchMeta.UnPatch()

			patchAvro := mockey.Mock((*snapshotstorage.SnapshotReader).ReadSegmentManifests).To(
				func(_ *snapshotstorage.SnapshotReader, _ context.Context, paths []string, _ int) ([]*datapb.SegmentDescription, error) {
					readOrder = append(readOrder, paths...)
					out := make([]*datapb.SegmentDescription, 0, len(paths))
					for _, p := range paths {
						if p == pathA && !repaired {
							// First batch erroneously decodes segment B instead of A.
							out = append(out, segB)
						} else if p == pathA {
							out = append(out, segA)
						} else {
							out = append(out, segB)
						}
					}
					return out, nil
				}).Build()
			defer patchAvro.UnPatch()

			// Attempt 1: batch 0 caches B, batch 1 sees duplicate B -> fails closed and clears refScans.
			require.True(t, sm.loadUnloadedRefIndexes())
			sm.RebuildAllSegmentProtection()
			ref, ok := sm.SnapshotID2RefIndex.Get(88)
			require.True(t, ok)
			require.False(t, ref.IsLoaded())
			require.True(t, ref.IsFailed())
			require.True(t, sm.IsSegmentGCBlocked(317, 8999), "collection GC must remain blocked after duplicate error")
			sm.getStore().refScanMu.Lock()
			_, hasStaleScan := sm.getStore().refScans[88]
			sm.getStore().refScanMu.Unlock()
			require.False(t, hasStaleScan, "cross-batch duplicate must clear cached scan progress")

			// Attempt 2: repair object A and retry on the same SnapshotMeta instance.
			readOrder = nil
			repaired = true
			require.True(t, sm.loadUnloadedRefIndexes())
			sm.RebuildAllSegmentProtection()
			require.True(t, ref.IsLoaded(), "repaired snapshot must recover without process restart")
		}()

		require.Equal(t, []string{pathA, pathB}, readOrder, "retry must re-read from manifest A after clearing stale scan state")
		for _, expected := range []int64{8801, 8802, 8811, 8812} {
			require.True(t, sm.IsSegmentGCBlocked(317, expected), "expected segment %d protected", expected)
		}
		require.False(t, sm.IsSegmentGCBlocked(317, 8999), "unrelated segment must be unblocked once recovered")
	})

	t.Run("in-place metadata format_version repair clears stale scan cache and recovers", func(t *testing.T) {
		oldEnable := paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("false")
		defer paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(oldEnable)

		cat := newMemSnapshotCatalog()
		cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
		sm := CreateTestSnapshotMeta(t)
		sm.catalog = cat
		sm.chunkManager = cm
		sm.pinLocks = typeutil.NewConcurrentMap[UniqueID, *sync.Mutex]()
		sm.pinID2SnapshotID = typeutil.NewConcurrentMap[int64, UniqueID]()
		sm.reader = snapshotstorage.NewSnapshotReader(cm)
		sm.writer = snapshotstorage.NewSnapshotWriter(cm)
		defer sm.Close()

		data := newTestSmallSnapshotData(318, 89, "repair_format_version")
		data.Segments = []*datapb.SegmentDescription{{
			SegmentId:      8901,
			PartitionId:    1,
			NumOfRows:      10,
			StorageVersion: storage.StorageV2,
			Deltalogs: []*datapb.FieldBinlog{{
				Binlogs: []*datapb.Binlog{{LogID: 1, LogPath: cm.RootPath() + "/delta_log/318/1/8911/1"}},
			}},
		}}
		data.GCSegmentIDs = []int64{8901, 8911}
		require.NoError(t, sm.SaveSnapshot(ctx, data))
		makeLegacySnapshot(t, cm, data.SnapshotInfo)

		info, ok := sm.SnapshotID2Info.Get(89)
		require.True(t, ok)
		metaPath := info.GetS3Location()
		origBytes, err := cm.Read(ctx, metaPath)
		require.NoError(t, err)
		metaPB, err := snapshotio.ParseSnapshotMetadata(origBytes)
		require.NoError(t, err)
		require.Equal(t, int32(snapshotstorage.SnapshotFormatVersion), metaPB.GetFormatVersion())
		metaPB.FormatVersion = 5
		badBytes, err := snapshotio.MarshalSnapshotMetadata(metaPB)
		require.NoError(t, err)
		require.NoError(t, cm.Write(ctx, metaPath, badBytes))

		sm2 := CreateTestSnapshotMeta(t)
		sm2.catalog = cat
		sm2.chunkManager = cm
		sm2.pinLocks = typeutil.NewConcurrentMap[UniqueID, *sync.Mutex]()
		sm2.pinID2SnapshotID = typeutil.NewConcurrentMap[int64, UniqueID]()
		sm2.reader = snapshotstorage.NewSnapshotReader(cm)
		sm2.writer = snapshotstorage.NewSnapshotWriter(cm)
		defer sm2.Close()
		require.NoError(t, sm2.reload(ctx))
		sm2.RebuildAllSegmentProtection()

		// Attempt 1: metadata.json claims V5 while Avro manifest is V6 OCF -> ErrDataIntegrity.
		// Collection GC must remain blocked and cached scan metadata must be cleared.
		require.True(t, sm2.loadUnloadedRefIndexes())
		sm2.RebuildAllSegmentProtection()
		ref, ok := sm2.SnapshotID2RefIndex.Get(89)
		require.True(t, ok)
		require.False(t, ref.IsLoaded())
		require.True(t, ref.IsFailed())
		require.True(t, sm2.IsSegmentGCBlocked(318, 8901))
		require.True(t, sm2.IsSegmentGCBlocked(318, 8911))
		require.True(t, sm2.IsSegmentGCBlocked(318, 8999))
		sm2.getStore().refScanMu.Lock()
		_, cached := sm2.getStore().refScans[89]
		sm2.getStore().refScanMu.Unlock()
		require.False(t, cached, "ErrDataIntegrity from manifest decode must clear cached metadata")

		// Attempt 2: repair metadata.json in place at the same path and retry on the same instance.
		require.NoError(t, cm.Write(ctx, metaPath, origBytes))
		require.True(t, sm2.loadUnloadedRefIndexes())
		sm2.RebuildAllSegmentProtection()
		require.True(t, ref.IsLoaded())
		require.True(t, sm2.IsSegmentGCBlocked(318, 8901))
		require.True(t, sm2.IsSegmentGCBlocked(318, 8911))
		require.False(t, sm2.IsSegmentGCBlocked(318, 8999))
	})

	t.Run("in-place manifest_list repair recovers from missing and denied keys", func(t *testing.T) {
		oldEnable := paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("false")
		defer paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(oldEnable)

		cat := newMemSnapshotCatalog()
		cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
		sm := CreateTestSnapshotMeta(t)
		sm.catalog = cat
		sm.chunkManager = cm
		sm.pinLocks = typeutil.NewConcurrentMap[UniqueID, *sync.Mutex]()
		sm.pinID2SnapshotID = typeutil.NewConcurrentMap[int64, UniqueID]()
		sm.reader = snapshotstorage.NewSnapshotReader(cm)
		sm.writer = snapshotstorage.NewSnapshotWriter(cm)
		defer sm.Close()

		data := newTestSmallSnapshotData(319, 90, "repair_manifest_list")
		data.Segments = []*datapb.SegmentDescription{{
			SegmentId:      8901,
			PartitionId:    1,
			NumOfRows:      10,
			StorageVersion: storage.StorageV2,
			Deltalogs: []*datapb.FieldBinlog{{
				Binlogs: []*datapb.Binlog{{LogID: 1, LogPath: cm.RootPath() + "/delta_log/319/1/8911/1"}},
			}},
		}}
		data.GCSegmentIDs = []int64{8901, 8911}
		require.NoError(t, sm.SaveSnapshot(ctx, data))
		makeLegacySnapshot(t, cm, data.SnapshotInfo)

		info, ok := sm.SnapshotID2Info.Get(90)
		require.True(t, ok)
		metaPath := info.GetS3Location()
		origBytes, err := cm.Read(ctx, metaPath)
		require.NoError(t, err)
		metaPB, err := snapshotio.ParseSnapshotMetadata(origBytes)
		require.NoError(t, err)
		require.Len(t, metaPB.GetManifestList(), 1)
		origManifest := metaPB.ManifestList[0]
		require.Contains(t, origManifest, "8901.avro")
		metaPB.ManifestList[0] = strings.Replace(origManifest, "8901.avro", "9999.avro", 1)
		badBytes, err := snapshotio.MarshalSnapshotMetadata(metaPB)
		require.NoError(t, err)
		require.NoError(t, cm.Write(ctx, metaPath, badBytes))

		sm2 := CreateTestSnapshotMeta(t)
		sm2.catalog = cat
		sm2.chunkManager = cm
		sm2.pinLocks = typeutil.NewConcurrentMap[UniqueID, *sync.Mutex]()
		sm2.pinID2SnapshotID = typeutil.NewConcurrentMap[int64, UniqueID]()
		sm2.reader = snapshotstorage.NewSnapshotReader(cm)
		sm2.writer = snapshotstorage.NewSnapshotWriter(cm)
		defer sm2.Close()
		require.NoError(t, sm2.reload(ctx))
		sm2.RebuildAllSegmentProtection()

		// Attempt 1: metadata.json points to missing 9999.avro -> ErrIoKeyNotFound.
		// Collection GC must remain blocked and cached scan metadata must be cleared.
		require.True(t, sm2.loadUnloadedRefIndexes())
		sm2.RebuildAllSegmentProtection()
		ref, ok := sm2.SnapshotID2RefIndex.Get(90)
		require.True(t, ok)
		require.False(t, ref.IsLoaded())
		require.True(t, ref.IsFailed())
		require.True(t, sm2.IsSegmentGCBlocked(319, 8901))
		require.True(t, sm2.IsSegmentGCBlocked(319, 8911))
		require.True(t, sm2.IsSegmentGCBlocked(319, 8999))
		sm2.getStore().refScanMu.Lock()
		_, cached := sm2.getStore().refScans[90]
		sm2.getStore().refScanMu.Unlock()
		require.False(t, cached, "ErrIoKeyNotFound from manifest read must clear cached metadata")

		// The replacement key points to a prefix this reader cannot access.
		denied := strings.Replace(origManifest, "8901.avro", "denied/8901.avro", 1)
		metaPB.ManifestList[0] = denied
		badBytes, err = snapshotio.MarshalSnapshotMetadata(metaPB)
		require.NoError(t, err)
		require.NoError(t, cm.Write(ctx, metaPath, badBytes))
		denyRead := mockey.Mock((*storage.LocalChunkManager).Read).When(
			func(reader *storage.LocalChunkManager, _ context.Context, key string) bool {
				return reader == cm && key == denied
			}).Return(nil, merr.WrapErrIoPermissionDenied(denied, errors.New("AccessDenied"))).Build()
		defer denyRead.UnPatch()
		require.True(t, sm2.loadUnloadedRefIndexes())
		require.Equal(t, 1, denyRead.MockTimes())
		require.True(t, ref.IsFailed())
		require.True(t, sm2.IsSegmentGCBlocked(319, 8999))

		// Repair only metadata.json on the same loader. The old key stays denied.
		require.NoError(t, cm.Write(ctx, metaPath, origBytes))
		require.True(t, sm2.loadUnloadedRefIndexes())
		require.Equal(t, 1, denyRead.MockTimes())
		require.True(t, ref.IsLoaded())
		require.True(t, sm2.IsSegmentGCBlocked(319, 8901))
		require.True(t, sm2.IsSegmentGCBlocked(319, 8911))
		require.False(t, sm2.IsSegmentGCBlocked(319, 8999))
	})

	t.Run("ambiguous save and retry adoption preserve committed deltalog owners", func(t *testing.T) {
		for _, mode := range []struct {
			name         string
			enableMetaKV string
		}{
			{name: "metakv", enableMetaKV: "true"},
			{name: "object_storage", enableMetaKV: "false"},
		} {
			t.Run(mode.name, func(t *testing.T) {
				oldEnable := paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(mode.enableMetaKV)
				defer paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(oldEnable)

				cat := newMemSnapshotCatalog()
				cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
				var catalog metastore.GenericCatalog = cat
				if mode.enableMetaKV == "true" {
					cat.saveErrOnce = errors.New("tikv undetermined commit")
					cat.saveCommit = true
					cat.loadErrRemaining = 1
				} else {
					cat.loadErrRemaining = 1
					catalog = &ambiguousObjectStoreCatalog{
						memSnapshotCatalog: cat,
						onSaveSnapshot: func(ctx context.Context, info *datapb.SnapshotInfo) error {
							if err := cat.SaveSnapshot(ctx, info); err != nil {
								return err
							}
							if info.GetState() == datapb.SnapshotState_SnapshotStateCommitted {
								return merr.ErrIoFailed
							}
							return nil
						},
					}
				}
				sm, err := NewSnapshotMeta(ctx, catalog, cm)
				require.NoError(t, err)
				defer sm.Close()

				// Attempt 1 commits segment 6001 with compacted deltalog owner 6011 and L0 all-partitions (-1) owner 6012, then fails ambiguously.
				attempt1 := newTestSmallSnapshotData(100, 61, "adopt_delta")
				attempt1.Segments = []*datapb.SegmentDescription{{
					SegmentId:      6001,
					PartitionId:    1,
					NumOfRows:      10,
					StorageVersion: storage.StorageV2,
					Deltalogs: []*datapb.FieldBinlog{{
						Binlogs: []*datapb.Binlog{
							{LogID: 1, LogPath: cm.RootPath() + "/delta_log/100/1/6011/1"},
							{LogID: 2, LogPath: cm.RootPath() + "/delta_log/100/-1/6012/2"},
						},
					}},
				}}
				attempt1.GCSegmentIDs = []int64{6001, 6011, 6012}
				require.Error(t, sm.SaveSnapshot(ctx, attempt1))
				require.True(t, sm.IsSegmentGCBlocked(100, 6001))
				require.True(t, sm.IsSegmentGCBlocked(100, 6011), "pending protection must protect compacted deltalog owner before retry")
				require.True(t, sm.IsSegmentGCBlocked(100, 6012), "pending protection must protect L0 all-partitions deltalog owner before retry")

				// Attempt 2 retries on the same snapshotID with different candidate segment/owner and adopts Attempt 1.
				attempt2 := newTestSmallSnapshotData(100, 61, "adopt_delta")
				attempt2.Segments = []*datapb.SegmentDescription{{
					SegmentId:      6099,
					PartitionId:    1,
					NumOfRows:      10,
					StorageVersion: storage.StorageV2,
					Deltalogs: []*datapb.FieldBinlog{{
						Binlogs: []*datapb.Binlog{{LogID: 2, LogPath: cm.RootPath() + "/delta_log/100/1/6097/2"}},
					}},
				}}
				attempt2.GCSegmentIDs = []int64{6099, 6097}
				require.NoError(t, sm.SaveSnapshot(ctx, attempt2))
				require.Equal(t, []int64{6001}, attempt2.SegmentIDs)
				require.ElementsMatch(t, []int64{6001, 6011, 6012}, attempt2.GCSegmentIDs)

				sm.RebuildAllSegmentProtection()
				require.True(t, sm.IsSegmentGCBlocked(100, 6001))
				require.True(t, sm.IsSegmentGCBlocked(100, 6011), "adopted snapshot must retain committed deltalog owner protection")
				require.True(t, sm.IsSegmentGCBlocked(100, 6012), "adopted snapshot must retain L0 all-partitions deltalog owner protection")
				require.False(t, sm.IsSegmentGCBlocked(100, 6099), "discarded retry segment must not remain protected")
				require.False(t, sm.IsSegmentGCBlocked(100, 6097), "discarded retry deltalog owner must not remain protected")
			})
		}
	})
}

func TestSnapshotGCReferenceInventory(t *testing.T) {
	paramtable.Init()
	ctx := t.Context()
	old := paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("false")
	defer paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(old)
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	cat := newMemSnapshotCatalog()
	sm, err := NewSnapshotMeta(ctx, cat, cm)
	require.NoError(t, err)
	defer sm.Close()

	for _, tc := range []struct {
		id    int64
		extra []int64
	}{
		{1, nil},
		{2, []int64{42, 67}},
	} {
		data := newTestSmallSnapshotData(100, tc.id, fmt.Sprintf("inventory-%d", tc.id))
		// The DataView generator doesn't pre-populate GCSegmentIDs.
		for _, id := range tc.extra {
			data.Segments[0].Deltalogs = append(data.Segments[0].Deltalogs, &datapb.FieldBinlog{
				Binlogs: []*datapb.Binlog{{LogID: id, LogPath: fmt.Sprintf("%s/delta_log/100/-1/%d/%d", cm.RootPath(), id, id)}},
			})
		}
		require.NoError(t, sm.SaveSnapshot(ctx, data))
		info := data.SnapshotInfo
		metadata, err := sm.reader.ReadMetadata(ctx, info.GetS3Location())
		require.NoError(t, err)
		require.NotNil(t, metadata.GcReferences)
		require.ElementsMatch(t, tc.extra, metadata.GcReferences.GetExtraSegmentIds())
		require.Equal(t, []int64{1000 + tc.id}, metadata.SegmentIds)
		require.Len(t, metadata.ManifestList, 1)
		require.NoError(t, cm.Remove(ctx, metadata.ManifestList[0]))

		refs, err := sm.getStore().loadRefMetadata(ctx, info)
		require.NoError(t, err)
		require.ElementsMatch(t, append([]int64{1000 + tc.id}, tc.extra...), refs.GCSegmentIDs)
		_, err = sm.getStore().Load(ctx, info, true)
		require.Error(t, err, "restore must still read and validate every manifest")

		for _, invalid := range [][]int64{{0}, {-1}, {42, 42}, {1000 + tc.id}} {
			metadata.GcReferences.ExtraSegmentIds = invalid
			raw, err := snapshotio.MarshalSnapshotMetadata(metadata)
			require.NoError(t, err)
			require.NoError(t, cm.Write(ctx, info.GetS3Location(), raw))
			_, err = sm.getStore().loadRefMetadata(ctx, info)
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
		}
		// A dangling native mapping cannot turn an empty inventory into
		// publishable LOB references.
		metadata.SegmentIds, metadata.ManifestList = nil, nil
		metadata.GcReferences = &datapb.SnapshotGCReferences{}
		metadata.Storagev2ManifestList = []*datapb.StorageV2SegmentManifest{{
			SegmentId: 9999, Manifest: cm.RootPath() + "/insert_log/100/1/9999@1",
		}}
		raw, err := snapshotio.MarshalSnapshotMetadata(metadata)
		require.NoError(t, err)
		require.NoError(t, cm.Write(ctx, info.GetS3Location(), raw))
		_, err = sm.getStore().loadRefMetadata(ctx, info)
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
	}
}

func TestSnapshotLegacyGCRecovery(t *testing.T) {
	paramtable.Init()
	synctest.Test(t, testSnapshotLegacyGCRecovery)
}

func testSnapshotLegacyGCRecovery(t *testing.T) {
	ctx := t.Context()
	old := paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("false")
	defer paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(old)
	oldBatch := objectRefScanBatchSize
	objectRefScanBatchSize = 2
	defer func() { objectRefScanBatchSize = oldBatch }()

	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	cat := newMemSnapshotCatalog()
	// Keep the background loader off so each recovery pass is deterministic.
	newMeta := func() *SnapshotMeta {
		sm := CreateTestSnapshotMeta(t)
		sm.catalog, sm.chunkManager = cat, cm
		sm.reader, sm.writer = snapshotstorage.NewSnapshotReader(cm), snapshotstorage.NewSnapshotWriter(cm)
		t.Cleanup(sm.Close)
		return sm
	}
	writer := newMeta()
	legacy := newTestSmallSnapshotData(100, 1, "legacy")
	legacy.BuildIDs = []int64{501}
	legacy.SnapshotInfo.CompactionExpireTime = uint64(time.Now().Unix() + 3600)
	first := legacy.Segments[0]
	first.ManifestPath = cm.RootPath() + "/insert_log/100/1/1001@1"
	first.StorageVersion = storage.StorageV3
	for id := int64(1002); id <= 1004; id++ {
		legacy.Segments = append(legacy.Segments, &datapb.SegmentDescription{
			SegmentId: id, PartitionId: 1, NumOfRows: 10, StorageVersion: storage.StorageV2,
		})
	}
	require.NoError(t, writer.SaveSnapshot(ctx, legacy))
	metaPB := makeLegacySnapshot(t, cm, legacy.SnapshotInfo)
	require.Len(t, metaPB.ManifestList, 4)
	head, tail := metaPB.ManifestList[0], metaPB.ManifestList[3]
	tailBytes, err := cm.Read(ctx, tail)
	require.NoError(t, err)
	require.NoError(t, cm.Remove(ctx, tail))
	require.NoError(t, writer.SaveSnapshot(ctx, newTestSmallSnapshotData(200, 3, "healthy")))

	sm := newMeta()
	require.NoError(t, sm.reload(ctx))
	sm.RebuildAllSegmentProtection()
	require.True(t, sm.IsBuildIDGCBlocked(-1, 599))
	require.True(t, sm.IsSegmentGCBlocked(200, 2999))
	var reads []string
	var probeErr error
	var original func(*snapshotstorage.SnapshotReader, context.Context, []string, int) ([]*datapb.SegmentDescription, error)
	patch := mockey.Mock((*snapshotstorage.SnapshotReader).ReadSegmentManifests).Origin(&original).To(
		func(r *snapshotstorage.SnapshotReader, ctx context.Context, paths []string, version int) ([]*datapb.SegmentDescription, error) {
			require.False(t, sm.IsSegmentGCBlocked(200, 2999), "healthy collection must be released before legacy reads")
			require.True(t, sm.IsSegmentGCBlocked(200, 1003))
			require.True(t, sm.IsSegmentGCBlocked(100, 1999))
			reads = append(reads, paths...)
			if probeErr != nil {
				return nil, probeErr
			}
			return original(r, ctx, paths, version)
		}).Build()
	defer patch.UnPatch()
	require.True(t, sm.loadUnloadedRefIndexes())
	require.Equal(t, metaPB.ManifestList, reads)
	require.True(t, sm.IsCollectionCompactionBlocked(100))
	require.True(t, sm.IsBuildIDGCBlocked(-1, 501))
	require.False(t, sm.IsBuildIDGCBlocked(-1, 599))
	paths, generation, ready := sm.RetainedManifests()
	require.True(t, ready)
	require.Equal(t, []string{first.ManifestPath}, paths[1001])
	// The missing tail and unchanged inventory must not extend compaction TTL.
	time.Sleep(time.Hour)
	require.False(t, sm.IsCollectionCompactionBlocked(100))
	reads = nil
	require.True(t, sm.loadUnloadedRefIndexes())
	require.Equal(t, metaPB.ManifestList[2:], reads, "persistent loss must not rescan the prefix")
	require.False(t, sm.IsCollectionCompactionBlocked(100))
	require.True(t, sm.ManifestGenerationMatches(generation))
	require.True(t, sm.IsSegmentGCBlocked(100, 1999))

	// An unreadable replacement also probes just the failed batch.
	require.NoError(t, cm.Write(ctx, tail, []byte("invalid Avro")))
	reads = nil
	require.True(t, sm.loadUnloadedRefIndexes())
	require.Equal(t, metaPB.ManifestList[2:], reads)
	require.True(t, sm.ManifestGenerationMatches(generation))
	require.True(t, sm.IsSegmentGCBlocked(100, 1999))

	// A denied batch followed by a timeout must shrink the probe without
	// pinning the old top-level inventory.
	probeErr = merr.WrapErrIoPermissionDenied(tail, errors.New("AccessDenied"))
	require.True(t, sm.loadUnloadedRefIndexes())
	probeErr = context.DeadlineExceeded
	reads = nil
	require.True(t, sm.loadUnloadedRefIndexes())
	require.Equal(t, metaPB.ManifestList[2:], reads)
	reads = nil
	require.True(t, sm.loadUnloadedRefIndexes())
	require.Equal(t, metaPB.ManifestList[2:3], reads)
	probeErr = nil
	// A damaged top-level inventory must revoke even the partial publication.
	location := legacy.SnapshotInfo.GetS3Location()
	raw, err := cm.Read(ctx, location)
	require.NoError(t, err)
	require.NoError(t, cm.Write(ctx, location, []byte("{}")))
	require.True(t, sm.loadUnloadedRefIndexes())
	require.False(t, sm.ManifestGenerationMatches(generation))
	require.True(t, sm.IsBuildIDGCBlocked(-1, 599))
	_, _, ready = sm.RetainedManifests()
	require.False(t, ready)
	require.NoError(t, cm.Write(ctx, location, raw))
	require.True(t, sm.loadUnloadedRefIndexes())
	_, generation, ready = sm.RetainedManifests()
	require.True(t, ready)

	// Repair both objects. Old prefix owners must not be trusted after a permanent error.
	first.Deltalogs = []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogID: 1, LogPath: cm.RootPath() + "/delta_log/100/1/1099/1"}}}}
	headBytes, err := snapshotio.MarshalSegmentManifest(first)
	require.NoError(t, err)
	require.NoError(t, cm.Write(ctx, head, headBytes))
	require.NoError(t, cm.Write(ctx, tail, tailBytes))
	require.True(t, sm.loadUnloadedRefIndexes())
	require.True(t, sm.IsSegmentGCBlocked(100, 1099))
	require.False(t, sm.IsSegmentGCBlocked(100, 1999))
	require.False(t, sm.IsCollectionCompactionBlocked(100))
	require.True(t, sm.ManifestGenerationMatches(generation))
}

func TestSnapshotLegacyGCRecovery_DuplicateInLastBatch(t *testing.T) {
	oldBatch := objectRefScanBatchSize
	objectRefScanBatchSize = 2
	defer func() { objectRefScanBatchSize = oldBatch }()
	sm := CreateTestSnapshotMeta(t)
	defer sm.Close()
	info := &datapb.SnapshotInfo{Id: 5, CollectionId: 100, S3Location: "root/metadata/5.json"}
	paths := []string{"1.avro", "2.avro", "3.avro", "4.avro"}
	data := &snapshotstorage.SnapshotData{
		SnapshotInfo: info, SegmentIDs: []int64{1, 2, 3, 4}, ManifestPaths: paths,
		Layout: datapb.SnapshotLayout_SnapshotLayoutReferenced,
	}
	defer mockey.Mock((*snapshotstorage.SnapshotReader).ReadSnapshot).Return(data, nil).Build().UnPatch()
	var reads []string
	finalID := int64(3)
	defer mockey.Mock((*snapshotstorage.SnapshotReader).ReadSegmentManifests).To(
		func(_ *snapshotstorage.SnapshotReader, _ context.Context, batch []string, _ int) ([]*datapb.SegmentDescription, error) {
			reads = append(reads, batch...)
			if batch[0] == paths[0] {
				return []*datapb.SegmentDescription{{SegmentId: 1}, {SegmentId: 2}}, nil
			}
			return []*datapb.SegmentDescription{{SegmentId: 3}, {SegmentId: finalID}}, nil
		}).Build().UnPatch()
	store := sm.getStore()
	_, err := store.loadRefMetadata(t.Context(), info)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.Equal(t, paths, reads)
	reads = nil
	_, err = store.loadRefMetadata(t.Context(), info)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.Equal(t, paths[2:], reads)
	finalID = 4
	refs, err := store.loadRefMetadata(t.Context(), info)
	require.NoError(t, err)
	require.ElementsMatch(t, data.SegmentIDs, refs.GCSegmentIDs)
}
