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
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	rootcatalog "github.com/milvus-io/milvus/internal/metastore/kv/rootcoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func (m *Meta) globalStatsSnapshotForTest(key model.GlobalStatsKey) *model.GlobalStatsInfo {
	defer m.globalStats.lockSnapshot(key.CollectionID)()
	if m.globalStats == nil {
		return nil
	}
	return m.globalStats.get(key).Clone()
}

func mustFlushGlobalOp(t *testing.T, update *model.GlobalStatsUpdate) UpdateOperator {
	t.Helper()
	op, err := UpdateFlushGlobalStatsOperator(update)
	require.NoError(t, err)
	return op
}

// Return current heads after the public flush update.
func (m *Meta) updateSegmentsInfoWithStats(ctx context.Context, update *model.GlobalStatsUpdate, view *viewpb.DataViewOfCollection, operators ...UpdateOperator) ([]model.GlobalStatsRef, bool, error) {
	op, err := UpdateFlushGlobalStatsOperator(update)
	if err != nil {
		return nil, false, err
	}
	if view != nil {
		operators = append(operators, SetSealedAtDataVersion(update.OperationID, view.GetDataVersion()))
	}
	applied, err := m.UpdateSegmentsInfoAndDataView(ctx, view, append(operators, op)...)
	if err != nil {
		return nil, applied, err
	}
	defer m.globalStats.lockSnapshot(update.CollectionID)()
	var refs []model.GlobalStatsRef
	for _, descriptor := range m.globalStatsSnapshotLocked(update.CollectionID, func() []*SegmentInfo { return nil }, nil, nil) {
		ref := model.GlobalStatsRefFromProto(descriptor.GetRef())
		if ref.Key.VChannel == update.VChannel && slices.ContainsFunc(update.Deltas, func(d model.GlobalStatsDelta) bool { return d.FieldID == ref.Key.FieldID }) {
			refs = append(refs, ref)
		}
	}
	return refs, applied, nil
}

type globalStatsFaultKV struct {
	*metaMemoryKV
	limit           int
	failBefore      int
	failAfter       int
	reject          error
	rejectRemaining int
	onFailure       func()
	beforeWrite     func()
	afterWrite      func(map[string]string) error
	afterStage      func() error
	attempts        []map[string]string
}

func (kv *globalStatsFaultKV) MaxTxnOps() int { return kv.limit }

func (kv *globalStatsFaultKV) MultiSaveAndRemove(ctx context.Context, saves map[string]string, removes []string, preds ...predicates.Predicate) error {
	kv.attempts = append(kv.attempts, maps.Clone(saves))
	if kv.beforeWrite != nil {
		before := kv.beforeWrite
		kv.beforeWrite = nil
		before()
	}
	if kv.reject != nil {
		err := kv.reject
		if kv.rejectRemaining > 0 {
			kv.rejectRemaining--
			if kv.rejectRemaining == 0 {
				kv.reject = nil
			}
		}
		return err
	}
	if kv.failBefore > 0 {
		kv.failBefore--
		if kv.onFailure != nil {
			kv.onFailure()
		}
		return merr.WrapErrServiceUnavailableMsg("injected before commit")
	}
	if err := kv.metaMemoryKV.MultiSaveAndRemove(ctx, saves, removes, preds...); err != nil {
		return err
	}
	if kv.afterWrite != nil {
		if err := kv.afterWrite(saves); err != nil {
			return err
		}
	}
	if kv.failAfter > 0 {
		kv.failAfter--
		if kv.onFailure != nil {
			kv.onFailure()
		}
		return merr.WrapErrServiceUnavailableMsg("injected lost commit response")
	}
	return nil
}

func (kv *globalStatsFaultKV) MultiSave(ctx context.Context, values map[string]string) error {
	if err := kv.metaMemoryKV.MultiSave(ctx, values); err != nil {
		return err
	}
	if kv.afterWrite != nil {
		if err := kv.afterWrite(values); err != nil {
			return err
		}
	}
	if kv.afterStage != nil {
		return kv.afterStage()
	}
	return nil
}

func newGlobalStatsTestMeta(t *testing.T, ctx context.Context, kv *globalStatsFaultKV, extraFields ...int64) *Meta {
	t.Helper()
	previousGate := Params.DataCoordCfg.EnableGlobalStats.SwapTempValue("true")
	t.Cleanup(func() { Params.DataCoordCfg.EnableGlobalStats.SwapTempValue(previousGate) })
	catalog := datacoord.NewCatalog(kv, "")
	store := NewMetaStoreWithCollections(catalog, 10)
	var partitions, dropping []int64
	for _, id := range []int64{20, 21, 30} {
		if value, err := kv.Load(ctx, rootcatalog.BuildPartitionKey(10, id)); err == nil {
			var partition etcdpb.PartitionInfo
			require.NoError(t, proto.Unmarshal([]byte(value), &partition))
			if partition.State == etcdpb.PartitionState_PartitionDropping {
				dropping = append(dropping, id)
				continue
			}
		}
		partitions = append(partitions, id)
	}
	store.PutCollection(&CollectionInfo{
		ID: 10, Partitions: partitions, DroppingPartitions: dropping,
		VChannelNames: []string{globalStatsTestKey.VChannel},
		Schema:        GlobalStatsTestSchema(append([]int64{globalStatsTestKey.FieldID}, extraFields...)...),
	})
	m, err := NewMeta(ctx, catalog, nil, store, nil, NoDomainMetas)
	require.NoError(t, err)
	t.Cleanup(m.CloseManifestCommitExecutor)
	kv.attempts = nil
	return m
}

func newGlobalStatsTestKV() *globalStatsFaultKV {
	return &globalStatsFaultKV{metaMemoryKV: NewMetaMemoryKV(), limit: 128}
}

func seedGlobalStatsSegment(t *testing.T, m *Meta, id int64) {
	t.Helper()
	require.NoError(t, m.AddSegment(context.Background(), NewSegmentInfo(&datapb.SegmentInfo{
		ID: id, CollectionID: 10, PartitionID: 20, InsertChannel: globalStatsTestKey.VChannel,
		State: commonpb.SegmentState_Growing, Level: datapb.SegmentLevel_L1,
	})))
}

func globalStatsFlush(id int64) *model.GlobalStatsUpdate {
	return &model.GlobalStatsUpdate{
		CollectionID: globalStatsTestKey.CollectionID, VChannel: globalStatsTestKey.VChannel, Kind: model.GlobalStatsSegment, OperationID: id, OutputSegmentIDs: []int64{id},
		Deltas: []model.GlobalStatsDelta{{
			FieldID: globalStatsTestKey.FieldID, Format: model.GlobalStatsFormatMap, PartitionID: 20,
			FileIDs: []int64{id * 10},
		}},
	}
}

var globalStatsTestKey = model.GlobalStatsKey{
	CollectionID: 10, VChannel: "collection-10_v0",
	FieldID: 100, GlobalID: 1,
}

func flushGlobalStats(ctx context.Context, m *Meta, id int64) ([]model.GlobalStatsRef, bool, error) {
	return m.updateSegmentsInfoWithStats(ctx, globalStatsFlush(id), nil, UpdateStatusOperator(id, commonpb.SegmentState_Flushed))
}

func TestGrowingCheckpointSkipsGlobalStatsLock(t *testing.T) {
	kv := newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, t.Context(), kv)
	seedGlobalStatsSegment(t, m, 101)
	checked := false
	kv.afterWrite = func(map[string]string) error {
		checked = true
		if m.globalStats.writers.TryLock(10) {
			m.globalStats.writers.Unlock(10)
		} else {
			t.Error("a growing checkpoint held the Global Stats lock during the catalog write")
		}
		return nil
	}
	require.NoError(t, m.UpdateSegmentsInfo(t.Context(), UpdateCheckPointOperator(101, []*datapb.CheckPoint{{
		SegmentID: 101, Position: &msgpb.MsgPosition{Timestamp: 10},
	}})))
	require.True(t, checked)
}

func TestGlobalStatsRetryIsolatedByCollection(t *testing.T) {
	ctx, kv := t.Context(), newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, kv)
	seedGlobalStatsSegment(t, m, 11)
	other := &CollectionInfo{ID: 99, Partitions: []int64{20}, VChannelNames: []string{"collection-99_v0"}, Schema: GlobalStatsTestSchema(100)}
	m.MetaStore.PutCollection(other)
	require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
		ID: 22, CollectionID: other.ID, PartitionID: 20, InsertChannel: other.VChannelNames[0],
		State: commonpb.SegmentState_Growing, Level: datapb.SegmentLevel_L1,
	})))

	kv.failBefore = 1
	kv.onFailure = func() {
		require.False(t, m.globalStats.writers.TryLock(10), "the retry must retain writer ownership")
		require.True(t, m.globalStats.publication.TryRLock(10))
		m.globalStats.publication.RUnlock(10)
		require.Zero(t, m.globalStatsSnapshotForTest(globalStatsTestKey).Version)
		require.Equal(t, commonpb.SegmentState_Growing, m.Segments.GetSegment(11).GetState())

		// The other collection can register and seal before the first retry.
		require.True(t, m.globalStats.writers.TryLock(other.ID))
		m.globalStats.writers.Unlock(other.ID)
		_, err := m.EnsureGlobalStats(other.ID, other.VChannelNames, other.Schema)
		require.NoError(t, err)
		update := globalStatsFlush(22)
		update.CollectionID, update.VChannel = other.ID, other.VChannelNames[0]
		otherView := &viewpb.DataViewOfCollection{
			CollectionId: other.ID, DataVersion: &viewpb.DataVersion{StreamingVersion: 1},
			Shards: []*viewpb.DataViewOfShard{{Vchannel: update.VChannel}},
		}
		refs, applied, err := m.updateSegmentsInfoWithStats(ctx, update, otherView,
			UpdateImportedRows(22, 1), UpdateStatusOperator(22, commonpb.SegmentState_Flushed))
		require.NoError(t, err)
		require.True(t, applied)
		require.Len(t, refs, 1)
		require.EqualValues(t, 1, refs[0].Version)
		require.Len(t, otherView.GlobalStatsLoadInfo, 1)
		require.Equal(t, refs[0], model.GlobalStatsRefFromProto(otherView.GlobalStatsLoadInfo[0].Ref))
		require.False(t, m.HasGlobalStats(999, "unrelated"))
		_, globals, err := m.LoadableProjectionWithGlobalStats(ctx, other.ID, nil)
		require.NoError(t, err)
		require.Len(t, globals, 1)
		require.Equal(t, refs[0], model.GlobalStatsRefFromProto(globals[0].Ref))
	}
	view := &viewpb.DataViewOfCollection{CollectionId: 10, DataVersion: &viewpb.DataVersion{StreamingVersion: 1}}
	_, applied, err := m.updateSegmentsInfoWithStats(ctx, globalStatsFlush(11), view, UpdateImportedRows(11, 1), UpdateStatusOperator(11, commonpb.SegmentState_Flushed))
	require.NoError(t, err)
	require.True(t, applied)
	require.Equal(t, commonpb.SegmentState_Flushed, m.Segments.GetSegment(22).GetState())
	require.EqualValues(t, 1, m.globalStatsSnapshotForTest(globalStatsTestKey).Version)
}

func TestGlobalStatsAtomicPublicationAndReplay(t *testing.T) {
	ctx := context.Background()
	kv := newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, kv)
	seedGlobalStatsSegment(t, m, 101)
	kv.attempts = nil
	view := &viewpb.DataViewOfCollection{CollectionId: 10, DataVersion: &viewpb.DataVersion{StreamingVersion: 1}, Shards: []*viewpb.DataViewOfShard{{Vchannel: globalStatsTestKey.VChannel}}}
	version, applied, err := m.updateSegmentsInfoWithStats(ctx, globalStatsFlush(101), view,
		UpdateStatusOperator(101, commonpb.SegmentState_Flushed))
	require.NoError(t, err)
	require.True(t, applied)
	require.Equal(t, []model.GlobalStatsRef{{Key: globalStatsTestKey, Version: 1}}, version)
	require.Len(t, kv.attempts, 1)
	require.Len(t, view.Shards[0].GlobalStats, 1)
	require.True(t, proto.Equal(version[0].IntoProto().Field, view.Shards[0].GlobalStats[0]))
	require.Len(t, view.GlobalStatsLoadInfo, 1)
	require.True(t, proto.Equal(version[0].IntoProto(), view.GlobalStatsLoadInfo[0].Ref))
	require.Equal(t, []int64{1010}, view.GlobalStatsLoadInfo[0].Partitions[0].Diffs[0].FileIds)
	require.Len(t, kv.attempts[0], 5, "segment, DataView, owner, coverage and version share one transaction")
	require.Equal(t, commonpb.SegmentState_Flushed, m.Segments.GetSegment(101).GetState())
	current := m.globalStatsSnapshotForTest(globalStatsTestKey)
	require.Equal(t, []int64{int64(1010)}, current.Partitions[0].DiffFiles())
	current.Partitions[0].Diffs[model.GlobalStatsSegment][101].FileIDs[0] = int64(1475858829)
	require.Equal(t, int64(1010), m.globalStatsSnapshotForTest(globalStatsTestKey).Partitions[0].Diffs[model.GlobalStatsSegment][101].FileIDs[0])

	version, applied, err = m.updateSegmentsInfoWithStats(ctx, globalStatsFlush(101), view, UpdateImportedRows(101, 999))
	require.NoError(t, err)
	require.True(t, applied)
	require.Equal(t, []model.GlobalStatsRef{{Key: globalStatsTestKey, Version: 1}}, version)
	require.Len(t, kv.attempts, 2)
	require.EqualValues(t, 999, m.Segments.GetSegment(101).GetNumOfRows(), "owner deduplication must not discard segment changes")

	changed := globalStatsFlush(101)
	changed.Deltas[0].FileIDs = []int64{int64(2122867211)}
	version, applied, err = m.updateSegmentsInfoWithStats(ctx, changed, nil, UpdateImportedRows(101, 999))
	require.NoError(t, err)
	require.True(t, applied)
	require.Equal(t, []model.GlobalStatsRef{{Key: globalStatsTestKey, Version: 1}}, version)
	require.Equal(t, []int64{1010}, m.globalStatsSnapshotForTest(globalStatsTestKey).Partitions[0].DiffFiles())
	require.Len(t, kv.attempts, 3)
}

func TestGlobalStatsConcurrentAdoption(t *testing.T) {
	ctx := context.Background()
	kv := newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, kv)
	const count = 16
	for i := int64(1); i <= count; i++ {
		seedGlobalStatsSegment(t, m, 100+i)
	}
	var wg sync.WaitGroup
	versions := make(chan int64, count)
	errs := make(chan error, count)
	for i := int64(1); i <= count; i++ {
		wg.Add(1)
		go func(id int64) {
			defer wg.Done()
			version, _, err := flushGlobalStats(ctx, m, id)
			if err == nil {
				versions <- version[0].Version
			}
			errs <- err
		}(100 + i)
	}
	wg.Wait()
	close(versions)
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	seen := make(map[int64]struct{})
	for version := range versions {
		seen[version] = struct{}{}
	}
	require.NotEmpty(t, seen)
	current := m.globalStatsSnapshotForTest(globalStatsTestKey)
	require.EqualValues(t, count, current.Version)
	require.Len(t, current.Partitions[0].Diffs[model.GlobalStatsSegment], count)
	keys, _, err := kv.LoadWithPrefix(ctx, "datacoord-meta/global-stats/version/")
	require.NoError(t, err)
	require.Empty(t, keys, "adoption must not create historical metadata")
}

func TestGlobalStatsAllDeletedCompaction(t *testing.T) {
	ctx := context.Background()
	kv := newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, kv)
	seedGlobalStatsSegment(t, m, 101)
	_, _, err := flushGlobalStats(ctx, m, 101)
	require.NoError(t, err)
	update := globalStatsFlush(101)
	update.Kind = model.GlobalStatsCompaction
	update.InputSegmentIDs = []int64{101}
	update.OutputSegmentIDs = nil
	update.Deltas[0].FileIDs = []int64{666224660}
	update.Deltas[0].RetiredSegments = update.InputSegmentIDs
	segment := m.Segments.GetSegment(101).Clone()
	segment.State = commonpb.SegmentState_Dropped
	actions := []metastore.UpdateAction{metastore.UpdateSegment(segment.SegmentInfo)}
	kv.limit = 1
	kv.afterWrite = func(saves map[string]string) error {
		if len(saves) == 0 { // Lose the response when the coverage marker is deleted.
			return context.DeadlineExceeded
		}
		return nil
	}
	require.ErrorIs(t, m.commitWithGlobalStatsLocked(m.Ctx, update, nil, actions), context.DeadlineExceeded)
	kv.afterWrite = nil
	m = newGlobalStatsTestMeta(t, ctx, kv)
	require.Empty(t, m.globalStats.coverage(globalStatsTestKey))
	require.EqualValues(t, 2, m.globalStatsSnapshotForTest(globalStatsTestKey).Version, "flush and compaction IDs have separate namespaces")
	require.Equal(t, commonpb.SegmentState_Dropped, m.Segments.GetSegment(101).GetState())
	require.Equal(t, []int64{1010, 666224660}, m.globalStatsSnapshotForTest(globalStatsTestKey).Partitions[0].DiffFiles())
	kv.attempts = nil
	require.NoError(t, m.commitWithGlobalStatsLocked(m.Ctx, update, nil, actions))
	require.Len(t, kv.attempts, 1)
	require.EqualValues(t, 2, m.globalStatsSnapshotForTest(globalStatsTestKey).Version)
}

func TestGlobalStatsFailedPreparationDoesNotAdopt(t *testing.T) {
	ctx := context.Background()
	kv := newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, kv)
	version, applied, err := flushGlobalStats(ctx, m, 101)
	require.NoError(t, err)
	require.False(t, applied)
	require.Equal(t, []model.GlobalStatsRef{{Key: globalStatsTestKey, Version: 0}}, version)
	require.Empty(t, kv.attempts)

	seedGlobalStatsSegment(t, m, 101)
	kv.attempts = nil
	wrongScope := globalStatsFlush(101)
	wrongScope.VChannel = "other-channel"
	_, _, err = m.updateSegmentsInfoWithStats(ctx, wrongScope, nil, UpdateStatusOperator(101, commonpb.SegmentState_Flushed))
	require.Error(t, err)
	require.Empty(t, kv.attempts)
	require.Zero(t, m.globalStatsSnapshotForTest(globalStatsTestKey).Version)
	require.Equal(t, commonpb.SegmentState_Growing, m.Segments.GetSegment(101).GetState())

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, _, err = flushGlobalStats(canceled, m, 101)
	require.ErrorIs(t, err, context.Canceled)
	require.Empty(t, kv.attempts)
}

func TestGlobalStatsFlushNeedsNoReceipt(t *testing.T) {
	ctx := t.Context()
	kv := newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, kv)
	seedGlobalStatsSegment(t, m, 101)
	kv.limit = 2
	_, applied, err := flushGlobalStats(ctx, m, 101)
	require.NoError(t, err)
	require.True(t, applied)
	keys, _, err := kv.LoadWithPrefix(ctx, "datacoord-meta/global-stats/update/")
	require.NoError(t, err)
	require.Empty(t, keys)
}

func TestGlobalStatsDoesNotRejectSegmentReplay(t *testing.T) {
	ctx := context.Background()
	kv := newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, kv)
	for _, id := range []int64{101, 102} {
		seedGlobalStatsSegment(t, m, id)
		_, _, err := flushGlobalStats(ctx, m, id)
		require.NoError(t, err)
	}
	require.NoError(t, m.UpdateSegmentsInfo(ctx, UpdateStatusOperator(101, commonpb.SegmentState_Dropped)))
	update := globalStatsFlush(101)
	update.Kind = model.GlobalStatsCompaction
	update.OperationID = 900
	update.InputSegmentIDs = []int64{101, 102}
	update.OutputSegmentIDs = nil
	update.Deltas[0].FileIDs = []int64{114762965}
	publish := func() {
		var actions []metastore.UpdateAction
		for _, id := range update.InputSegmentIDs {
			segment := m.Segments.GetSegment(id).Clone()
			segment.State = commonpb.SegmentState_Dropped
			actions = append(actions, metastore.UpdateSegment(segment.SegmentInfo))
		}
		require.NoError(t, m.commitWithGlobalStatsLocked(m.Ctx, update, nil, actions))
		m = newGlobalStatsTestMeta(t, ctx, kv)
	}
	// Global must not prevent the remaining segment mutation from being applied.
	publish()
	for _, id := range []int64{101, 102} {
		require.Equal(t, commonpb.SegmentState_Dropped, m.Segments.GetSegment(id).GetState())
	}
	before := m.globalStatsSnapshotForTest(globalStatsTestKey)
	require.EqualValues(t, 3, before.Version)
	publish()
	require.Equal(t, before, m.globalStatsSnapshotForTest(globalStatsTestKey))
	// A flush owner is still deduplicated after its segment was retired.
	_, applied, err := flushGlobalStats(ctx, m, 101)
	require.NoError(t, err)
	require.True(t, applied)
	require.Equal(t, commonpb.SegmentState_Dropped, m.Segments.GetSegment(101).GetState())
	require.Equal(t, before, m.globalStatsSnapshotForTest(globalStatsTestKey))
}

func TestGlobalStatsIgnoredFlushSkipsDiff(t *testing.T) {
	for _, state := range []commonpb.SegmentState{commonpb.SegmentState_Flushed, commonpb.SegmentState_Growing} {
		t.Run(state.String(), func(t *testing.T) {
			ctx := t.Context()
			kv := newGlobalStatsTestKV()
			m := newGlobalStatsTestMeta(t, ctx, kv)
			seedGlobalStatsSegment(t, m, 101)
			checkpoint := func(tt uint64) UpdateOperator {
				return UpdateCheckPointOperator(101, []*datapb.CheckPoint{{SegmentID: 101, Position: &msgpb.MsgPosition{Timestamp: tt}}}, true)
			}
			view := &viewpb.DataViewOfCollection{CollectionId: 10, DataVersion: &viewpb.DataVersion{StreamingVersion: 1}}
			replay := checkpoint(9) // A live segment rejects an older DML position.
			if state == commonpb.SegmentState_Flushed {
				applied, err := m.UpdateSegmentsInfoAndDataView(ctx, view,
					UpdateStatusOperator(101, state), checkpoint(10), SetSealedAtDataVersion(101, view.DataVersion))
				require.NoError(t, err)
				require.True(t, applied)
				replay = checkpoint(10)
			} else {
				require.NoError(t, m.UpdateSegmentsInfo(ctx, checkpoint(10)))
			}
			kv.attempts = nil
			_, applied, err := m.updateSegmentsInfoWithStats(ctx, globalStatsFlush(101), view,
				UpdateStatusOperator(101, commonpb.SegmentState_Flushed),
				UpdateBinlogsFromSaveBinlogPathsOperator(101, nil, nil, nil, nil), replay)
			require.NoError(t, err)
			require.False(t, applied)
			require.Empty(t, kv.attempts)
			require.Zero(t, m.globalStatsSnapshotForTest(globalStatsTestKey).Version)
			require.Equal(t, state, m.Segments.GetSegment(101).GetState())
		})
	}
}

func TestGlobalStatsBackendRejection(t *testing.T) {
	ctx, stop := context.WithTimeout(context.Background(), 3*time.Second)
	defer stop()
	kv := newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, kv)
	seedGlobalStatsSegment(t, m, 101)
	kv.attempts = nil
	kv.reject = merr.WrapErrIoFailedErr(rpctypes.ErrRequestTooLarge, "backend byte limit")
	err := m.UpdateSegmentsInfo(ctx, UpdateStatusOperator(101, commonpb.SegmentState_Flushed),
		mustFlushGlobalOp(t, globalStatsFlush(101)))
	require.ErrorIs(t, err, rpctypes.ErrRequestTooLarge)
	require.Len(t, kv.attempts, 1)
	require.Zero(t, m.globalStatsSnapshotForTest(globalStatsTestKey).Version)
	kv.reject = nil
	recovered := newGlobalStatsTestMeta(t, ctx, kv)
	require.Zero(t, recovered.globalStatsSnapshotForTest(globalStatsTestKey).Version)
	require.Equal(t, commonpb.SegmentState_Growing, recovered.Segments.GetSegment(101).GetState())
	version, applied, err := flushGlobalStats(ctx, recovered, 101)
	require.NoError(t, err)
	require.True(t, applied)
	require.Equal(t, []model.GlobalStatsRef{{Key: globalStatsTestKey, Version: 1}}, version, "rejection leaves both memory and persistence ready for a later valid update")
}

func TestGlobalStatsRetriesSameBundleAfterLostResponse(t *testing.T) {
	for _, afterCommit := range []bool{false, true} {
		t.Run(fmt.Sprintf("after_commit_%t", afterCommit), func(t *testing.T) {
			owner := context.Background()
			kv := newGlobalStatsTestKV()
			m := newGlobalStatsTestMeta(t, owner, kv)
			seedGlobalStatsSegment(t, m, 101)
			kv.attempts = nil
			if afterCommit {
				kv.failAfter = 1
			} else {
				kv.failBefore = 1
			}
			kv.onFailure = func() {
				require.Zero(t, m.globalStats.get(globalStatsTestKey).Version, "memory cannot advance on an uncertain result")
			}
			version, applied, err := flushGlobalStats(owner, m, 101)
			require.NoError(t, err)
			require.True(t, applied)
			require.Equal(t, []model.GlobalStatsRef{{Key: globalStatsTestKey, Version: 1}}, version)
			require.Len(t, kv.attempts, 2)
			require.Equal(t, kv.attempts[0], kv.attempts[1])
			require.Len(t, m.globalStatsSnapshotForTest(globalStatsTestKey).Partitions[0].Diffs[model.GlobalStatsSegment], 1)
		})
	}
}

func TestGlobalStatsRecoversAmbiguousCommitAfterCoordinatorStops(t *testing.T) {
	for _, afterCommit := range []bool{false, true} {
		t.Run(fmt.Sprintf("after_commit_%t", afterCommit), func(t *testing.T) {
			owner, stop := context.WithCancel(context.Background())
			defer stop()
			kv := newGlobalStatsTestKV()
			m := newGlobalStatsTestMeta(t, owner, kv)
			seedGlobalStatsSegment(t, m, 101)
			if afterCommit {
				kv.failAfter = 1
			} else {
				kv.failBefore = 1
			}
			kv.onFailure = stop
			_, _, err := flushGlobalStats(owner, m, 101)
			require.ErrorIs(t, err, merr.ErrServiceUnavailable)
			require.Zero(t, m.globalStatsSnapshotForTest(globalStatsTestKey).Version)
			_, _, err = flushGlobalStats(owner, m, 101)
			require.ErrorIs(t, err, context.Canceled, "a stopped coordinator must not allocate from its stale head")
			kv.onFailure = nil
			recovered := newGlobalStatsTestMeta(t, context.Background(), kv)
			version, applied, err := flushGlobalStats(context.Background(), recovered, 101)
			require.NoError(t, err)
			require.True(t, applied)
			require.Equal(t, []model.GlobalStatsRef{{Key: globalStatsTestKey, Version: 1}}, version)
			require.Len(t, recovered.globalStatsSnapshotForTest(globalStatsTestKey).Partitions[0].Diffs[model.GlobalStatsSegment], 1)
			require.Equal(t, commonpb.SegmentState_Flushed, recovered.Segments.GetSegment(101).GetState())
		})
	}
}

func TestGlobalStatsRecoveryFailure(t *testing.T) {
	ctx := context.Background()
	kv := newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, kv)
	seedGlobalStatsSegment(t, m, 101)
	_, _, err := flushGlobalStats(ctx, m, 101)
	require.NoError(t, err)
	keys, _, err := kv.LoadWithPrefix(ctx, "datacoord-meta/global-stats/")
	require.NoError(t, err)
	keys = slices.DeleteFunc(keys, func(key string) bool { return !strings.HasSuffix(key, "/info") })
	require.Len(t, keys, 1)
	require.NoError(t, kv.Save(ctx, keys[0], "{}"))
	_, err = loadGlobalStats(ctx, m.Catalog)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}

func TestGlobalStatsMultipleFieldsAndResourceReuse(t *testing.T) {
	ctx := context.Background()
	kv := newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, kv, 200)
	seedGlobalStatsSegment(t, m, 101)
	seedGlobalStatsSegment(t, m, 102)
	first := globalStatsFlush(101)
	other := first.Deltas[0]
	other.FieldID = 200
	other.FileIDs = []int64{int64(2991807927)}
	first.Deltas = append(first.Deltas, other)
	_, _, err := m.updateSegmentsInfoWithStats(ctx, first, nil, UpdateStatusOperator(101, commonpb.SegmentState_Flushed))
	require.NoError(t, err)
	second := globalStatsFlush(102)
	second.Deltas[0].FileIDs = first.Deltas[0].FileIDs
	_, _, err = m.updateSegmentsInfoWithStats(ctx, second, nil, UpdateStatusOperator(102, commonpb.SegmentState_Flushed))
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.Equal(t, commonpb.SegmentState_Growing, m.Segments.GetSegment(102).GetState())
	_, _, err = flushGlobalStats(ctx, m, 102)
	require.NoError(t, err)
	current := m.globalStatsSnapshotForTest(globalStatsTestKey)
	require.Len(t, current.Partitions, 1)
	require.EqualValues(t, 2, current.Version)
	otherKey := model.GlobalStatsKey{CollectionID: globalStatsTestKey.CollectionID, VChannel: globalStatsTestKey.VChannel, FieldID: other.FieldID, GlobalID: 1}
	otherInfo := m.globalStatsSnapshotForTest(otherKey)
	require.EqualValues(t, 1, otherInfo.Version)
	require.Equal(t, []int64{int64(1010), int64(1020)}, current.Partitions[0].DiffFiles())
	require.Equal(t, other.FileIDs, otherInfo.Partitions[0].DiffFiles())
	first.Deltas[0], first.Deltas[1] = first.Deltas[1], first.Deltas[0]
	version, applied, err := m.updateSegmentsInfoWithStats(ctx, first, nil, UpdateStatusOperator(101, commonpb.SegmentState_Flushed))
	require.NoError(t, err)
	require.True(t, applied)
	require.ElementsMatch(t, []model.GlobalStatsRef{{Key: globalStatsTestKey, Version: 2}, {Key: otherKey, Version: 1}}, version)
}

func TestGlobalStatsCompactionPublishesOutputsTogether(t *testing.T) {
	ctx := context.Background()
	kv := newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, kv)
	for _, id := range []int64{101, 102} {
		seedGlobalStatsSegment(t, m, id)
		_, _, err := flushGlobalStats(ctx, m, id)
		require.NoError(t, err)
	}
	update := globalStatsFlush(101)
	update.Kind = model.GlobalStatsCompaction
	update.OperationID = 900
	update.InputSegmentIDs = []int64{102, 101}
	update.OutputSegmentIDs = []int64{201, 202}
	update.Deltas[0].FileIDs = []int64{int64(1920664280)}
	kv.attempts = nil
	var outputs, retirements []metastore.UpdateAction
	for _, id := range update.InputSegmentIDs {
		segment := m.Segments.GetSegment(id).Clone()
		segment.State = commonpb.SegmentState_Dropped
		retirements = append(retirements, metastore.UpdateSegment(segment.SegmentInfo))
	}
	for _, id := range update.OutputSegmentIDs {
		outputs = append(outputs, metastore.AddSegment(&datapb.SegmentInfo{
			ID: id, CollectionID: 10, PartitionID: 20, InsertChannel: globalStatsTestKey.VChannel,
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
			CompactionFrom: []int64{101, 102},
		})...)
	}
	require.NoError(t, m.commitWithGlobalStatsLocked(m.Ctx, update, outputs, retirements))
	require.Len(t, kv.attempts, 1)
	recovered := newGlobalStatsTestMeta(t, ctx, kv)
	for _, id := range []int64{101, 102} {
		require.Equal(t, commonpb.SegmentState_Dropped, recovered.Segments.GetSegment(id).GetState())
	}
	for _, id := range []int64{201, 202} {
		require.Equal(t, commonpb.SegmentState_Flushed, recovered.Segments.GetSegment(id).GetState())
	}
	require.EqualValues(t, 3, recovered.globalStatsSnapshotForTest(globalStatsTestKey).Version)
}

func twoFieldGlobalStatsFlush(id int64) *model.GlobalStatsUpdate {
	update := globalStatsFlush(id)
	other := update.Deltas[0]
	other.FieldID = 200
	other.FileIDs = []int64{other.FileIDs[0] + 1}
	update.Deltas = append(update.Deltas, other)
	return update
}

func TestGlobalStatsFieldBatchAtomicityAndRecovery(t *testing.T) {
	for _, fault := range []string{"lost_response", "shutdown_before_commit"} {
		t.Run(fault, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			kv := newGlobalStatsTestKV()
			m := newGlobalStatsTestMeta(t, ctx, kv, 200)
			seedGlobalStatsSegment(t, m, 101)
			update := twoFieldGlobalStatsFlush(101)
			keys := []model.GlobalStatsKey{globalStatsTestKey, {CollectionID: update.CollectionID, VChannel: update.VChannel, FieldID: update.Deltas[1].FieldID, GlobalID: 1}}
			kv.attempts = nil
			switch fault {
			case "lost_response":
				kv.failAfter = 1
			case "shutdown_before_commit":
				kv.failBefore = 1
				kv.onFailure = cancel
			}
			refs, applied, err := m.updateSegmentsInfoWithStats(ctx, update, nil, UpdateStatusOperator(101, commonpb.SegmentState_Flushed))
			if fault == "lost_response" {
				require.NoError(t, err)
				require.True(t, applied)
				require.ElementsMatch(t, []model.GlobalStatsRef{{Key: keys[0], Version: 1}, {Key: keys[1], Version: 1}}, refs)
				require.Len(t, kv.attempts, 2)
				require.Len(t, kv.attempts[0], 7, "segment and two fields with owner, coverage and version")
			} else {
				require.Error(t, err)
				require.False(t, applied)
				require.Empty(t, refs)
				for _, key := range keys {
					require.Zero(t, m.globalStatsSnapshotForTest(key).Version)
				}
			}
			kv.limit = 128
			recovered := newGlobalStatsTestMeta(t, context.Background(), kv, 200)
			infos := make([]*model.GlobalStatsInfo, len(keys))
			for i, key := range keys {
				infos[i] = recovered.globalStatsSnapshotForTest(key)
			}
			if fault == "lost_response" {
				require.Len(t, infos, 2)
				replay, applied, err := recovered.updateSegmentsInfoWithStats(context.Background(), update, nil, UpdateStatusOperator(101, commonpb.SegmentState_Flushed))
				require.NoError(t, err)
				require.True(t, applied)
				require.ElementsMatch(t, refs, replay)
				require.Equal(t, commonpb.SegmentState_Flushed, recovered.Segments.GetSegment(101).GetState())
			} else {
				for _, info := range infos {
					require.Zero(t, info.Version)
				}
				require.Equal(t, commonpb.SegmentState_Growing, recovered.Segments.GetSegment(101).GetState())
			}
		})
	}
}

func TestGlobalStatsPartitionsShareFieldVersion(t *testing.T) {
	ctx := context.Background()
	kv := newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, kv)
	for i, partition := range []int64{20, 30} {
		id := int64(101 + i)
		require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
			ID: id, CollectionID: 10, PartitionID: partition, InsertChannel: globalStatsTestKey.VChannel,
			State: commonpb.SegmentState_Growing, Level: datapb.SegmentLevel_L1,
		})))
		update := globalStatsFlush(id)
		update.Deltas[0].PartitionID = partition
		_, _, err := m.updateSegmentsInfoWithStats(ctx, update, nil, UpdateStatusOperator(id, commonpb.SegmentState_Flushed))
		require.NoError(t, err)
	}
	current := m.globalStatsSnapshotForTest(globalStatsTestKey)
	require.EqualValues(t, 2, current.Version)
	require.Len(t, current.Partitions, 2)
	require.Equal(t, []int64{int64(1010)}, current.Partitions[0].DiffFiles())
	update := &model.GlobalStatsUpdate{
		CollectionID: globalStatsTestKey.CollectionID, VChannel: globalStatsTestKey.VChannel, Kind: model.GlobalStatsCompaction, OperationID: 900, InputSegmentIDs: []int64{101, 102},
		Deltas: []model.GlobalStatsDelta{
			{FieldID: globalStatsTestKey.FieldID, Format: model.GlobalStatsFormatMap, PartitionID: 30, FileIDs: []int64{int64(2301663824)}},
			{FieldID: globalStatsTestKey.FieldID, Format: model.GlobalStatsFormatMap, PartitionID: 20, FileIDs: []int64{int64(2419435921)}},
		},
	}
	var actions []metastore.UpdateAction
	for _, id := range update.InputSegmentIDs {
		segment := m.Segments.GetSegment(id).Clone()
		segment.State = commonpb.SegmentState_Dropped
		actions = append(actions, metastore.UpdateSegment(segment.SegmentInfo))
	}
	require.NoError(t, m.commitWithGlobalStatsLocked(m.Ctx, update, nil, actions))
	require.EqualValues(t, 3, m.globalStatsSnapshotForTest(globalStatsTestKey).Version)
	current = m.globalStatsSnapshotForTest(globalStatsTestKey)
	require.Equal(t, []int64{int64(1010), int64(2419435921)}, current.Partitions[0].DiffFiles())
	require.Equal(t, []int64{int64(1020), int64(2301663824)}, current.Partitions[1].DiffFiles())
}

func TestGlobalStatsCatalogRejectsInvalidActions(t *testing.T) {
	owner := metastore.GlobalStatsOwner{Key: globalStatsTestKey, Type: model.GlobalStatsSegment, OwnerID: 1}
	for i, invalid := range []metastore.UpdateAction{
		metastore.SaveGlobalStatsInfo(&model.GlobalStatsInfo{Key: globalStatsTestKey}),
		metastore.SaveGlobalStatsInfo(&model.GlobalStatsInfo{Key: globalStatsTestKey, Format: "map", Partitions: []model.GlobalStatsPartition{{PartitionID: 20, Main: -1}}}),
		metastore.SaveGlobalStatsDiff(owner, nil, 0),
		metastore.SaveGlobalStatsDiff(owner, map[int64][]int64{20: {0}}, 0),
		metastore.SaveGlobalStatsDiff(metastore.GlobalStatsOwner{Key: globalStatsTestKey, Type: model.GlobalStatsUpdateKind(100), OwnerID: 1}, map[int64][]int64{20: {10}}, 0),
		metastore.SaveGlobalStatsMerged(globalStatsTestKey, 0),
		metastore.SaveGlobalStatsDroppedPartitions(globalStatsTestKey, []int64{20, 20}),
		metastore.SaveGlobalStatsVersion(model.GlobalStatsRef{Key: globalStatsTestKey}),
	} {
		t.Run(fmt.Sprintf("%d_%T", i, invalid.Entry), func(t *testing.T) {
			ctx := t.Context()
			kv := newGlobalStatsTestKV()
			m := newGlobalStatsTestMeta(t, ctx, kv)
			kv.attempts = nil
			err := m.Catalog.Update(ctx, metastore.SaveGlobalStatsDiff(owner, map[int64][]int64{20: {10}}, 0), invalid)
			require.Error(t, err)
			require.Empty(t, kv.attempts, "all action validation must finish before any write")
		})
	}
}

func TestGlobalStatsInstancesShareFieldDiffs(t *testing.T) {
	ctx := t.Context()
	kv := newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, kv)
	secondKey, otherType, peerKey := globalStatsTestKey, globalStatsTestKey, globalStatsTestKey
	// The latest reset replaces the pending generation. Only the serving and newest share a diff.
	secondKey.GlobalID, otherType.GlobalID = 3, 2
	peerKey.VChannel = "peer"
	for _, key := range []model.GlobalStatsKey{globalStatsTestKey, secondKey, otherType, peerKey} {
		info := &model.GlobalStatsInfo{Key: key, Version: key.GlobalID, Format: "map"}
		if key == otherType {
			info.Format = "other-format"
		}
		require.NoError(t, m.Catalog.Update(ctx, GlobalStatsSnapshotActions(info)...))
	}
	m = newGlobalStatsTestMeta(t, ctx, kv)
	original := m.globalStats.get(secondKey)
	seedGlobalStatsSegment(t, m, 101)
	update := globalStatsFlush(101)
	update.Deltas[0].FileIDs = []int64{1010, 1011}
	commit := func() error {
		return m.UpdateSegmentsInfo(ctx, UpdateStatusOperator(101, commonpb.SegmentState_Flushed), mustFlushGlobalOp(t, update))
	}
	require.NoError(t, commit())
	require.Empty(t, original.Partitions)
	m = newGlobalStatsTestMeta(t, ctx, kv)
	require.NoError(t, commit())
	for _, k := range []model.GlobalStatsKey{globalStatsTestKey, secondKey} {
		info := m.globalStats.get(k)
		require.Equal(t, k.GlobalID+1, info.Version)
		require.Len(t, info.Partitions[0].Diffs[model.GlobalStatsSegment], 1)
		require.Equal(t, update.Deltas[0].FileIDs, info.Partitions[0].Diffs[update.Kind][update.OperationID].FileIDs)
	}
	for _, k := range []model.GlobalStatsKey{otherType, peerKey} {
		info := m.globalStats.get(k)
		require.Equal(t, k.GlobalID, info.Version)
		require.Empty(t, info.Partitions)
	}
	first := m.globalStats.get(globalStatsTestKey)
	_, changed, err := m.ApplyGlobalStatsCompaction(ctx, &model.GlobalStatsCompactionUpdate{
		Key: first.Key, OperationID: 900, OutputMain: 2000,
		Partitions: []model.GlobalStatsCompactionPartition{{
			PartitionID: 20, InputDiffs: slices.Collect(first.Partitions[0].Diffs.Resources()), OutputMain: 2001,
		}},
	})
	require.NoError(t, err)
	require.True(t, changed)
	m = newGlobalStatsTestMeta(t, ctx, kv)
	require.Empty(t, m.globalStats.get(first.Key).Partitions[0].Diffs)
	require.Equal(t, []int64{1010, 1011}, m.globalStats.get(secondKey).Partitions[0].DiffFiles())
}

func TestGlobalStatsAllocateFromRetainedChannelFieldInstances(t *testing.T) {
	ctx := t.Context()
	kv := newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, kv)
	key := globalStatsTestKey
	peerKey := key
	peerKey.VChannel, peerKey.GlobalID = "peer", math.MaxInt64
	peer := &model.GlobalStatsInfo{Key: peerKey, Format: "map", Version: 2}
	require.NoError(t, m.Catalog.Update(ctx, GlobalStatsSnapshotActions(peer)...))
	m = newGlobalStatsTestMeta(t, ctx, kv)
	seedGlobalStatsSegment(t, m, 101)
	_, _, err := flushGlobalStats(ctx, m, 101)
	require.NoError(t, err)
	require.Equal(t, peer, m.globalStats.get(peerKey))
	require.Equal(t, model.GlobalStatsFormatMap, m.globalStats.get(key).Format)
	next, err := m.globalStats.newInstance(key, "map")
	require.NoError(t, err)
	require.EqualValues(t, 2, next.Key.GlobalID)
	m.globalStats.put(next)
	third, err := m.globalStats.newInstance(key, "map")
	require.NoError(t, err)
	require.EqualValues(t, 3, third.Key.GlobalID)
	_, err = m.globalStats.newInstance(peerKey, "map")
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}

func TestGlobalStatsDiffRequiresRegisteredFieldAndFormat(t *testing.T) {
	for _, attribute := range []string{"field", "format"} {
		t.Run(attribute, func(t *testing.T) {
			ctx := t.Context()
			kv := newGlobalStatsTestKV()
			m := newGlobalStatsTestMeta(t, ctx, kv)
			seedGlobalStatsSegment(t, m, 102)
			update := globalStatsFlush(102)
			if attribute == "format" {
				update.Deltas[0].Format = "replacement"
			} else {
				update.Deltas[0].FieldID = 999
			}
			kv.attempts = nil
			_, applied, err := m.updateSegmentsInfoWithStats(ctx, update, nil, UpdateStatusOperator(102, commonpb.SegmentState_Flushed))
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
			require.False(t, applied)
			require.Empty(t, kv.attempts)
			require.Len(t, m.globalStats.fields(update.CollectionID), 1)
			require.Zero(t, m.globalStatsSnapshotForTest(globalStatsTestKey).Version)
			require.Equal(t, commonpb.SegmentState_Growing, m.Segments.GetSegment(102).GetState())
		})
	}
}

func TestGlobalStatsViewSnapshotSurvivesHeadAdvanceAndRecovery(t *testing.T) {
	ctx := t.Context()
	kv := newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, kv)
	publish := func(id, version int64) *viewpb.DataViewOfCollection {
		seedGlobalStatsSegment(t, m, id)
		view := &viewpb.DataViewOfCollection{CollectionId: 10, DataVersion: &viewpb.DataVersion{StreamingVersion: version}, Shards: []*viewpb.DataViewOfShard{{Vchannel: globalStatsTestKey.VChannel}}}
		_, applied, err := m.updateSegmentsInfoWithStats(ctx, globalStatsFlush(id), view, UpdateStatusOperator(id, commonpb.SegmentState_Flushed))
		require.NoError(t, err)
		require.True(t, applied)
		return view
	}
	first := publish(101, 1)
	latest := publish(102, 2)
	// A plain replay may pass the already published View back after the Global head advances.
	_, err := m.UpdateSegmentsInfoAndDataView(ctx, first)
	require.NoError(t, err)
	require.EqualValues(t, 1, first.GlobalStatsLoadInfo[0].Ref.Field.Version)
	recovered := newGlobalStatsTestMeta(t, ctx, kv)
	heads, err := metastore.ListGlobalStats(ctx, recovered.Catalog)
	require.NoError(t, err)
	require.Len(t, heads, 1)
	require.EqualValues(t, 2, heads[0].Version)
	require.Equal(t, []int64{1010, 1020}, heads[0].Partitions[0].DiffFiles())
	views, err := metastore.ListDataViews(ctx, recovered.Catalog)
	require.NoError(t, err)
	require.Len(t, views, 2)
	for _, view := range views {
		require.Len(t, view.GlobalStatsLoadInfo, 1)
		if view.DataVersion.StreamingVersion == 1 {
			require.True(t, proto.Equal(first, view))
			require.EqualValues(t, 1, view.GlobalStatsLoadInfo[0].Ref.Field.Version)
			require.Equal(t, []int64{1010}, view.GlobalStatsLoadInfo[0].Partitions[0].Diffs[0].FileIds)
		} else {
			require.True(t, proto.Equal(latest, view))
		}
	}
	keys, _, err := kv.LoadWithPrefix(ctx, "datacoord-meta/global-stats/resource/")
	require.NoError(t, err)
	require.Empty(t, keys, "historical descriptors belong to Views, not a Global catalog")

	seedGlobalStatsSegment(t, recovered, 103)
	kv.reject = rpctypes.ErrRequestTooLarge
	err = recovered.UpdateSegmentsInfo(ctx, UpdateStatusOperator(103, commonpb.SegmentState_Flushed),
		mustFlushGlobalOp(t, globalStatsFlush(103)))
	require.Error(t, err)
	after, err := metastore.ListGlobalStats(ctx, recovered.Catalog)
	require.NoError(t, err)
	require.Equal(t, heads, after, "failed publication must leave the head unchanged")
	require.Equal(t, []int64{1010}, first.GlobalStatsLoadInfo[0].Partitions[0].Diffs[0].FileIds)
}

func TestGlobalStatsViewLoadSnapshotsUseFileIDs(t *testing.T) {
	m := &Meta{globalStats: newGlobalStatsMeta()}
	view := &viewpb.DataViewOfCollection{CollectionId: 10, DataVersion: &viewpb.DataVersion{StreamingVersion: 1}}
	loadBytes := 0
	for shard := 0; shard < 4; shard++ {
		channel := fmt.Sprintf("collection-10_v%d", shard)
		data := &viewpb.DataViewOfShard{Vchannel: channel}
		for partition := int64(1); partition <= 1024; partition++ {
			data.Partitions = append(data.Partitions, &viewpb.DataViewOfPartition{PartitionId: partition, SegmentIds: []int64{partition}})
		}
		view.Shards = append(view.Shards, data)
		for field := int64(100); field < 102; field++ {
			key := model.GlobalStatsKey{CollectionID: 10, VChannel: channel, FieldID: field, GlobalID: 1}
			info := &model.GlobalStatsInfo{Key: key, Version: 1, Format: "map"}
			for partition := int64(1); partition <= 1024; partition++ {
				mainID := int64(1<<60) + partition*2
				diffID := mainID + 1
				info.Partitions = append(info.Partitions, model.GlobalStatsPartition{PartitionID: partition, Main: mainID, Diffs: model.GlobalStatsDiffs{model.GlobalStatsSegment: {diffID: {FileIDs: []int64{diffID}}}}})
			}
			loadBytes += proto.Size(info.IntoProto())
			m.globalStats.put(info)
		}
	}
	dataview.BindGlobalStats(view, m.globalStatsSnapshotLocked(10, func() []*SegmentInfo { return nil }, nil, nil))
	require.Less(t, loadBytes, 1<<20, "file IDs avoid duplicating storage prefixes")
	require.Len(t, view.GlobalStatsLoadInfo, 8)
	require.Greater(t, proto.Size(view), loadBytes, "DataView owns the complete load snapshots")
	for _, shard := range view.Shards {
		require.Len(t, shard.GlobalStats, 2)
		query := &viewpb.QueryViewMeta{CollectionId: view.CollectionId, Vchannel: shard.Vchannel, GlobalStats: shard.GlobalStats}
		require.Less(t, proto.Size(query), 1024, "QueryView only carries resource identities")
	}
}

func TestGlobalStatsChunkedPublicationRecovery(t *testing.T) {
	const globalPrefix = datacoord.MetaPrefix + "/global-stats/"
	for _, withView := range []bool{false, true} {
		t.Run(fmt.Sprintf("dataview=%t", withView), func(t *testing.T) {
			store := newGlobalStatsTestKV()
			m := newGlobalStatsTestMeta(t, t.Context(), store)
			seedGlobalStatsSegment(t, m, 1)
			var logs []*datapb.FieldBinlog
			for field := int64(100); field < 120; field++ {
				logs = append(logs, &datapb.FieldBinlog{FieldID: field, Binlogs: []*datapb.Binlog{{LogID: field, EntriesNum: 1}}})
			}
			ops := []UpdateOperator{
				UpdateBinlogsFromSaveBinlogPathsOperator(1, logs, nil, nil, nil),
				UpdateStatusOperator(1, commonpb.SegmentState_Flushed),
			}
			var view *viewpb.DataViewOfCollection
			stopAfter := []string{globalPrefix}
			if withView {
				view = &viewpb.DataViewOfCollection{
					CollectionId: 10, DataVersion: &viewpb.DataVersion{StreamingVersion: 1},
					Shards: []*viewpb.DataViewOfShard{{
						Vchannel:   globalStatsTestKey.VChannel,
						Partitions: []*viewpb.DataViewOfPartition{{PartitionId: 20, SegmentIds: []int64{1}}},
					}},
				}
				ops = append(ops, SetSealedAtDataVersion(1, view.DataVersion))
				stopAfter = []string{"datacoord-meta/binlog/", metastore.DataViewType.Root() + "/"}
			}
			ops = append(ops, mustFlushGlobalOp(t, globalStatsFlush(1)))
			publish := func(ctx context.Context) error {
				if view == nil {
					return m.UpdateSegmentsInfo(ctx, ops...)
				}
				_, err := m.UpdateSegmentsInfoAndDataView(ctx, view, ops...)
				return err
			}
			store.limit = 6 // First publication includes the baseline, three other Global columns, segment and view.
			for _, prefix := range stopAfter {
				ctx, cancel := context.WithCancel(t.Context())
				store.afterWrite = func(values map[string]string) error {
					for key := range values {
						if strings.HasPrefix(key, prefix) {
							cancel()
							return ctx.Err()
						}
					}
					return nil
				}
				err := publish(ctx)
				cancel()
				require.ErrorIs(t, err, context.Canceled)
				store.afterWrite = nil
				m = newGlobalStatsTestMeta(t, t.Context(), store)
				info := m.globalStats.get(globalStatsTestKey)
				if prefix == "datacoord-meta/binlog/" {
					require.Zero(t, info.Version)
					require.Empty(t, info.Partitions)
				} else {
					require.EqualValues(t, 1, info.Version)
					require.Equal(t, []int64{10}, info.Partitions[0].DiffFiles())
				}
				segment := m.Segments.GetSegment(1)
				views, err := metastore.ListDataViews(t.Context(), m.Catalog)
				require.NoError(t, err)
				if prefix == metastore.DataViewType.Root()+"/" {
					require.Len(t, views, 1)
					require.True(t, proto.Equal(view, views[0]))
					require.True(t, proto.Equal(view.DataVersion, segment.GetSealedAtDataVersion()))
					require.Equal(t, commonpb.SegmentState_Flushed, segment.GetState())
					require.Len(t, segment.GetBinlogs(), len(logs))
				} else {
					require.Empty(t, views)
					require.Equal(t, commonpb.SegmentState_Growing, segment.GetState())
				}
			}
			require.NoError(t, publish(t.Context()))
			require.EqualValues(t, 1, m.globalStats.get(globalStatsTestKey).Version)
			require.Equal(t, commonpb.SegmentState_Flushed, m.Segments.GetSegment(1).GetState())
			require.Len(t, m.Segments.GetSegment(1).GetBinlogs(), len(logs))
		})
	}
}

func TestGlobalStatsAmbiguousCommitRetriesPastRejection(t *testing.T) {
	ctx := context.Background()
	store := newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, store)
	seedGlobalStatsSegment(t, m, 1)
	store.failAfter = 1
	store.onFailure = func() { store.reject = rpctypes.ErrTooManyOps; store.rejectRemaining = 1 }
	store.attempts = nil
	_, applied, err := flushGlobalStats(ctx, m, 1)
	require.NoError(t, err)
	require.True(t, applied)
	require.Len(t, store.attempts, 3)
	require.Equal(t, store.attempts[0], store.attempts[2])
	require.EqualValues(t, 1, m.globalStatsSnapshotForTest(globalStatsTestKey).Version)
}

func TestUpdateSegmentsInfoOptionalGlobal(t *testing.T) {
	for _, entry := range []string{"segment", "without-notify", "dataview", "nil-dataview"} {
		for _, withGlobal := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/global=%t", entry, withGlobal), func(t *testing.T) {
				ctx := context.Background()
				kv := newGlobalStatsTestKV()
				m := newGlobalStatsTestMeta(t, ctx, kv)
				seedGlobalStatsSegment(t, m, 101)
				var update *model.GlobalStatsUpdate
				if withGlobal {
					update = globalStatsFlush(101)
				} else {
					m.globalStats = nil // Non-BM25 updates must not require Global initialization.
				}
				operator := UpdateStatusOperator(101, commonpb.SegmentState_Flushed)
				ops := []UpdateOperator{operator}
				if update != nil {
					ops = append(ops, mustFlushGlobalOp(t, update))
				}
				var err error
				switch entry {
				case "segment":
					err = m.UpdateSegmentsInfo(ctx, ops...)
				case "without-notify":
					var changes []*SegmentInfo
					changes, err = m.UpdateSegmentsInfoWithoutNotify(ctx, ops...)
					require.Len(t, changes, 1)
				case "dataview", "nil-dataview":
					var view *viewpb.DataViewOfCollection
					if entry == "dataview" {
						view = &viewpb.DataViewOfCollection{CollectionId: 10, DataVersion: &viewpb.DataVersion{StreamingVersion: 1}}
					}
					var applied bool
					applied, err = m.UpdateSegmentsInfoAndDataView(ctx, view, ops...)
					require.True(t, applied)
				}
				require.NoError(t, err)
				require.Equal(t, commonpb.SegmentState_Flushed, m.Segments.GetSegment(101).GetState())
				recovered := newGlobalStatsTestMeta(t, ctx, kv)
				require.Equal(t, commonpb.SegmentState_Flushed, recovered.Segments.GetSegment(101).GetState())
				if withGlobal {
					require.EqualValues(t, 1, recovered.globalStatsSnapshotForTest(globalStatsTestKey).Version)
					require.NoError(t, m.UpdateSegmentsInfo(ctx, UpdateImportedRows(101, 999), mustFlushGlobalOp(t, update)))
					require.EqualValues(t, 999, m.Segments.GetSegment(101).GetNumOfRows())
					require.EqualValues(t, 1, m.globalStatsSnapshotForTest(globalStatsTestKey).Version)
				} else {
					require.Zero(t, recovered.globalStatsSnapshotForTest(globalStatsTestKey).Version)
				}
			})
		}
	}
}

func TestGlobalStatsOperatorValidation(t *testing.T) {
	compaction := globalStatsFlush(101)
	compaction.Kind = model.GlobalStatsCompaction
	compaction.InputSegmentIDs = []int64{101}
	compaction.OutputSegmentIDs = nil
	for _, update := range []*model.GlobalStatsUpdate{nil, compaction} {
		op, err := UpdateFlushGlobalStatsOperator(update)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
		require.Nil(t, op)
	}
}

func TestGlobalStatsOperatorOrder(t *testing.T) {
	for position := 0; position <= 2; position++ {
		t.Run(fmt.Sprintf("position=%d", position), func(t *testing.T) {
			ctx := context.Background()
			kv := newGlobalStatsTestKV()
			m := newGlobalStatsTestMeta(t, ctx, kv)
			seedGlobalStatsSegment(t, m, 101)
			update := globalStatsFlush(101)
			publish := func(rows int64) (bool, error) {
				ops := []UpdateOperator{UpdateStatusOperator(101, commonpb.SegmentState_Flushed), UpdateImportedRows(101, rows)}
				ops = slices.Insert(ops, position, mustFlushGlobalOp(t, update))
				return m.UpdateSegmentsInfoAndDataView(ctx, nil, ops...)
			}
			applied, err := publish(123)
			require.NoError(t, err)
			require.True(t, applied)
			seedGlobalStatsSegment(t, m, 102)
			_, _, err = flushGlobalStats(ctx, m, 102)
			require.NoError(t, err)
			before := m.globalStats.get(globalStatsTestKey)
			kv.attempts = nil
			applied, err = publish(123)
			require.NoError(t, err)
			require.True(t, applied)
			require.Len(t, kv.attempts, 1)
			require.Same(t, before, m.globalStats.get(globalStatsTestKey))
			kv.attempts = nil
			// Preparation errors reject the entire pack regardless of operator order.
			ops := []UpdateOperator{SetSealedAtDataVersion(101, &viewpb.DataVersion{StreamingVersion: 1}), UpdateImportedRows(101, 999)}
			ops = slices.Insert(ops, position, mustFlushGlobalOp(t, update))
			applied, err = m.UpdateSegmentsInfoAndDataView(ctx, nil, ops...)
			require.Error(t, err)
			require.False(t, applied)
			require.Empty(t, kv.attempts)
			require.Nil(t, m.Segments.GetSegment(101).GetSealedAtDataVersion())
			require.EqualValues(t, 123, m.Segments.GetSegment(101).GetNumOfRows())
			recovered := newGlobalStatsTestMeta(t, ctx, kv)
			require.EqualValues(t, 123, recovered.Segments.GetSegment(101).GetNumOfRows())
			require.EqualValues(t, 2, recovered.globalStats.get(globalStatsTestKey).Version)
			require.Equal(t, []int64{1010, 1020}, recovered.globalStats.get(globalStatsTestKey).Partitions[0].DiffFiles())
		})
	}
}

func TestGlobalStatsAllowsOtherSegmentDeleteLogs(t *testing.T) {
	ctx := context.Background()
	kv := newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, kv)
	seedGlobalStatsSegment(t, m, 101)
	seedGlobalStatsSegment(t, m, 102)
	_, _, err := flushGlobalStats(ctx, m, 102)
	require.NoError(t, err)
	deltalogs := []*datapb.FieldBinlog{{
		FieldID: 0,
		Binlogs: []*datapb.Binlog{{LogID: 500, EntriesNum: 1}},
	}}
	_, applied, err := m.updateSegmentsInfoWithStats(ctx, globalStatsFlush(101), nil,
		UpdateStatusOperator(101, commonpb.SegmentState_Flushed),
		AddL0DeltalogsOperator(102, deltalogs))
	require.NoError(t, err)
	require.True(t, applied)
	recovered := newGlobalStatsTestMeta(t, ctx, kv)
	require.Equal(t, commonpb.SegmentState_Flushed, recovered.Segments.GetSegment(101).GetState())
	logs := recovered.Segments.GetSegment(102).GetDeltalogs()
	require.Len(t, logs, 1)
	require.Len(t, logs[0].GetBinlogs(), 1)
	require.EqualValues(t, 500, logs[0].GetBinlogs()[0].GetLogID())
	info := recovered.globalStatsSnapshotForTest(globalStatsTestKey)
	require.EqualValues(t, 2, info.Version)
	require.ElementsMatch(t, []int64{1020, 1010}, info.Partitions[0].DiffFiles())
}

func TestGlobalStatsUpdatePackRejectedTogether(t *testing.T) {
	for _, globalFirst := range []bool{false, true} {
		for _, rejection := range []string{"operator", "global"} {
			t.Run(fmt.Sprintf("globalFirst=%t/%s", globalFirst, rejection), func(t *testing.T) {
				ctx := context.Background()
				kv := newGlobalStatsTestKV()
				m := newGlobalStatsTestMeta(t, ctx, kv)
				seedGlobalStatsSegment(t, m, 101)
				update := globalStatsFlush(101)
				ops := []UpdateOperator{UpdateStatusOperator(101, commonpb.SegmentState_Flushed), UpdateImportedRows(101, 123)}
				if rejection == "operator" {
					ops = append(ops, func(pack *UpdateSegmentPack) bool {
						return pack.Fail(merr.WrapErrServiceInternalMsg("rejected segment update"))
					})
				} else {
					update.Deltas[0].PartitionID = 21
				}
				if globalFirst {
					ops = append([]UpdateOperator{mustFlushGlobalOp(t, update)}, ops...)
				} else {
					ops = append(ops, mustFlushGlobalOp(t, update))
				}
				kv.attempts = nil
				view := &viewpb.DataViewOfCollection{CollectionId: 10, DataVersion: &viewpb.DataVersion{StreamingVersion: 1}}
				applied, err := m.UpdateSegmentsInfoAndDataView(ctx, view, ops...)
				require.Error(t, err)
				require.False(t, applied)
				require.Empty(t, kv.attempts)
				require.Empty(t, view.GlobalStatsLoadInfo)
				require.Equal(t, commonpb.SegmentState_Growing, m.Segments.GetSegment(101).GetState())
				require.Zero(t, m.Segments.GetSegment(101).GetNumOfRows())
				require.Zero(t, m.globalStatsSnapshotForTest(globalStatsTestKey).Version)
				recovered := newGlobalStatsTestMeta(t, ctx, kv)
				require.Equal(t, commonpb.SegmentState_Growing, recovered.Segments.GetSegment(101).GetState())
				require.Zero(t, recovered.globalStatsSnapshotForTest(globalStatsTestKey).Version)
			})
		}
	}
}

func TestGlobalStatsUsesEntryPointRetryPolicy(t *testing.T) {
	for _, withGlobal := range []bool{false, true} {
		for _, withView := range []bool{false, true} {
			for _, fault := range []string{"transient", "limit", "cancel"} {
				t.Run(fmt.Sprintf("global=%t/view=%t/%s", withGlobal, withView, fault), func(t *testing.T) {
					kv := newGlobalStatsTestKV()
					m := newGlobalStatsTestMeta(t, t.Context(), kv)
					seedGlobalStatsSegment(t, m, 101)
					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()
					failure := merr.WrapErrServiceUnavailableMsg("injected lost response")
					if fault == "limit" {
						failure = rpctypes.ErrTooManyOps
					}
					writes := 0
					kv.afterWrite = func(map[string]string) error {
						writes++
						if writes == 1 {
							if fault == "cancel" {
								cancel()
							}
							return failure
						}
						return nil
					}
					ops := []UpdateOperator{UpdateStatusOperator(101, commonpb.SegmentState_Flushed)}
					if withGlobal {
						ops = append(ops, mustFlushGlobalOp(t, globalStatsFlush(101)))
					}
					var err error
					if withView {
						_, err = m.UpdateSegmentsInfoAndDataView(ctx, nil, ops...)
					} else {
						err = m.UpdateSegmentsInfo(ctx, ops...)
					}
					if withView && fault != "cancel" {
						require.NoError(t, err)
						require.Equal(t, 2, writes)
						require.Equal(t, commonpb.SegmentState_Flushed, m.Segments.GetSegment(101).GetState())
					} else {
						require.ErrorIs(t, err, failure)
						require.Equal(t, 1, writes)
						require.Equal(t, commonpb.SegmentState_Growing, m.Segments.GetSegment(101).GetState())
						require.Zero(t, m.globalStatsSnapshotForTest(globalStatsTestKey).Version)
					}
				})
			}
		}
	}
}

func TestGlobalStatsOwnerKVsSurviveLostAckAndOtherProducer(t *testing.T) {
	ctx := t.Context()
	kv := newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, kv)
	for _, id := range []int64{1, 2, 3} {
		seedGlobalStatsSegment(t, m, id)
	}
	// The first producer commits, but only its durable metadata advances.
	kv.failAfter = 1
	err := m.UpdateSegmentsInfo(ctx, UpdateStatusOperator(1, commonpb.SegmentState_Flushed), mustFlushGlobalOp(t, globalStatsFlush(1)))
	require.Error(t, err)
	require.Zero(t, m.globalStatsSnapshotForTest(globalStatsTestKey).Version)
	_, _, err = flushGlobalStats(ctx, m, 2)
	require.NoError(t, err)
	require.Equal(t, []int64{20}, m.globalStats.get(globalStatsTestKey).Partitions[0].DiffFiles())
	recovered := newGlobalStatsTestMeta(t, ctx, kv)
	require.Equal(t, []int64{10, 20}, recovered.globalStats.get(globalStatsTestKey).Partitions[0].DiffFiles(), "another producer cannot overwrite owner 1")
	// Retry in the original process also repairs its memory with the same KV.
	require.NoError(t, m.UpdateSegmentsInfo(ctx, UpdateStatusOperator(1, commonpb.SegmentState_Flushed), mustFlushGlobalOp(t, globalStatsFlush(1))))
	require.ElementsMatch(t, []int64{10, 20}, m.globalStats.get(globalStatsTestKey).Partitions[0].DiffFiles())
	_, _, err = flushGlobalStats(ctx, recovered, 3)
	require.NoError(t, err)
	reloaded := newGlobalStatsTestMeta(t, ctx, kv)
	require.Equal(t, []int64{10, 20, 30}, reloaded.globalStats.get(globalStatsTestKey).Partitions[0].DiffFiles())
}

func TestGlobalStatsNewPartitionNeedsNoBaseUpdate(t *testing.T) {
	ctx := t.Context()
	kv := newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, kv)
	m.MetaStore.PutCollection(&CollectionInfo{ID: 10, Partitions: []int64{20}})
	seedGlobalStatsSegment(t, m, 1)
	_, _, err := flushGlobalStats(ctx, m, 1)
	require.NoError(t, err)
	keys, values, err := kv.LoadWithPrefix(ctx, "datacoord-meta/global-stats/instances/")
	require.NoError(t, err)
	var baseKey, baseValue string
	for i, key := range keys {
		if strings.HasSuffix(key, "/info") {
			baseKey, baseValue = key, values[i]
		}
	}
	require.NotEmpty(t, baseKey)
	// RootCoord adds the partition; Global has no resource to publish yet.
	m.MetaStore.PutCollection(&CollectionInfo{ID: 10, Partitions: []int64{20, 21, 30}})
	require.Len(t, m.globalStats.get(globalStatsTestKey).Partitions, 1)
	require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{ID: 2, CollectionID: 10, PartitionID: 30, InsertChannel: globalStatsTestKey.VChannel, State: commonpb.SegmentState_Growing})))
	update := globalStatsFlush(2)
	update.Deltas[0].PartitionID = 30
	_, _, err = m.updateSegmentsInfoWithStats(ctx, update, nil, UpdateStatusOperator(2, commonpb.SegmentState_Flushed))
	require.NoError(t, err)
	storedBase, err := kv.Load(ctx, baseKey)
	require.NoError(t, err)
	require.Equal(t, baseValue, storedBase, "normal diff publication never rewrites the base")
	m = newGlobalStatsTestMeta(t, ctx, kv)
	info := m.globalStats.get(globalStatsTestKey)
	require.Len(t, info.Partitions, 2)
	require.Zero(t, info.Partitions[1].Main)
	require.EqualValues(t, 30, info.Partitions[1].PartitionID)
	require.Equal(t, []int64{20}, info.Partitions[1].DiffFiles())
	_, _, err = m.ApplyGlobalStatsCompaction(ctx, &model.GlobalStatsCompactionUpdate{
		Key: globalStatsTestKey, OperationID: 10, OutputMain: 100,
		Partitions: []model.GlobalStatsCompactionPartition{{PartitionID: 30, InputDiffs: []model.GlobalStatsDiff{{FileIDs: []int64{20}}}, OutputMain: 101}},
	})
	require.NoError(t, err)
	m = newGlobalStatsTestMeta(t, ctx, kv)
	require.EqualValues(t, 101, m.globalStats.get(globalStatsTestKey).Partitions[1].Main)
	require.Empty(t, m.globalStats.get(globalStatsTestKey).Partitions[1].Diffs)
	require.Equal(t, []int64{10}, m.globalStats.get(globalStatsTestKey).Partitions[0].DiffFiles())
}
