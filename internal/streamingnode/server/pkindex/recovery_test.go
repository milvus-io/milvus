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

package pkindex

import (
	"context"
	"encoding/binary"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	pkroot "github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/codec"
	"github.com/milvus-io/milvus/internal/pkindex/dedup"
	"github.com/milvus-io/milvus/internal/pkindex/sst"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// testMeta returns the vchannel meta of a collection with one primary key
// field of type pk. When autoID is false, it includes an enabled PKIndexOfVChannel.
func testMeta(vchannel string, collectionID int64, pk schemapb.DataType, autoID bool) *streamingpb.VChannelMeta {
	var pkIdx *streamingpb.PKIndexOfVChannel
	if !autoID {
		pkIdx = &streamingpb.PKIndexOfVChannel{
			IndexId:            testIndexID,
			FieldId:            100,
			CheckpointTimeTick: 1,
		}
	}
	return &streamingpb.VChannelMeta{
		Vchannel: vchannel,
		State:    streamingpb.VChannelState_VCHANNEL_STATE_NORMAL,
		CollectionInfo: &streamingpb.CollectionInfoOfVChannel{
			CollectionId: collectionID,
			PkIndex:      pkIdx,
			Schemas: []*streamingpb.CollectionSchemaOfVChannel{{Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: pk, AutoID: autoID},
			}}}},
		},
	}
}

func TestRecoverOpensLooksUpAndMarksReadiness(t *testing.T) {
	ctx := context.Background()
	env := NewFakeEnv(t, t.TempDir())
	env.Committer.SetManifest("v1", &FakeManifest{View: ManifestView{Version: 2, CheckpointTimeTick: 100, SSTBasePath: "root/1/v1"}})
	rec, err := Recover(ctx, env.Manager, RecoveryParam{
		PChannelConfig: PChannelConfig{PChannel: types.PChannelInfo{Name: "p", Term: 3}, Seed: 80},
		Metas: map[string]*streamingpb.VChannelMeta{
			"v1": testMeta("v1", 1, schemapb.DataType_Int64, false),
			"v2": testMeta("v2", 2, schemapb.DataType_VarChar, false),
			"v3": testMeta("v3", 3, schemapb.DataType_Int64, true), // autoID: no index
		},
		Sched: env.Manager.cfg.Sched,
	})
	require.NoError(t, err)
	t.Cleanup(func() { rec.Close(ctx) })

	m := env.Manager.GetForTest("p")
	require.NotNil(t, m)
	v1 := m.get("v1")
	require.NotNil(t, v1)
	assert.Equal(t, uint64(100), v1.LastCommittedTimeTick())
	assert.False(t, v1.Ready(), "waits for the install")
	v2 := m.get("v2")
	require.NotNil(t, v2)
	assert.True(t, v2.Ready(), "no manifest: ready at once")
	assert.Nil(t, m.get("v3"))
	assert.Equal(t, uint64(80), m.LastAcked(), "nothing dirty: the watermark seed")
	assert.Equal(t, uint64(80), rec.LastAcked())
}

func TestRecoverFailsOnAFencedLookupAndLeavesNothingOpen(t *testing.T) {
	ctx := context.Background()
	env := NewFakeEnv(t, t.TempDir())
	env.Committer.SetLookupErr(ErrFenced)
	_, err := Recover(ctx, env.Manager, RecoveryParam{
		PChannelConfig: PChannelConfig{PChannel: types.PChannelInfo{Name: "p", Term: 3}},
		Metas:          map[string]*streamingpb.VChannelMeta{"v1": testMeta("v1", 1, schemapb.DataType_Int64, false)},
		Sched:          env.Manager.cfg.Sched,
	})
	require.ErrorIs(t, err, ErrFenced)
	assert.Nil(t, env.Manager.GetForTest("p"))
}

func TestRecoverSkipsDroppedVChannelsAndRejectsAnUnsupportedPrimaryKey(t *testing.T) {
	ctx := context.Background()
	env := NewFakeEnv(t, t.TempDir())
	dropped := testMeta("v2", 2, schemapb.DataType_Int64, false)
	dropped.State = streamingpb.VChannelState_VCHANNEL_STATE_DROPPED
	rec, err := Recover(ctx, env.Manager, RecoveryParam{
		PChannelConfig: PChannelConfig{PChannel: types.PChannelInfo{Name: "p", Term: 3}},
		Metas: map[string]*streamingpb.VChannelMeta{
			"v1": testMeta("v1", 1, schemapb.DataType_Int64, false),
			"v2": dropped,
		},
		Sched: env.Manager.cfg.Sched,
	})
	require.NoError(t, err)
	m := env.Manager.GetForTest("p")
	require.NotNil(t, m)
	assert.NotNil(t, m.get("v1"))
	assert.Nil(t, m.get("v2"), "a dropped vchannel gets no index")
	rec.Close(ctx)
	require.Nil(t, env.Manager.GetForTest("p"))

	_, err = Recover(ctx, env.Manager, RecoveryParam{
		PChannelConfig: PChannelConfig{PChannel: types.PChannelInfo{Name: "p", Term: 4}},
		Metas: map[string]*streamingpb.VChannelMeta{
			"v1": testMeta("v1", 1, schemapb.DataType_Int64, false),
			"v4": testMeta("v4", 4, schemapb.DataType_Float, false),
		},
		Sched: env.Manager.cfg.Sched,
	})
	require.Error(t, err)
	assert.Nil(t, env.Manager.GetForTest("p"), "an unsupported primary key leaves nothing open")
}

func TestRunStartsTheDriverAndCloseForgetsThePChannel(t *testing.T) {
	ctx := context.Background()
	env := NewFakeEnv(t, t.TempDir())
	rec, err := Recover(ctx, env.Manager, RecoveryParam{
		PChannelConfig: PChannelConfig{PChannel: types.PChannelInfo{Name: "p", Term: 3}},
		Metas:          map[string]*streamingpb.VChannelMeta{"v1": testMeta("v1", 1, schemapb.DataType_Int64, false)},
		Sched:          env.Manager.cfg.Sched,
	})
	require.NoError(t, err)
	m := env.Manager.GetForTest("p")
	require.NotNil(t, m)
	require.NoError(t, rec.Run(ctx))

	idx, created, err := m.OpenIndex(ctx, IndexSpec{VChannel: "v2", CollectionID: 2, IndexID: testIndexID, PKDataType: schemapb.DataType_Int64})
	require.NoError(t, err)
	require.True(t, created)
	assert.True(t, idx.Ready(), "after Run a new collection is ready at once")

	rec.Close(ctx)
	assert.Nil(t, env.Manager.GetForTest("p"))
	rec.Close(ctx) // a second Close does nothing
	err = rec.Run(ctx)
	require.Error(t, err, "Run after Close")
	assert.True(t, errors.Is(err, pkroot.ErrUnavailable), "got %v", err)
}

func TestRecoverFailsOnAStoppedManager(t *testing.T) {
	ctx := context.Background()
	env := NewFakeEnv(t, t.TempDir())
	env.Manager.Close()
	_, err := Recover(ctx, env.Manager, RecoveryParam{
		PChannelConfig: PChannelConfig{PChannel: types.PChannelInfo{Name: "p", Term: 3}},
		Metas:          map[string]*streamingpb.VChannelMeta{"v1": testMeta("v1", 1, schemapb.DataType_Int64, false)},
	})
	require.Error(t, err)
	assert.True(t, errors.Is(err, pkroot.ErrUnavailable), "got %v", err)
	assert.Nil(t, env.Manager.GetForTest("p"))
}

func TestRecoverRetriesATransientLookupFailure(t *testing.T) {
	ctx := context.Background()
	env := NewFakeEnv(t, t.TempDir())
	env.Committer.SetLookupFailures(2)
	rec, err := Recover(ctx, env.Manager, RecoveryParam{
		PChannelConfig: PChannelConfig{PChannel: types.PChannelInfo{Name: "p", Term: 3}},
		Metas:          map[string]*streamingpb.VChannelMeta{"v1": testMeta("v1", 1, schemapb.DataType_Int64, false)},
		Sched:          env.Manager.cfg.Sched,
	})
	require.NoError(t, err)
	t.Cleanup(func() { rec.Close(ctx) })
	assert.True(t, env.Manager.GetForTest("p").get("v1").Ready(), "the lookup went through after the retries")
}

// readCommitter is a Committer whose ReadManifest of some body keys is
// replaced. The other calls go to the embedded Committer.
type readCommitter struct {
	Committer
	reads map[string]func(ctx context.Context) (ManifestView, error) // by body key
}

func (c *readCommitter) ReadManifest(ctx context.Context, bodyKey string) (ManifestView, error) {
	if read, ok := c.reads[bodyKey]; ok {
		return read(ctx)
	}
	return c.Committer.ReadManifest(ctx, bodyKey)
}

func TestRecoverRejectsAManifestBodyWithAnotherVersion(t *testing.T) {
	ctx := context.Background()
	env := NewFakeEnv(t, t.TempDir())
	m := &FakeManifest{View: ManifestView{Version: 2, CheckpointTimeTick: 100, SSTBasePath: "root/1/v1"}}
	env.Committer.SetManifest("v1", m)
	env.Manager.cfg.Committer = &readCommitter{Committer: env.Committer, reads: map[string]func(context.Context) (ManifestView, error){
		FakeRecoveryManifest("v1", m).BodyKey: func(context.Context) (ManifestView, error) {
			view := m.View
			view.Version = 3
			return view, nil
		},
	}}
	_, err := Recover(ctx, env.Manager, RecoveryParam{
		PChannelConfig: PChannelConfig{PChannel: types.PChannelInfo{Name: "p", Term: 3}},
		Metas:          map[string]*streamingpb.VChannelMeta{"v1": testMeta("v1", 1, schemapb.DataType_Int64, false)},
		Sched:          env.Manager.cfg.Sched,
	})
	require.ErrorIs(t, err, ErrRejected)
	assert.Nil(t, env.Manager.GetForTest("p"))
}

func TestRecoverRejectsAManifestWithUnsupportedCodecVersion(t *testing.T) {
	for _, tc := range []struct {
		name         string
		codecVersion uint32
	}{
		{name: "unversioned_zero_with_17B_sst", codecVersion: 0},
		{name: "future_version", codecVersion: codec.CurrentVersion + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			env := NewFakeEnv(t, t.TempDir())
			basePath := pkroot.SSTBasePath(fakeStorageRoot, 1, testIndexID, "v1")

			// Upload a real legacy 17-byte PKEntry SST ([0x01][SegmentID 8B][PartitionID 8B])
			// to verify unversioned manifests are rejected during recovery before
			// any SST install or partition-scoped delete can hit DecodePKEntry.
			sstDir := t.TempDir()
			w, err := sst.NewWriter(sstDir, 77)
			require.NoError(t, err)
			legacy17 := make([]byte, 17)
			legacy17[0] = 0x01
			binary.BigEndian.PutUint64(legacy17[1:9], 1001)
			binary.BigEndian.PutUint64(legacy17[9:17], 10)
			require.NoError(t, w.Add(codec.EncodeInt64PK(1), legacy17))
			info, err := w.Close()
			require.NoError(t, err)
			require.NoError(t, env.Manager.cfg.Store.UploadFile(ctx, pkroot.SSTKey(basePath, int64(info.ID)), filepath.Join(sstDir, sst.FileName(info.ID))))

			m := &FakeManifest{View: ManifestView{
				Version:            2,
				CheckpointTimeTick: 100,
				SSTBasePath:        basePath,
				CodecVersion:       tc.codecVersion,
				SSTs:               []sst.Info{info},
			}}
			env.Committer.SetRawManifest("v1", m)
			_, err = Recover(ctx, env.Manager, RecoveryParam{
				PChannelConfig: PChannelConfig{PChannel: types.PChannelInfo{Name: "p", Term: 3}},
				Metas:          map[string]*streamingpb.VChannelMeta{"v1": testMeta("v1", 1, schemapb.DataType_Int64, false)},
				Sched:          env.Manager.cfg.Sched,
			})
			require.ErrorIs(t, err, ErrRejected)
			assert.Nil(t, env.Manager.GetForTest("p"))
		})
	}
}

func TestRecoverAFatalManifestReadStopsTheOtherReads(t *testing.T) {
	ctx := context.Background()
	env := NewFakeEnv(t, t.TempDir())
	m1 := &FakeManifest{View: ManifestView{Version: 2, CheckpointTimeTick: 100, SSTBasePath: "root/1/v1"}}
	m2 := &FakeManifest{View: ManifestView{Version: 1, CheckpointTimeTick: 50, SSTBasePath: "root/2/v2"}}
	env.Committer.SetManifest("v1", m1)
	env.Committer.SetManifest("v2", m2)
	env.Manager.cfg.Committer = &readCommitter{Committer: env.Committer, reads: map[string]func(context.Context) (ManifestView, error){
		// v1: the body names another version, a fatal error
		FakeRecoveryManifest("v1", m1).BodyKey: func(context.Context) (ManifestView, error) {
			view := m1.View
			view.Version = 3
			return view, nil
		},
		// v2: always a transient failure, retried until the read ctx ends
		FakeRecoveryManifest("v2", m2).BodyKey: func(context.Context) (ManifestView, error) {
			time.Sleep(time.Millisecond)
			return ManifestView{}, errors.New("injected transient failure")
		},
	}}
	start := time.Now()
	_, err := Recover(ctx, env.Manager, RecoveryParam{
		PChannelConfig: PChannelConfig{PChannel: types.PChannelInfo{Name: "p", Term: 3}},
		Metas: map[string]*streamingpb.VChannelMeta{
			"v1": testMeta("v1", 1, schemapb.DataType_Int64, false),
			"v2": testMeta("v2", 2, schemapb.DataType_Int64, false),
		},
		Sched: env.Manager.cfg.Sched,
	})
	require.ErrorIs(t, err, ErrRejected)
	assert.Less(t, time.Since(start), 5*time.Second, "the transient retry of v2 ends with the fatal error of v1")
	assert.Nil(t, env.Manager.GetForTest("p"))
}

// batchCommitter records the size of every GetRecoveryManifests batch.
type batchCommitter struct {
	Committer
	mu      sync.Mutex
	batches []int
}

func (c *batchCommitter) GetRecoveryManifests(ctx context.Context, refs []VChannelRef) ([]RecoveryManifest, error) {
	c.mu.Lock()
	c.batches = append(c.batches, len(refs))
	c.mu.Unlock()
	return c.Committer.GetRecoveryManifests(ctx, refs)
}

func TestRecoverLooksManifestsUpInBatches(t *testing.T) {
	ctx := context.Background()
	env := NewFakeEnv(t, t.TempDir())
	committer := &batchCommitter{Committer: env.Committer}
	env.Manager.cfg.Committer = committer
	env.Committer.SetManifest("v5", &FakeManifest{View: ManifestView{Version: 1, CheckpointTimeTick: 10, SSTBasePath: "root/5/v5"}})
	old := manifestLookupBatch
	manifestLookupBatch = 2
	t.Cleanup(func() { manifestLookupBatch = old })

	metas := make(map[string]*streamingpb.VChannelMeta)
	for i := int64(1); i <= 5; i++ {
		v := "v" + string(rune('0'+i))
		metas[v] = testMeta(v, i, schemapb.DataType_Int64, false)
	}
	rec, err := Recover(ctx, env.Manager, RecoveryParam{PChannelConfig: PChannelConfig{PChannel: types.PChannelInfo{Name: "p", Term: 3}}, Metas: metas, Sched: env.Manager.cfg.Sched})
	require.NoError(t, err)
	t.Cleanup(func() { rec.Close(ctx) })

	committer.mu.Lock()
	batches := append([]int(nil), committer.batches...)
	committer.mu.Unlock()
	sort.Sort(sort.Reverse(sort.IntSlice(batches)))
	assert.Equal(t, []int{2, 2, 1}, batches)
	m := env.Manager.GetForTest("p")
	for v := range metas {
		require.NotNil(t, m.get(v), v)
	}
	assert.Equal(t, uint64(10), m.get("v5").LastCommittedTimeTick())
	assert.False(t, m.get("v5").Ready())
	assert.True(t, m.get("v1").Ready())
}

// countingScheduler counts the submitted tasks and passes them on.
type countingScheduler struct {
	nodescheduler.Scheduler
	submitted atomic.Int32
}

func (s *countingScheduler) Submit(task nodescheduler.Task, opts ...nodescheduler.Option) nodescheduler.TaskHandle {
	s.submitted.Add(1)
	return s.Scheduler.Submit(task, opts...)
}

func TestRunSkipsTheInstallOfADroppedIndex(t *testing.T) {
	ctx := context.Background()
	env := NewFakeEnv(t, t.TempDir())
	env.Committer.SetManifest("v1", &FakeManifest{View: ManifestView{Version: 1, CheckpointTimeTick: 10, SSTBasePath: "root/1/v1"}})
	inner := nodescheduler.New(1)
	t.Cleanup(inner.Close)
	sched := &countingScheduler{Scheduler: inner}
	rec, err := Recover(ctx, env.Manager, RecoveryParam{
		PChannelConfig: PChannelConfig{PChannel: types.PChannelInfo{Name: "p", Term: 1}},
		Metas:          map[string]*streamingpb.VChannelMeta{"v1": testMeta("v1", 1, schemapb.DataType_Int64, false)},
		Sched:          sched,
	})
	require.NoError(t, err)
	t.Cleanup(func() { rec.Close(ctx) })
	m := env.Manager.GetForTest("p")
	require.False(t, m.get("v1").Ready(), "waits for the install")

	after := rec.ObserveMessage(ctx, dropCollectionMsg("v1", 1, 20))
	require.NotNil(t, after)
	after(ctx)
	require.Nil(t, m.get("v1"))
	require.NoError(t, rec.Run(ctx))
	assert.Zero(t, sched.submitted.Load(), "no install of a dropped index")
}

func TestRunRunsOnce(t *testing.T) {
	ctx := context.Background()
	env := NewFakeEnv(t, t.TempDir())
	env.Committer.SetManifest("v1", &FakeManifest{View: ManifestView{Version: 1, CheckpointTimeTick: 10, SSTBasePath: "root/1/v1"}})
	inner := nodescheduler.New(1)
	t.Cleanup(inner.Close)
	sched := &countingScheduler{Scheduler: inner}
	rec, err := Recover(ctx, env.Manager, RecoveryParam{
		PChannelConfig: PChannelConfig{PChannel: types.PChannelInfo{Name: "p", Term: 1}},
		Metas:          map[string]*streamingpb.VChannelMeta{"v1": testMeta("v1", 1, schemapb.DataType_Int64, false)},
		Sched:          sched,
	})
	require.NoError(t, err)
	t.Cleanup(func() { rec.Close(ctx) })
	require.NoError(t, rec.Run(ctx))
	require.NoError(t, rec.Run(ctx))
	assert.Equal(t, int32(1), sched.submitted.Load(), "the install is submitted once")
	require.Eventually(t, env.Manager.GetForTest("p").get("v1").Ready, 10*time.Second, 10*time.Millisecond)
}

func TestRecoverReconcilesSSTDirWhenNoManifest(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	env := NewFakeEnv(t, root)
	sstDir := filepath.Join(indexDir(root, "v1", testIndexID), "sst")
	require.NoError(t, os.MkdirAll(sstDir, 0o755))
	stale := filepath.Join(sstDir, "42.sst")
	partial := filepath.Join(sstDir, "7.sst.download-tmp")
	require.NoError(t, os.WriteFile(stale, []byte("orphan"), 0o600))
	require.NoError(t, os.WriteFile(partial, []byte("partial"), 0o600))

	rec, err := Recover(ctx, env.Manager, RecoveryParam{
		PChannelConfig: PChannelConfig{PChannel: types.PChannelInfo{Name: "p", Term: 1}},
		Metas:          map[string]*streamingpb.VChannelMeta{"v1": testMeta("v1", 1, schemapb.DataType_Int64, false)},
		Sched:          env.Manager.cfg.Sched,
	})
	require.NoError(t, err)
	t.Cleanup(func() { rec.Close(ctx) })

	assert.True(t, env.Manager.GetForTest("p").get("v1").Ready())
	assert.NoFileExists(t, stale, "orphan SST from an interrupted first handover must be removed")
	assert.NoFileExists(t, partial)
}

func TestReportCorruptedMarksWipeAndNotifiesFatal(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	env := NewFakeEnv(t, root)
	counter := metrics.StreamingNodePKIndexFatalTotal.WithLabelValues(paramtable.GetStringNodeID(), errorClassCorrupted)
	before := testutil.ToFloat64(counter)

	var mu sync.Mutex
	var fatals []error
	rec, err := Recover(ctx, env.Manager, RecoveryParam{
		PChannelConfig: PChannelConfig{
			PChannel: types.PChannelInfo{Name: "p", Term: 1},
			OnFatal: func(err error) {
				mu.Lock()
				defer mu.Unlock()
				fatals = append(fatals, err)
			},
		},
		Metas: map[string]*streamingpb.VChannelMeta{"v1": testMeta("v1", 1, schemapb.DataType_Int64, false)},
		Sched: env.Manager.cfg.Sched,
	})
	require.NoError(t, err)
	dir := vchannelDir(root, "v1")
	_, err = os.Stat(dir)
	require.NoError(t, err)

	corruptErr := errors.Mark(errors.New("bad block checksum"), pkroot.ErrCorrupted)
	rec.ReportCorrupted("v1", corruptErr)

	mu.Lock()
	require.Len(t, fatals, 1)
	assert.True(t, errors.Is(fatals[0], pkroot.ErrCorrupted), "got %v", fatals[0])
	mu.Unlock()
	assert.Equal(t, before+1, testutil.ToFloat64(counter))

	rec.Close(ctx)
	_, err = os.Stat(dir)
	assert.True(t, os.IsNotExist(err), "Close must wipe a vchannel reported corrupted by Decide: %v", err)
}

func TestWaitUntilAllBlocksDecideUntilObserved(t *testing.T) {
	ctx := context.Background()
	env := NewFakeEnv(t, t.TempDir())
	rec, err := Recover(ctx, env.Manager, RecoveryParam{
		PChannelConfig: PChannelConfig{PChannel: types.PChannelInfo{Name: "p", Term: 1}, Seed: 10},
		Metas: map[string]*streamingpb.VChannelMeta{
			"v1": testMeta("v1", 1, schemapb.DataType_Int64, false),
			"v2": testMeta("v2", 2, schemapb.DataType_Int64, false),
		},
		Sched: env.Manager.cfg.Sched,
	})
	require.NoError(t, err)
	t.Cleanup(func() { rec.Close(ctx) })
	require.NoError(t, rec.Run(ctx))

	rec.WaitUntilAll(25)
	m := env.Manager.GetForTest("p")
	waiters := make([]*dedup.WaitError, 0, 2)
	for _, vc := range []string{"v1", "v2"} {
		_, err := m.get(vc).Decider().Decide(ctx, dedup.DecideRequest{PKs: []dedup.PK{dedup.Int64PK(1)}, PartitionIDs: []int64{0}})
		var waitErr *dedup.WaitError
		require.ErrorAs(t, err, &waitErr)
		assert.Equal(t, uint64(25), waitErr.TimeTick)
		waiters = append(waiters, waitErr)
	}

	done := make(chan error, len(waiters))
	for _, w := range waiters {
		w := w
		go func() { done <- w.Wait(ctx) }()
	}

	rec.ObserveVolatileTimeTick(25)
	for range waiters {
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("WaitUntilAll waiter did not release once observe reached promotion TimeTick")
		}
	}
}

func TestCloseRetainsCorruptionWipeReportedWhileStopping(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	env := NewFakeEnv(t, root)
	rec, err := Recover(ctx, env.Manager, RecoveryParam{
		PChannelConfig: PChannelConfig{PChannel: types.PChannelInfo{Name: "p", Term: 1}},
		Metas:          map[string]*streamingpb.VChannelMeta{"v1": testMeta("v1", 1, schemapb.DataType_Int64, false)},
		Sched:          env.Manager.cfg.Sched,
	})
	require.NoError(t, err)
	dir := vchannelDir(root, "v1")
	_, err = os.Stat(dir)
	require.NoError(t, err)

	// Simulate Close having already set r.closed while an in-flight installTask
	// reports ErrCorrupted before handle.Wait returns.
	rec.mu.Lock()
	rec.closed = true
	rec.mu.Unlock()
	rec.markWipe("v1")
	rec.mu.Lock()
	rec.closed = false
	rec.mu.Unlock()

	rec.Close(ctx)
	_, err = os.Stat(dir)
	assert.True(t, os.IsNotExist(err), "wipe mark recorded during shutdown must still be honored by Close: %v", err)
}
