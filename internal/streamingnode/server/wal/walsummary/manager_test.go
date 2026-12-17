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

package walsummary

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/idempotencyview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
)

type recordingScheduler struct {
	mu      sync.Mutex
	drainMu sync.Mutex
	tasks   []nodescheduler.Task
}

func (s *recordingScheduler) Submit(task nodescheduler.Task, opts ...nodescheduler.Option) nodescheduler.TaskHandle {
	s.mu.Lock()
	s.tasks = append(s.tasks, task)
	s.mu.Unlock()
	return recordingTaskHandle{}
}

type recordingTaskHandle struct{}

func (recordingTaskHandle) Cancel() {}

func (recordingTaskHandle) Wait(context.Context) error { return nil }

func newTestManager(t *testing.T, store *Store, retentionMaxBytes uint64) *Manager {
	t.Helper()
	return NewManager(ManagerConfig{
		Runtime:           moduleapi.Runtime{Scheduler: &recordingScheduler{}},
		PChannel:          store.PChannel(),
		Term:              store.Term(),
		Store:             store,
		MaxRetentionBytes: retentionMaxBytes,
	})
}

func newTestManagerWithStore(t *testing.T) (*Manager, *Store) {
	t.Helper()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	store := NewStore(cm, "by-dev-rootcoord-dml_0_40451v0", 1)
	return newTestManager(t, store, 1<<30), store
}

// newTestDeleteMessage builds a delete message of the given vchannel.
func newTestDeleteMessage(t *testing.T, vchannel string, timetick uint64, partitionID int64, pks ...int64) message.ImmutableMessage {
	t.Helper()
	mutableMsg := message.NewDeleteMessageBuilderV1().
		WithVChannel(vchannel).
		WithHeader(&message.DeleteMessageHeader{
			CollectionId: 1,
			Rows:         1,
		}).
		WithBody(&msgpb.DeleteRequest{
			Base:         &commonpb.MsgBase{MsgType: commonpb.MsgType_Delete},
			CollectionID: 1,
			PartitionID:  partitionID,
			PrimaryKeys:  &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: pks}}},
			Timestamps:   []uint64{timetick},
		}).
		MustBuildMutable()
	return mutableMsg.WithTimeTick(timetick).
		WithLastConfirmed(walimplstest.NewTestMessageID(int64(timetick))).
		IntoImmutableMessage(walimplstest.NewTestMessageID(int64(timetick + 1)))
}

// observeKeyedInsert observes one insert carrying a client key, which is what
// produces a record. *finalized is set on return: the summary keeps no
// reference to the message.
func observeKeyedInsert(t *testing.T, manager *Manager, vchannel string, timetick uint64, finalized *bool) {
	t.Helper()
	msg := newTestIdempotentInsertMessage(t, vchannel, timetick,
		fmt.Sprintf("key-%d", timetick), []int64{int64(timetick)}, []uint32{0})
	manager.ObserveMessage(context.Background(), msg)
	*finalized = true
}

// persist drains the asynchronous write task in a deterministic test scheduler.
func persist(t *testing.T, manager *Manager) {
	t.Helper()
	require.NoError(t, persistSummary(context.Background(), manager))
}

// flushObserved observes one keyed insert and persists it, which is the whole
// cycle: a record staged by observation becomes durable in the next persist.
func flushObserved(t *testing.T, manager *Manager, vchannel string, timetick uint64, finalized *bool) {
	t.Helper()
	observeKeyedInsert(t, manager, vchannel, timetick, finalized)
	persist(t, manager)
}

// TestObserveMessageCopiesRecordWithoutRetaining verifies the summary never
// retains the WAL message: the record is built and copied at observation, the
// message is released immediately, and a later flush persists the copied
// record.
func TestObserveMessageCopiesRecordWithoutRetaining(t *testing.T) {
	manager, _ := newTestManagerWithStore(t)
	ctx := context.Background()

	finalized := false
	observeKeyedInsert(t, manager, "v1", 100, &finalized)
	assert.True(t, finalized, "the message must be released at observation — the summary holds no reference")
	manager.mu.Lock()
	require.Len(t, manager.pending, 1)
	assert.Equal(t, uint64(100), manager.pending[0].timeTick)
	assert.NotNil(t, manager.pending[0].insert, "the record is built at observation")
	manager.mu.Unlock()

	persist(t, manager)
	assert.Equal(t, uint64(100), manager.LatestCoveredTimeTick())

	decoded, footer, err := manager.cfg.Store.ReadChunk(ctx, 0, 1)
	require.NoError(t, err)
	require.Equal(t, uint64(0), footer.GetGeneration())
	require.Len(t, decoded, 1, "chunk must carry only vchannels that had records")
	require.Len(t, decoded["v1"].Inserts, 1)
	assert.Equal(t, uint64(100), decoded["v1"].Inserts[0].GetSourceTimetick())
	require.Len(t, decoded["v1"].Idempotency, 1)
	assert.Equal(t, "key-100", decoded["v1"].Idempotency[0].GetKey())
}

func TestObserveMessageIgnoresNonVChannelRecords(t *testing.T) {
	manager, _ := newTestManagerWithStore(t)
	ctx := context.Background()

	// A control-channel message must not be retained.
	manager.ObserveMessage(ctx, newTestDeleteMessage(t, "by-dev-rootcoord-dml_0vcchan", 100, 10, int64(100)))
	manager.mu.Lock()
	assert.Empty(t, manager.pending, "control channel must not be retained")
	manager.mu.Unlock()

	// A vchannel-less (pchannel-level) message must not be retained either.
	manager.ObserveMessage(ctx, newTestDeleteMessage(t, "", 100, 10, int64(100)))
	manager.mu.Lock()
	assert.Empty(t, manager.pending)
	manager.mu.Unlock()

	// Nothing was staged, so a persist writes no chunk at all.
	persist(t, manager)
	_, _, err := manager.cfg.Store.ReadChunk(ctx, 0, 1)
	assert.Error(t, err, "no chunk must be written when nothing was staged")
}

func TestObserveMessageSkipsRecordsAtOrBelowDurableFrontier(t *testing.T) {
	ctx := context.Background()
	manager1, _ := newTestManagerWithStore(t)

	// Seed a durable frontier: a chunk covering v1 up to 150.
	var unused bool
	flushObserved(t, manager1, "v1", 150, &unused)

	manager2 := newTestManager(t, nextTermStore(manager1.cfg.Store), 1<<30)
	require.NoError(t, manager2.Restore(ctx))
	assert.Equal(t, uint64(150), manager2.durableFrontiers["v1"])

	// Records at or below the restored durable frontier are skipped entirely:
	// recovery replay re-observes them, and staging them again would rewrite
	// the same records into a new chunk.
	finalizedA := false
	observeKeyedInsert(t, manager2, "v1", 100, &finalizedA)
	assert.True(t, finalizedA, "a skipped record is never staged")
	manager2.mu.Lock()
	assert.Empty(t, manager2.pending)
	manager2.mu.Unlock()

	// A record past the frontier is staged and persisted as usual.
	finalizedB := false
	observeKeyedInsert(t, manager2, "v1", 200, &finalizedB)
	assert.True(t, finalizedB, "the message is released at observation")
	persist(t, manager2)
	sections, err := manager2.ReadIdempotencyEntries(ctx, "v1", 150, 1000)
	require.NoError(t, err)
	require.Len(t, sections.Inserts, 1)
	assert.Equal(t, uint64(200), sections.Inserts[0].GetSourceTimetick())
}

func TestManagerRestore(t *testing.T) {
	manager, _ := newTestManagerWithStore(t)
	ctx := context.Background()

	// Two flushes produce two chunks.
	var unused bool
	flushObserved(t, manager, "v1", 100, &unused)
	flushObserved(t, manager, "v1", 200, &unused)

	// A new manager over the same store recovers both chunks and continues
	// generations after them.
	recovered := newTestManager(t, manager.cfg.Store, 1<<30)
	require.NoError(t, recovered.Restore(ctx))
	assert.Equal(t, uint64(2), recovered.nextGeneration)
	assert.Equal(t, uint64(200), recovered.LatestCoveredTimeTick())
	assert.Len(t, recovered.Manifest().GetChunks(), 2)
}

func TestManagerRestoreProbesOrphanChunk(t *testing.T) {
	manager, _ := newTestManagerWithStore(t)
	ctx := context.Background()

	var unused bool
	flushObserved(t, manager, "v1", 100, &unused)

	// Simulate a crash between chunk write and manifest publish: write a chunk
	// directly without recording it.
	orphan := buildIdempotencySections(idempotencyWrite{timeTick: 300, key: "orphan", pk: 300})
	_, _, err := manager.cfg.Store.WriteChunk(ctx, 1, map[string]*ChunkSections{"v1": orphan}, TimeTickRange{Start: 101, End: 300})
	require.NoError(t, err)

	recovered := newTestManager(t, manager.cfg.Store, 1<<30)
	require.NoError(t, recovered.Restore(ctx))
	assert.Equal(t, uint64(2), recovered.nextGeneration)
	assert.Equal(t, uint64(300), recovered.LatestCoveredTimeTick())
	require.Len(t, recovered.Manifest().GetChunks(), 2)
	// Publication runs independently after recovery.
	require.NoError(t, drainSummary(ctx, recovered))
	// A third recovery sees the published tail.
	again := newTestManager(t, manager.cfg.Store, 1<<30)
	require.NoError(t, again.Restore(ctx))
	assert.Equal(t, uint64(2), again.nextGeneration)
}

// TestManagerGCReleasesOldestFirstUnderBudget covers the whole retention rule:
// release is decided by bytes alone, oldest chunk first, and stops as soon as
// the retained set is back under the budget. No consumer reports a position it
// still needs, so nothing else can hold a chunk back.
func TestManagerGCReleasesOldestFirstUnderBudget(t *testing.T) {
	manager, _ := newTestManagerWithStore(t)
	ctx := context.Background()

	var unused bool
	flushObserved(t, manager, "v1", 100, &unused)
	flushObserved(t, manager, "v1", 200, &unused)
	flushObserved(t, manager, "v1", 300, &unused)
	require.Len(t, manager.Manifest().GetChunks(), 3)

	// Under the budget nothing is released, however old the chunks are.
	manager.cfg.MaxRetentionBytes = 1 << 30
	require.NoError(t, gcSummary(ctx, manager))
	assert.Len(t, manager.Manifest().GetChunks(), 3)

	// A floor equal to the newest two chunks releases exactly the oldest one.
	chunks := manager.Manifest().GetChunks()
	twoChunks := chunks[1].GetObjectSize() + chunks[2].GetObjectSize()
	manager.cfg.MaxRetentionBytes = twoChunks
	require.NoError(t, gcSummary(ctx, manager))
	remaining := manager.Manifest().GetChunks()
	require.Len(t, remaining, 2)
	assert.Equal(t, uint64(1), remaining[0].GetGeneration())
	// The released object is gone; the coverage boundary is retained.
	_, _, err := manager.cfg.Store.ReadChunk(ctx, 0, 1)
	assert.Error(t, err, "chunk object must be deleted after release")
	assert.NotNil(t, manager.Manifest().GetCoverage())

	// A zero capacity floor permits retiring the remaining eligible objects.
	manager.cfg.MaxRetentionBytes = 0
	require.NoError(t, gcSummary(ctx, manager))
	assert.Empty(t, manager.Manifest().GetChunks())
}

// Whole-chunk retention must never undershoot a positive capacity floor.
func TestManagerGCKeepsCapacityBoundary(t *testing.T) {
	manager, _ := newTestManagerWithStore(t)
	ctx := context.Background()

	var unused bool
	flushObserved(t, manager, "v1", 100, &unused)
	require.Len(t, manager.Manifest().GetChunks(), 1)

	manager.cfg.MaxRetentionBytes = 1
	require.NoError(t, gcSummary(ctx, manager))
	assert.Len(t, manager.Manifest().GetChunks(), 1)
}

func TestDurableTimeTickDerivedFromManifest(t *testing.T) {
	ctx := context.Background()
	manager, _ := newTestManagerWithStore(t)
	require.NoError(t, manager.Restore(ctx))
	assert.Zero(t, manager.DurableTimeTick("v1"))

	var unused bool
	flushObserved(t, manager, "v1", 100, &unused)
	flushObserved(t, manager, "v1", 200, &unused)
	assert.Equal(t, uint64(200), manager.DurableTimeTick("v1"))

	// A vchannel with no records has no frontier.
	assert.Zero(t, manager.DurableTimeTick("v2"))
}

// messageIDInt converts the test message ID back to its int64 value.
func messageIDInt(id message.MessageID) int64 {
	v, err := strconv.ParseInt(id.Marshal(), 10, 64)
	if err != nil {
		panic(err)
	}
	return v
}

type failInjectingChunkManager struct {
	storage.ChunkManager
	failManifest atomic.Bool
	failChunk    atomic.Bool
	// manifestWritesToPass lets that many manifest writes through while
	// failManifest is set. A term publishes its manifest before its first
	// chunk, so a test that wants the chunk's AMENDMENT to fail has to let
	// that first publish succeed.
	manifestWritesToPass atomic.Int32
}

func (c *failInjectingChunkManager) Write(ctx context.Context, filePath string, content []byte) error {
	if strings.Contains(filePath, "/manifest/") {
		if c.failManifest.Load() {
			if c.manifestWritesToPass.Load() <= 0 {
				return errors.New("injected manifest write failure")
			}
			c.manifestWritesToPass.Add(-1)
		}
	} else if c.failChunk.Load() {
		return errors.New("injected chunk write failure")
	}
	return c.ChunkManager.Write(ctx, filePath, content)
}

// TestFlushPublishFailureRetriesSameGeneration covers the retry path: the
// chunk is written, the manifest publish fails, and the retry must finish the
// SAME generation — never a second chunk object for the same batch — so a
// reader can never observe the batch twice.
func TestFlushPublishFailureRetriesSameGeneration(t *testing.T) {
	ctx := context.Background()
	cm := &failInjectingChunkManager{
		ChunkManager: storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir())),
	}
	store := NewStore(cm, "by-dev-rootcoord-dml_0_40451v0", 1)
	manager := newTestManager(t, store, 1<<30)
	require.NoError(t, manager.Restore(ctx))
	finalized := false

	// The queued empty manifest runs first in this test scheduler; let it
	// through and fail the later snapshot that records the chunk.
	cm.manifestWritesToPass.Store(1)
	cm.failManifest.Store(true)
	observeKeyedInsert(t, manager, "v1", 100, &finalized)
	// Chunk write succeeds, manifest publish fails.
	require.Error(t, persistSummary(ctx, manager))
	// Chunk completion advances the in-memory continuous prefix. Only the
	// manifest task needs a retry; it must not upload another chunk.
	assert.Len(t, manager.manifest.GetChunks(), 1)
	assert.Equal(t, uint64(1), manager.nextGeneration)
	assert.Empty(t, manager.pendingSealed)
	assert.NotEqual(t, manager.manifestVersion, manager.publishedVersion)
	keys, _, err := storage.ListAllChunkWithPrefix(ctx, cm, buildChunkPrefix(cm, store.PChannel()), false)
	require.NoError(t, err)
	require.Len(t, keys, 1, "chunk 0 is already durable")

	// The retry succeeds: the same sealed chunk is published with the same
	// generation — exactly one chunk object and one manifest entry.
	cm.failManifest.Store(false)
	require.NoError(t, persistSummary(ctx, manager))
	require.Len(t, manager.manifest.GetChunks(), 1)
	assert.Equal(t, uint64(0), manager.manifest.GetChunks()[0].GetGeneration())
	keys, _, err = storage.ListAllChunkWithPrefix(ctx, cm, buildChunkPrefix(cm, store.PChannel()), false)
	require.NoError(t, err)
	assert.Len(t, keys, 1, "the retry must not duplicate the chunk object")
}

// TestFlushChunkFailureRetriesSameGeneration covers the chunk-write retry
// under staging growth: the chunk [A] write fails (the object may or may not
// be durable — a dropped ack), and a new record [B] is observed during the
// retry window. The retry must rewrite the SAME generation with the sealed
// [A] batch — the sealed chunk is immutable, so [B] can never join it — and
// the newer span seals into a fresh generation. One object per batch, never a
// conflicting rewrite of generation 0.
func TestFlushChunkFailureRetriesSameGeneration(t *testing.T) {
	ctx := context.Background()
	cm := &failInjectingChunkManager{
		ChunkManager: storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir())),
	}
	store := NewStore(cm, "by-dev-rootcoord-dml_0_40451v0", 1)
	manager := newTestManager(t, store, 1<<30)
	require.NoError(t, manager.Restore(ctx))
	finalizedA := false
	finalizedB := false

	// First attempt: the chunk write fails; the sealed chunk stays at the
	// queue head for the retry.
	cm.failChunk.Store(true)
	observeKeyedInsert(t, manager, "v1", 100, &finalizedA)
	require.Error(t, persistSummary(ctx, manager))
	keys, _, err := storage.ListAllChunkWithPrefix(ctx, cm, buildChunkPrefix(cm, store.PChannel()), false)
	require.NoError(t, err)
	assert.Empty(t, keys, "the failed chunk write left no durable object")

	// A new record [B] is observed during the retry window; the next persist
	// seals it into a fresh generation.
	observeKeyedInsert(t, manager, "v1", 200, &finalizedB)

	// The retry drains the whole queue: [A] under generation 0, [B] under
	// generation 1 — one object per batch, never a conflicting rewrite.
	cm.failChunk.Store(false)
	require.NoError(t, persistSummary(ctx, manager))
	require.Len(t, manager.manifest.GetChunks(), 2)
	assert.Equal(t, uint64(0), manager.manifest.GetChunks()[0].GetGeneration())
	assert.Equal(t, uint64(1), manager.manifest.GetChunks()[1].GetGeneration())
	keys, _, err = storage.ListAllChunkWithPrefix(ctx, cm, buildChunkPrefix(cm, store.PChannel()), false)
	require.NoError(t, err)
	assert.Len(t, keys, 2, "one object per generation; the failed generation-0 rewrite never duplicated")
}

// TestPersistSurfacesStoreCorruption covers what a terminal store error does: it
// fails the persist.
//
// The error reaches the recovery storage, which returns before saving the
// consume checkpoint, so the records stay replayable from the WAL and the next
// tick tries again. A store that is genuinely corrupt therefore stalls the
// checkpoint rather than silently dropping records. Repair must preserve the
// history required by every consumer of the always-on summary store.
func TestPersistSurfacesStoreCorruption(t *testing.T) {
	ctx := context.Background()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	store := NewStore(cm, "by-dev-rootcoord-dml_0_40451v0", 1)
	manager := newTestManager(t, store, 1<<30)
	require.NoError(t, manager.Restore(ctx))
	finalized := false

	// A conflicting object already occupies generation 0 under this term:
	// WriteChunk detects the same-generation different-payload as corruption.
	require.NoError(t, cm.Write(ctx, store.ChunkKey(0), []byte("conflicting payload")))
	observeKeyedInsert(t, manager, "v1", 100, &finalized)

	err := persistSummary(ctx, manager)
	require.Error(t, err)
	assert.True(t, errors.Is(err, ErrStoreCorrupted), "the conflict surfaces as store corruption")
	assert.Empty(t, manager.Manifest().GetChunks(), "nothing was recorded")
}

// Garbage is rediscovered even after a crash loses all in-memory deletion work.
func TestOrphanGCOnceRediscoversReleasedObjects(t *testing.T) {
	ctx := context.Background()
	manager, store := newTestManagerWithStore(t)
	for gen := uint64(0); gen < 3; gen++ {
		_, _, err := store.WriteChunk(ctx, gen, nil, testRecordCoverage(nil))
		require.NoError(t, err)
	}
	require.NoError(t, store.WriteManifest(ctx, &streamingpb.PChannelSummaryManifest{
		Coverage: &streamingpb.SummaryCoverage{Generation: 2, Term: 1, StartTimeTick: 1, EndTimeTick: 300},
	}))
	require.NoError(t, manager.Restore(ctx))
	manager.OrphanGCOnce()
	require.NoError(t, drainSummary(ctx, manager))
	for gen := uint64(0); gen < 3; gen++ {
		exists, err := store.chunkManager.Exist(ctx, store.ChunkKey(gen))
		require.NoError(t, err)
		require.False(t, exists)
	}
	require.Equal(t, uint64(2), manager.Manifest().GetCoverage().GetGeneration())
}

// TestConcurrentFlushAndGCRelease exercises the manifest publish paths
// concurrently. Run with -race: a torn publish (a marshal racing an in-place
// edit of the shared manifest) would surface here as a data race, and the
// publish mutex is what keeps the persist and GC publishes from interleaving.
func TestConcurrentFlushAndGCRelease(t *testing.T) {
	ctx := context.Background()
	manager, _ := newTestManagerWithStore(t)
	manager.cfg.MaxRetentionBytes = 0 // every chunk is over the budget
	require.NoError(t, manager.Restore(ctx))

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 50; i++ {
			var unused bool
			observeKeyedInsert(t, manager, "v1", uint64(100+i), &unused)
			persist(t, manager)
		}
		close(stop)
	}()
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				if err := gcSummary(ctx, manager); err != nil {
					t.Errorf("GCOnce: %v", err)
					return
				}
			}
		}
	}()
	wg.Wait()
}

// newTestDropCollectionMessage builds a DropCollection message of the given
// vchannel. It does not change the summary of previously executed requests.
func newTestDropCollectionMessage(t *testing.T, vchannel string, timetick uint64) message.ImmutableMessage {
	t.Helper()
	mutableMsg := message.NewDropCollectionMessageBuilderV1().
		WithVChannel(vchannel).
		WithHeader(&message.DropCollectionMessageHeader{CollectionId: 1}).
		WithBody(&msgpb.DropCollectionRequest{}).
		MustBuildMutable()
	return mutableMsg.WithTimeTick(timetick).
		WithLastConfirmed(walimplstest.NewTestMessageID(int64(timetick))).
		IntoImmutableMessage(walimplstest.NewTestMessageID(int64(timetick + 1)))
}

func TestManagerGCKeepsWholeCapacityBoundary(t *testing.T) {
	manager, _ := newTestManagerWithStore(t)
	ctx := t.Context()
	var unused bool
	for i := 0; i < 5; i++ {
		flushObserved(t, manager, "v1", uint64(100+i*100), &unused)
	}
	chunks := manager.Manifest().Chunks
	manager.cfg.MaxRetentionBytes = chunks[3].ObjectSize + chunks[4].ObjectSize + 1
	require.NoError(t, gcSummary(ctx, manager))
	require.Len(t, manager.Manifest().Chunks, 3, "keep the whole chunk crossing the capacity floor")
	manager.cfg.MaxRetentionBytes = chunks[3].ObjectSize + chunks[4].ObjectSize
	require.NoError(t, gcSummary(ctx, manager))
	require.Len(t, manager.Manifest().Chunks, 2, "exactly reaching the floor is allowed")
}

// DDL must not turn a delayed retry into another write, regardless of where
// the original request's summary currently lives.
func TestDDLPreservesIdempotencyHistory(t *testing.T) {
	for _, kind := range []string{"drop-collection", "truncate", "drop-partition"} {
		for _, state := range []string{"pending", "sealed", "durable"} {
			t.Run(kind+"/"+state, func(t *testing.T) {
				ctx := context.Background()
				manager, store := newTestManagerWithStore(t)
				manager.ObserveMessage(ctx, newTestIdempotentInsertMessage(t, "v1", 100, "old-key", []int64{1}, []uint32{0}))
				switch state {
				case "sealed":
					manager.RequestFlushThrough(100)
				case "durable":
					persist(t, manager)
				}
				manager.ObserveMessage(ctx, newTestSummaryDDL(t, kind, 200))
				sections, err := manager.ReadIdempotencyEntries(ctx, "v1", 0, 1000)
				require.NoError(t, err)
				require.Len(t, sections.Idempotency, 1)
				require.Equal(t, "old-key", sections.Idempotency[0].GetKey())
				require.Equal(t, uint64(100), sections.Inserts[0].GetSourceTimetick())
				manager.ObserveMessage(ctx, newTestIdempotentInsertMessage(t, "v1", 300, "new-key", []int64{2}, []uint32{0}))
				persist(t, manager)
				recovered := newTestManager(t, store, 1<<30)
				require.NoError(t, recovered.Restore(ctx))
				sections, err = recovered.ReadIdempotencyEntries(ctx, "v1", 0, 1000)
				require.NoError(t, err)
				require.Len(t, sections.Idempotency, 2)
				require.Equal(t, "old-key", sections.Idempotency[0].GetKey())
				require.Equal(t, "new-key", sections.Idempotency[1].GetKey())
				sections, err = recovered.ReadIdempotencyEntries(ctx, "v1", 100, 300)
				require.NoError(t, err)
				require.Len(t, sections.Idempotency, 1, "the caller's read range still applies")
			})
		}
	}
}

// DDL must not hide corruption in the retained history and silently rebuild
// an empty dedup window.
func TestDDLHistoryReadReportsCorruption(t *testing.T) {
	for _, damage := range []string{"chunk", "insert-index", "key-index", "key-count"} {
		t.Run(damage, func(t *testing.T) {
			ctx := context.Background()
			manager, store := newTestManagerWithStore(t)
			manager.ObserveMessage(ctx, newTestIdempotentInsertMessage(t, "v1", 100, "key", []int64{1}, []uint32{0}))
			persist(t, manager)
			manager.ObserveMessage(ctx, newTestSummaryDDL(t, "truncate", 200))
			chunk := manager.manifest.GetChunks()[0]
			index := chunk.GetVchannels()[0]
			switch damage {
			case "chunk":
				require.NoError(t, store.chunkManager.Write(ctx, store.ChunkKey(chunk.GetGeneration()), []byte("corrupt")))
			case "insert-index":
				index.Inserts.Offset = 0
			case "key-index":
				index.Idempotency.Offset = 0
			case "key-count":
				index.Idempotency.RecordCount++
			}
			_, err := manager.ReadIdempotencyEntries(ctx, "v1", 0, 1000)
			require.ErrorIs(t, err, ErrStoreCorrupted)
		})
	}
}

func newTestSummaryDDL(t *testing.T, kind string, timetick uint64) message.ImmutableMessage {
	t.Helper()
	var msg message.MutableMessage
	switch kind {
	case "drop-collection":
		return newTestDropCollectionMessage(t, "v1", timetick)
	case "truncate":
		msg = message.NewTruncateCollectionMessageBuilderV2().WithVChannel("v1").
			WithHeader(&message.TruncateCollectionMessageHeader{CollectionId: 1}).
			WithBody(&message.TruncateCollectionMessageBody{}).MustBuildMutable()
	case "drop-partition":
		msg = message.NewDropPartitionMessageBuilderV1().WithVChannel("v1").
			WithHeader(&message.DropPartitionMessageHeader{CollectionId: 1, PartitionId: 10}).
			WithBody(&msgpb.DropPartitionRequest{}).MustBuildMutable()
	default:
		t.Fatalf("unknown DDL kind %s", kind)
	}
	return msg.WithTimeTick(timetick).WithLastConfirmed(walimplstest.NewTestMessageID(int64(timetick))).
		IntoImmutableMessage(walimplstest.NewTestMessageID(int64(timetick + 1)))
}

// newTestBarrierMessage builds a CreateCollection (barrier-class) message of
// the given vchannel: it produces no record, so observing it stages nothing.
func newTestBarrierMessage(t *testing.T, vchannel string, timetick uint64) message.ImmutableMessage {
	t.Helper()
	mutableMsg := message.NewCreateCollectionMessageBuilderV1().
		WithVChannel(vchannel).
		WithHeader(&message.CreateCollectionMessageHeader{CollectionId: 1, PartitionIds: []int64{10}}).
		WithBody(&msgpb.CreateCollectionRequest{}).
		MustBuildMutable()
	return mutableMsg.WithTimeTick(timetick).
		WithLastConfirmed(walimplstest.NewTestMessageID(int64(timetick))).
		IntoImmutableMessage(walimplstest.NewTestMessageID(int64(timetick + 1)))
}

// writeIdempotencyChunk writes one chunk of idempotency records for a vchannel
// and registers it in the manager's manifest, the shape a recovery read sees.
func writeIdempotencyChunk(
	t *testing.T,
	manager *Manager,
	store *Store,
	generation uint64,
	vchannel string,
	sections *ChunkSections,
) {
	t.Helper()
	footer, objectSize, err := store.WriteChunk(context.Background(), generation, map[string]*ChunkSections{
		vchannel: sections,
	}, testRecordCoverage(map[string]*ChunkSections{
		vchannel: sections,
	}))
	require.NoError(t, err)
	manager.mu.Lock()
	index := chunkIndexEntryFromFooter(footer, objectSize)
	recordChunk(manager.manifest, index)
	manager.chunkIndex.chunks = append(manager.chunkIndex.chunks, manager.chunkIndex.newChunk(index, nil))
	manager.mu.Unlock()
}

func idempotencyPair(timeTick uint64, key string, pk int64) (
	*streamingpb.VChannelSummaryIdempotencyRecord,
	*streamingpb.VChannelSummaryInsertRecord,
) {
	return &streamingpb.VChannelSummaryIdempotencyRecord{Key: key, RowOffsets: []uint32{0}},
		&streamingpb.VChannelSummaryInsertRecord{
			SourceMessageId: &commonpb.MessageID{Id: fmt.Sprintf("m%d", timeTick)},
			SourceTimetick:  timeTick,
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{pk}}},
			},
		}
}

// idempotencyWrite is one write's fixture: when it landed, the client key it
// was made with (empty for a write no view remembers), and the primary key it
// produced.
type idempotencyWrite struct {
	timeTick uint64
	key      string
	pk       int64
}

func buildIdempotencySections(writes ...idempotencyWrite) *ChunkSections {
	sections := &ChunkSections{}
	for _, w := range writes {
		key, insert := idempotencyPair(w.timeTick, w.key, w.pk)
		sections.Idempotency = append(sections.Idempotency, key)
		sections.Inserts = append(sections.Inserts, insert)
	}
	return sections
}

func TestReadIdempotencyEntriesFiltersAndSpansChunks(t *testing.T) {
	ctx := context.Background()
	manager, store := newTestManagerWithStore(t)
	vchannel := "by-dev-rootcoord-dml_0_40451v0"

	writeIdempotencyChunk(t, manager, store, 0, vchannel, buildIdempotencySections(
		idempotencyWrite{timeTick: 100, key: "key-a", pk: 1},
		idempotencyWrite{timeTick: 101, key: "key-b", pk: 2},
	))
	writeIdempotencyChunk(t, manager, store, 1, vchannel, buildIdempotencySections(
		idempotencyWrite{timeTick: 102, key: "key-c", pk: 3},
	))

	// The whole range spans both chunks.
	all, err := manager.ReadIdempotencyEntries(ctx, vchannel, 0, math.MaxUint64)
	require.NoError(t, err)
	require.Len(t, all.Inserts, 3)
	require.Len(t, all.Idempotency, 3)
	records, err := idempotencyview.RecordsFromSections(all.Idempotency, all.Inserts)
	require.NoError(t, err)
	assert.Equal(t, []string{"key-a", "key-b", "key-c"},
		[]string{records[0].IdempotencyKey, records[1].IdempotencyKey, records[2].IdempotencyKey})

	// (from, to] is exclusive at the low end and inclusive at the high end, and
	// it drops both halves of a filtered write together.
	window, err := manager.ReadIdempotencyEntries(ctx, vchannel, 100, 101)
	require.NoError(t, err)
	require.Len(t, window.Inserts, 1)
	require.Len(t, window.Idempotency, 1)
	assert.Equal(t, uint64(101), window.Inserts[0].GetSourceTimetick())
	assert.Equal(t, "key-b", window.Idempotency[0].GetKey())

	// A vchannel with no sections in the manifest reads back empty, not an error.
	none, err := manager.ReadIdempotencyEntries(ctx, "other-vchannel", 0, math.MaxUint64)
	require.NoError(t, err)
	assert.Empty(t, none.Inserts)
}

func TestReadIdempotencyEntriesBackfillsChunksWithoutKeys(t *testing.T) {
	// A chunk whose writes all lacked a client key stores no idempotency
	// section. Concatenating it with a chunk that has one would leave fewer
	// keys than inserts, and the join would then pair a key with another
	// write's rows.
	ctx := context.Background()
	manager, store := newTestManagerWithStore(t)
	vchannel := "by-dev-rootcoord-dml_0_40451v0"

	keyless := buildIdempotencySections(idempotencyWrite{timeTick: 100, key: "", pk: 1})
	keyless.Idempotency = nil // nothing carried a key, so no section is stored
	writeIdempotencyChunk(t, manager, store, 0, vchannel, keyless)
	writeIdempotencyChunk(t, manager, store, 1, vchannel, buildIdempotencySections(
		idempotencyWrite{timeTick: 101, key: "key-b", pk: 2},
	))

	got, err := manager.ReadIdempotencyEntries(ctx, vchannel, 0, math.MaxUint64)
	require.NoError(t, err)
	require.Len(t, got.Inserts, 2)
	require.Len(t, got.Idempotency, 2, "the keyless chunk must be backfilled to stay aligned")

	records, err := idempotencyview.RecordsFromSections(got.Idempotency, got.Inserts)
	require.NoError(t, err)
	assert.Empty(t, records[0].IdempotencyKey)
	assert.Equal(t, []int64{1}, records[0].InsertResult.GetIds().GetIntId().GetData())
	assert.Equal(t, "key-b", records[1].IdempotencyKey)
	assert.Equal(t, []int64{2}, records[1].InsertResult.GetIds().GetIntId().GetData())
}

func TestReadIdempotencyEntriesOmitsKeysWhenNoneCarryOne(t *testing.T) {
	// When nothing in the range had a key, the keys slice stays nil rather than
	// a run of empty placeholders.
	ctx := context.Background()
	manager, store := newTestManagerWithStore(t)
	vchannel := "by-dev-rootcoord-dml_0_40451v0"

	keyless := buildIdempotencySections(idempotencyWrite{timeTick: 100, key: "", pk: 1})
	keyless.Idempotency = nil
	writeIdempotencyChunk(t, manager, store, 0, vchannel, keyless)

	got, err := manager.ReadIdempotencyEntries(ctx, vchannel, 0, math.MaxUint64)
	require.NoError(t, err)
	require.Len(t, got.Inserts, 1)
	assert.Nil(t, got.Idempotency)
}

// newTestIdempotentInsertMessage builds an insert appended with a client key,
// carrying the result a duplicate would be answered with.
func newTestIdempotentInsertMessage(
	t *testing.T,
	vchannel string,
	timetick uint64,
	key string,
	pks []int64,
	rowOffsets []uint32,
) message.ImmutableMessage {
	t.Helper()
	header := &message.InsertMessageHeader{
		CollectionId: 1,
		Partitions: []*message.PartitionSegmentAssignment{{
			PartitionId: 10,
			Rows:        uint64(len(pks)),
		}},
	}
	if len(pks) > 0 {
		message.SetInsertHeaderIdempotentInsertResult(header, &messagespb.IdempotentInsertResult{
			RowOffsets: rowOffsets,
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: pks}},
			},
		})
	}
	builder := message.NewInsertMessageBuilderV1().
		WithVChannel(vchannel).
		WithHeader(header).
		WithBody(&msgpb.InsertRequest{
			Base:         &commonpb.MsgBase{MsgType: commonpb.MsgType_Insert},
			CollectionID: 1,
			PartitionID:  10,
			NumRows:      uint64(len(pks)),
		})
	if key != "" {
		builder = builder.WithIdempotencyKey(message.IdempotencyKey(key))
	}
	return builder.MustBuildMutable().
		WithTimeTick(timetick).
		WithLastConfirmed(walimplstest.NewTestMessageID(int64(timetick))).
		IntoImmutableMessage(walimplstest.NewTestMessageID(int64(timetick + 1)))
}

// newTestIdempotentTxnMessage assembles the txn shape a scanner hands to an
// observer: begin + keyed insert bodies + a commit carrying the idempotency
// key. This is what a multi-message insert on one vchannel actually looks like
// on the read side -- the proxy groups them into a txn whenever a vchannel
// takes more than one message (a partition-key collection, or a payload split
// by maxMessageSize), and stamps the key on the synthesized commit only.
func newTestIdempotentTxnMessage(
	t *testing.T,
	vchannel string,
	timetick uint64,
	key string,
	bodies [][]int64,
) message.ImmutableMessage {
	t.Helper()
	txnCtx := message.TxnContext{TxnID: message.TxnID(timetick), Keepalive: time.Hour}

	beginMsg := message.NewBeginTxnMessageBuilderV2().
		WithVChannel(vchannel).
		WithHeader(&message.BeginTxnMessageHeader{}).
		WithBody(&message.BeginTxnMessageBody{}).
		MustBuildMutable().
		WithTxnContext(txnCtx).
		WithTimeTick(timetick).
		WithLastConfirmed(walimplstest.NewTestMessageID(int64(timetick))).
		IntoImmutableMessage(walimplstest.NewTestMessageID(int64(timetick)))
	builder := message.NewImmutableTxnMessageBuilder(
		message.MustAsImmutableBeginTxnMessageV2(beginMsg),
	)

	offset := uint32(0)
	for i, pks := range bodies {
		offsets := make([]uint32, 0, len(pks))
		for range pks {
			offsets = append(offsets, offset)
			offset++
		}
		// The bodies carry no key: only the commit is deduplicated.
		body := newTestIdempotentInsertMessage(t, vchannel, timetick+uint64(i)+1, "", pks, offsets)
		builder.Add(body)
	}

	commitMsg := message.NewCommitTxnMessageBuilderV2().
		WithVChannel(vchannel).
		WithHeader(&message.CommitTxnMessageHeader{}).
		WithBody(&message.CommitTxnMessageBody{}).
		WithIdempotencyKey(message.IdempotencyKey(key)).
		MustBuildMutable().
		WithTxnContext(txnCtx).
		WithTimeTick(timetick + uint64(len(bodies)) + 1).
		WithLastConfirmed(walimplstest.NewTestMessageID(int64(timetick))).
		IntoImmutableMessage(walimplstest.NewTestMessageID(int64(timetick + uint64(len(bodies)) + 2)))
	txnMsg, err := builder.Build(message.MustAsImmutableCommitTxnMessageV2(commitMsg))
	require.NoError(t, err)
	return txnMsg
}

// TestObserveStagesTxnIdempotencyRecord covers the shape an observer actually
// sees for a multi-message insert. The scanner packs begin + bodies + commit
// into ONE MessageTypeTxn message, and the assembly copies only the trace
// context off the commit -- the idempotency key stays on the commit
// sub-message. Reading only Insert/CommitTxn would stage nothing here, so the
// key would be absent from the window after a restart.
func TestObserveStagesTxnIdempotencyRecord(t *testing.T) {
	manager, _ := newTestManagerWithStore(t)
	ctx := context.Background()
	require.NoError(t, manager.Restore(ctx))

	txnMsg := newTestIdempotentTxnMessage(t, "v1", 100, "txn-key", [][]int64{{1, 2}, {3}})
	manager.ObserveMessage(ctx, txnMsg)

	manager.mu.Lock()
	require.Len(t, manager.pending, 1, "the txn must stage exactly one record")
	staged := manager.pending[0]
	manager.mu.Unlock()

	assert.Equal(t, "txn-key", staged.idempotency.GetKey())
	// The per-body results are merged in append order, reproducing what the
	// interceptor built in memory and handed to the window.
	assert.Equal(t, []uint32{0, 1, 2}, staged.idempotency.GetRowOffsets())
	assert.Equal(t, []int64{1, 2, 3}, staged.insert.GetIds().GetIntId().GetData())

	// It is readable back as one record, so recovery rebuilds the window with it.
	sections, err := manager.ReadIdempotencyEntries(ctx, "v1", 0, 1000)
	require.NoError(t, err)
	require.Len(t, sections.Inserts, 1)
	require.Len(t, sections.Idempotency, 1)
	assert.Equal(t, "txn-key", sections.Idempotency[0].GetKey())
	assert.Equal(t, []int64{1, 2, 3}, sections.Inserts[0].GetIds().GetIntId().GetData())
}

// A keyless transaction still contributes one committed insert fact.
func TestObserveStagesKeylessTxn(t *testing.T) {
	manager, _ := newTestManagerWithStore(t)
	ctx := context.Background()
	require.NoError(t, manager.Restore(ctx))

	txnMsg := newTestIdempotentTxnMessage(t, "v1", 100, "", [][]int64{{1, 2}})
	manager.ObserveMessage(ctx, txnMsg)

	manager.mu.Lock()
	defer manager.mu.Unlock()
	require.Len(t, manager.pending, 1)
	assert.Empty(t, manager.pending[0].idempotency.GetKey())
	assert.Equal(t, txnMsg.TimeTick(), manager.pending[0].insert.GetSourceTimetick())
}

func observeMessage(t *testing.T, manager *Manager, msg message.ImmutableMessage) {
	t.Helper()
	manager.ObserveMessage(context.Background(), msg)
}

func TestObserveMessageStagesIdempotentInserts(t *testing.T) {
	ctx := context.Background()
	manager, store := newTestManagerWithStore(t)
	vchannel := "by-dev-rootcoord-dml_0_40451v0"

	observeMessage(t, manager, newTestIdempotentInsertMessage(t, vchannel, 100, "key-a", []int64{1, 2}, []uint32{0, 1}))
	// Keyless writes retain their position between keyed writes.
	observeMessage(t, manager, newTestIdempotentInsertMessage(t, vchannel, 101, "", []int64{3}, nil))
	observeMessage(t, manager, newTestIdempotentInsertMessage(t, vchannel, 102, "key-b", []int64{4}, []uint32{0}))

	manager.mu.Lock()
	staged := len(manager.pending)
	manager.mu.Unlock()
	require.Equal(t, 3, staged, "all committed inserts are staged")

	sc := manager.seal()
	require.NotNil(t, sc)
	err := persistSummary(ctx, manager)
	require.NoError(t, err)

	got, err := manager.ReadIdempotencyEntries(ctx, vchannel, 0, math.MaxUint64)
	require.NoError(t, err)
	records, err := idempotencyview.RecordsFromSections(got.Idempotency, got.Inserts)
	require.NoError(t, err)
	require.Len(t, records, 3)
	assert.Equal(t, "key-a", records[0].IdempotencyKey)
	assert.Equal(t, []int64{1, 2}, records[0].InsertResult.GetIds().GetIntId().GetData())
	assert.Equal(t, []uint32{0, 1}, records[0].InsertResult.GetRowOffsets())
	assert.Empty(t, records[1].IdempotencyKey)
	assert.Equal(t, uint64(101), records[1].SourceTimeTick)
	assert.Equal(t, "key-b", records[2].IdempotencyKey)

	_ = store
}

func TestSummaryValidatesLegacyReplicatedTxnBeforeRestoringKey(t *testing.T) {
	source := message.AsImmutableTxnMessage(newTestIdempotentTxnMessage(t, "v1", 100, "key", [][]int64{{7}, {8}}))
	rh := &message.ReplicateHeader{
		ClusterID: "source", VChannel: "v1", TimeTick: 100,
		MessageID: walimplstest.NewTestMessageID(2), LastConfirmedMessageID: walimplstest.NewTestMessageID(1),
	}
	for _, tc := range []struct {
		count         uint64
		missingResult bool
		key           string
	}{
		{count: 0},
		{count: 3},
		{count: 3, missingResult: true},
		{count: 2, key: "key"},
	} {
		builder := message.NewImmutableTxnMessageBuilder(message.MustAsImmutableBeginTxnMessageV2(source.Begin()))
		require.NoError(t, source.RangeOver(func(body message.ImmutableMessage) error {
			builder.Add(body)
			return nil
		}))
		if tc.missingResult {
			builder.Add(plainSummaryInsert(103))
		}
		commit := message.NewCommitTxnMessageBuilderV2().WithVChannel("v1").
			WithHeader(&message.CommitTxnMessageHeader{BodyCnt: tc.count}).WithBody(&message.CommitTxnMessageBody{}).
			WithIdempotencyKey("key").MustBuildMutable().WithTxnContext(*source.Commit().TxnContext()).
			WithReplicateHeader(rh).WithTimeTick(source.TimeTick()).WithLastConfirmed(source.LastConfirmedMessageID()).
			IntoImmutableMessage(source.MessageID())
		txn, err := builder.Build(message.MustAsImmutableCommitTxnMessageV2(commit))
		require.NoError(t, err)
		keys, fact, err := insertSummaryOf(t.Context(), txn)
		require.NoError(t, err)
		require.NotNil(t, fact)
		require.Equal(t, tc.key, keys.GetKey())
		if tc.key == "" {
			require.Nil(t, fact.GetIds())
		} else {
			require.Equal(t, []int64{7, 8}, fact.GetIds().GetIntId().GetData())
		}
	}
}

func TestIdempotencyKeyOfIsGatedByOriginAndType(t *testing.T) {
	vchannel := "by-dev-rootcoord-dml_0_40451v0"

	keyed := newTestIdempotentInsertMessage(t, vchannel, 100, "key-a", []int64{1}, []uint32{0})
	keyRecord, _, err := insertSummaryOf(t.Context(), keyed)
	require.NoError(t, err)
	assert.Equal(t, "key-a", keyRecord.GetKey())

	// A replicated insert preserves the SOURCE cluster's key and insert result.
	// Both are remembered, so a window rebuilt after a restart can answer a
	// client retry on a promoted cluster. The replicate interceptor never
	// consults the window for a replicated append, so the record cannot drive
	// one down the duplicate path.
	header := &message.InsertMessageHeader{CollectionId: 1}
	message.SetInsertHeaderIdempotentInsertResult(header, &messagespb.IdempotentInsertResult{
		RowOffsets: []uint32{0},
		Ids:        &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{7}}}},
	})
	buildReplicated := func() message.ImmutableMessage {
		return message.NewInsertMessageBuilderV1().
			WithVChannel(vchannel).
			WithHeader(header).
			WithBody(&msgpb.InsertRequest{Base: &commonpb.MsgBase{MsgType: commonpb.MsgType_Insert}}).
			WithIdempotencyKey("key-from-source").
			MustBuildMutable().
			WithReplicateHeader(&message.ReplicateHeader{
				ClusterID:              "source-cluster",
				MessageID:              walimplstest.NewTestMessageID(100),
				LastConfirmedMessageID: walimplstest.NewTestMessageID(99),
				VChannel:               vchannel,
				TimeTick:               100,
			}).
			WithTimeTick(101).
			WithLastConfirmed(walimplstest.NewTestMessageID(101)).
			IntoImmutableMessage(walimplstest.NewTestMessageID(102))
	}
	replicated := buildReplicated()

	keys, insert, err := insertSummaryOf(t.Context(), replicated)
	require.NoError(t, err)
	require.NotNil(t, keys)
	assert.Equal(t, "key-from-source", keys.GetKey())
	require.NotNil(t, insert)
	assert.Equal(t, replicated.TimeTick(), insert.GetSourceTimetick())
	assert.Equal(t, []int64{7}, insert.GetIds().GetIntId().GetData())
	header.IdempotentResult.RowOffsets = []uint32{0, 1}
	keys, insert, err = insertSummaryOf(t.Context(), buildReplicated())
	require.NoError(t, err)
	require.Empty(t, keys.GetKey())
	require.Nil(t, insert.GetIds())

	// The key property alone must not materialize a record for a type the
	// append path never deduplicates.
	deleteMsg := newTestDeleteMessage(t, vchannel, 103, 10, 1)
	keyRecord, _, err = insertSummaryOf(t.Context(), deleteMsg)
	require.NoError(t, err)
	assert.Nil(t, keyRecord)
}

func TestStagedRecordSizeChargesTheRecordNotTheMessage(t *testing.T) {
	// An insert message carries the whole row; the record keeps only the key,
	// the offsets and the primary keys. Charging the message would seal chunks
	// orders of magnitude too early.
	vchannel := "by-dev-rootcoord-dml_0_40451v0"
	msg := newTestIdempotentInsertMessage(t, vchannel, 100, "key-a", []int64{1, 2}, []uint32{0, 1})
	keys, insert, err := insertSummaryOf(context.Background(), msg)
	require.NoError(t, err)
	require.NotNil(t, insert)

	record := &stagedRecord{idempotency: keys, insert: insert}
	assert.Less(t, stagedRecordSize(msg, record), uint64(msg.EstimateSize()))

	// A record with no idempotency halves has nothing of its own to charge, so
	// it falls back to the message size.
	keylessMsg := newTestDeleteMessage(t, vchannel, 101, 10, 1)
	assert.Equal(t, uint64(keylessMsg.EstimateSize()), stagedRecordSize(keylessMsg, &stagedRecord{}))
}

// Retired-term orphans are discovered independently of retained references.
// This tests local cleanup after handoff, not cross-owner GC exclusion.
func TestGCSweepsRetiredTermObjects(t *testing.T) {
	ctx := context.Background()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	pchannel := "by-dev-rootcoord-dml_0_40451v0"

	// Term 1 persists one chunk and publishes its manifest.
	store1 := NewStore(cm, pchannel, 1)
	manager1 := newTestManager(t, store1, 1<<30)
	require.NoError(t, manager1.Restore(ctx))
	var unused bool
	flushObserved(t, manager1, "v1", 100, &unused)

	// Term 2 takes over and seals the inheritance.
	store2 := NewStore(cm, pchannel, 2)
	manager2 := NewManager(ManagerConfig{
		Runtime:           moduleapi.Runtime{Scheduler: &recordingScheduler{}},
		PChannel:          pchannel,
		Term:              2,
		Store:             store2,
		MaxRetentionBytes: 1 << 30,
	})
	require.NoError(t, manager2.Restore(ctx))
	require.Len(t, manager2.Manifest().GetChunks(), 1)

	// Term 1, unaware it is fenced, writes one more chunk AFTER that probe. It
	// lands at the same generation term 2 will claim, under its own term, so
	// the two objects coexist and no manifest names term 1's.
	_, _, err := store1.WriteChunk(ctx, 1, writeSections(map[string][]uint64{"v1": {200}}), testRecordCoverage(writeSections(map[string][]uint64{"v1": {200}})))
	require.NoError(t, err)
	orphanKey := store1.ChunkKey(1)
	exists, err := cm.Exist(ctx, orphanKey)
	require.NoError(t, err)
	require.True(t, exists)

	// Term 2 writes its own chunk. A capacity floor of that chunk lets GC retire
	// term 1's last chunk, which is what makes term 1 unreachable.
	flushObserved(t, manager2, "v1", 300, &unused)
	require.Len(t, manager2.Manifest().GetChunks(), 2)
	manager2.cfg.MaxRetentionBytes = manager2.Manifest().Chunks[1].ObjectSize
	require.NoError(t, gcSummary(ctx, manager2))

	manager2.OrphanGCOnce()
	require.NoError(t, drainSummary(ctx, manager2))
	chunks := manager2.Manifest().GetChunks()
	require.Len(t, chunks, 1)
	assert.Equal(t, int64(2), chunks[0].GetTerm())

	exists, err = cm.Exist(ctx, orphanKey)
	require.NoError(t, err)
	assert.False(t, exists, "the orphan of the retired term is collected")

	_, found, err := store1.ReadManifest(ctx)
	require.NoError(t, err)
	assert.False(t, found, "the retired term's manifest goes with it")
	_, found, err = store2.ReadManifest(ctx)
	require.NoError(t, err)
	assert.True(t, found, "this term's own manifest stays")
}

// persistSummary executes scheduled work synchronously only in this test harness.
func persistSummary(ctx context.Context, manager *Manager) error {
	manager.requestSeal()
	return drainSummary(ctx, manager)
}

func gcSummary(ctx context.Context, manager *Manager) error {
	if err := manager.GCOnce(ctx); err != nil {
		return err
	}
	return drainSummary(ctx, manager)
}

func drainSummary(ctx context.Context, manager *Manager) error {
	scheduler := manager.cfg.Runtime.Scheduler.(*recordingScheduler)
	scheduler.drainMu.Lock()
	defer scheduler.drainMu.Unlock()
	for {
		manager.mu.Lock()
		terminal := manager.terminalErr
		manager.mu.Unlock()
		if terminal != nil {
			return terminal
		}
		scheduler.mu.Lock()
		tasks := append([]nodescheduler.Task(nil), scheduler.tasks...)
		scheduler.mu.Unlock()
		progress := false
		for _, task := range tasks {
			if task.(interface{ Done() bool }).Done() {
				continue
			}
			if err := task.Execute(ctx); err != nil {
				if err == nodescheduler.ErrDelay {
					continue
				}
				return err
			}
			progress = true
		}
		if !progress {
			return nil
		}
	}
}

func TestMaterializedViewInsertSummaryPersistsWithSource(t *testing.T) {
	manager, store := newTestManagerWithStore(t)
	src := newTestIdempotentInsertMessage(t, "source", 100, "client-key", []int64{1, 2, 3}, nil)
	ids := func(keys ...int64) *schemapb.IDs {
		return &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: keys}}}
	}
	manager.ObserveMessageWithTargets(t.Context(), src, map[string]*schemapb.IDs{"hits": ids(1, 3), "empty": ids()})
	persist(t, manager)
	sections, _, err := store.ReadChunk(t.Context(), 0, 1)
	require.NoError(t, err)
	require.Len(t, sections["source"].Idempotency, 1)
	for channel, keys := range map[string][]int64{"hits": {1, 3}, "empty": nil} {
		s := sections[channel]
		require.Len(t, s.Inserts, 1)
		require.Equal(t, keys, s.Inserts[0].Ids.GetIntId().GetData())
		require.Equal(t, src.TimeTick(), s.Inserts[0].SourceTimetick)
		require.True(t, proto.Equal(s.Inserts[0].SourceMessageId, sections["source"].Inserts[0].SourceMessageId))
		require.Empty(t, s.Idempotency)
	}
}
