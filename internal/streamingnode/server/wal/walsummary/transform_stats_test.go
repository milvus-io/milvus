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
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

func TestTransformStatisticsAcrossStorageAndGC(t *testing.T) {
	ctx := context.Background()
	m, store := newTransformTestManagerWithStore(t)
	m.ObserveMessage(ctx, newTestDeleteMessage(t, "v1", 100, 10, 1, 2))
	require.NoError(t, persistSummary(ctx, m))
	m.ObserveMessage(ctx, newTestDeleteMessage(t, "v1", 200, 10, 3, 4, 5))
	sealed := m.seal()
	m.ObserveMessage(ctx, newTestDeleteMessage(t, "v1", 300, 10, 6))
	observeReadBarrier(m, 400)
	want := m.TransformStats("v1", 0, math.MaxUint64)
	require.Equal(t, want.Bytes, want.UpperBytes)
	require.EqualValues(t, 6, want.Rows)
	require.Equal(t, want.Rows, want.UpperRows)
	require.Equal(t, uint64(100), want.FirstTimeTick)
	require.Equal(t, uint64(300), want.LastTimeTick)
	batch, err := m.ReadTransform(ctx, "v1", 0, 400, ReadLimits{})
	require.NoError(t, err)
	var bytes uint64
	for _, entry := range batch.Entries {
		bytes += uint64(proto.Size(entry))
	}
	require.Equal(t, bytes, want.Bytes)
	require.Equal(t, uint64(proto.Size(batch.Entries[1])), m.TransformStats("v1", 100, 250).Bytes)
	require.Equal(t, TransformStats{}, m.TransformStats("v1", 200, 100))
	require.Equal(t, TransformStats{}, m.TransformStats("absent", 0, 400))
	require.NoError(t, m.writeChunk(ctx, sealed))
	require.Equal(t, want, m.TransformStats("v1", 0, 400))
	require.NoError(t, persistSummary(ctx, m))
	restored := newTestManager(t, store, 1<<30)
	require.NoError(t, restored.Restore(ctx))
	require.Equal(t, want, restored.TransformStats("v1", 0, 400))
	// Restored records are skipped on replay, including their statistics.
	restored.ObserveMessage(ctx, newTestDeleteMessage(t, "v1", 300, 10, 6))
	require.Equal(t, want, restored.TransformStats("v1", 0, 400))
	restored.cfg.MaxRetentionBytes = 0
	restored.AdvanceGCTimeTick("v1", 100)
	restored.SetDataViewRetention("v1", 100)
	require.NoError(t, gcSummary(ctx, restored))
	require.Equal(t, want.Bytes-uint64(proto.Size(batch.Entries[0])), restored.TransformStats("v1", 100, 400).Bytes)
	restored.AdvanceGCTimeTick("v1", 400)
	restored.SetDataViewRetention("v1", 400)
	require.NoError(t, gcSummary(ctx, restored))
	require.Equal(t, TransformStats{}, restored.TransformStats("v1", 400, 500))
	restored.ObserveMessage(ctx, newTestDeleteMessage(t, "v1", 500, 10, 7))
	require.Positive(t, restored.TransformStats("v1", 400, 500).Bytes)
}

func TestMaterializationBacklogSurvivesPersistenceAndRestart(t *testing.T) {
	ctx := context.Background()
	now := time.Now()
	first := tsoutil.ComposeTSByTime(now.Add(-2 * time.Minute))
	last := tsoutil.ComposeTSByTime(now.Add(-time.Second))
	m, store := newTransformTestManagerWithStore(t)
	requests := map[string]uint64{}
	request := func(vc string, tt uint64) { requests[vc] = tt }
	m.cfg.RequestMaterialization = request
	m.ObserveMessage(ctx, newTestDeleteMessage(t, "v1", first, 10, 1))
	m.ObserveMessage(ctx, newTestDeleteMessage(t, "v1", last, 10, 2))
	m.requestMaterializationBacklog(context.Background(), now, 3*time.Minute)
	require.Empty(t, requests)
	m.requestMaterializationBacklog(context.Background(), now, time.Minute)
	require.Equal(t, last, requests["v1"])
	clear(requests)
	require.NotNil(t, m.seal())
	m.requestMaterializationBacklog(context.Background(), now, time.Minute)
	require.Equal(t, last, requests["v1"], "sealing preserves the outstanding backlog")
	clear(requests)
	require.NoError(t, persistSummary(ctx, m))
	require.Empty(t, requests, "upload does not itself request materialization")
	require.Empty(t, m.pending)
	restored := newTestManager(t, store, 1<<30)
	restored.cfg.RequestMaterialization = request
	require.NoError(t, restored.Restore(ctx))
	restored.requestMaterializationBacklog(context.Background(), now, time.Minute)
	require.Equal(t, last, requests["v1"], "durable backlog retains its original age")
	clear(requests)
	// Output completion suppresses new requests, but does not authorize GC.
	restored.ReportMaterialized("v1", last)
	restored.ReportMaterialized("v1", first)
	restored.requestMaterializationBacklog(context.Background(), now, time.Minute)
	require.Empty(t, requests)
	restored.cfg.MaxRetentionBytes = 0
	require.NoError(t, gcSummary(ctx, restored))
	require.Len(t, restored.Manifest().GetChunks(), 1)
	restored.RestoreTransformGCTimeTicks(map[string]*streamingpb.VChannelMeta{"v1": {TransformMaterializedTimeTick: last}})
	restored.SetDataViewRetention("v1", last)
	require.NoError(t, gcSummary(ctx, restored))
	require.Empty(t, restored.Manifest().GetChunks())
}

func TestRetentionBacklogRequestsOnlyOldestBlockingChunk(t *testing.T) {
	m, _ := newTransformTestManagerWithStore(t)
	var unused bool
	flushTransform(t, m, "v1", 100, &unused)
	flushTransform(t, m, "v1", 200, &unused)
	requests := map[string]uint64{}
	m.cfg.RequestMaterialization = func(vc string, tt uint64) {
		// Callback may re-enter Summary through VChannel capacity checks.
		require.Positive(t, m.TransformStats(vc, 0, tt).Bytes)
		requests[vc] = tt
	}
	m.cfg.MaxRetentionBytes = 0
	m.requestMaterializationBacklog(context.Background(), time.Now(), 0)
	require.Equal(t, uint64(100), requests["v1"])
	clear(requests)
	m.ReportMaterialized("v1", 100)
	m.requestMaterializationBacklog(context.Background(), time.Now(), 0)
	require.Empty(t, requests, "wait for metadata/GC instead of draining later chunks")
	m.AdvanceGCTimeTick("v1", 100)
	m.SetDataViewRetention("v1", 100)
	require.NoError(t, gcSummary(context.Background(), m))
	m.requestMaterializationBacklog(context.Background(), time.Now(), 0)
	require.Equal(t, uint64(200), requests["v1"])
	clear(requests)
	m.terminalErr = ErrStoreCorrupted
	m.requestMaterializationBacklog(context.Background(), time.Now(), time.Nanosecond)
	require.Empty(t, requests)
}

func TestValidateTransformStatistics(t *testing.T) {
	m, _ := newTransformTestManagerWithStore(t)
	m.ObserveMessage(context.Background(), newTestDeleteMessage(t, "v1", 100, 10, 1))
	m.ObserveMessage(context.Background(), newTestDeleteMessage(t, "v1", 200, 10, 2))
	require.NoError(t, persistSummary(context.Background(), m))
	valid := m.Manifest().GetChunks()[0].GetVchannels()[0]
	require.NoError(t, validateTransformIndex(valid))
	for _, damage := range []func(*streamingpb.VChannelSummaryChunkIndex){
		func(i *streamingpb.VChannelSummaryChunkIndex) { i.Transform.Ref = nil },
		func(i *streamingpb.VChannelSummaryChunkIndex) { i.Transform.TotalSize = 0 },
		func(i *streamingpb.VChannelSummaryChunkIndex) { i.Transform.StartTimeTick = 201 },
		func(i *streamingpb.VChannelSummaryChunkIndex) { i.Transform.EndTimeTick = 0 },
		func(i *streamingpb.VChannelSummaryChunkIndex) { i.Transform.EndTimeTick = 201 },
	} {
		index := proto.Clone(valid).(*streamingpb.VChannelSummaryChunkIndex)
		damage(index)
		require.ErrorIs(t, validateTransformIndex(index), ErrStoreCorrupted)
	}
}

func TestZeroPrimaryKeyDeletePersistsAndRestores(t *testing.T) {
	ctx := t.Context()
	m, store := newTransformTestManagerWithStore(t)
	zeroPKDelete := message.NewDeleteMessageBuilderV1().
		WithVChannel("v1").
		WithHeader(&message.DeleteMessageHeader{CollectionId: 1}).
		WithBody(&msgpb.DeleteRequest{PartitionID: 10, NumRows: 0}).
		MustBuildMutable().
		WithTimeTick(100).
		IntoImmutableMessage(walimplstest.NewTestMessageID(100))
	m.ObserveMessage(ctx, zeroPKDelete)
	require.NoError(t, persistSummary(ctx, m))
	idx := m.Manifest().GetChunks()[0].GetVchannels()[0]
	require.Positive(t, idx.GetTransform().GetTotalSize())
	require.Zero(t, idx.GetTransform().GetTotalRows())
	require.NoError(t, validateTransformIndex(idx))

	recovered := newTestManager(t, nextTermStore(store), 0)
	require.NoError(t, recovered.Restore(ctx))
	stats := recovered.TransformStats("v1", 0, 100)
	require.Equal(t, idx.GetTransform().GetTotalSize(), stats.Bytes)
	require.Zero(t, stats.Rows)
}

func TestRestoredLifecycleStillPinsUnfinishedMaterialization(t *testing.T) {
	for _, state := range []streamingpb.VChannelState{streamingpb.VChannelState_VCHANNEL_STATE_DROPPED, streamingpb.VChannelState_VCHANNEL_STATE_TOMBSTONED} {
		t.Run(state.String(), func(t *testing.T) {
			m, store := newTransformTestManagerWithStore(t)
			var unused bool
			flushTransform(t, m, "v1", 100, &unused)
			recovered := newTestManager(t, store, 0)
			require.NoError(t, recovered.Restore(context.Background()))
			recovered.RestoreTransformGCTimeTicks(map[string]*streamingpb.VChannelMeta{"v1": {State: state, CheckpointTimeTick: 200, TransformMaterializedTimeTick: 50}})
			require.NoError(t, gcSummary(context.Background(), recovered))
			require.Len(t, recovered.Manifest().GetChunks(), 1, "lifecycle state cannot discard outstanding Delete@100")
			var requested uint64
			recovered.cfg.RequestMaterialization = func(_ string, tt uint64) { requested = tt }
			recovered.requestMaterializationBacklog(context.Background(), time.Now(), time.Minute)
			require.Equal(t, uint64(100), requested)
			batch, err := recovered.ReadTransform(context.Background(), "v1", 50, 200, ReadLimits{})
			require.NoError(t, err)
			require.Len(t, batch.Entries, 1)
			recovered.AdvanceGCTimeTick("v1", 200)
			recovered.SetDataViewRetention("v1", 200)
			require.NoError(t, gcSummary(context.Background(), recovered))
			require.Empty(t, recovered.Manifest().GetChunks())
		})
	}
}

func TestBacklogWorkerRequestsAlreadyPersistedDeletes(t *testing.T) {
	m, _ := newTransformTestManagerWithStore(t)
	var unused bool
	flushTransform(t, m, "v1", 100, &unused)
	require.Empty(t, m.pending)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	var requested uint64
	m.cfg.RequestMaterialization = func(vc string, tt uint64) {
		require.Equal(t, "v1", vc)
		requested = tt
		cancel()
	}
	m.Run(ctx, time.Millisecond, nil)
	require.Equal(t, uint64(100), requested, "idle cold backlog is driven by the existing Summary worker")
}

func TestPartialTransformSectionBoundsAndBacklogAge(t *testing.T) {
	ctx := context.Background()
	now := time.Now()
	old := tsoutil.ComposeTSByTime(now.Add(-2 * time.Minute))
	recent := tsoutil.ComposeTSByTime(now.Add(-time.Second))
	m, _ := newTransformTestManagerWithStore(t)
	var requested uint64
	m.cfg.RequestMaterialization = func(_ string, through uint64) { requested = through }
	m.ObserveMessage(ctx, newTestDeleteMessage(t, "v1", old, 10, 1))
	m.ObserveMessage(ctx, newTestDeleteMessage(t, "v1", recent, 10, 2))
	require.NoError(t, persistSummary(ctx, m))
	full := m.TransformStats("v1", 0, recent)
	partial := m.TransformStats("v1", old, recent)
	require.Positive(t, full.Bytes)
	require.Equal(t, full.Bytes, full.UpperBytes)
	require.Zero(t, partial.Bytes)
	require.Equal(t, full.Bytes, partial.UpperBytes)
	m.ReportMaterialized("v1", old)
	m.requestMaterializationBacklog(ctx, now, time.Minute)
	require.Zero(t, requested, "consumed old records must not age the remaining section")
	m.requestMaterializationBacklog(ctx, now.Add(2*time.Minute), time.Minute)
	require.Equal(t, recent, requested)
}

// linearTransformStats is the pre-index scan, deliberately independent of
// durableTransforms and the sealed chunk range checks.
func linearTransformStats(m *Manager, vc string, after, through uint64) TransformStats {
	m.mu.Lock()
	defer m.mu.Unlock()
	upper := min(through, m.readableThrough)
	if upper <= after {
		return TransformStats{}
	}
	var stats TransformStats
	for _, chunk := range m.manifest.GetChunks() {
		for _, index := range chunk.GetVchannels() {
			if index.GetVchannel() == vc && index.GetTransform() != nil {
				stats.add(index.GetTransform(), after, upper)
			}
		}
	}
	for _, chunk := range m.pendingSealed {
		stats.addPrefix(chunk.TransformPrefix[vc], after, upper)
	}
	stats.addPrefix(m.pendingTransformPrefix[vc], after, upper)
	return stats
}

func TestTransformStatsIndexLifecycle(t *testing.T) {
	ctx := t.Context()
	m, store := newTransformTestManagerWithStore(t)
	check := func() {
		t.Helper()
		for _, vc := range []string{"v1", "v2", "dropped", "absent"} {
			for after := uint64(0); after <= 60; after += 3 {
				for through := after; through <= 65; through += 5 {
					require.Equal(t, linearTransformStats(m, vc, after, through), m.TransformStats(vc, after, through),
						"%s (%d,%d]", vc, after, through)
				}
			}
		}
	}

	var sealed []*SealedChunk
	for base := uint64(0); base < 60; base += 10 {
		m.ObserveMessage(ctx, plainSummaryInsert(base+1))
		m.ObserveMessage(ctx, newTestDeleteMessage(t, "v2", base+2, 1, 1))
		if base < 30 {
			m.ObserveMessage(ctx, newTestDeleteMessage(t, "dropped", base+3, 1, 2))
		}
		if base%20 == 0 {
			m.ObserveMessage(ctx, newTestDeleteMessage(t, "v1", base+5, 1, 3))
		}
		m.ObserveMessage(ctx, newTestDeleteMessage(t, "v2", base+8, 1, 4, 5))
		observeReadBarrier(m, base+10)
		check()
		sealed = append(sealed, m.seal())
		check()
	}
	for _, i := range []int{2, 0, 4, 1, 5, 3} {
		require.NoError(t, m.writeChunk(ctx, sealed[i]))
		check()
	}
	require.NoError(t, drainSummary(ctx, m))
	require.Len(t, m.durableTransforms["v2"], 6)
	require.Len(t, m.durableTransforms["v1"], 3)

	m = newTestManager(t, nextTermStore(store), 0)
	require.NoError(t, m.Restore(ctx))
	require.NoError(t, drainSummary(ctx, m))
	check()
	require.False(t, m.CanCleanupVChannel("dropped", 30))
	m.AdvanceGCTimeTick("dropped", 30)
	m.AdvanceGCTimeTick("v1", 60)
	m.AdvanceGCTimeTick("v2", 30)
	m.SetDataViewRetention("dropped", DroppedVChannelTimeTick)
	m.SetDataViewRetention("v1", 60)
	m.SetDataViewRetention("v2", 30)
	require.NoError(t, m.GCOnce(ctx))
	require.Len(t, m.manifest.Chunks, 3)
	require.NotContains(t, m.durableTransforms, "dropped")
	require.False(t, m.CanCleanupVChannel("dropped", 30), "retirement is not published yet")
	check()
	require.NoError(t, drainSummary(ctx, m))
	require.True(t, m.CanCleanupVChannel("dropped", 30))
	require.False(t, m.CanCleanupVChannel("v2", 60))

	m.AdvanceGCTimeTick("v2", 60)
	m.SetDataViewRetention("v2", 60)
	require.NoError(t, gcSummary(ctx, m))
	require.Empty(t, m.manifest.Chunks)
	require.Empty(t, m.durableTransforms)
	require.True(t, m.CanCleanupVChannel("v2", 60))
	check()
}

// Two rounds of Deletes per chunk give each VChannel a partial-section
// boundary and a gap before the next chunk. No payloads are read by stats.
func newStatsManager(width int) *Manager {
	manifest := &streamingpb.PChannelSummaryManifest{Coverage: &streamingpb.SummaryCoverage{StartTimeTick: 1, Term: 1}}
	for generation := range 128 {
		base := manifest.Coverage.EndTimeTick
		end := base + 2*uint64(width)
		chunk := &streamingpb.PChannelSummaryChunkIndexEntry{
			Term: 1, Generation: uint64(generation), StartTimeTick: base + 1, EndTimetick: end,
		}
		for i := range width {
			start := base + uint64(i) + 1
			chunk.Vchannels = append(chunk.Vchannels, &streamingpb.VChannelSummaryChunkIndex{
				Vchannel: fmt.Sprintf("v%d", i), StartTimetick: start, EndTimetick: start + uint64(width),
				Transform: &streamingpb.VChannelSummaryTransformIndex{
					StartTimeTick: start, EndTimeTick: start + uint64(width), TotalSize: 100, TotalRows: 10,
				},
			})
		}
		manifest.Chunks = append(manifest.Chunks, chunk)
		manifest.Coverage.Generation = chunk.Generation
		manifest.Coverage.EndTimeTick = end
	}
	m := NewManager(ManagerConfig{})
	m.installSnapshot(&Snapshot{manifest: manifest})
	return m
}

func TestTransformStatsSearchBoundaries(t *testing.T) {
	m := newStatsManager(64)
	// v31 has sections [32,96], [160,224], ... in 128-tick chunks.
	for _, tc := range []struct {
		after, through uint64
		want           TransformStats
	}{
		{0, 31, TransformStats{}},
		{31, 96, TransformStats{100, 100, 10, 10, 32, 96}},
		{32, 95, TransformStats{0, 100, 0, 10, 33, 95}},
		{96, 159, TransformStats{}},
		{95, 288, TransformStats{100, 300, 10, 30, 96, 288}},
		{16351, math.MaxUint64, TransformStats{0, 100, 0, 10, 16352, 16352}},
		{16352, math.MaxUint64, TransformStats{}},
		{16384, math.MaxUint64, TransformStats{}},
		{96, 96, TransformStats{}},
		{97, 96, TransformStats{}},
		{math.MaxUint64, math.MaxUint64, TransformStats{}},
	} {
		require.Equal(t, tc.want, m.TransformStats("v31", tc.after, tc.through), "(%d,%d]", tc.after, tc.through)
	}
}

func BenchmarkTransformStats(b *testing.B) {
	for _, width := range []int{64, 256} {
		m := newStatsManager(width)
		end := m.readableThrough
		for _, query := range []struct {
			name  string
			after uint64
		}{
			{"tail", end - 2*uint64(width)}, {"full", 0},
		} {
			b.Run(fmt.Sprintf("V%d/%s/indexed", width, query.name), func(b *testing.B) {
				for b.Loop() {
					m.TransformStats("v31", query.after, end)
				}
			})
			b.Run(fmt.Sprintf("V%d/%s/linear", width, query.name), func(b *testing.B) {
				for b.Loop() {
					linearTransformStats(m, "v31", query.after, end)
				}
			})
		}
	}
}

// Each operation includes one ordered writer and a fixed number of reads.
// Include writer time so a lock that starves observation cannot win on reads alone.
func BenchmarkTransformStatsConcurrent(b *testing.B) {
	for _, readers := range []int{1, 4} {
		b.Run(fmt.Sprintf("readers%d", readers), func(b *testing.B) {
			m := newStatsManager(64)
			end := m.readableThrough
			var wg sync.WaitGroup
			b.ResetTimer()
			for i := range readers {
				vc := fmt.Sprintf("v%d", i)
				wg.Go(func() {
					for range b.N {
						for range 8 {
							m.TransformStats(vc, end-128, math.MaxUint64)
						}
					}
				})
			}
			start := time.Now()
			for i := range b.N {
				observeReadBarrier(m, end+uint64(i)+1)
			}
			writerTime := time.Since(start)
			wg.Wait()
			b.ReportMetric(float64(writerTime.Nanoseconds())/float64(b.N), "ns/write")
		})
	}
}

func TestExactStagedRangesAndLiveSealLimit(t *testing.T) {
	m, _ := newTransformTestManagerWithStore(t)
	limit := uint64(0)
	m.cfg.FlushMaxBytes = 1
	m.cfg.FlushMaxBytesFunc = func() uint64 { return limit }
	for i := uint64(1); i <= 4; i++ {
		m.ObserveMessage(t.Context(), newTestDeleteMessage(t, "v1", i*100, 10, 1, 2))
	}
	require.Empty(t, m.pendingSealed)
	partial := m.TransformStats("v1", 100, 350)
	require.EqualValues(t, 4, partial.Rows)
	require.Equal(t, partial.Rows, partial.UpperRows)
	require.Equal(t, partial.Bytes, partial.UpperBytes)
	require.EqualValues(t, 200, partial.FirstTimeTick)
	require.EqualValues(t, 300, partial.LastTimeTick)
	limit = 1
	m.ObserveMessage(t.Context(), newTestDeleteMessage(t, "v2", 500, 10, 1))
	require.Empty(t, m.pendingTransformPrefix)
	require.Len(t, m.pendingSealed, 1)
	require.Equal(t, partial, m.TransformStats("v1", 100, 350))
	require.Empty(t, m.TransformStats("v1", 0, 0))
	var evaluated []string
	m.cfg.EvaluateMaterialization = func(vc string, _ time.Time) {
		require.Positive(t, m.TransformStats(vc, 0, 500).Rows)
		evaluated = append(evaluated, vc)
	}
	m.ReportMaterialized("v2", 500)
	m.requestMaterializationBacklog(t.Context(), time.Now(), 0)
	require.Equal(t, []string{"v1"}, evaluated)
	require.NoError(t, m.writeChunk(t.Context(), m.pendingSealed[0]))
	require.Empty(t, m.pendingSealed)
	durable := m.TransformStats("v1", 100, 350)
	require.Zero(t, durable.Rows)
	require.EqualValues(t, 8, durable.UpperRows)
}

func TestDurableAgeProbeSurvivesBlockedL1(t *testing.T) {
	m, _ := newTransformTestManagerWithStore(t)
	for i := uint64(1); i <= 4; i++ {
		m.ObserveMessage(t.Context(), newTestDeleteMessage(t, "v1", i*100, 10, 1))
	}
	require.NoError(t, persistSummary(t.Context(), m))
	m.ReportMaterialized("v1", 100)
	var reads func(*Manager, context.Context, string, uint64, uint64, ReadLimits) (TransformBatch, error)
	patch := mockey.Mock((*Manager).ReadTransform).Origin(&reads).To(func(manager *Manager, ctx context.Context, vc string, after, through uint64, limits ReadLimits) (TransformBatch, error) {
		require.Equal(t, ReadLimits{MaxRows: 1, MaxBytes: 1}, limits)
		return reads(manager, ctx, vc, after, through, limits)
	}).Build()
	defer patch.UnPatch()
	requests := 0
	m.cfg.RequestMaterialization = func(vc string, through uint64) { requests++; require.EqualValues(t, 400, through) }
	for range 10 {
		m.requestMaterializationBacklog(t.Context(), time.Now(), 24*time.Hour)
	}
	require.Equal(t, 10, requests)
	require.Equal(t, 1, patch.Times())
	m.ReportMaterialized("v1", 200)
	require.Empty(t, m.backlogProbes)
	m.requestMaterializationBacklog(t.Context(), time.Now(), 24*time.Hour)
	require.Equal(t, 2, patch.Times())
	m.AdvanceGCTimeTick("v1", 300)
	require.Empty(t, m.backlogProbes)
	m.requestMaterializationBacklog(t.Context(), time.Now(), 24*time.Hour)
	require.Equal(t, 3, patch.Times())
	m.AdvanceGCTimeTick("v1", DroppedVChannelTimeTick)
	require.Empty(t, m.backlogProbes)
}

func TestTransformProbeInvalidationDuringRead(t *testing.T) {
	for _, progress := range []string{"materialized", "persisted", "drop"} {
		t.Run("backlog/"+progress, func(t *testing.T) {
			ctx := t.Context()
			m, _ := newTransformTestManagerWithStore(t)
			m.ObserveMessage(ctx, newTestDeleteMessage(t, "v1", 100, 10, 1))
			m.ObserveMessage(ctx, newTestDeleteMessage(t, "v1", 200, 10, 2))
			require.NoError(t, persistSummary(ctx, m))
			// The snapshot remains readable across GC. Pause after decoding, before
			// oldestDelete can cache the result of this partial-section read.
			decoded, resume := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(resume) })
			var decode func([]byte, uint64, *streamingpb.VChannelSummaryChunkIndex) ([]*streamingpb.VChannelSummaryTransformRecord, error)
			patch := mockey.Mock(unmarshalTransformSection).Origin(&decode).To(func(data []byte, end uint64, index *streamingpb.VChannelSummaryChunkIndex) ([]*streamingpb.VChannelSummaryTransformRecord, error) {
				records, err := decode(data, end, index)
				close(decoded)
				<-resume
				return records, err
			}).Build()
			defer patch.UnPatch()
			done := make(chan struct{})
			var first uint64
			go func() {
				defer close(done)
				c := &backlogCandidate{after: 0, stats: m.TransformStats("v1", 0, 100)}
				first = m.oldestDelete(ctx, "v1", c)
			}()
			defer func() { unblock(); <-done }()
			select {
			case <-decoded:
			case <-done:
				t.Fatalf("probe returned before decoding")
			}
			switch progress {
			case "materialized":
				m.ReportMaterialized("v1", 200)
			case "persisted":
				m.AdvanceGCTimeTick("v1", 200)
			case "drop":
				m.cfg.MaxRetentionBytes = 0
				m.AdvanceGCTimeTick("v1", 200)
				m.SetDataViewRetention("v1", DroppedVChannelTimeTick)
				require.NoError(t, m.GCOnce(ctx))
				require.NoError(t, m.manifestTask.Execute(ctx))
				require.True(t, m.CanCleanupVChannel("v1", 200))
				m.AdvanceGCTimeTick("v1", DroppedVChannelTimeTick)
			}
			unblock()
			<-done
			require.EqualValues(t, 100, first)
			require.NotContains(t, m.backlogProbes, "v1")
		})
	}
}
