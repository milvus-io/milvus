package idf

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/queryresource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
)

func newTestGrowing(t *testing.T) *growingRuntime {
	t.Helper()
	schema := fieldTestSchema(1, 102)
	g, err := newGrowingRuntime(t.Context(), &Provider{}, walview.VChannelWALView{
		Schema: schema, RequiredFields: testRequiredFields(schema), CollectionID: 1, VChannel: "v1",
		SegmentSnapshot: walview.VisibleSegmentSnapshot{DataVersion: qviews.DataVersion{StreamingVersion: 10}},
	})
	require.NoError(t, err)
	t.Cleanup(g.Close)
	return g
}

func growingTestView(r *growingRuntime, version qviews.DataVersion) *viewBinding {
	field := &fieldResource{key: fieldKey{fieldID: 102}, growing: r}
	return &viewBinding{
		manager: &StatsManager{}, meta: &viewpb.QueryViewMeta{Version: &viewpb.QueryViewVersion{DataVersion: version.IntoProto()}},
		fields: []*fieldResource{field}, byField: map[int64]*viewFieldStats{102: {resource: field}},
	}
}

func TestGrowingConcurrentSealCleanupAndQueries(t *testing.T) {
	ctx := t.Context()
	g := newTestGrowing(t)
	sealed := qviews.DataVersion{StreamingVersion: 11}
	b := growingTestView(g, sealed)
	const segments = 256
	for i := range segments {
		g.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: bm25Insert(t, int64(i+1), 2)})
	}
	flush := message.NewManualFlushMessageBuilderV2().WithVChannel("v1").WithHeader(&message.ManualFlushMessageHeader{}).WithBody(&message.ManualFlushMessageBody{}).MustBuildMutable().WithTimeTick(20).WithLastConfirmedUseMessageID().IntoImmutableMessage(rmq.NewRmqID(20))
	g.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: flush})
	var wg sync.WaitGroup
	wg.Go(func() {
		for id := int64(1); id <= segments; id++ {
			g.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{SegmentSealed: &walview.SegmentSealedEvent{SegmentID: id, SealedAtDataVersion: sealed}})
			if id%16 == 0 {
				g.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: flush})
			}
		}
	})
	wg.Go(func() { g.advanceFloor(sealed) })
	wg.Go(func() {
		for range 64 {
			_, err := b.BuildIDFBatch(ctx, []queryresource.IDFRequest{{FieldID: 102}})
			assert.NoError(t, err)
		}
	})
	wg.Wait()
	require.Empty(t, g.growingStore.segments)
	g.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: bm25Insert(t, 2000, 4)})
	batch, err := b.BuildIDFBatch(ctx, []queryresource.IDFRequest{{FieldID: 102}})
	require.NoError(t, err)
	require.Equal(t, 4.0, batch[0].Avgdl)
}

func TestIDFSealedLookupDoesNotBlockWALEvents(t *testing.T) {
	growing := newTestGrowing(t)
	b := growingTestView(growing, growing.floor)
	lookups := 0
	var original func(*viewFieldStats, []uint32) fieldQueryStats
	patch := mockey.Mock((*viewFieldStats).sealedStats).Origin(&original).To(func(field *viewFieldStats, terms []uint32) fieldQueryStats {
		lookups++
		require.True(t, b.manager.mu.TryLock())
		b.manager.mu.Unlock()
		require.True(t, growing.mu.TryLock())
		growing.mu.Unlock()
		return original(field, terms)
	}).Build()
	defer patch.UnPatch()
	results, err := b.BuildIDFBatch(t.Context(), []queryresource.IDFRequest{{FieldID: 102}, {FieldID: 102}})
	require.NoError(t, err)
	require.Len(t, results, 2)
	require.Equal(t, 1, lookups)
}

func TestGrowingInsertConversionDoesNotBlockQueries(t *testing.T) {
	r := newTestGrowing(t)
	b := growingTestView(r, r.floor)
	ctx := context.Background()
	r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: bm25Insert(t, 20, 2)})
	started, finish := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(finish) })
	defer unblock()
	var original func(*growingRuntime, context.Context, bm25Stats, walview.SegmentInsertMessage) error
	patch := mockey.Mock((*growingRuntime).collectGrowingInsertStats).Origin(&original).To(func(r *growingRuntime, ctx context.Context, stats bm25Stats, insert walview.SegmentInsertMessage) error {
		close(started)
		<-finish
		return original(r, ctx, stats, insert)
	}).Build()
	defer patch.UnPatch()
	inserted := make(chan struct{})
	msg := bm25Insert(t, 20, 6)
	go func() {
		r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: msg})
		close(inserted)
	}()
	<-started
	queried := make(chan struct{})
	go func() {
		defer close(queried)
		batch, err := b.BuildIDFBatch(ctx, []queryresource.IDFRequest{{FieldID: 102}})
		if assert.NoError(t, err) {
			assert.Equal(t, float64(2), batch[0].Avgdl, "the private delta must not be published yet")
		}
	}()
	select {
	case <-queried:
	case <-time.After(time.Second):
		unblock()
		<-inserted
		<-queried
		t.Fatal("insert conversion blocked an IDF query")
	}
	unblock()
	<-inserted
	batch, err := b.BuildIDFBatch(ctx, []queryresource.IDFRequest{{FieldID: 102}})
	require.NoError(t, err)
	require.Equal(t, float64(4), batch[0].Avgdl)
	require.Equal(t, int64(2), r.growingStore.segments[20].stats[102].NumRow())
}
