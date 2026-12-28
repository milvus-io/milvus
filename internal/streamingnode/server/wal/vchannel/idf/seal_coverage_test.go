package idf

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
)

func coveredThrough(version int64) walview.VChannelResourceEvent {
	return walview.VChannelResourceEvent{SealedVersionCovered: &walview.SealedVersionCoveredEvent{StreamingVersion: version}}
}

func TestOracleShardSealCoverage(t *testing.T) {
	for _, tc := range []struct {
		name     string
		lazy     bool
		required int64
		compact  int64
	}{
		{name: "other shard"},
		{name: "lazy other shard", lazy: true},
		{name: "compaction during second flush", required: 2, compact: 1},
		{name: "lazy compaction during second flush", lazy: true, required: 2, compact: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			base, resource := newTestOracle(t)
			view := walview.VChannelWALView{
				CollectionID: 1, VChannel: "v1", Schema: base.schema, RequiredFields: testRequiredFields(base.schema),
				SegmentSnapshot:          walview.VisibleSegmentSnapshot{DataVersion: qviews.DataVersion{StreamingVersion: max(1, tc.required)}},
				RequiredStreamingVersion: tc.required,
			}
			r, err := newOracleRuntime(ctx, base.provider, view, nil, tc.lazy)
			require.NoError(t, err)
			defer r.Close()
			require.NoError(t, r.ApplyLiveEvent(ctx, coveredThrough(tc.required)))
			require.NoError(t, r.ApplyLiveEvent(ctx, coveredThrough(0)))
			require.Equal(t, tc.required, r.appliedSealedVersion)
			require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: bm25Insert(t, 20, 2)}))
			r.growingStore.markFlushed(20)
			version := qviews.DataVersion{StreamingVersion: 2, CompactVersion: tc.compact}
			var resources []*datapb.StreamingNodeBM25Resource
			mockViewResources(t, r, &version, &resources)
			require.NoError(t, r.prepareDataVersion(ctx, version, tc.required))
			_, avg, err := r.BuildIDF(ctx, version, 102, nil)
			require.NoError(t, err)
			require.Equal(t, float64(2), avg)
			require.Contains(t, r.currentGrowing, int64(20))
			require.EqualValues(t, 1, r.currentStats[102].NumRow())

			version = qviews.DataVersion{StreamingVersion: 3}
			resources = []*datapb.StreamingNodeBM25Resource{resource(20, 2)}
			require.ErrorIs(t, r.prepareDataVersion(ctx, version, 3), nodescheduler.ErrDelay)
			require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{SegmentSealed: &walview.SegmentSealedEvent{
				SegmentID: 20, SealedAtDataVersion: version,
			}}))
			require.ErrorIs(t, r.prepareDataVersion(ctx, version, 3), nodescheduler.ErrDelay)
			require.NoError(t, r.ApplyLiveEvent(ctx, coveredThrough(3)))
			require.NoError(t, r.prepareDataVersion(ctx, version, 3))
			require.Empty(t, r.currentGrowing)
			require.EqualValues(t, 1, r.currentStats[102].NumRow())
			require.EqualValues(t, 2, r.currentStats[102].NumToken())
			require.EqualValues(t, 3, r.currentRequiredStreamingVersion)
		})
	}
}

func TestReleaseWaitsForCompactedShardSealsBeforeCapture(t *testing.T) {
	ctx := t.Context()
	base, resource := newTestOracle(t)
	base.provider.client = datapb.NewDataCoordClient(nil)
	module := &Runtime{provider: base.provider}
	defer module.Close()
	initial := qviews.DataVersion{StreamingVersion: 2}
	target := qviews.DataVersion{StreamingVersion: 3, CompactVersion: 1}
	var resources []*datapb.StreamingNodeBM25Resource
	mockViewResources(t, base, &target, &resources)
	var captures int
	view := walview.VChannelWALView{
		CollectionID: 1, VChannel: "v1", Schema: base.schema, RequiredFields: testRequiredFields(base.schema),
		SegmentSnapshot:      walview.VisibleSegmentSnapshot{DataVersion: initial},
		SyncShardAssignments: func(context.Context, int64, func(walview.VChannelResourceEvent) bool) error { return nil },
	}
	view.CaptureQueryView = func(meta *viewpb.QueryViewMeta, install func(walview.VChannelWALView)) bool {
		captures++
		snapshot := view
		snapshot.SegmentSnapshot.DataVersion = qviews.FromProtoDataVersion(meta.Version.DataVersion)
		if captures > 1 {
			require.Equal(t, target, snapshot.SegmentSnapshot.DataVersion)
			require.EqualValues(t, 3, meta.RequiredStreamingVersion)
		}
		install(snapshot)
		return true
	}
	first, err := prepareTestView(t, module, view)
	require.NoError(t, err)
	defer first.Release()
	r := first.fields[0].oracle
	require.True(t, r.sealCoverageKnown)
	require.NoError(t, module.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: bm25Insert(t, 20, 2)}))
	r.growingStore.markFlushed(20)
	resources = []*datapb.StreamingNodeBM25Resource{resource(30, 2)}
	require.ErrorIs(t, module.BeforeRelease(ctx, target, 3), nodescheduler.ErrDelay)
	next := module.BindView(first.meta)
	defer next.Release()
	require.ErrorIs(t, next.Prepare(ctx, nil), nodescheduler.ErrDelay)
	require.Equal(t, 1, captures)
	require.NoError(t, module.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{SegmentSealed: &walview.SegmentSealedEvent{
		SegmentID: 20, SealedAtDataVersion: qviews.DataVersion{StreamingVersion: 3},
	}}))
	require.ErrorIs(t, module.BeforeRelease(ctx, target, 0), nodescheduler.ErrDelay)
	require.NoError(t, module.ApplyLiveEvent(ctx, coveredThrough(3)))
	require.NoError(t, module.BeforeRelease(ctx, target, 3))
	require.NoError(t, next.Prepare(ctx, nil))
	require.Equal(t, 2, captures)
	require.Zero(t, first.meta.RequiredStreamingVersion)
	require.Empty(t, r.currentGrowing)
	require.Contains(t, r.currentSealed, int64(30))
	require.EqualValues(t, 1, r.currentStats[102].NumRow())
	require.EqualValues(t, 2, r.currentStats[102].NumToken())
}

func TestLazyMaterializationRetriesHigherShardRequirement(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	base, resource := newTestOracle(t)
	target := qviews.DataVersion{StreamingVersion: 3, CompactVersion: 1}
	resources := []*datapb.StreamingNodeBM25Resource{resource(30, 2)}
	mockViewResources(t, base, &target, &resources)
	r, err := newOracleRuntime(ctx, base.provider, walview.VChannelWALView{
		CollectionID: 1, VChannel: "v1", Schema: base.schema, RequiredFields: testRequiredFields(base.schema),
		SegmentSnapshot: walview.VisibleSegmentSnapshot{DataVersion: qviews.DataVersion{StreamingVersion: 2}},
	}, nil, true)
	require.NoError(t, err)
	defer r.Close()
	r.applySealedVersionCovered(0)
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: bm25Insert(t, 20, 2)}))
	r.growingStore.markFlushed(20)
	require.NoError(t, r.prepareDataVersion(ctx, target, 0))

	// A read that already finished I/O must still reject its stale requirement.
	started := make(chan struct{})
	var calls atomic.Int32
	r.barrier = func(readCtx context.Context) error {
		if calls.Add(1) == 1 {
			close(started)
			<-readCtx.Done()
		}
		return nil
	}
	done := make(chan error, 1)
	go func() { done <- r.ensureMaterialized(ctx) }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	require.NoError(t, r.prepareDataVersion(ctx, target, 3))
	require.ErrorIs(t, <-done, merr.ErrServiceNotReady)
	require.EqualValues(t, 2, calls.Load())
	require.Nil(t, r.currentStats)
	r.applySegmentSealed(20, qviews.DataVersion{StreamingVersion: 3})
	r.applySealedVersionCovered(3)
	_, avg, err := r.BuildIDF(ctx, target, 102, nil)
	require.NoError(t, err)
	require.EqualValues(t, 2, avg)
	require.EqualValues(t, 1, r.currentStats[102].NumRow())
	require.Empty(t, r.currentGrowing)
}

func TestFieldInheritsSnapshotAndBufferedSealCoverage(t *testing.T) {
	ctx := t.Context()
	module := &Runtime{provider: NewProvider(datapb.NewDataCoordClient(nil))}
	defer module.Close()
	version := qviews.DataVersion{StreamingVersion: 2}
	var resources []*datapb.StreamingNodeBM25Resource
	mockViewResources(t, nil, &version, &resources)
	view := walview.VChannelWALView{
		Schema: fieldTestSchema(1, 102), RequiredStreamingVersion: 2,
		SegmentSnapshot:      walview.VisibleSegmentSnapshot{DataVersion: version},
		SyncShardAssignments: func(context.Context, int64, func(walview.VChannelResourceEvent) bool) error { return nil },
	}
	view.CaptureQueryView = func(meta *viewpb.QueryViewMeta, install func(walview.VChannelWALView)) bool {
		require.EqualValues(t, 2, meta.RequiredStreamingVersion)
		install(view)
		require.NoError(t, module.ApplyLiveEvent(ctx, coveredThrough(4)))
		return true
	}
	binding, err := prepareTestView(t, module, view)
	require.NoError(t, err)
	defer binding.Release()
	oracle := binding.fields[0].oracle
	require.EqualValues(t, 2, oracle.currentRequiredStreamingVersion)
	require.EqualValues(t, 4, oracle.appliedSealedVersion)
	require.NoError(t, module.ApplyLiveEvent(ctx, coveredThrough(3)))
	require.EqualValues(t, 4, module.appliedSealedVersion)
	require.EqualValues(t, 4, oracle.appliedSealedVersion)
	require.NoError(t, binding.Prepare(ctx, nil))
	module.Close()
	require.NoError(t, module.ApplyLiveEvent(ctx, coveredThrough(5)))
	require.EqualValues(t, 4, module.appliedSealedVersion)
}

func TestShardCoverageCannotReplaceDirectSeal(t *testing.T) {
	ctx := t.Context()
	base, resource := newTestOracle(t)
	target := qviews.DataVersion{StreamingVersion: 11}
	resources := []*datapb.StreamingNodeBM25Resource{resource(20, 2)}
	mockViewResources(t, base, &target, &resources)
	for _, r := range []*oracleRuntime{base, newLazyOracle(t)} {
		require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: bm25Insert(t, 20, 2)}))
		r.applySealedVersionCovered(11)
		err := r.prepareDataVersion(ctx, target, 11)
		if r.lazy {
			require.NoError(t, err)
			require.ErrorIs(t, r.ensureMaterialized(ctx), merr.ErrServiceNotReady)
		} else {
			require.ErrorIs(t, err, nodescheduler.ErrDelay)
		}
		r.applySegmentSealed(20, target)
		require.NoError(t, r.prepareDataVersion(ctx, target, 11))
		require.NoError(t, r.ensureMaterialized(ctx))
		require.EqualValues(t, 1, r.currentStats[102].NumRow())
	}
}
