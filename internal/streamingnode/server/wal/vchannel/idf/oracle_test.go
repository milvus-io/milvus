package idf

import (
	"context"
	"fmt"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/queryresource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func newTestOracle(t *testing.T) (*oracleRuntime, func(int64, ...float32) *datapb.StreamingNodeBM25Resource) {
	t.Helper()
	paramtable.Init()
	cm := storage.NewLocalChunkManager()
	provider := NewProvider(nil, WithChunkManager(cm))
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar}, {FieldID: 102, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector}}, Functions: []*schemapb.FunctionSchema{{Type: schemapb.FunctionType_BM25, InputFieldIds: []int64{101}, OutputFieldIds: []int64{102}}}}
	r, err := newOracleRuntime(context.Background(), provider, walview.VChannelWALView{Schema: schema, RequiredFields: testRequiredFields(schema), CollectionID: 1, VChannel: "v1", SegmentSnapshot: walview.VisibleSegmentSnapshot{DataVersion: qviews.DataVersion{StreamingVersion: 10}}}, nil, false)
	require.NoError(t, err)
	t.Cleanup(r.Close)
	return r, func(id int64, values ...float32) *datapb.StreamingNodeBM25Resource {
		stats := storage.NewBM25Stats()
		for _, tf := range values {
			stats.Append(map[uint32]float32{7: tf})
		}
		data, err := stats.Serialize()
		require.NoError(t, err)
		path := t.TempDir() + "/bm25"
		require.NoError(t, cm.Write(context.Background(), path, data))
		return &datapb.StreamingNodeBM25Resource{SegmentId: id, StorageVersion: storage.StorageV2, Bm25Binlogs: []*datapb.FieldBinlog{{FieldID: 102, Binlogs: []*datapb.Binlog{{LogPath: path}}}}}
	}
}

func mockViewResources(t *testing.T, r *oracleRuntime, version *qviews.DataVersion, resources *[]*datapb.StreamingNodeBM25Resource) {
	t.Helper()
	patch := mockey.Mock((*Provider).fetchResources).To(func(_ *Provider, _ context.Context, _ int64, _ string, target qviews.DataVersion, _ []int64, _ uint64) (*datapb.GetStreamingNodeQueryViewResourcesResponse, error) {
		require.True(t, version.GTE(target))
		return &datapb.GetStreamingNodeQueryViewResourcesResponse{DataVersion: target.IntoProto(), Bm25Resources: *resources}, nil
	}).Build()
	t.Cleanup(func() { patch.UnPatch() })
}

func TestOracleSharedAggregateAndSealedEvictionReadsOldObject(t *testing.T) {
	r, resource := newTestOracle(t)
	first := resource(20, 2)
	next := resource(20, 6) // Same ID, new paths must replace the contribution.
	version := qviews.DataVersion{StreamingVersion: 11}
	resources := []*datapb.StreamingNodeBM25Resource{first}
	mockViewResources(t, r, &version, &resources)
	ctx := context.Background()
	require.NoError(t, r.PrepareDataVersion(ctx, version))
	query := &schemapb.SparseFloatArray{Contents: [][]byte{typeutil.CreateAndSortSparseFloatRow(map[uint32]float32{7: 1})}}
	old := qviews.DataVersion{StreamingVersion: 10}
	check := func(avg float64) {
		for _, v := range []qviews.DataVersion{old, version} {
			vectors, actual, err := r.BuildIDF(ctx, v, 102, query)
			require.NoError(t, err)
			require.Len(t, vectors, 1)
			require.Equal(t, avg, actual)
		}
	}
	check(2)
	// Failed removal reads preserve the published version and aggregate.
	oldPath := first.Bm25Binlogs[0].Binlogs[0].LogPath
	data, err := r.provider.chunkManager.Read(ctx, oldPath)
	require.NoError(t, err)
	require.NoError(t, r.provider.chunkManager.Remove(ctx, oldPath))
	version.CompactVersion++
	resources = []*datapb.StreamingNodeBM25Resource{next}
	require.Error(t, r.PrepareDataVersion(ctx, version))
	check(2)
	require.NoError(t, r.provider.chunkManager.Write(ctx, oldPath, data))
	require.NoError(t, r.PrepareDataVersion(ctx, version))
	check(6)
	// Unchanged descriptors never read the objects again.
	require.NoError(t, r.provider.chunkManager.Remove(ctx, next.Bm25Binlogs[0].Binlogs[0].LogPath))
	for i := 0; i < 100; i++ {
		version.StreamingVersion++
		require.NoError(t, r.PrepareDataVersion(ctx, version))
	}
	check(6)
	require.Len(t, r.currentSealed, 1)
}

func TestOracleConcurrentInsertDoesNotInvalidateRefresh(t *testing.T) {
	r, resource := newTestOracle(t)
	version := qviews.DataVersion{StreamingVersion: 11}
	resources := []*datapb.StreamingNodeBM25Resource{resource(20, 2)}
	mockViewResources(t, r, &version, &resources)
	r.barrier = func(ctx context.Context) error {
		require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: bm25Insert(t, 21, 6)}))
		return nil
	}
	require.NoError(t, r.PrepareDataVersion(context.Background(), version))
	require.Equal(t, int64(2), r.currentStats[102].NumRow())
	require.Equal(t, float64(4), r.currentStats[102].GetAvgdl())
	require.Len(t, r.growingStore.segments, 1)
}

func TestOracleWaitsForSealBeforeCompactionHandoff(t *testing.T) {
	r, resource := newTestOracle(t)
	ctx := context.Background()
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: bm25Insert(t, 20, 2)}))
	r.growingStore.markFlushed(20)
	version := qviews.DataVersion{StreamingVersion: 11, CompactVersion: 1}
	resources := []*datapb.StreamingNodeBM25Resource{resource(30, 2)}
	mockViewResources(t, r, &version, &resources)
	require.ErrorIs(t, r.PrepareDataVersion(ctx, version), nodescheduler.ErrDelay)
	require.Equal(t, int64(1), r.currentStats[102].NumRow())
	r.growingStore.markSealed(20, qviews.DataVersion{StreamingVersion: 11})
	require.NoError(t, r.PrepareDataVersion(ctx, version))
	require.Empty(t, r.growingStore.segments)
	require.Equal(t, int64(1), r.currentStats[102].NumRow())
	resources = nil
	version.CompactVersion++
	require.NoError(t, r.PrepareDataVersion(ctx, version))
	results, err := r.BuildIDFBatch(ctx, []queryresource.IDFRequest{{FieldID: 102}})
	require.NoError(t, err)
	require.Equal(t, float64(1), results[0].Avgdl)
	require.Zero(t, r.currentStats[102].NumRow())
}

func TestOracleCloseCancelsActiveRead(t *testing.T) {
	r, _ := newTestOracle(t)
	started := make(chan struct{})
	patch := mockey.Mock((*Provider).fetchResources).To(func(_ *Provider, ctx context.Context, _ int64, _ string, _ qviews.DataVersion, _ []int64, _ uint64) (*datapb.GetStreamingNodeQueryViewResourcesResponse, error) {
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	}).Build()
	defer patch.UnPatch()
	done := make(chan error, 1)
	go func() { done <- r.PrepareDataVersion(context.Background(), qviews.DataVersion{StreamingVersion: 11}) }()
	<-started
	r.Close()
	require.ErrorIs(t, <-done, context.Canceled)
	require.ErrorIs(t, r.PrepareDataVersion(context.Background(), qviews.DataVersion{StreamingVersion: 12}), context.Canceled)
}

// Coordinator progress and seal notifications do not select a resource version.
// Only a requested view advances the one shared aggregate; failures retry that target.
func TestOracleRefreshOnlyFetchesRequestedView(t *testing.T) {
	r, _ := newTestOracle(t)
	ctx := context.Background()
	target := qviews.DataVersion{StreamingVersion: 11}
	var calls atomic.Int32
	patch := mockey.Mock((*Provider).fetchResources).To(func(_ *Provider, _ context.Context, _ int64, _ string, version qviews.DataVersion, _ []int64, _ uint64) (*datapb.GetStreamingNodeQueryViewResourcesResponse, error) {
		require.Equal(t, target, version)
		if calls.Add(1) == 1 {
			return nil, context.DeadlineExceeded
		}
		return &datapb.GetStreamingNodeQueryViewResourcesResponse{DataVersion: version.IntoProto()}, nil
	}).Build()
	defer patch.UnPatch()
	defer r.Close()
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{SegmentSealed: &walview.SegmentSealedEvent{SegmentID: 20, SealedAtDataVersion: qviews.DataVersion{StreamingVersion: 12}}}))
	require.Equal(t, int32(0), calls.Load())
	require.ErrorIs(t, r.PrepareDataVersion(ctx, target), context.DeadlineExceeded)
	require.NoError(t, r.PrepareDataVersion(ctx, target))
	require.Eventually(t, func() bool {
		r.mu.RLock()
		defer r.mu.RUnlock()
		return r.currentVersion.EQ(target)
	}, 3*time.Second, time.Millisecond)
	// Old/current views reuse the aggregate without issuing another resource RPC.
	require.NoError(t, r.PrepareDataVersion(ctx, qviews.DataVersion{StreamingVersion: 10}))
	require.NoError(t, r.PrepareDataVersion(ctx, target))
	require.Equal(t, int32(2), calls.Load())
}

func TestOracleOnlyLoadsRequestedBM25Fields(t *testing.T) {
	r, resource := newTestOracle(t)
	view := walview.VChannelWALView{Schema: proto.Clone(r.schema).(*schemapb.CollectionSchema), LoadFields: []*viewpb.LoadFieldConfig{{FieldId: 103}}, RequiredFields: []*viewpb.LoadFieldConfig{{FieldId: 102}}}
	view.Schema.Fields = append(view.Schema.Fields, &schemapb.FieldSchema{FieldID: 103, Name: "other_sparse", DataType: schemapb.DataType_SparseFloatVector})
	view.Schema.Functions = append(view.Schema.Functions, &schemapb.FunctionSchema{Type: schemapb.FunctionType_BM25, InputFieldIds: []int64{101}, OutputFieldIds: []int64{103}})
	res := resource(20, 2)
	res.Bm25Binlogs = append(res.Bm25Binlogs, &datapb.FieldBinlog{FieldID: 103, Binlogs: []*datapb.Binlog{{LogPath: "must-not-read"}}})
	oracle, err := newOracleRuntime(context.Background(), r.provider, view, []*datapb.StreamingNodeBM25Resource{res}, false)
	require.NoError(t, err)
	defer oracle.Close()
	require.Len(t, oracle.currentStats, 1)
	_, _, err = oracle.BuildIDF(context.Background(), qviews.DataVersion{}, 103, nil)
	require.Error(t, err)
}

func TestRuntimePreparesOneSharedOracle(t *testing.T) {
	r, _ := newTestOracle(t)
	version := qviews.DataVersion{StreamingVersion: 12}
	resources := []*datapb.StreamingNodeBM25Resource{}
	mockViewResources(t, r, &version, &resources)
	field := &fieldResource{key: fieldKey{fieldID: 102}, oracle: r, refs: 1}
	module := &Runtime{fields: map[fieldKey]*fieldResource{field.key: field}}
	binding := &viewBinding{runtime: module, fields: []*fieldResource{field}, resolved: true}
	require.NoError(t, binding.advance(context.Background(), qviews.DataVersion{StreamingVersion: 11}))
	require.NoError(t, binding.advance(context.Background(), version))
	require.Eventually(t, func() bool {
		r.mu.RLock()
		defer r.mu.RUnlock()
		return r.currentVersion.EQ(version)
	}, time.Second, time.Millisecond)
	require.NoError(t, module.BeforeRelease(context.Background(), version))
	results, err := binding.BuildIDFBatch(context.Background(), []queryresource.IDFRequest{{FieldID: 102}, {FieldID: 102}})
	require.NoError(t, err)
	require.Len(t, results, 2)
	module.Advance(version)
	module.Close()
	require.Error(t, r.PrepareDataVersion(context.Background(), version))
	_, err = r.BuildIDFBatch(context.Background(), nil)
	require.Error(t, err)
	_, err = binding.BuildIDFBatch(context.Background(), nil)
	require.Error(t, err)
	require.NoError(t, module.BeforeRelease(context.Background(), version))
	module.Advance(version)
}

func TestOracleRefreshRejectsPartialDeltaAndCancelledBarrier(t *testing.T) {
	r, resource := newTestOracle(t)
	ctx := context.Background()
	version := qviews.DataVersion{StreamingVersion: 11}
	resources := []*datapb.StreamingNodeBM25Resource{resource(20, 2)}
	mockViewResources(t, r, &version, &resources)
	require.NoError(t, r.PrepareDataVersion(ctx, qviews.DataVersion{StreamingVersion: 9}))
	r.barrier = func(context.Context) error { return context.Canceled }
	require.ErrorIs(t, r.PrepareDataVersion(ctx, version), context.Canceled)
	require.Empty(t, r.currentSealed)
	r.barrier = nil
	require.NoError(t, r.PrepareDataVersion(ctx, version))
	// A corrupt removal must not publish a new membership/version.
	r.currentStats[102] = storage.NewBM25Stats()
	version.StreamingVersion++
	resources = nil
	require.Error(t, r.PrepareDataVersion(ctx, version))
	require.Len(t, r.currentSealed, 1)
	require.Equal(t, int64(11), r.currentVersion.StreamingVersion)
	r.Close()
	require.ErrorIs(t, r.PrepareDataVersion(ctx, version), context.Canceled)
}

func TestOracleManualFlushWaitsForFinalCommit(t *testing.T) {
	r, resource := newTestOracle(t)
	ctx := context.Background()
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: bm25Insert(t, 20, 2)}))
	r.growingStore.registerSegment(21, 10, 200)
	r.growingStore.registerSegment(22, 10, 100)
	flushed := message.NewManualFlushMessageBuilderV2().WithVChannel("v1").WithHeader(&message.ManualFlushMessageHeader{}).WithBody(&message.ManualFlushMessageBody{}).MustBuildMutable().WithTimeTick(200).WithLastConfirmedUseMessageID().IntoImmutableMessage(rmq.NewRmqID(200))
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: flushed}))
	require.NotContains(t, r.growingStore.segments, int64(22), "empty segments do not publish a sealed DataVersion")
	require.True(t, r.growingStore.segments[20].flushed)
	require.False(t, r.growingStore.segments[21].flushed)
	version := qviews.DataVersion{StreamingVersion: 11}
	resources := []*datapb.StreamingNodeBM25Resource{resource(30, 2)}
	mockViewResources(t, r, &version, &resources)
	require.ErrorIs(t, r.PrepareDataVersion(ctx, version), nodescheduler.ErrDelay)
	r.growingStore.markSealed(20, version)
	require.NoError(t, r.PrepareDataVersion(ctx, version))
	require.NotContains(t, r.growingStore.segments, int64(20))
	require.Contains(t, r.growingStore.segments, int64(21))
	require.Equal(t, int64(1), r.currentStats[102].NumRow())
}

func TestOraclePreservesResolvedEmptyPartitionScope(t *testing.T) {
	base, resource := newTestOracle(t)
	excluded := resource(20, 2)
	excluded.PartitionId = 10
	for _, partitions := range [][]int64{{}, {10}, {30}} {
		r, err := newOracleRuntime(context.Background(), base.provider, walview.VChannelWALView{Schema: base.schema, RequiredFields: testRequiredFields(base.schema), CollectionID: 1, VChannel: "v1", PartitionIDs: partitions, SegmentSnapshot: walview.VisibleSegmentSnapshot{DataVersion: qviews.DataVersion{StreamingVersion: 10}}}, []*datapb.StreamingNodeBM25Resource{excluded}, false)
		require.NoError(t, err)
		expected := int64(0)
		if r.includesPartition(10) {
			expected = 1
		}
		require.Equal(t, expected, r.currentStats[102].NumRow())
		require.NoError(t, r.ApplyLiveEvent(context.Background(), walview.VChannelResourceEvent{Message: bm25Insert(t, 30, 2)}))
		// bm25Insert uses partition 10.
		require.Equal(t, expected*2, r.currentStats[102].NumRow())
		version := qviews.DataVersion{StreamingVersion: 11}
		resources := []*datapb.StreamingNodeBM25Resource{excluded}
		patch := mockey.Mock((*Provider).fetchResources).Return(&datapb.GetStreamingNodeQueryViewResourcesResponse{DataVersion: version.IntoProto(), Bm25Resources: resources}, nil).Build()
		require.NoError(t, r.PrepareDataVersion(context.Background(), version))
		patch.UnPatch()
		require.Equal(t, expected*2, r.currentStats[102].NumRow())
		r.Close()
	}
}

func TestLazyOracleWaitsForCompactedGrowingFinalCommit(t *testing.T) {
	base, resource := newTestOracle(t)
	ctx := context.Background()
	version := qviews.DataVersion{StreamingVersion: 11, CompactVersion: 1}
	r, err := newOracleRuntime(ctx, base.provider, walview.VChannelWALView{
		Schema: base.schema, RequiredFields: testRequiredFields(base.schema), CollectionID: 1, VChannel: "v1",
		SegmentSnapshot: walview.VisibleSegmentSnapshot{DataVersion: version},
	}, nil, true)
	require.NoError(t, err)
	defer r.Close()
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: bm25Insert(t, 20, 2)}))
	r.growingStore.markFlushed(20)
	resources := []*datapb.StreamingNodeBM25Resource{resource(30, 2)}
	mockViewResources(t, r, &version, &resources)
	_, _, err = r.BuildIDF(ctx, version, 102, nil)
	require.Error(t, err)
	require.Nil(t, r.currentStats)
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{SegmentSealed: &walview.SegmentSealedEvent{
		SegmentID: 20, SealedAtDataVersion: qviews.DataVersion{StreamingVersion: 11},
	}}))
	_, avg, err := r.BuildIDF(ctx, version, 102, nil)
	require.NoError(t, err)
	require.Equal(t, float64(2), avg)
	require.Equal(t, int64(1), r.currentStats[102].NumRow())
}

func TestLazyOracleSyncsMissingSealOnDemand(t *testing.T) {
	base, resource := newTestOracle(t)
	ctx := t.Context()
	version := qviews.DataVersion{StreamingVersion: 2}
	sealedAt := qviews.DataVersion{StreamingVersion: 3}
	resources := []*datapb.StreamingNodeBM25Resource(nil)
	mockViewResources(t, base, &version, &resources)

	var r *oracleRuntime
	var calls int
	var available bool
	var syncErr error
	syncSeals := func(ctx context.Context, ids []int64) error {
		calls++
		if len(ids) != 1 || ids[0] != 20 {
			return fmt.Errorf("unexpected seal requests: %v", ids)
		}
		if syncErr != nil || !available {
			return syncErr
		}
		return r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{SegmentSealed: &walview.SegmentSealedEvent{
			SegmentID: 20, SealedAtDataVersion: sealedAt,
		}})
	}
	var err error
	r, err = newOracleRuntime(ctx, base.provider, walview.VChannelWALView{
		Schema: base.schema, RequiredFields: testRequiredFields(base.schema), CollectionID: 1, VChannel: "v1",
		SegmentSnapshot:  walview.VisibleSegmentSnapshot{DataVersion: version},
		SyncSegmentSeals: syncSeals,
	}, nil, true)
	require.NoError(t, err)
	defer r.Close()
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: bm25Insert(t, 20, 2)}))
	r.growingStore.markFlushed(20)

	_, _, err = r.BuildIDF(ctx, version, 102, nil)
	require.True(t, errors.Is(err, nodescheduler.ErrDelay), "%v", err)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	require.Equal(t, 1, calls)
	require.Nil(t, r.currentStats)

	syncErr = io.ErrUnexpectedEOF
	_, _, err = r.BuildIDF(ctx, version, 102, nil)
	require.ErrorIs(t, err, syncErr)
	require.Nil(t, r.currentStats)

	syncErr, available = nil, true
	_, avg, err := r.BuildIDF(ctx, version, 102, nil)
	require.NoError(t, err)
	require.EqualValues(t, 2, avg)
	require.EqualValues(t, 1, r.currentStats[102].NumRow())
	require.Contains(t, r.currentGrowing, int64(20))
	require.Empty(t, r.currentSealed)
	require.Equal(t, 3, calls)

	version = sealedAt
	resources = []*datapb.StreamingNodeBM25Resource{resource(20, 6)}
	require.NoError(t, r.PrepareDataVersion(ctx, version))
	require.EqualValues(t, 1, r.currentStats[102].NumRow())
	require.EqualValues(t, 6, r.currentStats[102].GetAvgdl())
	require.Empty(t, r.currentGrowing)
	require.Contains(t, r.currentSealed, int64(20))
	require.Equal(t, 3, calls, "known seals should not trigger another lookup")
}

// One manifest revision is the same sealed resource whether or not its path
// records the manifest size; another revision or any other change is not.
func TestSameSealedResource(t *testing.T) {
	resource := func(manifestPath string) *datapb.StreamingNodeBM25Resource {
		return &datapb.StreamingNodeBM25Resource{SegmentId: 1, PartitionId: 2, StorageVersion: storage.StorageV3, ManifestPath: manifestPath}
	}
	unsized := packed.MarshalManifestPath("segments/1", 9)
	sized := packed.CommittedManifestPath("segments/1", 9, 4096, "remote")
	require.True(t, sameSealedResource(resource(unsized), resource(unsized)))
	require.True(t, sameSealedResource(resource(unsized), resource(sized)))
	require.True(t, sameSealedResource(resource(sized), resource(unsized)))
	require.False(t, sameSealedResource(resource(sized), resource(packed.MarshalManifestPath("segments/1", 10))))
	other := resource(sized)
	other.PartitionId = 3
	require.False(t, sameSealedResource(resource(unsized), other))
	require.False(t, sameSealedResource(resource(unsized), nil))
	require.True(t, sameSealedResource(nil, nil))
}
