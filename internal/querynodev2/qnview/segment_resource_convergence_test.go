package qnview

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestSegmentResourceWaitsForManifestAndCatchup(t *testing.T) {
	mockey.PatchConvey("both manifest and transform catch-up gate readiness", t, func() {
		f := setupResourceTest(t, nil)
		f.registerMock.UnPatch()
		entered, caught := make(chan struct{}), make(chan struct{})
		reg := &fakeTransformRegistration{waitCh: caught}
		mockey.Mock((*fakeTransformLogBuffer).RegisterSegment).To(func(_ *fakeTransformLogBuffer, _ context.Context, segment TransformSegment) (TransformRegistration, error) {
			require.EqualValues(t, 50, segment.TransformStartAfterTimeTick())
			close(entered)
			return reg, nil
		}).Build()
		req := f.request(1, 1, 1)
		req.View.Partitions[0].SegmentManifestVersions = []int64{2}
		f.manager.Acquire(req)
		require.Never(t, func() bool { return f.loads.Load() != 0 }, 100*time.Millisecond, time.Millisecond)
		f.manifest.Store(2)
		<-entered
		require.Empty(t, f.ready)
		_, err := f.manager.AcquireSealedSegmentHandles(t.Context(), req.Key, req.View, 0)
		require.Error(t, err)
		close(caught)
		f.await(t, 1)
		require.NoError(t, f.manager.WaitTransformVisible(t.Context(), req.Key, 100))
		f.drop(t, req)
		require.True(t, reg.unregistered)
	})
}

func TestSegmentResourcePendingViewRetainsSnapshot(t *testing.T) {
	mockey.PatchConvey("a complete pending binding survives release of the previous View", t, func() {
		f := setupResourceTest(t, nil)
		first := f.acquire(1, 1, 1)
		f.await(t, 1)
		f.dependencyMock.UnPatch()
		entered, resume := make(chan struct{}), make(chan struct{})
		mockey.Mock((*fakeQueryViewCollectionRuntimeManager).Acquire).To(func(_ *fakeQueryViewCollectionRuntimeManager, ctx context.Context, _ *qviews.QueryViewAtQueryNode) (CollectionRuntimeGuard, bool, error) {
			close(entered)
			select {
			case <-resume:
				return &fakeCollectionRuntimeGuard{schema: &schemapb.CollectionSchema{Version: 2}}, false, nil
			case <-ctx.Done():
				return nil, false, ctx.Err()
			}
		}).Build()
		next := f.acquire(2, 2, 2)
		<-entered
		f.drop(t, first)
		require.Zero(t, f.releases.Load())
		require.EqualValues(t, 1, f.gets.Load(), "pending binding retains the existing snapshot")
		close(resume)
		f.await(t, 2)
		require.EqualValues(t, 1, f.loads.Load())
		f.drop(t, next)
	})
}

func TestSegmentResourceRetriesLoadAndReleasesReservation(t *testing.T) {
	mockey.PatchConvey("a transient load failure converges without another coordinator event", t, func() {
		f := setupResourceTest(t, nil)
		f.loadMock.UnPatch()
		var attempts, reserved, released atomic.Int32
		mockey.Mock((*resourceTestLoader).Load).To(func(_ *resourceTestLoader, _ context.Context, info *querypb.SegmentLoadInfo, _ CollectionRuntime) (TransformSegment, error) {
			if attempts.Add(1) == 1 {
				return nil, merr.WrapErrServiceNotReadyMsg("temporary storage failure")
			}
			return &fakeTransformSegment{id: info.SegmentID, partitionID: info.PartitionID}, nil
		}).Build()
		f.manager.estimator = &resourceTestEstimator{}
		mockey.Mock((*resourceTestEstimator).Reserve).To(func(*resourceTestEstimator, context.Context, *querypb.SegmentLoadInfo, CollectionRuntime) (ResourceReservation, error) {
			reserved.Add(1)
			return &resourceTestReservation{}, nil
		}).Build()
		mockey.Mock((*resourceTestReservation).Release).To(func(*resourceTestReservation) { released.Add(1) }).Build()
		req := f.acquire(1, 1, 1)
		f.await(t, 1)
		require.EqualValues(t, 2, attempts.Load())
		require.Equal(t, reserved.Load(), released.Load())
		f.drop(t, req)
	})
}

func TestSegmentResourcePermanentSegcoreErrorFailsView(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "data_format_broken", err: merr.SegcoreError(int32(merr.CodeDataFormatBroken), "persisted ANN index has no effective vectors")},
		{name: "data_integrity", err: merr.WrapErrDataIntegrityMsg("corrupt manifest")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mockey.PatchConvey("permanent segcore load error triggers OnUnrecoverable immediately", t, func() {
				f := setupResourceTest(t, nil)
				f.loadMock.UnPatch()
				mockey.Mock((*resourceTestLoader).Load).Return(nil, tc.err).Build()
				failed := make(chan struct{}, 1)
				req := f.request(1, 1, 1)
				req.OnUnrecoverable = func() { failed <- struct{}{} }
				f.manager.Acquire(req)
				select {
				case <-failed:
				case <-time.After(5 * time.Second):
					t.Fatal("permanent segcore load error did not call OnUnrecoverable")
				}
				require.Empty(t, f.ready)
				f.drop(t, req)
			})
		})
	}
}

func TestSegmentResourceNoRawDataRefreshesSnapshotOnRetry(t *testing.T) {
	mockey.PatchConvey("no-raw-data segment retries refresh cached metadata snapshot", t, func() {
		f := setupResourceTest(t, nil)
		f.dependencyMock.UnPatch()
		noRawSchema := &schemapb.CollectionSchema{
			Version:    1,
			Properties: []*commonpb.KeyValuePair{{Key: common.ExternalCollectionNoRawDataModeKey, Value: "true"}},
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, ExternalField: "vec"},
			},
		}
		mockey.Mock((*fakeQueryViewCollectionRuntimeManager).Acquire).Return(
			&fakeCollectionRuntimeGuard{
				schemaVersion: 1,
				schema:        noRawSchema,
				updatedIndexes: []*indexpb.IndexInfo{{
					IndexID:     10,
					FieldID:     101,
					IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "HNSW"}},
				}},
			}, false, nil,
		).Build()

		var gets, loads atomic.Int32
		f.getMock.UnPatch()
		mockey.Mock((*resourceTestMetadata).GetQueryViewSegmentLoadInfo).To(func(_ *resourceTestMetadata, _ context.Context, collectionID, segmentID int64) (SegmentLoadInfoSnapshot, error) {
			n := gets.Add(1)
			snap := resourceSnapshot(collectionID, segmentID, 1)
			if n >= 2 {
				snap.LoadInfo.IndexInfos = []*querypb.FieldIndexInfo{{
					FieldID:        101,
					IndexID:        10,
					BuildID:        100,
					IndexFilePaths: []string{"ann.idx"},
					IndexParams:    []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "HNSW"}},
				}}
			}
			return snap, nil
		}).Build()

		f.loadMock.UnPatch()
		mockey.Mock((*resourceTestLoader).Load).To(func(_ *resourceTestLoader, _ context.Context, info *querypb.SegmentLoadInfo, _ CollectionRuntime) (TransformSegment, error) {
			loads.Add(1)
			return &fakeTransformSegment{id: info.SegmentID, partitionID: info.PartitionID}, nil
		}).Build()

		req := f.request(1, 1, 1)
		req.View.Partitions[0].SegmentManifestVersions = []int64{1}
		f.manager.Acquire(req)
		f.await(t, 1)
		require.GreaterOrEqual(t, gets.Load(), int32(2))
		require.Equal(t, int32(1), loads.Load(), "prepare must hold unindexed snapshot and only call Load once the ANN artifact appears")
		f.drop(t, req)
	})
}

func TestSegmentResourceNoRawDataRejectsInvalidIndexAndZeroRows(t *testing.T) {
	t.Run("invalid_index_definition_is_unrecoverable", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			params     []*commonpb.KeyValuePair
			typeParams []*commonpb.KeyValuePair
		}{
			{name: "empty_index_type", params: nil},
			{name: "explicit_override_flat", params: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "HNSW"},
				{Key: "override_index_type", Value: "FLAT"},
			}},
			{
				name:       "conflicting_type_params_flat",
				params:     []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "HNSW"}},
				typeParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "FLAT"}},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				mockey.PatchConvey(tc.name, t, func() {
					f := setupResourceTest(t, nil)
					f.dependencyMock.UnPatch()
					noRawSchema := &schemapb.CollectionSchema{
						Version:    1,
						Properties: []*commonpb.KeyValuePair{{Key: common.ExternalCollectionNoRawDataModeKey, Value: "true"}},
						Fields: []*schemapb.FieldSchema{
							{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
							{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, ExternalField: "vec"},
						},
					}
					mockey.Mock((*fakeQueryViewCollectionRuntimeManager).Acquire).Return(
						&fakeCollectionRuntimeGuard{
							schemaVersion: 1,
							schema:        noRawSchema,
							updatedIndexes: []*indexpb.IndexInfo{{
								IndexID:     10,
								FieldID:     101,
								IndexParams: tc.params,
								TypeParams:  tc.typeParams,
							}},
						}, false, nil,
					).Build()

					var gets, loads atomic.Int32
					f.getMock.UnPatch()
					mockey.Mock((*resourceTestMetadata).GetQueryViewSegmentLoadInfo).To(func(_ *resourceTestMetadata, _ context.Context, collectionID, segmentID int64) (SegmentLoadInfoSnapshot, error) {
						gets.Add(1)
						snap := resourceSnapshot(collectionID, segmentID, 1)
						snap.LoadInfo.NumOfRows = 10
						return snap, nil
					}).Build()
					f.loadMock.UnPatch()
					mockey.Mock((*resourceTestLoader).Load).To(func(_ *resourceTestLoader, _ context.Context, info *querypb.SegmentLoadInfo, _ CollectionRuntime) (TransformSegment, error) {
						loads.Add(1)
						return &fakeTransformSegment{id: info.SegmentID, partitionID: info.PartitionID}, nil
					}).Build()

					failed := make(chan struct{}, 1)
					req := f.request(1, 1, 1)
					req.View.Partitions[0].SegmentManifestVersions = []int64{1}
					req.OnUnrecoverable = func() { failed <- struct{}{} }
					f.manager.Acquire(req)
					select {
					case <-failed:
					case <-time.After(5 * time.Second):
						t.Fatal("expected unrecoverable failure for invalid no-raw-data index definition")
					}
					require.Equal(t, int32(1), gets.Load())
					require.Zero(t, loads.Load())
					f.drop(t, req)
				})
			})
		}
	})

	t.Run("missing_vector_index_definition_is_unrecoverable", func(t *testing.T) {
		mockey.PatchConvey("no-raw-data segment missing vector index definition fails closed", t, func() {
			f := setupResourceTest(t, nil)
			f.dependencyMock.UnPatch()
			noRawSchema := &schemapb.CollectionSchema{
				Version:    1,
				Properties: []*commonpb.KeyValuePair{{Key: common.ExternalCollectionNoRawDataModeKey, Value: "true"}},
				Fields: []*schemapb.FieldSchema{
					{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
					{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, ExternalField: "vec"},
					{FieldID: 102, Name: "vec2", DataType: schemapb.DataType_FloatVector, ExternalField: "vec2"},
				},
			}
			mockey.Mock((*fakeQueryViewCollectionRuntimeManager).Acquire).Return(
				&fakeCollectionRuntimeGuard{
					schemaVersion: 1,
					schema:        noRawSchema,
					updatedIndexes: []*indexpb.IndexInfo{{
						IndexID:     10,
						FieldID:     101,
						IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "HNSW"}},
					}},
				}, false, nil,
			).Build()

			var gets, loads atomic.Int32
			f.getMock.UnPatch()
			mockey.Mock((*resourceTestMetadata).GetQueryViewSegmentLoadInfo).To(func(_ *resourceTestMetadata, _ context.Context, collectionID, segmentID int64) (SegmentLoadInfoSnapshot, error) {
				gets.Add(1)
				snap := resourceSnapshot(collectionID, segmentID, 1)
				snap.LoadInfo.IndexInfos = []*querypb.FieldIndexInfo{{
					FieldID:        101,
					IndexID:        10,
					BuildID:        100,
					IndexFilePaths: []string{"ann.idx"},
					IndexParams:    []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "HNSW"}},
				}}
				return snap, nil
			}).Build()
			f.loadMock.UnPatch()
			mockey.Mock((*resourceTestLoader).Load).To(func(_ *resourceTestLoader, _ context.Context, info *querypb.SegmentLoadInfo, _ CollectionRuntime) (TransformSegment, error) {
				loads.Add(1)
				return &fakeTransformSegment{id: info.SegmentID, partitionID: info.PartitionID}, nil
			}).Build()

			failed := make(chan struct{}, 1)
			req := f.request(1, 1, 1)
			req.View.Partitions[0].SegmentManifestVersions = []int64{1}
			req.OnUnrecoverable = func() { failed <- struct{}{} }
			f.manager.Acquire(req)
			select {
			case <-failed:
			case <-time.After(5 * time.Second):
				t.Fatal("expected unrecoverable failure for missing no-raw-data vector index definition")
			}
			require.Equal(t, int32(1), gets.Load())
			require.Zero(t, loads.Load())
			f.drop(t, req)
		})
	})

	t.Run("zero_row_segment_is_unrecoverable", func(t *testing.T) {
		mockey.PatchConvey("zero-row no-raw-data segment fails closed with data integrity", t, func() {
			f := setupResourceTest(t, nil)
			f.dependencyMock.UnPatch()
			noRawSchema := &schemapb.CollectionSchema{
				Version:    1,
				Properties: []*commonpb.KeyValuePair{{Key: common.ExternalCollectionNoRawDataModeKey, Value: "true"}},
				Fields: []*schemapb.FieldSchema{
					{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
					{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, ExternalField: "vec"},
				},
			}
			mockey.Mock((*fakeQueryViewCollectionRuntimeManager).Acquire).Return(
				&fakeCollectionRuntimeGuard{
					schemaVersion: 1,
					schema:        noRawSchema,
					updatedIndexes: []*indexpb.IndexInfo{{
						IndexID:     10,
						FieldID:     101,
						IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "HNSW"}},
					}},
				}, false, nil,
			).Build()

			var gets, loads atomic.Int32
			f.getMock.UnPatch()
			mockey.Mock((*resourceTestMetadata).GetQueryViewSegmentLoadInfo).To(func(_ *resourceTestMetadata, _ context.Context, collectionID, segmentID int64) (SegmentLoadInfoSnapshot, error) {
				gets.Add(1)
				snap := resourceSnapshot(collectionID, segmentID, 1)
				snap.LoadInfo.NumOfRows = 0
				return snap, nil
			}).Build()
			f.loadMock.UnPatch()
			mockey.Mock((*resourceTestLoader).Load).To(func(_ *resourceTestLoader, _ context.Context, info *querypb.SegmentLoadInfo, _ CollectionRuntime) (TransformSegment, error) {
				loads.Add(1)
				return &fakeTransformSegment{id: info.SegmentID, partitionID: info.PartitionID}, nil
			}).Build()

			failed := make(chan struct{}, 1)
			req := f.request(1, 1, 1)
			req.View.Partitions[0].SegmentManifestVersions = []int64{1}
			req.OnUnrecoverable = func() { failed <- struct{}{} }
			f.manager.Acquire(req)
			select {
			case <-failed:
			case <-time.After(5 * time.Second):
				t.Fatal("expected unrecoverable failure for zero-row no-raw-data segment")
			}
			require.Equal(t, int32(1), gets.Load())
			require.Zero(t, loads.Load())
			f.drop(t, req)
		})
	})

	t.Run("missing_ttl_field_stl_sort_definition_is_unrecoverable", func(t *testing.T) {
		mockey.PatchConvey("no-raw-data ttl_field missing STL_SORT definition fails closed", t, func() {
			f := setupResourceTest(t, nil)
			f.dependencyMock.UnPatch()
			noRawSchema := &schemapb.CollectionSchema{
				Version: 1,
				Properties: []*commonpb.KeyValuePair{
					{Key: common.ExternalCollectionNoRawDataModeKey, Value: "true"},
					{Key: common.CollectionTTLFieldKey, Value: "expire_at"},
				},
				Fields: []*schemapb.FieldSchema{
					{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
					{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, ExternalField: "vec"},
					{FieldID: 102, Name: "expire_at", DataType: schemapb.DataType_Timestamptz, ExternalField: "expire_at", Nullable: true},
				},
			}
			mockey.Mock((*fakeQueryViewCollectionRuntimeManager).Acquire).Return(
				&fakeCollectionRuntimeGuard{
					schemaVersion: 1,
					schema:        noRawSchema,
					updatedIndexes: []*indexpb.IndexInfo{{
						IndexID:     10,
						FieldID:     101,
						IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "HNSW"}},
					}},
				}, false, nil,
			).Build()

			var gets, loads atomic.Int32
			f.getMock.UnPatch()
			mockey.Mock((*resourceTestMetadata).GetQueryViewSegmentLoadInfo).To(func(_ *resourceTestMetadata, _ context.Context, collectionID, segmentID int64) (SegmentLoadInfoSnapshot, error) {
				gets.Add(1)
				snap := resourceSnapshot(collectionID, segmentID, 1)
				snap.LoadInfo.IndexInfos = []*querypb.FieldIndexInfo{{
					FieldID:        101,
					IndexID:        10,
					BuildID:        100,
					IndexFilePaths: []string{"ann.idx"},
					IndexParams:    []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "HNSW"}},
				}}
				return snap, nil
			}).Build()
			f.loadMock.UnPatch()
			mockey.Mock((*resourceTestLoader).Load).To(func(_ *resourceTestLoader, _ context.Context, info *querypb.SegmentLoadInfo, _ CollectionRuntime) (TransformSegment, error) {
				loads.Add(1)
				return &fakeTransformSegment{id: info.SegmentID, partitionID: info.PartitionID}, nil
			}).Build()

			failed := make(chan struct{}, 1)
			req := f.request(1, 1, 1)
			req.View.Partitions[0].SegmentManifestVersions = []int64{1}
			req.OnUnrecoverable = func() { failed <- struct{}{} }
			f.manager.Acquire(req)
			select {
			case <-failed:
			case <-time.After(5 * time.Second):
				t.Fatal("expected unrecoverable failure for missing no-raw-data ttl_field STL_SORT definition")
			}
			require.Equal(t, int32(1), gets.Load())
			require.Zero(t, loads.Load())
			f.drop(t, req)
		})
	})

	t.Run("ttl_field_and_v2_text_stats_retry_until_artifacts_present", func(t *testing.T) {
		mockey.PatchConvey("no-raw-data segment waits for ttl STL_SORT and V2 text stats artifacts", t, func() {
			f := setupResourceTest(t, nil)
			f.dependencyMock.UnPatch()
			noRawSchema := &schemapb.CollectionSchema{
				Version: 1,
				Properties: []*commonpb.KeyValuePair{
					{Key: common.ExternalCollectionNoRawDataModeKey, Value: "true"},
					{Key: common.CollectionTTLFieldKey, Value: "expire_at"},
				},
				Fields: []*schemapb.FieldSchema{
					{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
					{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, ExternalField: "vec"},
					{FieldID: 102, Name: "expire_at", DataType: schemapb.DataType_Timestamptz, ExternalField: "expire_at", Nullable: true},
					{
						FieldID: 103, Name: "caption", DataType: schemapb.DataType_VarChar, ExternalField: "caption", Nullable: true,
						TypeParams: []*commonpb.KeyValuePair{
							{Key: common.MaxLengthKey, Value: "128"},
							{Key: common.EnableMatchKey, Value: "true"},
							{Key: common.EnableAnalyzerKey, Value: "true"},
						},
					},
				},
			}
			mockey.Mock((*fakeQueryViewCollectionRuntimeManager).Acquire).Return(
				&fakeCollectionRuntimeGuard{
					schemaVersion: 1,
					schema:        noRawSchema,
					updatedIndexes: []*indexpb.IndexInfo{
						{
							IndexID:     10,
							FieldID:     101,
							IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "HNSW"}},
						},
						{
							IndexID:     20,
							FieldID:     102,
							IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "STL_SORT"}},
						},
					},
				}, false, nil,
			).Build()

			var gets, loads atomic.Int32
			f.getMock.UnPatch()
			mockey.Mock((*resourceTestMetadata).GetQueryViewSegmentLoadInfo).To(func(_ *resourceTestMetadata, _ context.Context, collectionID, segmentID int64) (SegmentLoadInfoSnapshot, error) {
				n := gets.Add(1)
				snap := resourceSnapshot(collectionID, segmentID, 0)
				snap.LoadInfo.StorageVersion = storage.StorageV2
				snap.LoadInfo.ManifestPath = ""
				snap.LoadInfo.IndexInfos = []*querypb.FieldIndexInfo{{
					FieldID:        101,
					IndexID:        10,
					BuildID:        100,
					IndexFilePaths: []string{"ann.idx"},
					IndexParams:    []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "HNSW"}},
				}}
				if n >= 2 {
					snap.LoadInfo.IndexInfos = append(snap.LoadInfo.IndexInfos, &querypb.FieldIndexInfo{
						FieldID:        102,
						IndexID:        20,
						BuildID:        200,
						IndexFilePaths: []string{"ttl.idx"},
						IndexParams:    []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "STL_SORT"}},
					})
				}
				if n >= 3 {
					snap.LoadInfo.TextStatsLogs = map[int64]*datapb.TextIndexStats{
						103: {FieldID: 103, BuildID: 300, Version: 1, Files: []string{"text.v3"}},
					}
				}
				return snap, nil
			}).Build()
			f.loadMock.UnPatch()
			mockey.Mock((*resourceTestLoader).Load).To(func(_ *resourceTestLoader, _ context.Context, info *querypb.SegmentLoadInfo, _ CollectionRuntime) (TransformSegment, error) {
				loads.Add(1)
				return &fakeTransformSegment{id: info.SegmentID, partitionID: info.PartitionID}, nil
			}).Build()

			req := f.request(1, 1, 1)
			req.View.Partitions[0].SegmentManifestVersions = []int64{0}
			f.manager.Acquire(req)
			f.await(t, 1)
			require.GreaterOrEqual(t, gets.Load(), int32(3))
			require.Equal(t, int32(1), loads.Load(), "Load must wait for both ttl STL_SORT and V2 text stats artifacts")
			f.drop(t, req)
		})
	})
}

type resourceTestEstimator struct{}

func (*resourceTestEstimator) Reserve(context.Context, *querypb.SegmentLoadInfo, CollectionRuntime) (ResourceReservation, error) {
	panic("unpatched")
}

type resourceTestReservation struct{}

func (*resourceTestReservation) Release() { panic("unpatched") }

func TestSegmentResourceMetadataFailureLeavesReadyViewsQueryable(t *testing.T) {
	mockey.PatchConvey("terminal Get failure affects only the new unmet demand", t, func() {
		f := setupResourceTest(t, nil)
		old := f.acquire(1, 1, 1)
		f.await(t, 1)
		f.getMock.UnPatch()
		mockey.Mock((*resourceTestMetadata).GetQueryViewSegmentLoadInfo).Return(SegmentLoadInfoSnapshot{}, merr.WrapErrSegmentNotFound(1000)).Build()
		failed := make(chan struct{}, 1)
		next := f.request(2, 1, 1)
		next.View.Partitions[0].SegmentManifestVersions = []int64{2}
		next.OnUnrecoverable = func() { failed <- struct{}{} }
		f.manager.Acquire(next)
		select {
		case <-failed:
		case <-time.After(5 * time.Second):
			t.Fatal("missing metadata failure")
		}
		handles, err := f.manager.AcquireSealedSegmentHandles(t.Context(), old.Key, old.View, 100)
		require.NoError(t, err)
		handles[0].Release()
		f.drop(t, next)
		f.drop(t, old)
	})
}

func TestSegmentResourceCatchupFailureDoesNotReportReady(t *testing.T) {
	mockey.PatchConvey("a failed registration cannot acknowledge readiness", t, func() {
		f := setupResourceTest(t, nil)
		f.registerMock.UnPatch()
		mockey.Mock((*fakeTransformLogBuffer).RegisterSegment).Return(nil, merr.WrapErrServiceNotReadyMsg("buffer unavailable")).Build()
		failed := make(chan struct{}, 1)
		req := f.request(1, 1, 1)
		req.OnUnrecoverable = func() { failed <- struct{}{} }
		f.manager.Acquire(req)
		select {
		case <-failed:
		case <-time.After(5 * time.Second):
			t.Fatal("catch-up failure not reported")
		}
		require.Empty(t, f.ready)
		f.drop(t, req)
	})
}

func TestSegmentResourcePrunesDepartedScope(t *testing.T) {
	mockey.PatchConvey("the physical base adopts a retained read after another scope exits", t, func() {
		f := setupResourceTest(t, nil)
		f.manager.loader = &adoptingResourceLoader{PhysicalSegmentLoader: f.manager.loader}
		var adoptions atomic.Int32
		mockey.Mock((*adoptingResourceLoader).AdoptReadState).To(func(*adoptingResourceLoader, TransformSegment, segments.ReadState) error {
			adoptions.Add(1)
			return nil
		}).Build()
		first := f.acquire(1, 1, 1)
		f.await(t, 1)
		second := f.acquire(2, 1, 2)
		f.await(t, 1)
		f.drop(t, second)
		require.Eventually(t, func() bool {
			f.manager.mu.Lock()
			defer f.manager.mu.Unlock()
			r := f.manager.resources[1000]
			return len(r.reads) == 1 && r.reads[0].load == 1
		}, 5*time.Second, time.Millisecond)
		require.Positive(t, adoptions.Load())
		f.drop(t, first)
	})
}

type adoptingResourceLoader struct{ PhysicalSegmentLoader }

func (l *adoptingResourceLoader) PrepareReadState(ctx context.Context, s TransformSegment, reuse segments.ReadState, c CollectionRuntime, info SegmentLoadInfoSnapshot) (segments.ReadState, error) {
	return l.PhysicalSegmentLoader.PrepareReadState(ctx, s, reuse, c, info)
}

func (*adoptingResourceLoader) AdoptReadState(TransformSegment, segments.ReadState) error {
	panic("unpatched")
}

func TestSegmentResourceHandleValidationAndDuplicateAcquire(t *testing.T) {
	mockey.PatchConvey("duplicate bindings are idempotent and invalid handles have no references", t, func() {
		f := setupResourceTest(t, nil)
		req := f.acquire(1, 1, 1)
		f.await(t, 1)
		f.manager.Acquire(req)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err := f.manager.AcquireSealedSegmentHandles(ctx, req.Key, req.View, 0)
		require.ErrorIs(t, err, context.Canceled)
		f.drop(t, req)
		_, err = f.manager.AcquireSealedSegmentHandles(t.Context(), req.Key, req.View, 0)
		require.Error(t, err)
		require.Error(t, f.manager.WaitTransformVisible(t.Context(), req.Key, 100))
		f.drop(t, req)
		require.EqualValues(t, 1, f.releases.Load())
	})
}

func TestSegmentResourceRetriesBufferPreparation(t *testing.T) {
	mockey.PatchConvey("retryable transport preparation does not lose the already bound requirements", t, func() {
		f := setupResourceTest(t, nil)
		var calls atomic.Int32
		mockey.Mock((*fakeTransformLogGuard).Prepare).To(func(*fakeTransformLogGuard, context.Context) (bool, error) {
			if calls.Add(1) == 1 {
				return true, merr.WrapErrServiceNotReadyMsg("stream rebinding")
			}
			return false, nil
		}).Build()
		req := f.acquire(1, 1, 1)
		f.await(t, 1)
		require.EqualValues(t, 2, calls.Load())
		f.drop(t, req)
	})
}

func TestSegmentResourceInvalidatesAfterLiveTransformFailure(t *testing.T) {
	mockey.PatchConvey("a registration failure after Ready still reaches its View", t, func() {
		f := setupResourceTest(t, nil)
		observer := make(chan func(error), 1)
		reg := newFakeTransformRegistration()
		close(reg.waitCh)
		f.registerMock.UnPatch()
		mockey.Mock((*fakeTransformLogBuffer).RegisterSegment).Return(reg, nil).Build()
		mockey.Mock((*fakeTransformRegistration).OnFailure).To(func(_ *fakeTransformRegistration, callback func(error)) {
			observer <- callback
		}).Build()
		failed := make(chan struct{}, 1)
		req := f.request(1, 1, 1)
		req.OnUnrecoverable = func() { failed <- struct{}{} }
		f.manager.Acquire(req)
		f.await(t, 1)
		callback := <-observer
		callback(merr.WrapErrServiceNotReadyMsg("live application failed"))
		select {
		case <-failed:
		case <-time.After(5 * time.Second):
			t.Fatal("live failure did not invalidate View")
		}
		_, err := f.manager.AcquireSealedSegmentHandles(t.Context(), req.Key, req.View, 0)
		require.Error(t, err)
		f.drop(t, req)
	})
}

func TestSegmentResourceQueryWaitCancellationReleasesPins(t *testing.T) {
	mockey.PatchConvey("a query canceled while waiting for its instance cannot leak resource pins", t, func() {
		f := setupResourceTest(t, nil)
		req := f.acquire(1, 1, 1)
		f.await(t, 1)
		entered := make(chan struct{})
		mockey.Mock(instantTransformRegistration.WaitTransformVisible).To(func(_ instantTransformRegistration, ctx context.Context, _ uint64) error {
			close(entered)
			<-ctx.Done()
			return ctx.Err()
		}).Build()
		ctx, cancel := context.WithCancel(t.Context())
		result := make(chan error, 1)
		go func() {
			_, err := f.manager.AcquireSealedSegmentHandles(ctx, req.Key, req.View, 100)
			result <- err
		}()
		<-entered
		dropped := f.beginDrop(req)
		require.Zero(t, f.releases.Load(), "pending query owns the instance after its View exits")
		cancel()
		require.ErrorIs(t, <-result, context.Canceled)
		awaitShutdown(t, dropped)
		require.Eventually(t, func() bool { return f.releases.Load() == 1 }, 5*time.Second, time.Millisecond)
	})
}

func TestSegmentResourceUsesFetchedCursorAcrossViewVersions(t *testing.T) {
	mockey.PatchConvey("View versions reuse the actual base and its fetched replay cursor", t, func() {
		f := setupResourceTest(t, nil)
		later := f.request(2, 1, 1)
		f.manager.Acquire(later)
		f.await(t, 1)
		earlier := f.request(1, 1, 1)
		f.manager.Acquire(earlier)
		f.await(t, 1)
		require.EqualValues(t, 1, f.loads.Load())
		f.drop(t, later)
		require.Zero(t, f.releases.Load())
		handles, err := f.manager.AcquireSealedSegmentHandles(t.Context(), earlier.Key, earlier.View, 0)
		require.NoError(t, err)
		require.EqualValues(t, 50, handles[0].Segment().TransformStartAfterTimeTick())
		handles[0].Release()
		f.drop(t, earlier)
		require.EqualValues(t, 1, f.releases.Load())
	})
}

func TestSegmentResourceFailureLeavesOtherInstancesQueryable(t *testing.T) {
	mockey.PatchConvey("only Views referencing the failed base are invalidated", t, func() {
		f := setupResourceTest(t, nil)
		f.registerMock.UnPatch()
		broken := make(chan struct{})
		failedReg := &fakeTransformRegistration{waitCh: make(chan struct{})}
		close(failedReg.waitCh)
		failure := merr.WrapErrServiceInternalMsg("transform application failed")
		var registered atomic.Int32
		mockey.Mock((*fakeTransformLogBuffer).RegisterSegment).To(func(_ *fakeTransformLogBuffer, _ context.Context, segment TransformSegment) (TransformRegistration, error) {
			if segment.ID() == 1000 && registered.Add(1) == 1 {
				return failedReg, nil
			}
			return instantTransformRegistration{}, nil
		}).Build()
		observer := make(chan func(error), 1)
		mockey.Mock((*fakeTransformRegistration).OnFailure).To(func(_ *fakeTransformRegistration, callback func(error)) {
			observer <- callback
		}).Build()
		mockey.Mock((*fakeTransformRegistration).WaitTransformVisible).To(func(_ *fakeTransformRegistration, _ context.Context, _ uint64) error {
			select {
			case <-broken:
				return failure
			default:
				return nil
			}
		}).Build()
		failed := make(chan struct{}, 1)
		first := f.request(1, 1, 1)
		first.OnUnrecoverable = func() { failed <- struct{}{} }
		f.manager.Acquire(first)
		f.await(t, 1)
		healthy := f.request(2, 1, 1)
		healthy.View.Partitions[0].SegmentIds = []int64{2000}
		f.manager.Acquire(healthy)
		f.await(t, 1)
		// Existing query references still own the failed base until they release.
		held, err := f.manager.AcquireSealedSegmentHandles(t.Context(), first.Key, first.View, 50)
		require.NoError(t, err)
		close(broken)
		callback := <-observer
		callback(failure)
		select {
		case <-failed:
		case <-time.After(5 * time.Second):
			t.Fatal("instance failure did not reach its View")
		}
		for _, tick := range []uint64{0, 50, 100} {
			_, err = f.manager.AcquireSealedSegmentHandles(t.Context(), first.Key, first.View, tick)
			require.Error(t, err)
		}
		query, err := f.manager.AcquireSealedSegmentHandles(t.Context(), healthy.Key, healthy.View, 100)
		require.NoError(t, err)
		query[0].Release()
		dropped := f.beginDrop(first)
		require.Zero(t, f.releases.Load(), "failure cannot destroy a resource borrowed by an executing query")
		held[0].Release()
		awaitShutdown(t, dropped)
		require.Eventually(t, func() bool { return f.releases.Load() == 1 }, 5*time.Second, time.Millisecond)
		// Reconstruction uses a fresh registration even for the same SegmentID.
		replacement := f.acquire(3, 1, 1)
		f.await(t, 1)
		query, err = f.manager.AcquireSealedSegmentHandles(t.Context(), replacement.Key, replacement.View, 100)
		require.NoError(t, err)
		query[0].Release()
		f.drop(t, replacement)
		f.drop(t, healthy)
	})
}

func TestSegmentResourceUsesViewIndexSelection(t *testing.T) {
	mockey.PatchConvey("same-schema Views select different index artifacts without mutating cached metadata", t, func() {
		f := setupResourceTest(t, nil)
		f.getMock.UnPatch()
		source := resourceSnapshot(1, 1000, 1)
		source.LoadInfo.IndexInfos = []*querypb.FieldIndexInfo{{FieldID: 100, IndexID: 300}, {FieldID: 100, IndexID: 301}}
		mockey.Mock((*resourceTestMetadata).GetQueryViewSegmentLoadInfo).To(func(_ *resourceTestMetadata, _ context.Context, collection, segment int64) (SegmentLoadInfoSnapshot, error) {
			snapshot := source
			snapshot.CollectionID, snapshot.SegmentID = collection, segment
			// The fixture's IDs match the acquired View; the metadata itself is
			// intentionally shared across preparations to exercise immutability.
			snapshot.LoadInfo.CollectionID, snapshot.LoadInfo.SegmentID = collection, segment
			return snapshot, nil
		}).Build()
		f.dependencyMock.UnPatch()
		mockey.Mock((*fakeQueryViewCollectionRuntimeManager).Acquire).To(func(_ *fakeQueryViewCollectionRuntimeManager, _ context.Context, view *qviews.QueryViewAtQueryNode) (CollectionRuntimeGuard, bool, error) {
			id := int64(299 + view.IntoProto().GetMeta().GetLoadInfoVersion())
			return &fakeCollectionRuntimeGuard{schema: &schemapb.CollectionSchema{Version: 1}, updatedIndexes: []*indexpb.IndexInfo{{FieldID: 100, IndexID: id}}}, false, nil
		}).Build()
		observed := make(chan int64, 2)
		f.manager.estimator = &resourceTestEstimator{}
		mockey.Mock((*resourceTestEstimator).Reserve).To(func(_ *resourceTestEstimator, _ context.Context, info *querypb.SegmentLoadInfo, c CollectionRuntime) (ResourceReservation, error) {
			require.Len(t, info.IndexInfos, 1)
			require.Equal(t, c.IndexInfos()[0].IndexID, info.IndexInfos[0].IndexID)
			info.EstimatedBytesPerRow = 123
			observed <- info.IndexInfos[0].IndexID
			return nil, nil
		}).Build()
		f.prepareMock.UnPatch()
		mockey.Mock((*resourceTestLoader).PrepareReadState).To(func(_ *resourceTestLoader, _ context.Context, _ TransformSegment, _ segments.ReadState, c CollectionRuntime, snapshot SegmentLoadInfoSnapshot) (segments.ReadState, error) {
			require.Len(t, snapshot.LoadInfo.IndexInfos, 1)
			require.Equal(t, c.IndexInfos()[0].IndexID, snapshot.LoadInfo.IndexInfos[0].IndexID)
			require.EqualValues(t, 123, snapshot.LoadInfo.EstimatedBytesPerRow)
			return &resourceTestRead{}, nil
		}).Build()
		a := f.acquire(1, 1, 1)
		f.await(t, 1)
		require.EqualValues(t, 300, <-observed)
		f.manager.mu.Lock()
		resource := f.manager.resources[1000]
		cachedInfo := resource.snapshot.LoadInfo
		baseInfo := resource.bases[0].snapshot.LoadInfo
		f.manager.mu.Unlock()
		require.Same(t, cachedInfo, baseInfo, "the base must retain the source snapshot, not the operation's filtered copy")
		require.Len(t, baseInfo.IndexInfos, 2)
		require.Zero(t, baseInfo.EstimatedBytesPerRow, "node-local preparation must not modify the retained snapshot")
		b := f.acquire(2, 1, 2)
		f.await(t, 1)
		require.EqualValues(t, 301, <-observed)
		require.Len(t, source.LoadInfo.IndexInfos, 2)
		require.Zero(t, source.LoadInfo.EstimatedBytesPerRow)
		require.EqualValues(t, 1, f.loads.Load(), "read bindings share compatible physical rows")
		f.drop(t, a)
		f.drop(t, b)
	})
}

func TestSegmentResourceConcurrentViewPreparationPreservesSharedMetadata(t *testing.T) {
	mockey.PatchConvey("preparing another View cannot mutate metadata held by an active query", t, func() {
		f := setupResourceTest(t, nil)
		source := resourceSnapshot(100, 1000, 1)
		for _, id := range []int64{300, 301} {
			source.LoadInfo.IndexInfos = append(source.LoadInfo.IndexInfos, &querypb.FieldIndexInfo{
				FieldID: 100, IndexID: id, IndexFilePaths: []string{fmt.Sprintf("index/%d", id)},
				IndexParams: []*commonpb.KeyValuePair{{Key: "index_type", Value: "INVERTED"}},
			})
		}
		expected := proto.Clone(source.LoadInfo).(*querypb.SegmentLoadInfo)
		f.getMock.UnPatch()
		mockey.Mock((*resourceTestMetadata).GetQueryViewSegmentLoadInfo).Return(source, nil).Build()
		f.dependencyMock.UnPatch()
		mockey.Mock((*fakeQueryViewCollectionRuntimeManager).Acquire).To(func(_ *fakeQueryViewCollectionRuntimeManager, _ context.Context, view *qviews.QueryViewAtQueryNode) (CollectionRuntimeGuard, bool, error) {
			id := int64(299 + view.IntoProto().GetMeta().GetLoadInfoVersion())
			return &fakeCollectionRuntimeGuard{schemaVersion: 1, schema: &schemapb.CollectionSchema{Version: 1}, updatedIndexes: []*indexpb.IndexInfo{{FieldID: 100, IndexID: id}}}, false, nil
		}).Build()
		f.manager.estimator = &resourceTestEstimator{}
		mockey.Mock((*resourceTestEstimator).Reserve).To(func(_ *resourceTestEstimator, _ context.Context, info *querypb.SegmentLoadInfo, collection CollectionRuntime) (ResourceReservation, error) {
			info.EstimatedBytesPerRow = collection.IndexInfos()[0].IndexID
			return nil, nil
		}).Build()
		prepared := make(chan *querypb.SegmentLoadInfo, 2)
		start := make(chan struct{})
		release := sync.OnceFunc(func() { close(start) })
		defer release()
		f.prepareMock.UnPatch()
		mockey.Mock((*resourceTestLoader).PrepareReadState).To(func(_ *resourceTestLoader, ctx context.Context, _ TransformSegment, _ segments.ReadState, collection CollectionRuntime, snapshot SegmentLoadInfoSnapshot) (segments.ReadState, error) {
			info := snapshot.LoadInfo
			id := collection.IndexInfos()[0].IndexID
			prepared <- info
			if id == 301 {
				select {
				case <-start:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			for iteration := 0; iteration < 256; iteration++ {
				info.IndexInfos[0].IndexParams[0].Value = fmt.Sprintf("view-%d-%d", id, iteration)
				info.IndexInfos[0].IndexFilePaths[0] = fmt.Sprintf("prepared/%d/%d", id, iteration)
			}
			return &resourceTestRead{}, nil
		}).Build()

		first := f.acquire(1, 1, 1)
		f.await(t, 1)
		firstInfo := <-prepared
		require.Len(t, firstInfo.IndexInfos, 1)
		require.EqualValues(t, 300, firstInfo.IndexInfos[0].IndexID)
		firstExpected := proto.Clone(firstInfo).(*querypb.SegmentLoadInfo)
		held, err := f.manager.AcquireSealedSegmentHandles(t.Context(), first.Key, first.View, 0)
		require.NoError(t, err)
		defer held[0].Release()
		f.manager.mu.Lock()
		resource := f.manager.resources[1000]
		cachedInfo, baseInfo := resource.snapshot.LoadInfo, resource.bases[0].snapshot.LoadInfo
		f.manager.mu.Unlock()
		require.Same(t, cachedInfo, baseInfo)

		second := f.acquire(2, 1, 2)
		var secondInfo *querypb.SegmentLoadInfo
		select {
		case secondInfo = <-prepared:
		case <-time.After(5 * time.Second):
			t.Fatal("second View did not start read preparation")
		}
		var changed atomic.Bool
		var readers sync.WaitGroup
		for range 4 {
			readers.Go(func() {
				<-start
				for range 256 {
					if !proto.Equal(cachedInfo, expected) || !proto.Equal(baseInfo, expected) || !proto.Equal(firstInfo, firstExpected) {
						changed.Store(true)
					}
				}
			})
		}
		release()
		f.await(t, 1)
		readers.Wait()
		require.False(t, changed.Load(), "private preparation writes escaped into shared metadata")
		require.True(t, proto.Equal(source.LoadInfo, expected))
		require.True(t, proto.Equal(baseInfo, expected))
		require.NotSame(t, firstInfo, secondInfo)
		require.Len(t, secondInfo.IndexInfos, 1)
		require.EqualValues(t, 301, secondInfo.IndexInfos[0].IndexID)
		require.EqualValues(t, 300, firstInfo.EstimatedBytesPerRow)
		require.EqualValues(t, 301, secondInfo.EstimatedBytesPerRow)
		require.Equal(t, "view-300-255", firstInfo.IndexInfos[0].IndexParams[0].Value)
		require.Equal(t, "view-301-255", secondInfo.IndexInfos[0].IndexParams[0].Value)
		require.EqualValues(t, 1, f.loads.Load())
		dropped := f.beginDrop(first)
		requireDropPending(t, dropped)
		held[0].Release()
		awaitShutdown(t, dropped)
		f.drop(t, second)
	})
}
