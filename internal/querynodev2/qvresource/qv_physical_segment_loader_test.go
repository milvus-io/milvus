//go:build test && dynamic

package qvresource

import (
	"context"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestQueryViewPhysicalSegmentLoader_LoadBorrowsCollectionAndWrapsSegment(t *testing.T) {
	segments := &fakeQVSegmentManager{}
	loader := &fakeQVLoader{segment: &fakeQVSegment{id: 10, partitionID: 100}}
	physical := newQueryViewPhysicalSegmentLoader(segments, loader)

	loaded, _, err := physical.LoadBase(
		context.Background(),
		&querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 10, PartitionID: 100, InsertChannel: "v1", DeltaPosition: &msgpb.MsgPosition{Timestamp: 999}, TransformStartAfterTimetick: 50},
		fakeQVCollectionRuntime{collectionID: 1, schema: &schemapb.CollectionSchema{Name: "coll"}, schemaVersion: 9},
	)
	require.NoError(t, err)

	assert.Equal(t, int64(1), loader.collectionID)
	assert.True(t, loader.newCalled)
	assert.True(t, loader.loadCalled)
	assert.True(t, loader.deltaCalled)
	assert.True(t, loader.pkCalled)
	assert.True(t, loader.finalized)
	assert.Equal(t, int64(10), loaded.ID())
	assert.Equal(t, int64(100), loaded.PartitionID())
	assert.Equal(t, "v1", loaded.VChannel())
	assert.Equal(t, uint64(50), loaded.TransformStartAfterTimeTick())
}

func TestQueryViewL0UsesPrivatePlanForInitialRead(t *testing.T) {
	loader := &fakeQVLoader{segment: &fakeQVSegment{id: 10}}
	physical := newQueryViewPhysicalSegmentLoader(nil, loader)
	pin := mockey.Mock((*fakeQVLoader).PinInitialReadState).Return(nil, assert.AnError).Build()
	defer pin.UnPatch()
	_, _, err := physical.LoadBase(t.Context(), &querypb.SegmentLoadInfo{SegmentID: 10, Level: datapb.SegmentLevel_L0}, fakeQVCollectionRuntime{})
	require.NoError(t, err)
	require.True(t, loader.pkCalled)
	require.False(t, loader.loadCalled)
	require.True(t, loader.finalized)
	require.Zero(t, pin.Times())
}

type testTransformSegmentWrapper struct {
	qnview.TransformSegment
}

func (s *testTransformSegmentWrapper) UnwrapTransformSegment() qnview.TransformSegment {
	return s.TransformSegment
}

func TestRealQVSegmentLoader_NewSegmentUsesCollection(t *testing.T) {
	schema := &schemapb.CollectionSchema{Name: "coll"}
	localCollection := segments.NewCollectionWithoutSegcoreForTest(1, schema)
	collections := &fakeQVCollectionManager{collection: localCollection}
	runtime := &queryViewCollectionRuntimeGuard{
		collection:   localCollection,
		collectionID: 1,
		schema:       schema,
	}

	var usedCollection *segments.Collection
	patch := mockey.Mock(segments.NewSegment).
		To(func(_ context.Context, collection *segments.Collection, _ segments.SegmentManager, _ segments.SegmentType, _ int64, _ *querypb.SegmentLoadInfo) (*segments.LocalSegment, error) {
			usedCollection = collection
			return nil, assert.AnError
		}).
		Build()
	t.Cleanup(func() {
		patch.UnPatch()
	})

	loader := realQVSegmentLoader{}
	_, err := loader.NewSegment(context.Background(), runtime, &querypb.SegmentLoadInfo{CollectionID: 1})
	require.ErrorIs(t, err, assert.AnError)
	assert.Same(t, localCollection, usedCollection)
	assert.Zero(t, collections.getCount)
}

func TestRealQVSegmentLoaderKeepsManifestStatsOutOfLoadInfo(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	require.NoError(t, params.Save(params.CommonCfg.BloomFilterEnabled.Key, "true"))
	t.Cleanup(func() { params.Reset(params.CommonCfg.BloomFilterEnabled.Key) })
	dir := t.TempDir()
	config := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
	entries := packed.TextIndexStatEntries(map[int64]*datapb.TextIndexStats{
		101: {FieldID: 101, MemorySize: 300, LogSize: 400, Files: []string{filepath.Join(dir, "text.v3")}},
	}, 3)
	entries = append(entries, packed.FieldBinlogStatEntry("bloom_filter", 100, &datapb.FieldBinlog{
		Binlogs: []*datapb.Binlog{{LogPath: filepath.Join(dir, "_stats", "bloom_filter.100", "1"), MemorySize: 700}},
	}))
	pointer, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(dir, packed.ManifestEarliest), config,
		&packed.ManifestUpdates{Stats: entries})
	require.NoError(t, err)
	manifest, err := packed.OpenLoadManifest(t.Context(), pointer, config)
	require.NoError(t, err)
	defer manifest.Close()
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "body", DataType: schemapb.DataType_VarChar},
	}}
	collection := segments.NewCollectionWithoutSegcoreForTest(1, schema).WithLoadScope(nil, []int64{100, 101})
	runtime := &queryViewCollectionRuntimeGuard{collection: collection, collectionID: 1, schema: schema}
	input := &querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 7, StorageVersion: storage.StorageV3, ManifestPath: pointer}
	patch := mockey.Mock(segments.NewSegment).To(func(_ context.Context, _ *segments.Collection, _ segments.SegmentManager, _ segments.SegmentType, _ int64, info *querypb.SegmentLoadInfo) (*segments.LocalSegment, error) {
		require.Same(t, input, info)
		require.Empty(t, info.GetTextStatsLogs())
		require.Empty(t, info.GetStatslogs())
		return nil, assert.AnError
	}).Build()
	defer patch.UnPatch()
	loader := realQVSegmentLoader{}
	_, err = loader.NewSegment(packed.WithLoadManifest(t.Context(), manifest), runtime, input)
	require.ErrorIs(t, err, assert.AnError)
	require.Equal(t, 1, patch.Times())
	require.Empty(t, input.GetTextStatsLogs())
	require.Empty(t, input.GetStatslogs())
}

func TestRealQVSegmentLoaderFinalizeFailureKeepsCollection(t *testing.T) {
	collection := segments.NewCollectionWithoutSegcoreForTest(1, &schemapb.CollectionSchema{})
	local := &qvLocalSegment{segment: &segments.LocalSegment{}, collection: collection}
	ctx := t.Context()
	patch := mockey.Mock((*segments.LocalSegment).FinalizeLoad).To(func(segment *segments.LocalSegment, actualCtx context.Context) error {
		require.Same(t, ctx, actualCtx)
		require.Same(t, local.segment, segment)
		return merr.ErrServiceResourceInsufficient
	}).Build()
	defer patch.UnPatch()
	require.ErrorIs(t, (realQVSegmentLoader{}).FinalizeLoad(ctx, local), merr.ErrServiceResourceInsufficient)
	require.Same(t, collection, local.Collection(), "failed finalization must not detach the preparing collection")
}

func TestPhysicalLoadFinalizationFailureReleasesBeforeAdmission(t *testing.T) {
	segment := &fakeQVSegment{id: 10}
	released := 0
	loader := &fakeQVLoader{
		segment: segment,
		admission: callbackLoadReservation{release: func() {
			released++
			require.Equal(t, 1, segment.releaseCount)
		}},
	}
	patch := mockey.Mock((*fakeQVLoader).FinalizeLoad).To(func(l *fakeQVLoader, ctx context.Context, loaded qvLoadedSegment) error {
		require.NoError(t, ctx.Err())
		require.True(t, l.loadCalled && l.deltaCalled && l.pkCalled)
		return merr.ErrServiceResourceInsufficient
	}).Build()
	defer patch.UnPatch()
	pin := mockey.Mock((*fakeQVLoader).PinInitialReadState).Return(nil, nil).Build()
	defer pin.UnPatch()
	loaded, read, err := newQueryViewPhysicalSegmentLoader(nil, loader).LoadBase(t.Context(), &querypb.SegmentLoadInfo{SegmentID: 10}, fakeQVCollectionRuntime{})
	require.ErrorIs(t, err, merr.ErrServiceResourceInsufficient)
	require.Nil(t, loaded)
	require.Nil(t, read)
	require.Zero(t, pin.Times(), "a failed base must not produce its initial read state")
	require.Equal(t, 1, released)
}

func TestQueryViewPhysicalSegmentLoaderLoadsPKCandidateWithSegmentData(t *testing.T) {
	pkStarted := make(chan struct{})
	loader := &fakeQVLoader{
		segment: &fakeQVSegment{id: 10, partitionID: 100},
		pkCandidateHook: func(context.Context) error {
			close(pkStarted)
			return nil
		},
		// Blocks the segment load until the PK candidate load has started.
		loadSegmentHook: func(context.Context) error {
			select {
			case <-pkStarted:
				return nil
			case <-time.After(10 * time.Second):
				return errors.New("PK candidate load did not overlap the segment load")
			}
		},
	}
	physical := newQueryViewPhysicalSegmentLoader(&fakeQVSegmentManager{}, loader)

	_, _, err := physical.LoadBase(
		context.Background(),
		&querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 10, PartitionID: 100},
		fakeQVCollectionRuntime{collectionID: 1},
	)
	require.NoError(t, err)
	assert.True(t, loader.deltaCalled)
	assert.True(t, loader.pkCalled)
}

func TestQueryViewPhysicalSegmentLoaderFailedLoadReleasesAfterPKCandidateStops(t *testing.T) {
	var pkStopped atomic.Bool
	var pkStoppedAtRelease bool
	segment := &fakeQVSegment{id: 10, partitionID: 100, onRelease: func() {
		pkStoppedAtRelease = pkStopped.Load()
	}}
	loadErr := errors.New("segment load failed")
	loader := &fakeQVLoader{
		segment: segment,
		pkCandidateHook: func(ctx context.Context) error {
			<-ctx.Done()
			pkStopped.Store(true)
			return ctx.Err()
		},
		loadSegmentHook: func(context.Context) error {
			return loadErr
		},
	}
	physical := newQueryViewPhysicalSegmentLoader(&fakeQVSegmentManager{}, loader)

	_, _, err := physical.LoadBase(
		context.Background(),
		&querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 10, PartitionID: 100},
		fakeQVCollectionRuntime{collectionID: 1},
	)
	require.ErrorIs(t, err, loadErr)
	assert.False(t, loader.deltaCalled)
	assert.Equal(t, 1, segment.releaseCount)
	assert.True(t, pkStoppedAtRelease)
}

func TestQueryViewPhysicalSegmentLoaderPKCandidateErrorCancelsSegmentLoad(t *testing.T) {
	segment := &fakeQVSegment{id: 10, partitionID: 100}
	pkErr := errors.New("bloom filter load failed")
	loader := &fakeQVLoader{
		segment: segment,
		pkCandidateHook: func(context.Context) error {
			return pkErr
		},
		loadSegmentHook: func(ctx context.Context) error {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(10 * time.Second):
				return errors.New("segment load was not canceled")
			}
		},
	}
	physical := newQueryViewPhysicalSegmentLoader(&fakeQVSegmentManager{}, loader)

	_, _, err := physical.LoadBase(
		context.Background(),
		&querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 10, PartitionID: 100},
		fakeQVCollectionRuntime{collectionID: 1},
	)
	require.ErrorIs(t, err, pkErr)
	assert.False(t, loader.deltaCalled)
	assert.Equal(t, 1, segment.releaseCount)
}

type callbackLoadReservation struct{ release func() }

func (r callbackLoadReservation) Release() { r.release() }

func TestPhysicalLoadReservationReleasedAfterCompanionAndCleanup(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(strconv.FormatBool(fail), func(t *testing.T) {
			pkDone := make(chan struct{})
			segment := &fakeQVSegment{id: 10, partitionID: 100}
			released := 0
			loader := &fakeQVLoader{
				segment: segment,
				pkCandidateHook: func(ctx context.Context) error {
					defer close(pkDone)
					if fail {
						<-ctx.Done()
						return ctx.Err()
					}
					return nil
				},
				loadSegmentHook: func(context.Context) error {
					if fail {
						return assert.AnError
					}
					return nil
				},
				admission: callbackLoadReservation{release: func() {
					released++
					select {
					case <-pkDone:
					default:
						t.Error("admission released before PK completed")
					}
					require.Equal(t, fail, segment.released)
				}},
			}
			physical := newQueryViewPhysicalSegmentLoader(&fakeQVSegmentManager{}, loader)
			_, _, err := physical.LoadBase(context.Background(), &querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 10}, fakeQVCollectionRuntime{collectionID: 1, schema: &schemapb.CollectionSchema{}})
			if fail {
				require.ErrorIs(t, err, assert.AnError)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, 1, released)
		})
	}
}
