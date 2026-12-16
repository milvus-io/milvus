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

package metacache

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func withReadConcurrency(t *testing.T, value string) {
	t.Helper()
	paramtable.Init()
	old := paramtable.Get().MetaStoreCfg.ReadConcurrency.SwapTempValue(value)
	t.Cleanup(func() {
		paramtable.Get().MetaStoreCfg.ReadConcurrency.SwapTempValue(old)
	})
}

func decodedCollectionSegment(t *testing.T, collID, segID int64, ch string) *datapb.SegmentInfo {
	t.Helper()
	seg := decodedSegment(t, segID, ch, "parquet")
	seg.CollectionID = collID
	seg.State = commonpb.SegmentState_Flushed
	return seg
}

func TestRecoveryRead_BoundedBackpressure(t *testing.T) {
	withReadConcurrency(t, "2")

	const numCollections = 6
	collectionIDs := make([]int64, 0, numCollections)
	for id := int64(1); id <= numCollections; id++ {
		collectionIDs = append(collectionIDs, id)
	}

	listed := make(chan int64, numCollections)
	var (
		inFlightUnnormalized atomic.Int32
		maxUnnormalized      atomic.Int32
		listStarted          atomic.Int32
	)
	recordMax := func(cur int32) {
		for {
			prev := maxUnnormalized.Load()
			if cur <= prev || maxUnnormalized.CompareAndSwap(prev, cur) {
				return
			}
		}
	}

	catalog := mocks.NewDataCoordCatalog(t)
	catalog.EXPECT().ListChannelCheckpoint(mock.Anything).Return(map[string]*msgpb.MsgPosition{
		"ch-1": {Timestamp: 100},
	}, nil).Once()
	catalog.EXPECT().ListSegments(mock.Anything, mock.AnythingOfType("int64")).RunAndReturn(
		func(_ context.Context, collID int64) ([]*datapb.SegmentInfo, error) {
			listStarted.Add(1)
			recordMax(inFlightUnnormalized.Add(1))
			ch := fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", collID)
			seg := decodedCollectionSegment(t, collID, collID*10, ch)
			listed <- collID
			return []*datapb.SegmentInfo{seg}, nil
		},
	).Times(numCollections)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	read := StartRecoveryRead(ctx, catalog, collectionIDs)
	t.Cleanup(func() {
		cancel()
		read.Wait()
	})

	// Wait for the bounded capacity (2 collections) to fill with no consumer yet.
	for range 2 {
		select {
		case <-listed:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for initial bounded prefetch reads")
		}
	}

	// Backpressure must pause further catalog reads while no consumer drains the stream.
	select {
	case extra := <-listed:
		t.Fatalf("expected backpressure after 2 collections, but collection %d was also prefetched", extra)
	case <-time.After(100 * time.Millisecond):
	}
	assert.Equal(t, int32(2), listStarted.Load())
	assert.Equal(t, 2, len(read.records))

	store := NewMetaStore(catalog)
	for _, collID := range collectionIDs {
		ch := strings.Clone(fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", collID))
		collectionsOf(store).Put(&CollectionInfo{
			ID:            collID,
			Schema:        fullNullCountsSchema(),
			VChannelNames: []string{ch},
		})
	}

	err := store.LoadFromRecovery(ctx, func(seg *datapb.SegmentInfo) (*datapb.SegmentInfo, error) {
		inFlightUnnormalized.Add(-1)
		return seg, nil
	}, read)
	require.NoError(t, err)

	assert.Equal(t, int32(numCollections), listStarted.Load())
	assert.LessOrEqual(t, maxUnnormalized.Load(), int32(2), "unnormalized collections must stay bounded by ReadConcurrency")

	for _, collID := range collectionIDs {
		seg, ok := store.GetSegment(collID * 10)
		require.True(t, ok)
		assert.Equal(t, map[int64]int64{102: 3}, seg.GetStats().GetNullCounts())
	}
	require.NotNil(t, store.GetChannelCheckpoint("ch-1"))
	assert.EqualValues(t, 100, store.GetChannelCheckpoint("ch-1").GetTimestamp())
}

func TestRecoveryRead_StreamsNormalizationBeforeAllReadsComplete(t *testing.T) {
	withReadConcurrency(t, "2")

	ch1 := strings.Clone("by-dev-rootcoord-dml_0_1v0")
	ch2 := strings.Clone("by-dev-rootcoord-dml_0_2v0")
	ch3 := strings.Clone("by-dev-rootcoord-dml_0_3v0")

	seg1 := decodedCollectionSegment(t, 1, 10, ch1)
	seg2 := decodedCollectionSegment(t, 2, 20, ch2)
	seg3 := decodedCollectionSegment(t, 3, 30, ch3)

	slowStarted := make(chan struct{})
	releaseSlow := make(chan struct{})
	coll3ListedWhileSlowBlocked := make(chan struct{})

	catalog := mocks.NewDataCoordCatalog(t)
	catalog.EXPECT().ListChannelCheckpoint(mock.Anything).Return(map[string]*msgpb.MsgPosition{}, nil).Once()
	catalog.EXPECT().ListSegments(mock.Anything, int64(1)).Return([]*datapb.SegmentInfo{seg1}, nil).Once()
	catalog.EXPECT().ListSegments(mock.Anything, int64(2)).RunAndReturn(
		func(ctx context.Context, _ int64) ([]*datapb.SegmentInfo, error) {
			close(slowStarted)
			select {
			case <-releaseSlow:
				return []*datapb.SegmentInfo{seg2}, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		},
	).Once()
	catalog.EXPECT().ListSegments(mock.Anything, int64(3)).RunAndReturn(
		func(_ context.Context, _ int64) ([]*datapb.SegmentInfo, error) {
			// Collection 3 can only be scheduled once collection 1's normalization
			// completed and released its permit, while collection 2 is still blocked.
			assert.Equal(t, map[int64]int64{102: 3}, seg1.GetStats().GetNullCounts(),
				"collection 1 must already be pruned before collection 2 finishes reading")
			assert.Same(t, unsafe.StringData(ch1), unsafe.StringData(seg1.GetInsertChannel()),
				"collection 1 channel string must already be normalized")
			close(coll3ListedWhileSlowBlocked)
			return []*datapb.SegmentInfo{seg3}, nil
		},
	).Once()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	read := StartRecoveryRead(ctx, catalog, []int64{1, 2, 3})
	t.Cleanup(func() {
		cancel()
		read.Wait()
	})

	select {
	case <-slowStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("slow collection read did not start")
	}

	store := NewMetaStore(catalog)
	collectionsOf(store).Put(&CollectionInfo{ID: 1, Schema: fullNullCountsSchema(), VChannelNames: []string{ch1}})
	collectionsOf(store).Put(&CollectionInfo{ID: 2, Schema: fullNullCountsSchema(), VChannelNames: []string{ch2}})
	collectionsOf(store).Put(&CollectionInfo{ID: 3, Schema: fullNullCountsSchema(), VChannelNames: []string{ch3}})

	normalizedIDs := make(chan int64, 3)
	loadDone := conc.Go(func() (struct{}, error) {
		return struct{}{}, store.LoadFromRecovery(ctx, func(seg *datapb.SegmentInfo) (*datapb.SegmentInfo, error) {
			normalizedIDs <- seg.GetCollectionID()
			return seg, nil
		}, read)
	})

	// Collection 1 and collection 3 must both stream through normalization while collection 2 is still blocked.
	select {
	case <-coll3ListedWhileSlowBlocked:
	case <-time.After(5 * time.Second):
		t.Fatal("collection 1 was not normalized and collection 3 was not fetched while collection 2 was still blocked")
	}

	gotBeforeSlow := make([]int64, 0, 2)
	for range 2 {
		select {
		case id := <-normalizedIDs:
			gotBeforeSlow = append(gotBeforeSlow, id)
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for streaming normalization of fast collections")
		}
	}
	assert.ElementsMatch(t, []int64{1, 3}, gotBeforeSlow)

	close(releaseSlow)
	_, err := loadDone.Await()
	require.NoError(t, err)

	for _, segID := range []int64{10, 20, 30} {
		got, ok := store.GetSegment(segID)
		require.True(t, ok)
		assert.Equal(t, map[int64]int64{102: 3}, got.GetStats().GetNullCounts())
	}
}

func TestRecoveryRead_CancelAndWaitWithoutConsumer(t *testing.T) {
	withReadConcurrency(t, "2")

	listed := make(chan int64, 5)
	var listCount atomic.Int32
	catalog := mocks.NewDataCoordCatalog(t)
	catalog.EXPECT().ListChannelCheckpoint(mock.Anything).RunAndReturn(
		func(ctx context.Context) (map[string]*msgpb.MsgPosition, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		},
	).Once()
	catalog.EXPECT().ListSegments(mock.Anything, mock.AnythingOfType("int64")).RunAndReturn(
		func(_ context.Context, collID int64) ([]*datapb.SegmentInfo, error) {
			listCount.Add(1)
			listed <- collID
			return nil, nil
		},
	).Times(2)

	ctx, cancel := context.WithCancel(context.Background())
	read := StartRecoveryRead(ctx, catalog, []int64{1, 2, 3, 4, 5})

	for range 2 {
		select {
		case <-listed:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for bounded reads")
		}
	}

	cancel()
	waited := conc.Go(func() (struct{}, error) {
		read.Wait()
		return struct{}{}, nil
	})
	select {
	case <-waited.Inner():
	case <-time.After(5 * time.Second):
		t.Fatal("RecoveryRead.Wait deadlocked after cancel without consumer")
	}
	assert.Equal(t, int32(2), listCount.Load())
}

func TestRecoveryRead_NormalizerErrorAbortsProducerWithoutDeadlock(t *testing.T) {
	withReadConcurrency(t, "2")

	normErr := errors.New("bad segment")
	slowStarted := make(chan struct{})

	catalog := mocks.NewDataCoordCatalog(t)
	catalog.EXPECT().ListChannelCheckpoint(mock.Anything).RunAndReturn(
		func(ctx context.Context) (map[string]*msgpb.MsgPosition, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		},
	).Once()
	catalog.EXPECT().ListSegments(mock.Anything, int64(1)).Return(
		[]*datapb.SegmentInfo{{ID: 10, CollectionID: 1, State: commonpb.SegmentState_Flushed}}, nil,
	).Once()
	catalog.EXPECT().ListSegments(mock.Anything, int64(2)).RunAndReturn(
		func(ctx context.Context, _ int64) ([]*datapb.SegmentInfo, error) {
			close(slowStarted)
			<-ctx.Done()
			return nil, ctx.Err()
		},
	).Once()

	// Intentionally pass an uncanceled background context to StartRecoveryRead:
	// LoadFromRecovery must abort the RecoveryRead itself on normalizer failure.
	read := StartRecoveryRead(context.Background(), catalog, []int64{1, 2, 3, 4, 5})

	select {
	case <-slowStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("collection 2 read did not start")
	}

	store := NewMetaStore(catalog)
	err := store.LoadFromRecovery(context.Background(), func(seg *datapb.SegmentInfo) (*datapb.SegmentInfo, error) {
		return nil, normErr
	}, read)
	require.ErrorIs(t, err, normErr)
	assert.Empty(t, store.GetAllSegments(), "failed load must not install segments")
	assert.Empty(t, store.GetChannelCheckpoints(), "failed load must not install checkpoints")

	waited := conc.Go(func() (struct{}, error) {
		read.Wait()
		return struct{}{}, nil
	})
	select {
	case <-waited.Inner():
	case <-time.After(5 * time.Second):
		t.Fatal("RecoveryRead.Wait deadlocked after normalizer error")
	}

	// Verify retrying on the same MetaStore via LoadFromCatalog still works.
	retryCatalog := mocks.NewDataCoordCatalog(t)
	retryCatalog.EXPECT().ListSegments(mock.Anything, int64(1)).Return(
		[]*datapb.SegmentInfo{{ID: 10, CollectionID: 1, State: commonpb.SegmentState_Flushed}}, nil,
	).Once()
	retryCatalog.EXPECT().ListChannelCheckpoint(mock.Anything).Return(
		map[string]*msgpb.MsgPosition{"ch-1": {Timestamp: 42}}, nil,
	).Once()
	store.(*metaStore).catalog = retryCatalog

	require.NoError(t, store.LoadFromCatalog(context.Background(), []int64{1}, nil))
	_, ok := store.GetSegment(10)
	require.True(t, ok)
	assert.EqualValues(t, 42, store.GetChannelCheckpoint("ch-1").GetTimestamp())
}

func TestRecoveryRead_ConsumerCancelAbortsProducerWithoutDeadlock(t *testing.T) {
	withReadConcurrency(t, "2")

	inNormalizer := make(chan struct{})
	slowStarted := make(chan struct{})

	catalog := mocks.NewDataCoordCatalog(t)
	catalog.EXPECT().ListChannelCheckpoint(mock.Anything).RunAndReturn(
		func(ctx context.Context) (map[string]*msgpb.MsgPosition, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		},
	).Once()
	catalog.EXPECT().ListSegments(mock.Anything, int64(1)).Return(
		[]*datapb.SegmentInfo{{ID: 10, CollectionID: 1, State: commonpb.SegmentState_Flushed}}, nil,
	).Once()
	catalog.EXPECT().ListSegments(mock.Anything, int64(2)).RunAndReturn(
		func(ctx context.Context, _ int64) ([]*datapb.SegmentInfo, error) {
			close(slowStarted)
			<-ctx.Done()
			return nil, ctx.Err()
		},
	).Once()

	read := StartRecoveryRead(context.Background(), catalog, []int64{1, 2, 3, 4})

	select {
	case <-slowStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("collection 2 read did not start")
	}

	consumerCtx, cancelConsumer := context.WithCancel(context.Background())
	store := NewMetaStore(catalog)
	loadDone := conc.Go(func() (struct{}, error) {
		return struct{}{}, store.LoadFromRecovery(consumerCtx, func(seg *datapb.SegmentInfo) (*datapb.SegmentInfo, error) {
			close(inNormalizer)
			<-consumerCtx.Done()
			return nil, consumerCtx.Err()
		}, read)
	})

	select {
	case <-inNormalizer:
	case <-time.After(5 * time.Second):
		t.Fatal("consumer did not reach normalizer")
	}
	cancelConsumer()

	_, err := loadDone.Await()
	require.ErrorIs(t, err, context.Canceled)

	waited := conc.Go(func() (struct{}, error) {
		read.Wait()
		return struct{}{}, nil
	})
	select {
	case <-waited.Inner():
	case <-time.After(5 * time.Second):
		t.Fatal("RecoveryRead.Wait deadlocked after consumer cancellation")
	}
}

func TestRecoveryRead_CatalogErrorPropagates(t *testing.T) {
	withReadConcurrency(t, "2")

	catalogErr := errors.New("etcd unavailable")
	catalog := mocks.NewDataCoordCatalog(t)
	catalog.EXPECT().ListChannelCheckpoint(mock.Anything).RunAndReturn(
		func(ctx context.Context) (map[string]*msgpb.MsgPosition, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		},
	).Once()
	catalog.EXPECT().ListSegments(mock.Anything, int64(1)).Return(
		[]*datapb.SegmentInfo{{ID: 10, CollectionID: 1, State: commonpb.SegmentState_Flushed}}, nil,
	).Maybe()
	catalog.EXPECT().ListSegments(mock.Anything, int64(2)).Return(nil, catalogErr).Once()
	catalog.EXPECT().ListSegments(mock.Anything, mock.AnythingOfType("int64")).RunAndReturn(
		func(ctx context.Context, _ int64) ([]*datapb.SegmentInfo, error) {
			return nil, ctx.Err()
		},
	).Maybe()

	read := StartRecoveryRead(context.Background(), catalog, []int64{1, 2, 3, 4})
	defer read.Wait()

	store := NewMetaStore(catalog)
	err := store.LoadFromRecovery(context.Background(), nil, read)
	require.ErrorIs(t, err, catalogErr)
	assert.Empty(t, store.GetAllSegments())
}
