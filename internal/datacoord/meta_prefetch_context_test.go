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

package datacoord

import (
	"context"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	catalogmocks "github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestMetaPrefetchIndexWriteContext(t *testing.T) {
	newCatalog := func(t *testing.T) *catalogmocks.GenericCatalog {
		catalog := catalogmocks.NewGenericCatalog(t)
		catalog.EXPECT().List(mock.Anything, metastore.IndexType, []string(nil), metastore.ListOptions{}).Return(metastore.ListResult{}, nil).Once()
		catalog.EXPECT().List(mock.Anything, metastore.SegmentIndexType, []string{"1"}, metastore.ListOptions{}).Return(catalogmocks.ListResultOf([]*model.SegmentIndex{{
			CollectionID: 1, PartitionID: 2, SegmentID: 10, IndexID: 100, BuildID: 1000,
		}}), nil).Once()
		catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType)).
			RunAndReturn(func(ctx context.Context, _ ...metastore.UpdateAction) error {
				t.Logf("catalog write: context error = %v", ctx.Err())
				return ctx.Err()
			})
		return catalog
	}

	t.Run("prefetch_cleanup_preserves_runtime_writes", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		catalog := newCatalog(t)
		catalogmocks.ExpectListSegments(catalog, int64(1), nil, nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ChannelCheckpointType, []string(nil), metastore.ListOptions{}).Return(metastore.ListResult{}, nil).Once()
		store := metacache.NewMetaStore(catalog)
		prefetched := startMetaPrefetch(ctx, catalog, store, []int64{1})
		defer prefetched.close()
		indexMeta, err := prefetched.index.Await()
		require.NoError(t, err)
		require.NoError(t, indexMeta.UpdateVersion(1000, 7), "write before cleanup")

		prefetched.close()
		require.NoError(t, ctx.Err(), "server context must remain alive")
		for attempt := 1; attempt <= 3; attempt++ {
			require.NoError(t, indexMeta.UpdateVersion(1000, 8), "runtime write attempt %d after cleanup", attempt)
		}
		cancel()
		require.ErrorIs(t, indexMeta.UpdateVersion(1000, 8), context.Canceled,
			"server shutdown must still cancel writes after prefetch cleanup")
	})

	t.Run("direct_recovery_control", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		indexMeta, err := index.NewIndexMeta(ctx, newCatalog(t), []int64{1})
		require.NoError(t, err)
		_, cancelRecovery := context.WithCancel(ctx)
		cancelRecovery()
		require.NoError(t, indexMeta.UpdateVersion(1000, 7))
		cancel()
		require.ErrorIs(t, indexMeta.UpdateVersion(1000, 8), context.Canceled,
			"real server shutdown must still cancel writes")
	})
}

func TestMetaPrefetchCloseCancelsIndexRecovery(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	fieldReadStarted := make(chan struct{})
	segmentReadStarted := make(chan struct{})
	catalog := catalogmocks.NewGenericCatalog(t)
	catalog.EXPECT().List(mock.Anything, metastore.IndexType, []string(nil), metastore.ListOptions{}).RunAndReturn(func(ctx context.Context, _ *metastore.ModelType, _ []string, _ metastore.ListOptions) (metastore.ListResult, error) {
		close(fieldReadStarted)
		<-ctx.Done()
		return metastore.ListResult{}, ctx.Err()
	}).Once()
	catalog.EXPECT().List(mock.Anything, metastore.SegmentIndexType, []string{"1"}, metastore.ListOptions{}).RunAndReturn(func(ctx context.Context, _ *metastore.ModelType, _ []string, _ metastore.ListOptions) (metastore.ListResult, error) {
		close(segmentReadStarted)
		<-ctx.Done()
		return metastore.ListResult{}, ctx.Err()
	}).Once()
	catalogmocks.ExpectListSegments(catalog, int64(1), nil, nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ChannelCheckpointType, []string(nil), metastore.ListOptions{}).Return(metastore.ListResult{}, nil).Once()
	store := metacache.NewMetaStore(catalog)
	prefetched := startMetaPrefetch(ctx, catalog, store, []int64{1})
	t.Cleanup(func() {
		cancel()
		prefetched.close()
	})
	for _, started := range []chan struct{}{fieldReadStarted, segmentReadStarted} {
		select {
		case <-started:
		case <-time.After(5 * time.Second):
			t.Fatal("index recovery did not start")
		}
	}
	closed := conc.Go(func() (struct{}, error) {
		prefetched.close()
		return struct{}{}, nil
	})
	select {
	case <-closed.Inner():
	case <-time.After(5 * time.Second):
		t.Fatal("prefetch cleanup did not cancel and join index recovery")
	}
	require.NoError(t, ctx.Err(), "canceling recovery must not stop the server")
	indexMeta, err := prefetched.index.Await()
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, indexMeta, "failed recovery must not publish partial metadata")
}

func TestMetaPrefetchCloseUnblocksBoundedSegmentBackpressure(t *testing.T) {
	paramtable.Init()
	old := paramtable.Get().MetaStoreCfg.ReadConcurrency.SwapTempValue("2")
	t.Cleanup(func() {
		paramtable.Get().MetaStoreCfg.ReadConcurrency.SwapTempValue(old)
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	listed := make(chan int64, 5)
	var listCount atomic.Int32
	catalog := catalogmocks.NewGenericCatalog(t)
	catalog.EXPECT().List(mock.Anything, metastore.IndexType, mock.Anything, mock.Anything).Return(metastore.ListResult{}, nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.SegmentIndexType, mock.Anything, mock.Anything).Return(metastore.ListResult{}, nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ChannelCheckpointType, mock.Anything, mock.Anything).Return(metastore.ListResult{}, nil).Maybe()
	catalog.EXPECT().List(mock.Anything, catalogmocks.TypeIn(
		metastore.InsertBinlogType, metastore.DeltaBinlogType,
		metastore.StatsBinlogType, metastore.BM25BinlogType,
	), mock.Anything, mock.Anything).Return(metastore.ListResult{}, nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.SegmentType, mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, _ *metastore.ModelType, prefix []string, _ metastore.ListOptions) (metastore.ListResult, error) {
			collID, err := strconv.ParseInt(prefix[0], 10, 64)
			if err != nil {
				return metastore.ListResult{}, err
			}
			listCount.Add(1)
			listed <- collID
			return metastore.ListResult{}, nil
		},
	).Times(2)

	s := &Server{ctx: ctx, catalog: catalog, metaStore: metacache.NewMetaStore(catalog)}
	s.StartMetaPrefetch([]int64{1, 2, 3, 4, 5})
	t.Cleanup(func() {
		cancel()
		s.CloseMetaPrefetch()
	})

	for range 2 {
		select {
		case <-listed:
		case <-time.After(5 * time.Second):
			t.Fatal("bounded segment prefetch did not fill")
		}
	}

	closed := conc.Go(func() (struct{}, error) {
		s.CloseMetaPrefetch()
		return struct{}{}, nil
	})
	select {
	case <-closed.Inner():
	case <-time.After(5 * time.Second):
		t.Fatal("CloseMetaPrefetch deadlocked while segment producer was paused by backpressure")
	}
	require.NoError(t, ctx.Err())
	require.Equal(t, int32(2), listCount.Load())
}
