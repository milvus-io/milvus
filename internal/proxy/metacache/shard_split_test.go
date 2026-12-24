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
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/mocks"
	streamingstatus "github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/rootcoordpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestSplitDescribeRefreshUsesCoherentImage(t *testing.T) {
	root := mocks.NewMockMixCoordClient(t)
	cache, err := NewMetaCache(root)
	require.NoError(t, err)
	defer cache.Close()
	probe := &milvuspb.DescribeCollectionResponse{Status: merr.Success(), CollectionID: 12, RoutingModulus: 2, UpdateTimestamp: 1}
	fresh := &milvuspb.DescribeCollectionResponse{Status: merr.Success(), DbName: "db", CollectionID: 12, RoutingModulus: 2, UpdateTimestamp: 2, VirtualChannelNames: []string{"a", "b"}, Schema: &schemapb.CollectionSchema{Name: "c", Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}}}}
	image := &etcdpb.ShardRoutingImage{ShardModulus: 2, VirtualChannelNames: []string{"a", "b"}, ShardInfos: []*etcdpb.CollectionShardInfo{{Residues: []uint32{0}}, {Residues: []uint32{1}}}}
	root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(probe, nil).Twice()
	root.EXPECT().DescribeCollectionForRouting(mock.Anything, mock.Anything).Return(&rootcoordpb.DescribeCollectionForRoutingResponse{Collection: fresh, Routing: image}, nil).Once()
	desc, got, err := cache.describeCollection(t.Context(), "db", "c", 0)
	require.NoError(t, err)
	require.Equal(t, uint64(2), desc.UpdateTimestamp)
	require.Same(t, image, got)
	root.EXPECT().DescribeCollectionForRouting(mock.Anything, mock.Anything).Return(&rootcoordpb.DescribeCollectionForRoutingResponse{Collection: fresh}, nil).Once()
	_, _, err = cache.describeCollection(t.Context(), "db", "c", 0)
	require.Error(t, err)
}

// The first Prepare publishes both logical children while preserving epoch zero
// and source-only reads. Fill the actual cache used by Insert/Upsert/Drop.
func TestPrepareCachesInitialReadEpoch(t *testing.T) {
	root := mocks.NewMockMixCoordClient(t)
	cache, err := NewMetaCache(root)
	require.NoError(t, err)
	defer cache.Close()
	schema := &schemapb.CollectionSchema{Name: "c", Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}}}
	desc := &milvuspb.DescribeCollectionResponse{Status: merr.Success(), CollectionID: 12, RoutingModulus: 2, DbName: "db", VirtualChannelNames: []string{"s"}, Schema: schema}
	info, err := NewSchemaInfo(schema)
	require.NoError(t, err)
	wal, client := &schemaTestWAL{}, &schemaTestClient{}
	p := mockey.Mock(streaming.WAL).Return(wal).Build()
	defer p.UnPatch()
	p = mockey.Mock((*schemaTestWAL).SchemaClient).Return(client).Build()
	defer p.UnPatch()
	p = mockey.Mock((*schemaTestClient).GetSchemaVersion).Return(info, nil).Build()
	defer p.UnPatch()
	image := &etcdpb.ShardRoutingImage{
		ShardModulus:        2,
		VirtualChannelNames: []string{"s", "a", "b"},
		ShardInfos: []*etcdpb.CollectionShardInfo{
			{State: etcdpb.ShardState_ShardSplitSourcePreparing},
			{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{0}},
			{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{1}},
		},
	}
	root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(desc, nil).Twice()
	root.EXPECT().DescribeCollectionForRouting(mock.Anything, mock.Anything).Return(&rootcoordpb.DescribeCollectionForRoutingResponse{Collection: desc, Routing: image}, nil).Twice()
	coll, err := cache.GetCollectionInfo(t.Context(), "db", "c", 12)
	require.NoError(t, err)
	require.Zero(t, coll.ReadShardEpoch)
	require.Equal(t, []string{"s"}, coll.ReadVChannels)
	for _, child := range []string{"a", "b"} {
		require.Equal(t, "s", coll.WriteRoute.Target(child).PhysicalWriteVChannel)
	}
	cache.RemoveCollectionsByID(t.Context(), 12)
	image.ShardInfos[0].State = etcdpb.ShardState_ShardFenced
	_, err = cache.GetCollectionInfo(t.Context(), "db", "c", 12)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}

func TestMetaCacheFillRetriesLoadSchemaOnRetiredShard(t *testing.T) {
	require.False(t, IsSplitRefusalError(nil))
	require.False(t, IsSplitRefusalError(merr.ErrCollectionNotFound))
	require.True(t, IsSplitRefusalError(streamingstatus.NewShardFenced("retired")))
	require.True(t, IsSplitRefusalError(streamingstatus.NewRoutingStale("stale")))

	root := mocks.NewMockMixCoordClient(t)
	cache, err := NewMetaCache(root)
	require.NoError(t, err)
	defer cache.Close()
	schema := &schemapb.CollectionSchema{Name: "c", Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}}}
	staleDesc := &milvuspb.DescribeCollectionResponse{Status: merr.Success(), CollectionID: 12, RoutingModulus: 2, DbName: "db", VirtualChannelNames: []string{"s"}, Schema: schema, UpdateTimestamp: 1}
	freshDesc := &milvuspb.DescribeCollectionResponse{Status: merr.Success(), CollectionID: 12, RoutingModulus: 2, DbName: "db", VirtualChannelNames: []string{"a", "b"}, Schema: schema, UpdateTimestamp: 2}
	staleImage := &etcdpb.ShardRoutingImage{
		ShardModulus:        2,
		VirtualChannelNames: []string{"s", "a", "b"},
		ShardInfos: []*etcdpb.CollectionShardInfo{
			{State: etcdpb.ShardState_ShardFenced},
			{Residues: []uint32{0}},
			{Residues: []uint32{1}},
		},
	}
	freshImage := &etcdpb.ShardRoutingImage{
		ShardModulus:        2,
		VirtualChannelNames: []string{"s", "a", "b"},
		ShardInfos: []*etcdpb.CollectionShardInfo{
			{State: etcdpb.ShardState_ShardRetired},
			{Residues: []uint32{0}},
			{Residues: []uint32{1}},
		},
	}
	info, err := NewSchemaInfo(schema)
	require.NoError(t, err)
	wal, client := &schemaTestWAL{}, &schemaTestClient{}
	p := mockey.Mock(streaming.WAL).Return(wal).Build()
	defer p.UnPatch()
	p = mockey.Mock((*schemaTestWAL).SchemaClient).Return(client).Build()
	defer p.UnPatch()
	var seen []string
	p = mockey.Mock((*schemaTestClient).GetSchemaVersion).To(func(_ *schemaTestClient, _ context.Context, req streaming.GetSchemaVersionRequest) (*SchemaInfo, error) {
		seen = append(seen, req.VChannel)
		if req.VChannel == "s" {
			return nil, streamingstatus.NewShardFenced("retired source")
		}
		return info, nil
	}).Build()
	defer p.UnPatch()
	root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(staleDesc, nil).Once()
	root.EXPECT().DescribeCollectionForRouting(mock.Anything, mock.Anything).Return(&rootcoordpb.DescribeCollectionForRoutingResponse{Collection: staleDesc, Routing: staleImage}, nil).Once()
	root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(freshDesc, nil).Once()
	root.EXPECT().DescribeCollectionForRouting(mock.Anything, mock.Anything).Return(&rootcoordpb.DescribeCollectionForRoutingResponse{Collection: freshDesc, Routing: freshImage}, nil).Once()

	coll, err := cache.GetCollectionInfo(t.Context(), "db", "c", 12)
	require.NoError(t, err)
	require.Equal(t, []string{"s", "a"}, seen)
	require.Equal(t, []string{"a", "b"}, coll.VChannels)
	require.Equal(t, uint64(1), coll.ReadShardEpoch)
}

func TestMetaCacheFillRetriesAcrossSwitchWindow(t *testing.T) {
	origBase, origMax := SplitRefusalRetryBaseDelay, SplitRefusalRetryMaxDelay
	origStalled, origTotal := SplitRefusalRetryMaxStalledAttempts, SplitRefusalRetryMaxTotalAttempts
	SplitRefusalRetryBaseDelay = time.Microsecond
	SplitRefusalRetryMaxDelay = time.Microsecond
	SplitRefusalRetryMaxStalledAttempts = 3
	SplitRefusalRetryMaxTotalAttempts = 5
	t.Cleanup(func() {
		SplitRefusalRetryBaseDelay, SplitRefusalRetryMaxDelay = origBase, origMax
		SplitRefusalRetryMaxStalledAttempts, SplitRefusalRetryMaxTotalAttempts = origStalled, origTotal
	})

	schema := &schemapb.CollectionSchema{
		Name:   "c",
		Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}},
	}
	staleDesc := &milvuspb.DescribeCollectionResponse{
		Status: merr.Success(), CollectionID: 12, RoutingModulus: 2, DbName: "db",
		VirtualChannelNames: []string{"s"}, Schema: schema, UpdateTimestamp: 1,
	}
	freshDesc := &milvuspb.DescribeCollectionResponse{
		Status: merr.Success(), CollectionID: 12, RoutingModulus: 2, DbName: "db",
		VirtualChannelNames: []string{"a", "b"}, Schema: schema, UpdateTimestamp: 2,
	}
	staleImage := &etcdpb.ShardRoutingImage{
		ShardModulus:        2,
		VirtualChannelNames: []string{"s", "a", "b"},
		ShardInfos: []*etcdpb.CollectionShardInfo{
			{State: etcdpb.ShardState_ShardSplitSourcePreparing},
			{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{0}},
			{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{1}},
		},
	}
	freshImage := &etcdpb.ShardRoutingImage{
		ShardModulus:        2,
		VirtualChannelNames: []string{"s", "a", "b"},
		ShardInfos: []*etcdpb.CollectionShardInfo{
			{State: etcdpb.ShardState_ShardFenced},
			{Residues: []uint32{0}},
			{Residues: []uint32{1}},
		},
	}
	info, err := NewSchemaInfo(schema)
	require.NoError(t, err)

	t.Run("converges across multiple pre-callback descriptions without duplicate fenced schema RPCs", func(t *testing.T) {
		root := mocks.NewMockMixCoordClient(t)
		cache, err := NewMetaCache(root)
		require.NoError(t, err)
		defer cache.Close()

		wal, client := &schemaTestWAL{}, &schemaTestClient{}
		p1 := mockey.Mock(streaming.WAL).Return(wal).Build()
		defer p1.UnPatch()
		p2 := mockey.Mock((*schemaTestWAL).SchemaClient).Return(client).Build()
		defer p2.UnPatch()
		var seen []string
		p3 := mockey.Mock((*schemaTestClient).GetSchemaVersion).To(func(_ *schemaTestClient, _ context.Context, req streaming.GetSchemaVersionRequest) (*SchemaInfo, error) {
			seen = append(seen, req.VChannel)
			if req.VChannel == "s" {
				return nil, streamingstatus.NewShardFenced("fenced source in switch window")
			}
			return info, nil
		}).Build()
		defer p3.UnPatch()

		// Round 0 (initial + immediate re-describe) and Round 1 (initial + immediate re-describe) still see staleDesc;
		// Round 2 sees freshDesc after RootCoord's SwitchShardSplit callback commits.
		root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(staleDesc, nil).Times(4)
		root.EXPECT().DescribeCollectionForRouting(mock.Anything, mock.Anything).Return(&rootcoordpb.DescribeCollectionForRoutingResponse{Collection: staleDesc, Routing: staleImage}, nil).Times(4)
		root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(freshDesc, nil).Once()
		root.EXPECT().DescribeCollectionForRouting(mock.Anything, mock.Anything).Return(&rootcoordpb.DescribeCollectionForRoutingResponse{Collection: freshDesc, Routing: freshImage}, nil).Once()

		coll, err := cache.GetCollectionInfo(t.Context(), "db", "c", 12)
		require.NoError(t, err)
		require.Equal(t, []string{"s", "s", "a"}, seen)
		require.Equal(t, []string{"a", "b"}, coll.VChannels)
		require.Equal(t, uint64(1), coll.ReadShardEpoch)
	})

	t.Run("releases fillMu during backoff so invalidation proceeds without deadlock", func(t *testing.T) {
		SplitRefusalRetryBaseDelay = 10 * time.Millisecond
		SplitRefusalRetryMaxDelay = 10 * time.Millisecond
		defer func() {
			SplitRefusalRetryBaseDelay = time.Microsecond
			SplitRefusalRetryMaxDelay = time.Microsecond
		}()

		root := mocks.NewMockMixCoordClient(t)
		cache, err := NewMetaCache(root)
		require.NoError(t, err)
		defer cache.Close()

		wal, client := &schemaTestWAL{}, &schemaTestClient{}
		p1 := mockey.Mock(streaming.WAL).Return(wal).Build()
		defer p1.UnPatch()
		p2 := mockey.Mock((*schemaTestWAL).SchemaClient).Return(client).Build()
		defer p2.UnPatch()
		p3 := mockey.Mock((*schemaTestClient).GetSchemaVersion).To(func(_ *schemaTestClient, _ context.Context, req streaming.GetSchemaVersionRequest) (*SchemaInfo, error) {
			if req.VChannel == "s" {
				return nil, streamingstatus.NewShardFenced("fenced source")
			}
			return info, nil
		}).Build()
		defer p3.UnPatch()

		var switched atomic.Bool
		var routingCalls atomic.Int32
		firstFlightDone := make(chan struct{})
		root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).RunAndReturn(func(context.Context, *milvuspb.DescribeCollectionRequest, ...grpc.CallOption) (*milvuspb.DescribeCollectionResponse, error) {
			if switched.Load() {
				return freshDesc, nil
			}
			return staleDesc, nil
		})
		root.EXPECT().DescribeCollectionForRouting(mock.Anything, mock.Anything).RunAndReturn(func(context.Context, *milvuspb.DescribeCollectionRequest, ...grpc.CallOption) (*rootcoordpb.DescribeCollectionForRoutingResponse, error) {
			n := routingCalls.Add(1)
			if n == 2 {
				close(firstFlightDone)
			}
			if switched.Load() {
				return &rootcoordpb.DescribeCollectionForRoutingResponse{Collection: freshDesc, Routing: freshImage}, nil
			}
			return &rootcoordpb.DescribeCollectionForRoutingResponse{Collection: staleDesc, Routing: staleImage}, nil
		})

		errCh := make(chan error, 1)
		go func() {
			_, getErr := cache.GetCollectionInfo(t.Context(), "db", "c", 12)
			errCh <- getErr
		}()

		<-firstFlightDone
		// RootCoord's SwitchShardSplit invalidation takes fillMu.Lock(); this only
		// completes before switched=true if updateWithSingleflight releases fillMu.RLock()
		// across backoff sleeps.
		cache.InvalidateCollectionMeta(t.Context(), "db", "c", 12, false)
		switched.Store(true)

		require.NoError(t, <-errCh)
	})

	t.Run("returns retriable system ErrServiceNotReady when switch stalls by ID or by name", func(t *testing.T) {
		root := mocks.NewMockMixCoordClient(t)
		cache, err := NewMetaCache(root)
		require.NoError(t, err)
		defer cache.Close()

		wal, client := &schemaTestWAL{}, &schemaTestClient{}
		p1 := mockey.Mock(streaming.WAL).Return(wal).Build()
		defer p1.UnPatch()
		p2 := mockey.Mock((*schemaTestWAL).SchemaClient).Return(client).Build()
		defer p2.UnPatch()
		p3 := mockey.Mock((*schemaTestClient).GetSchemaVersion).Return(nil, streamingstatus.NewShardFenced("stalled fence")).Build()
		defer p3.UnPatch()

		root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(staleDesc, nil)
		root.EXPECT().DescribeCollectionForRouting(mock.Anything, mock.Anything).Return(&rootcoordpb.DescribeCollectionForRoutingResponse{Collection: staleDesc, Routing: staleImage}, nil)

		_, err = cache.GetCollectionInfo(t.Context(), "db", "", 12)
		require.ErrorIs(t, err, merr.ErrServiceNotReady)
		require.True(t, merr.IsRetryableErr(err))
		require.NotEqual(t, "true", merr.Status(err).GetExtraInfo()["is_input_error"])

		_, err = cache.GetCollectionInfo(t.Context(), "db", "c", 0)
		require.ErrorIs(t, err, merr.ErrServiceNotReady)
		require.True(t, merr.IsRetryableErr(err))
		require.NotEqual(t, "true", merr.Status(err).GetExtraInfo()["is_input_error"])
	})

	t.Run("propagates re-describe error and context cancellation", func(t *testing.T) {
		root := mocks.NewMockMixCoordClient(t)
		cache, err := NewMetaCache(root)
		require.NoError(t, err)
		defer cache.Close()

		wal, client := &schemaTestWAL{}, &schemaTestClient{}
		p1 := mockey.Mock(streaming.WAL).Return(wal).Build()
		defer p1.UnPatch()
		p2 := mockey.Mock((*schemaTestWAL).SchemaClient).Return(client).Build()
		defer p2.UnPatch()
		p3 := mockey.Mock((*schemaTestClient).GetSchemaVersion).Return(nil, streamingstatus.NewShardFenced("fenced")).Build()
		defer p3.UnPatch()

		root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(staleDesc, nil).Once()
		root.EXPECT().DescribeCollectionForRouting(mock.Anything, mock.Anything).Return(&rootcoordpb.DescribeCollectionForRoutingResponse{Collection: staleDesc, Routing: staleImage}, nil).Once()
		root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(nil, merr.ErrServiceUnavailable).Once()

		_, err = cache.GetCollectionInfo(t.Context(), "db", "", 12)
		require.ErrorIs(t, err, merr.ErrServiceUnavailable)

		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		require.ErrorIs(t, WaitSplitRefusalBackoff(ctx, 0), context.Canceled)
		var retry SplitRefusalRetry
		require.ErrorIs(t, retry.Wait(ctx, "c", 12), context.Canceled)
	})

	t.Run("SplitRefusalRetry RefreshCollection covers immediate, reuse, backoff, stalled, total, and errors", func(t *testing.T) {
		root := mocks.NewMockMixCoordClient(t)
		cache, err := NewMetaCache(root)
		require.NoError(t, err)
		defer cache.Close()

		var ts uint64 = 10
		var getErr error
		pGet := mockey.Mock((*MetaCache).GetCollectionInfo).To(func(_ *MetaCache, _ context.Context, _, _ string, id int64) (*CollectionInfo, error) {
			if getErr != nil {
				return nil, getErr
			}
			return &CollectionInfo{CollID: id, UpdateTimestamp: ts, VChannels: []string{"a", "b"}}, nil
		}).Build()
		defer pGet.UnPatch()
		removed := 0
		pRem := mockey.Mock((*MetaCache).RemoveCollectionsByID).To(func(_ *MetaCache, _ context.Context, _ int64) []string {
			removed++
			return nil
		}).Build()
		defer pRem.UnPatch()

		// Immediate first refresh reuses already-advanced cache when knownUpdateTS < ts.
		imm := NewImmediateSplitRefusalRetry(5)
		got, err := imm.RefreshCollection(t.Context(), cache, "db", 12)
		require.NoError(t, err)
		require.Equal(t, uint64(10), got.UpdateTimestamp)
		require.Equal(t, uint64(10), imm.KnownUpdateTS())
		require.Zero(t, removed)

		// Subsequent stalled refreshes trip SplitRefusalRetryMaxStalledAttempts (3).
		for i := 0; i < 2; i++ {
			_, err = imm.RefreshCollection(t.Context(), cache, "db", 12)
			require.NoError(t, err)
		}
		_, err = imm.RefreshCollection(t.Context(), cache, "db", 12)
		require.ErrorIs(t, err, merr.ErrServiceNotReady)

		// Advancing UpdateTimestamp resets stalled counter and stops at SplitRefusalRetryMaxTotalAttempts (5).
		adv := NewSplitRefusalRetry(0)
		for i := 0; i < 5; i++ {
			ts++
			_, err = adv.RefreshCollection(t.Context(), cache, "db", 12)
			require.NoError(t, err)
		}
		_, err = adv.RefreshCollection(t.Context(), cache, "db", 12)
		require.ErrorIs(t, err, merr.ErrServiceNotReady)

		// Error propagation on immediate refresh, backoff refresh, and canceled context.
		getErr = merr.ErrCollectionNotFound
		immErr := NewImmediateSplitRefusalRetry(10)
		_, err = immErr.RefreshCollection(t.Context(), cache, "db", 12)
		require.ErrorIs(t, err, merr.ErrCollectionNotFound)

		backErr := NewSplitRefusalRetry(0)
		_, err = backErr.RefreshCollection(t.Context(), cache, "db", 12)
		require.ErrorIs(t, err, merr.ErrCollectionNotFound)

		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		canceledRetry := NewSplitRefusalRetry(0)
		_, err = canceledRetry.RefreshCollection(ctx, cache, "db", 12)
		require.ErrorIs(t, err, context.Canceled)
	})
}
