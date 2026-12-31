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
	"math"
	"sync"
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
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func shardInfoProto(name string, state schemapb.ShardState, buckets ...uint64) *schemapb.CollectionShardInfo {
	info := &schemapb.CollectionShardInfo{
		VchannelName: name,
		State:        state,
	}
	if len(buckets) > 0 {
		info.Routing = &schemapb.CollectionShardInfo_HashRouting{
			HashRouting: &schemapb.HashRouting{Buckets: buckets},
		}
	}
	return info
}

func TestSplitDescribeSingleRPCDecodeAndValidation(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Name:   "c",
		Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}},
	}
	info, err := NewSchemaInfo(schema)
	require.NoError(t, err)
	wal, client := &schemaTestWAL{}, &schemaTestClient{}
	p1 := mockey.Mock(streaming.WAL).Return(wal).Build()
	defer p1.UnPatch()
	p2 := mockey.Mock((*schemaTestWAL).SchemaClient).Return(client).Build()
	defer p2.UnPatch()
	p3 := mockey.Mock((*schemaTestClient).GetSchemaVersion).Return(info, nil).Build()
	defer p3.UnPatch()

	root := mocks.NewMockMixCoordClient(t)
	cache, err := NewMetaCache(root)
	require.NoError(t, err)
	defer cache.Close()

	// Preparing 1 -> 2 split decoded in a single DescribeCollection RPC.
	prepDesc := &milvuspb.DescribeCollectionResponse{
		Status:              merr.Success(),
		CollectionID:        12,
		DbName:              "db",
		RoutingModulus:      2,
		VirtualChannelNames: []string{"s"},
		ShardInfos: []*schemapb.CollectionShardInfo{
			shardInfoProto("s", schemapb.ShardState_ShardSplitting),
			shardInfoProto("a", schemapb.ShardState_ShardCreating, 0),
			shardInfoProto("b", schemapb.ShardState_ShardCreating, 1),
		},
		Schema:          schema,
		UpdateTimestamp: 10,
	}
	root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(prepDesc, nil).Once()
	coll, err := cache.GetCollectionInfo(t.Context(), "db", "c", 12)
	require.NoError(t, err)
	require.Zero(t, coll.ReadShardEpoch)
	require.Equal(t, []string{"s"}, coll.ReadVChannels)
	for _, child := range []string{"a", "b"} {
		require.Equal(t, "s", coll.WriteRoute.Target(child).PhysicalWriteVChannel)
	}

	// Malformed split metadata rejected with ErrDataIntegrity.
	for _, bad := range []*milvuspb.DescribeCollectionResponse{
		{CollectionID: 1, RoutingModulus: math.MaxUint32 + 1},
		{CollectionID: 2, RoutingModulus: 2},
		{CollectionID: 3, RoutingModulus: 2, ShardInfos: []*schemapb.CollectionShardInfo{{}}},
		{CollectionID: 4, RoutingModulus: 2, ShardInfos: []*schemapb.CollectionShardInfo{shardInfoProto("a", schemapb.ShardState(99), 0)}},
		{CollectionID: 5, RoutingModulus: 2, ShardInfos: []*schemapb.CollectionShardInfo{shardInfoProto("a", schemapb.ShardState_ShardNormal, math.MaxUint32+1)}},
		{
			CollectionID:   6,
			RoutingModulus: 2,
			ShardInfos: []*schemapb.CollectionShardInfo{
				shardInfoProto("s", schemapb.ShardState_ShardDropped),
				shardInfoProto("a", schemapb.ShardState_ShardCreating, 0),
				shardInfoProto("b", schemapb.ShardState_ShardCreating, 1),
			},
		},
	} {
		_, _, _, err := decodeSplitRouting(bad)
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
	}
}

func TestMetaCachePrefersShardNormalAndFailsOverToSiblingChannel(t *testing.T) {
	require.False(t, IsSplitRefusalError(nil))
	require.False(t, IsSplitRefusalError(merr.ErrCollectionNotFound))
	require.False(t, IsSplitRefusalError(streamingstatus.MarkAppendOutcomeUnknown(streamingstatus.NewShardFenced("retired"))))
	require.False(t, IsSplitRefusalError(streamingstatus.MarkAppendOutcomeUnknown(streamingstatus.NewRoutingStale("stale"))))
	require.True(t, IsSplitRefusalError(streamingstatus.NewShardFenced("retired")))
	require.True(t, IsSplitRefusalError(streamingstatus.NewRoutingStale("stale")))
	require.Nil(t, ((*CollectionInfo)(nil)).PreferredVChannels())

	schema := &schemapb.CollectionSchema{
		Name:   "c",
		Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}},
	}
	info, err := NewSchemaInfo(schema)
	require.NoError(t, err)
	wal, client := &schemaTestWAL{}, &schemaTestClient{}
	p1 := mockey.Mock(streaming.WAL).Return(wal).Build()
	defer p1.UnPatch()
	p2 := mockey.Mock((*schemaTestWAL).SchemaClient).Return(client).Build()
	defer p2.UnPatch()

	var versionChans, writeChans []string
	p3 := mockey.Mock((*schemaTestClient).GetSchemaVersion).To(func(_ *schemaTestClient, _ context.Context, req streaming.GetSchemaVersionRequest) (*SchemaInfo, error) {
		versionChans = append(versionChans, req.VChannel)
		if req.VChannel == "s" {
			return nil, streamingstatus.NewShardFenced("splitting source fenced")
		}
		return info, nil
	}).Build()
	defer p3.UnPatch()
	p4 := mockey.Mock((*schemaTestClient).GetCurrentWriteSchema).To(func(_ *schemaTestClient, _ context.Context, req streaming.GetCurrentWriteSchemaRequest) (*SchemaInfo, error) {
		writeChans = append(writeChans, req.VChannel)
		if req.VChannel == "s" {
			return nil, streamingstatus.NewShardFenced("splitting source fenced")
		}
		return info, nil
	}).Build()
	defer p4.UnPatch()

	root := mocks.NewMockMixCoordClient(t)
	cache, err := NewMetaCache(root)
	require.NoError(t, err)
	defer cache.Close()

	// Shard "s" is ShardSplitting at index 0 while sibling "u" is ShardNormal at index 1.
	// Both loadCollectionSchema and GetWriteSchema must prefer "u" first without hitting "s".
	prepMultiShard := &milvuspb.DescribeCollectionResponse{
		Status:              merr.Success(),
		CollectionID:        12,
		DbName:              "db",
		RoutingModulus:      4,
		VirtualChannelNames: []string{"s", "u"},
		ShardInfos: []*schemapb.CollectionShardInfo{
			shardInfoProto("s", schemapb.ShardState_ShardSplitting),
			shardInfoProto("u", schemapb.ShardState_ShardNormal, 1, 3),
			shardInfoProto("a", schemapb.ShardState_ShardCreating, 0),
			shardInfoProto("b", schemapb.ShardState_ShardCreating, 2),
		},
		Schema:          schema,
		UpdateTimestamp: 1,
	}
	root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(prepMultiShard, nil).Once()
	coll, err := cache.GetCollectionInfo(t.Context(), "db", "c", 12)
	require.NoError(t, err)
	require.Equal(t, []string{"u", "s"}, coll.PreferredVChannels())
	require.Equal(t, []string{"u"}, versionChans)

	gotWrite, err := coll.GetWriteSchema(t.Context())
	require.NoError(t, err)
	require.NotNil(t, gotWrite)
	require.Equal(t, []string{"u"}, writeChans)

	// Even on an unsplit snapshot ["s", "u"] where "s" was just fenced, sibling failover
	// immediately succeeds on "u" with 0 re-describe RPCs.
	unsplitMulti := &CollectionInfo{CollID: 99, VChannels: []string{"s", "u"}}
	writeChans = nil
	_, err = unsplitMulti.GetWriteSchema(t.Context())
	require.NoError(t, err)
	require.Equal(t, []string{"s", "u"}, writeChans)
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
		VirtualChannelNames: []string{"s"},
		ShardInfos: []*schemapb.CollectionShardInfo{
			shardInfoProto("s", schemapb.ShardState_ShardSplitting),
			shardInfoProto("a", schemapb.ShardState_ShardCreating, 0),
			shardInfoProto("b", schemapb.ShardState_ShardCreating, 1),
		},
		Schema: schema, UpdateTimestamp: 1,
	}
	freshDesc := &milvuspb.DescribeCollectionResponse{
		Status: merr.Success(), CollectionID: 12, RoutingModulus: 2, DbName: "db",
		VirtualChannelNames: []string{"a", "b"},
		ShardInfos: []*schemapb.CollectionShardInfo{
			shardInfoProto("s", schemapb.ShardState_ShardDropped),
			shardInfoProto("a", schemapb.ShardState_ShardNormal, 0),
			shardInfoProto("b", schemapb.ShardState_ShardNormal, 1),
		},
		Schema: schema, UpdateTimestamp: 2,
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

		root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(staleDesc, nil).Times(4)
		root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(freshDesc, nil).Once()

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
		var descCalls atomic.Int32
		firstFlightDone := make(chan struct{})
		root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).RunAndReturn(func(context.Context, *milvuspb.DescribeCollectionRequest, ...grpc.CallOption) (*milvuspb.DescribeCollectionResponse, error) {
			n := descCalls.Add(1)
			if n == 2 {
				close(firstFlightDone)
			}
			if switched.Load() {
				return freshDesc, nil
			}
			return staleDesc, nil
		})

		errCh := make(chan error, 1)
		go func() {
			_, getErr := cache.GetCollectionInfo(t.Context(), "db", "c", 12)
			errCh <- getErr
		}()

		<-firstFlightDone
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
		root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(nil, merr.ErrServiceUnavailable).Once()

		_, err = cache.GetCollectionInfo(t.Context(), "db", "", 12)
		require.ErrorIs(t, err, merr.ErrServiceUnavailable)

		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		require.ErrorIs(t, WaitSplitRefusalBackoff(ctx, 0), context.Canceled)
		var retry SplitRefusalRetry
		require.ErrorIs(t, retry.Wait(ctx, "c", 12), context.Canceled)
	})

	t.Run("RefreshCollectionByID updates in place via singleflight and preserves partitionCache", func(t *testing.T) {
		root := mocks.NewMockMixCoordClient(t)
		cache, err := NewMetaCache(root)
		require.NoError(t, err)
		defer cache.Close()

		wal, client := &schemaTestWAL{}, &schemaTestClient{}
		p1 := mockey.Mock(streaming.WAL).Return(wal).Build()
		defer p1.UnPatch()
		p2 := mockey.Mock((*schemaTestWAL).SchemaClient).Return(client).Build()
		defer p2.UnPatch()
		p3 := mockey.Mock((*schemaTestClient).GetSchemaVersion).Return(info, nil).Build()
		defer p3.UnPatch()

		root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(staleDesc, nil).Once()
		root.EXPECT().ShowPartitions(mock.Anything, mock.Anything).Return(&milvuspb.ShowPartitionsResponse{
			Status:               merr.Success(),
			PartitionNames:       []string{"_default"},
			PartitionIDs:         []int64{100},
			CreatedTimestamps:    []uint64{1},
			CreatedUtcTimestamps: []uint64{1},
		}, nil).Once()
		initial, err := cache.GetCollectionInfo(t.Context(), "db", "c", 12)
		require.NoError(t, err)
		require.Equal(t, uint64(1), initial.UpdateTimestamp)
		partID, err := cache.GetPartitionID(t.Context(), "db", "c", "_default")
		require.NoError(t, err)
		require.Equal(t, int64(100), partID)

		gate := make(chan struct{})
		entered := make(chan struct{})
		var once sync.Once
		root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).RunAndReturn(func(context.Context, *milvuspb.DescribeCollectionRequest, ...grpc.CallOption) (*milvuspb.DescribeCollectionResponse, error) {
			once.Do(func() { close(entered) })
			<-gate
			return freshDesc, nil
		}).Once()

		var wg sync.WaitGroup
		results := make([]*CollectionInfo, 4)
		for i := range results {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				got, refreshErr := RefreshCollectionOnce(t.Context(), cache, "", 12, 1)
				require.NoError(t, refreshErr)
				results[idx] = got
			}(i)
		}
		<-entered
		close(gate)
		wg.Wait()
		for _, got := range results {
			require.Equal(t, uint64(2), got.UpdateTimestamp)
			require.Equal(t, []string{"a", "b"}, got.VChannels)
		}
		// Partition cache was NOT evicted (ShowPartitions is NOT called again!).
		partID2, err := cache.GetPartitionID(t.Context(), "db", "c", "_default")
		require.NoError(t, err)
		require.Equal(t, int64(100), partID2)

		// knownTS < cached.UpdateTimestamp (1 < 2) reuses cached entry with 0 RPCs.
		fast, err := RefreshCollectionOnce(t.Context(), cache, "db", 12, 1)
		require.NoError(t, err)
		require.Equal(t, uint64(2), fast.UpdateTimestamp)

		// Coalesced singleflight callers with different knownTS values:
		// Caller A (knownTS=2) passes the pre-singleflight check at TS=2, then an
		// intervening update advances the cache to TS=3 before A's updateInternal runs,
		// while Caller B (knownTS=0 force-refresh) coalesces onto A's flight.
		// A's flight must still perform one real RootCoord DescribeCollection (TS=4).
		newerDesc := &milvuspb.DescribeCollectionResponse{
			Status:               merr.Success(),
			DbName:               "db",
			CollectionID:         12,
			Schema:               schema,
			ShardsNum:            2,
			VirtualChannelNames:  []string{"a", "b"},
			PhysicalChannelNames: []string{"pa", "pb"},
			UpdateTimestamp:      4,
		}
		cache.fillMu.Lock()
		callerARes := make(chan *CollectionInfo, 1)
		go func() {
			got, refreshErr := RefreshCollectionOnce(t.Context(), cache, "", 12, 2)
			require.NoError(t, refreshErr)
			callerARes <- got
		}()
		// Give Caller A time to pass the pre-check (TS=2) and park on fillMu.RLock(),
		// then advance the cached entry to TS=3 (> Caller A's knownTS=2) under shard.mu.
		time.Sleep(10 * time.Millisecond)
		shard := cache.shardFor(12)
		shard.mu.Lock()
		bumped := *shard.collections[12].info
		bumped.UpdateTimestamp = 3
		shard.collections[12].info = &bumped
		shard.mu.Unlock()

		gate2 := make(chan struct{})
		entered2 := make(chan struct{})
		root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).RunAndReturn(func(context.Context, *milvuspb.DescribeCollectionRequest, ...grpc.CallOption) (*milvuspb.DescribeCollectionResponse, error) {
			close(entered2)
			<-gate2
			return newerDesc, nil
		}).Once()
		cache.fillMu.Unlock()

		<-entered2
		callerBRes := make(chan *CollectionInfo, 1)
		go func() {
			got, refreshErr := RefreshCollectionOnce(t.Context(), cache, "", 12, 0)
			require.NoError(t, refreshErr)
			callerBRes <- got
		}()
		time.Sleep(10 * time.Millisecond)
		close(gate2)
		require.Equal(t, uint64(4), (<-callerARes).UpdateTimestamp)
		require.Equal(t, uint64(4), (<-callerBRes).UpdateTimestamp)
	})

	t.Run("SplitRefusalRetry RefreshCollection covers immediate, reuse, backoff, stalled, total, and errors", func(t *testing.T) {
		// Wrap Cache without RefreshCollectionByID to exercise both SplitRefusalRetry and the generic fallback path.
		rawCache := &MetaCache{}
		type genericCache struct{ Cache }
		cache := genericCache{Cache: rawCache}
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

		imm := NewImmediateSplitRefusalRetry(5)
		got, err := imm.RefreshCollection(t.Context(), cache, "db", 12)
		require.NoError(t, err)
		require.Equal(t, uint64(10), got.UpdateTimestamp)
		require.Equal(t, uint64(10), imm.KnownUpdateTS())
		require.Zero(t, removed)

		for i := 0; i < 2; i++ {
			_, err = imm.RefreshCollection(t.Context(), cache, "db", 12)
			require.NoError(t, err)
		}
		_, err = imm.RefreshCollection(t.Context(), cache, "db", 12)
		require.ErrorIs(t, err, merr.ErrServiceNotReady)

		adv := NewSplitRefusalRetry(0)
		for i := 0; i < 5; i++ {
			ts++
			_, err = adv.RefreshCollection(t.Context(), cache, "db", 12)
			require.NoError(t, err)
		}
		_, err = adv.RefreshCollection(t.Context(), cache, "db", 12)
		require.ErrorIs(t, err, merr.ErrServiceNotReady)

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

		// Direct RefreshCollectionOnce fallback checks.
		getErr = nil
		got, err = RefreshCollectionOnce(t.Context(), cache, "db", 12, 5)
		require.NoError(t, err)
		require.Equal(t, uint64(15), got.UpdateTimestamp)
		got, err = RefreshCollectionOnce(t.Context(), cache, "db", 12, 15)
		require.NoError(t, err)
		require.Equal(t, uint64(15), got.UpdateTimestamp)
		getErr = merr.ErrCollectionNotFound
		_, err = RefreshCollectionOnce(t.Context(), cache, "db", 12, 5)
		require.ErrorIs(t, err, merr.ErrCollectionNotFound)
	})
}

func TestPatchPreparingShardSplitPreservesReadVChannelsAndSurvivesEqualTimestampDescribe(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Name:   "c",
		Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}},
	}
	info, err := NewSchemaInfo(schema)
	require.NoError(t, err)
	wal, client := &schemaTestWAL{}, &schemaTestClient{}
	p1 := mockey.Mock(streaming.WAL).Return(wal).Build()
	defer p1.UnPatch()
	p2 := mockey.Mock((*schemaTestWAL).SchemaClient).Return(client).Build()
	defer p2.UnPatch()
	p3 := mockey.Mock((*schemaTestClient).GetSchemaVersion).Return(info, nil).Build()
	defer p3.UnPatch()

	root := mocks.NewMockMixCoordClient(t)
	cache, err := NewMetaCache(root)
	require.NoError(t, err)
	defer cache.Close()

	// Seed unsplit 2-shard collection at UpdateTimestamp=50 (ReadVChannels initially nil).
	unsplitDesc := &milvuspb.DescribeCollectionResponse{
		Status:               merr.Success(),
		DbName:               "db",
		CollectionID:         12,
		Schema:               schema,
		ShardsNum:            2,
		VirtualChannelNames:  []string{"s0", "s1"},
		PhysicalChannelNames: []string{"p0", "p1"},
		UpdateTimestamp:      50,
	}
	root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(unsplitDesc, nil).Once()
	initial, err := cache.GetCollectionInfo(t.Context(), "db", "c", 12)
	require.NoError(t, err)
	require.Nil(t, initial.WriteRoute)
	require.Nil(t, initial.ReadVChannels)

	// Patch s0 -> (a, b) from s0's StreamingNode (before RootCoord DescribeCollection advances).
	split0 := &streamingpb.VChannelSplitState{
		SplitTaskId:          1,
		SourceVchannel:       "s0",
		TargetVchannels:      []string{"a", "b"},
		ShardModulus:         4,
		FirstTargetResidues:  []uint32{0},
		SecondTargetResidues: []uint32{2},
	}
	patched, changed, err := PatchPreparingShardSplit(t.Context(), cache, "db", 12, initial, split0)
	require.NoError(t, err)
	require.True(t, changed)
	require.NotNil(t, patched)
	require.Equal(t, []string{"s0", "s1"}, patched.ReadVChannels, "DQL ReadVChannels must exclude quiet preparing targets")
	require.Equal(t, []string{"s1", "s0"}, patched.PreferredVChannels())
	require.Equal(t, "s0", patched.WriteRoute.Target("a").PhysicalWriteVChannel)
	require.Equal(t, "s0", patched.WriteRoute.Target("b").PhysicalWriteVChannel)
	require.Equal(t, "s1", patched.WriteRoute.Target("s1").PhysicalWriteVChannel)

	// Idempotent re-patch returns changed=false and the same CollectionInfo without cloning again.
	samePatched, changed, err := PatchPreparingShardSplit(t.Context(), cache, "db", 12, patched, split0)
	require.NoError(t, err)
	require.False(t, changed)
	require.Same(t, patched, samePatched)

	// Concurrent pre-ACK DescribeCollection returning the SAME UpdateTimestamp=50 (WriteRoute==nil)
	// must NOT clobber the SN-patched WriteRoute / ReadVChannels / VChannels!
	root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(unsplitDesc, nil).Once()
	refreshedSameTS, err := cache.RefreshCollectionByID(t.Context(), "db", 12, 0)
	require.NoError(t, err)
	require.NotNil(t, refreshedSameTS.WriteRoute)
	require.Equal(t, []string{"s0", "s1"}, refreshedSameTS.ReadVChannels)
	require.Equal(t, "s0", refreshedSameTS.WriteRoute.Target("a").PhysicalWriteVChannel)

	// Concurrent second-shard split s1 -> (c, d) patches cleanly on top of s0 -> (a, b).
	split1 := &streamingpb.VChannelSplitState{
		SplitTaskId:          2,
		SourceVchannel:       "s1",
		TargetVchannels:      []string{"c", "d"},
		ShardModulus:         4,
		FirstTargetResidues:  []uint32{1},
		SecondTargetResidues: []uint32{3},
	}
	patchedBoth, changed, err := PatchPreparingShardSplit(t.Context(), cache, "db", 12, refreshedSameTS, split1)
	require.NoError(t, err)
	require.True(t, changed)
	require.Equal(t, []string{"s0", "s1"}, patchedBoth.ReadVChannels)
	require.Equal(t, "s1", patchedBoth.WriteRoute.Target("c").PhysicalWriteVChannel)
	require.Equal(t, "s1", patchedBoth.WriteRoute.Target("d").PhysicalWriteVChannel)

	// Generic Cache fallback (without ApplyPreparingShardSplit) and malformed split state edge cases.
	type plainCache struct{ Cache }
	fallbackPatched, changed, err := PatchPreparingShardSplit(t.Context(), plainCache{Cache: cache}, "db", 12, initial, split0)
	require.NoError(t, err)
	require.True(t, changed)
	require.NotNil(t, fallbackPatched.WriteRoute)

	root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(nil, merr.ErrCollectionNotFound).Once()
	gotMissing, changed, err := cache.ApplyPreparingShardSplit(t.Context(), "db", 9999, split0)
	require.ErrorIs(t, err, merr.ErrCollectionNotFound)
	require.False(t, changed)
	require.Nil(t, gotMissing)
	_, _, err = PatchPreparingShardSplit(t.Context(), cache, "db", 12, patchedBoth, &streamingpb.VChannelSplitState{SourceVchannel: "s0", TargetVchannels: []string{"only_one"}})
	require.Error(t, err)
}
