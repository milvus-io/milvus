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

package querycoordv2

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/querycoordv2/job"
	"github.com/milvus-io/milvus/internal/querycoordv2/meta"
	"github.com/milvus-io/milvus/internal/querycoordv2/utils"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type loadLockTestBroadcast struct {
	broadcaster.BroadcastAPI
	keys   []message.ResourceKey
	closed int
}

func (b *loadLockTestBroadcast) Close() {
	b.closed++
}

func newLockTestCollection(id int64, dbName, collName string) *metacache.CollectionInfo {
	return &metacache.CollectionInfo{
		ID:           id,
		DatabaseID:   1,
		DatabaseName: dbName,
		Partitions:   []int64{10},
		Schema:       &schemapb.CollectionSchema{DbName: dbName, Name: collName},
	}
}

func TestStartBroadcastWithCollectionIDLockAndGetCollection(t *testing.T) {
	t.Run("retries when collection is renamed before lock is acquired", func(t *testing.T) {
		collA := newLockTestCollection(100, "default", "coll_a")
		collB := newLockTestCollection(100, "default", "coll_b")
		seq := []*metacache.CollectionInfo{collA, collB, collB, collB}
		calls := 0

		mockey.PatchConvey("rename retries lock", t, func() {
			mockey.Mock((*meta.CollectionManager).GetCollectionInfo).To(
				func(_ *meta.CollectionManager, collectionID int64) (*metacache.CollectionInfo, error) {
					require.Equal(t, int64(100), collectionID)
					info := seq[calls]
					calls++
					return info, nil
				},
			).Build()

			var apis []*loadLockTestBroadcast
			mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
				func(_ context.Context, keys ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
					api := &loadLockTestBroadcast{keys: append([]message.ResourceKey(nil), keys...)}
					apis = append(apis, api)
					return api, nil
				},
			).Build()

			s := &Server{meta: &meta.Meta{CollectionManager: &meta.CollectionManager{}}}
			bc, coll, err := s.startBroadcastWithCollectionIDLockAndGetCollection(context.Background(), 100)
			require.NoError(t, err)
			require.Len(t, apis, 2)
			require.Equal(t, 1, apis[0].closed, "stale lock for coll_a must be released before retry")
			require.Equal(t, 0, apis[1].closed, "matched lock for coll_b must stay open for caller")
			require.Equal(t, []message.ResourceKey{
				message.NewSharedDBNameResourceKey("default"),
				message.NewExclusiveCollectionNameResourceKey("default", "coll_a"),
			}, apis[0].keys)
			require.Equal(t, []message.ResourceKey{
				message.NewSharedDBNameResourceKey("default"),
				message.NewExclusiveCollectionNameResourceKey("default", "coll_b"),
			}, apis[1].keys)
			require.Same(t, apis[1], bc)
			require.Same(t, collB, coll)
		})
	})

	t.Run("retries when database name changes across rename", func(t *testing.T) {
		collDB1 := newLockTestCollection(100, "db_a", "coll_a")
		collDB2 := newLockTestCollection(100, "db_b", "coll_a")
		seq := []*metacache.CollectionInfo{collDB1, collDB2, collDB2, collDB2}
		calls := 0

		mockey.PatchConvey("db rename retries lock", t, func() {
			mockey.Mock((*meta.CollectionManager).GetCollectionInfo).To(
				func(_ *meta.CollectionManager, _ int64) (*metacache.CollectionInfo, error) {
					info := seq[calls]
					calls++
					return info, nil
				},
			).Build()

			var apis []*loadLockTestBroadcast
			mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
				func(_ context.Context, keys ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
					api := &loadLockTestBroadcast{keys: append([]message.ResourceKey(nil), keys...)}
					apis = append(apis, api)
					return api, nil
				},
			).Build()

			s := &Server{meta: &meta.Meta{CollectionManager: &meta.CollectionManager{}}}
			bc, coll, err := s.startBroadcastWithCollectionIDLockAndGetCollection(context.Background(), 100)
			require.NoError(t, err)
			require.Len(t, apis, 2)
			require.Equal(t, 1, apis[0].closed)
			require.Equal(t, 0, apis[1].closed)
			require.Equal(t, []message.ResourceKey{
				message.NewSharedDBNameResourceKey("db_a"),
				message.NewExclusiveCollectionNameResourceKey("db_a", "coll_a"),
			}, apis[0].keys)
			require.Equal(t, []message.ResourceKey{
				message.NewSharedDBNameResourceKey("db_b"),
				message.NewExclusiveCollectionNameResourceKey("db_b", "coll_a"),
			}, apis[1].keys)
			require.Same(t, apis[1], bc)
			require.Same(t, collDB2, coll)
		})
	})

	t.Run("closes lock on post-lock lookup error", func(t *testing.T) {
		collA := newLockTestCollection(100, "default", "coll_a")
		calls := 0

		mockey.PatchConvey("post-lock lookup error closes lock", t, func() {
			mockey.Mock((*meta.CollectionManager).GetCollectionInfo).To(
				func(_ *meta.CollectionManager, id int64) (*metacache.CollectionInfo, error) {
					calls++
					if calls == 1 {
						return collA, nil
					}
					return nil, merr.WrapErrCollectionNotFound(id)
				},
			).Build()

			api := &loadLockTestBroadcast{}
			mockey.Mock(broadcast.StartBroadcastWithResourceKeys).Return(api, nil).Build()

			s := &Server{meta: &meta.Meta{CollectionManager: &meta.CollectionManager{}}}
			bc, coll, err := s.startBroadcastWithCollectionIDLockAndGetCollection(context.Background(), 100)
			require.ErrorIs(t, err, merr.ErrCollectionNotFound)
			require.Nil(t, bc)
			require.Nil(t, coll)
			require.Equal(t, 1, api.closed)
		})
	})

	t.Run("returns error on pre-lock lookup failure", func(t *testing.T) {
		mockey.PatchConvey("pre-lock lookup error", t, func() {
			mockey.Mock((*meta.CollectionManager).GetCollectionInfo).Return(nil, merr.WrapErrCollectionNotFound(100)).Build()
			s := &Server{meta: &meta.Meta{CollectionManager: &meta.CollectionManager{}}}
			bc, coll, err := s.startBroadcastWithCollectionIDLockAndGetCollection(context.Background(), 100)
			require.ErrorIs(t, err, merr.ErrCollectionNotFound)
			require.Nil(t, bc)
			require.Nil(t, coll)
		})
	})

	t.Run("returns error on lock acquisition failure", func(t *testing.T) {
		collA := newLockTestCollection(100, "default", "coll_a")
		lockErr := merr.WrapErrServiceUnavailableMsg("lock unavailable")
		mockey.PatchConvey("lock acquisition error", t, func() {
			mockey.Mock((*meta.CollectionManager).GetCollectionInfo).Return(collA, nil).Build()
			mockey.Mock(broadcast.StartBroadcastWithResourceKeys).Return(nil, lockErr).Build()

			s := &Server{meta: &meta.Meta{CollectionManager: &meta.CollectionManager{}}}
			bc, coll, err := s.startBroadcastWithCollectionIDLockAndGetCollection(context.Background(), 100)
			require.ErrorIs(t, err, lockErr)
			require.Nil(t, bc)
			require.Nil(t, coll)
		})
	})

	t.Run("stops retrying when context is canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		s := &Server{meta: &meta.Meta{CollectionManager: &meta.CollectionManager{}}}
		bc, coll, err := s.startBroadcastWithCollectionIDLockAndGetCollection(ctx, 100)
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, bc)
		require.Nil(t, coll)
	})
}

func TestLoadCallbacksRetryAndReuseLockedCollectionOnRename(t *testing.T) {
	paramtable.Init()
	for _, loadPartitions := range []bool{false, true} {
		name := "LoadCollection"
		if loadPartitions {
			name = "LoadPartitions"
		}
		t.Run(name, func(t *testing.T) {
			collA := newLockTestCollection(100, "default", "coll_a")
			collB := newLockTestCollection(100, "default", "coll_b")
			seq := []*metacache.CollectionInfo{collA, collB, collB, collB}
			lookupCalls := 0
			var seenColl *metacache.CollectionInfo
			var apis []*loadLockTestBroadcast

			mockey.PatchConvey(name, t, func() {
				mockey.Mock((*meta.CollectionManager).GetCollectionInfo).To(
					func(_ *meta.CollectionManager, _ int64) (*metacache.CollectionInfo, error) {
						info := seq[lookupCalls]
						lookupCalls++
						return info, nil
					},
				).Build()
				mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
					func(_ context.Context, keys ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
						api := &loadLockTestBroadcast{keys: append([]message.ResourceKey(nil), keys...)}
						apis = append(apis, api)
						return api, nil
					},
				).Build()
				mockey.Mock(utils.AssignReplica).Return(map[string]int{meta.DefaultResourceGroupName: 1}, nil).Build()
				mockey.Mock((*Server).generateAlterLoadConfigMessageForLoadCollection).To(
					func(_ *Server, _ context.Context, coll *metacache.CollectionInfo, _ *loadmgr.LoadConfig, _ qviewsExpectedLoadConfig) (message.BroadcastMutableMessage, error) {
						seenColl = coll
						return nil, nil
					},
				).Build()
				mockey.Mock(job.GenerateAlterLoadConfigMessage).To(
					func(_ context.Context, req *job.AlterLoadConfigRequest) (message.BroadcastMutableMessage, error) {
						seenColl = req.CollectionInfo
						return nil, nil
					},
				).Build()

				s := &Server{
					broker:        meta.NewMockBroker(t),
					meta:          &meta.Meta{CollectionManager: &meta.CollectionManager{}},
					qviewsRuntime: &qviewsRuntime{loadConfigStore: &loadmgr.LoadConfigStore{}},
				}

				var err error
				if loadPartitions {
					err = s.broadcastAlterLoadConfigCollectionV2ForLoadPartitions(context.Background(), &querypb.LoadPartitionsRequest{
						CollectionID:  100,
						PartitionIDs:  []int64{10},
						ReplicaNumber: 1,
					})
				} else {
					err = s.broadcastAlterLoadConfigCollectionV2ForLoadCollection(context.Background(), false, &querypb.LoadCollectionRequest{
						CollectionID:  100,
						ReplicaNumber: 1,
					})
				}
				require.NoError(t, err)
			})

			require.Len(t, apis, 2)
			require.Equal(t, 1, apis[0].closed)
			require.Equal(t, 1, apis[1].closed, "caller must close the matched lock on return")
			require.Equal(t, []message.ResourceKey{
				message.NewSharedDBNameResourceKey("default"),
				message.NewExclusiveCollectionNameResourceKey("default", "coll_b"),
			}, apis[1].keys)
			require.Same(t, collB, seenColl)
			// 4 lookups total: pre-lock(collA), post-lock(collB), retry pre-lock(collB), retry post-lock(collB).
			// No extra GetCollectionInfo lookup after acquiring the matched lock.
			require.Equal(t, 4, lookupCalls)
		})
	}
}
