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

package milvusclient

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/index"
	"github.com/milvus-io/milvus/client/v3/internal/merr"
)

func TestCollectionCacheWriteTs(t *testing.T) {
	cache := newCollectionCache(nil)
	keyA := newCollectionCacheKey("default", "coll_a")
	keyB := newCollectionCacheKey("default", "coll_b")

	t.Run("monotonic_update", func(t *testing.T) {
		cache.UpdateWriteTs(keyA, 10)
		// an older timestamp never overwrites the cached one
		cache.UpdateWriteTs(keyA, 5)
		if got := cache.GetWriteTs(keyA); got != 10 {
			t.Fatalf("expected 10, got %d", got)
		}
		cache.UpdateWriteTs(keyA, 20)
		if got := cache.GetWriteTs(keyA); got != 20 {
			t.Fatalf("expected 20, got %d", got)
		}
		// zero timestamps are ignored
		cache.UpdateWriteTs(keyA, 0)
		if got := cache.GetWriteTs(keyA); got != 20 {
			t.Fatalf("expected 20, got %d", got)
		}
		// unknown collection returns 0
		if got := cache.GetWriteTs(keyB); got != 0 {
			t.Fatalf("expected 0, got %d", got)
		}
	})

	t.Run("db_isolation", func(t *testing.T) {
		// same collection name in different databases does not collide
		cache := newCollectionCache(nil)
		otherDBKey := newCollectionCacheKey("other_db", "coll_a")
		cache.UpdateWriteTs(keyA, 10)
		cache.UpdateWriteTs(otherDBKey, 99)
		if got := cache.GetWriteTs(keyA); got != 10 {
			t.Fatalf("expected 10 for default db, got %d", got)
		}
		if got := cache.GetWriteTs(otherDBKey); got != 99 {
			t.Fatalf("expected 99 for other db, got %d", got)
		}
	})

	t.Run("concurrent_updates", func(t *testing.T) {
		cache := newCollectionCache(nil)
		var wg sync.WaitGroup
		for i := 0; i < 100; i++ {
			wg.Add(1)
			go func(n uint64) {
				defer wg.Done()
				cache.UpdateWriteTs(keyA, n)
			}(uint64(1000 - i))
		}
		wg.Wait()
		if got := cache.GetWriteTs(keyA); got != 1000 {
			t.Fatalf("expected 1000, got %d", got)
		}
	})

	t.Run("reset", func(t *testing.T) {
		cache.UpdateWriteTs(keyA, 10)
		cache.Reset()
		if got := cache.GetWriteTs(keyA); got != 0 {
			t.Fatalf("expected 0 after reset, got %d", got)
		}
	})

	t.Run("evict_keeps_write_ts", func(t *testing.T) {
		cache.UpdateWriteTs(keyA, 10)
		cache.Evict(keyA)
		if got := cache.GetWriteTs(keyA); got != 10 {
			t.Fatalf("expected 10 after schema evict, got %d", got)
		}
	})

	t.Run("evict_write_ts", func(t *testing.T) {
		cache.UpdateWriteTs(keyA, 10)
		cache.EvictWriteTs(keyA)
		if got := cache.GetWriteTs(keyA); got != 0 {
			t.Fatalf("expected 0 after write-ts evict, got %d", got)
		}
	})

	t.Run("copy_write_ts", func(t *testing.T) {
		cache := newCollectionCache(nil)
		cache.UpdateWriteTs(keyA, 10)
		aliasKey := newCollectionCacheKey("default", "alias_a")
		// copy to alias keeps the source and seeds the target monotonically
		cache.CopyWriteTs(keyA, aliasKey)
		if got := cache.GetWriteTs(keyA); got != 10 {
			t.Fatalf("expected 10 retained on source, got %d", got)
		}
		if got := cache.GetWriteTs(aliasKey); got != 10 {
			t.Fatalf("expected 10 copied to alias, got %d", got)
		}
		// a newer timestamp on the target is not overwritten
		cache.UpdateWriteTs(aliasKey, 30)
		cache.CopyWriteTs(keyA, aliasKey)
		if got := cache.GetWriteTs(aliasKey); got != 30 {
			t.Fatalf("expected 30 kept on alias, got %d", got)
		}
		// copying when the source has no timestamp is a no-op
		cache.CopyWriteTs(keyB, aliasKey)
		if got := cache.GetWriteTs(aliasKey); got != 30 {
			t.Fatalf("expected 30 unchanged after empty-copy, got %d", got)
		}
	})

	t.Run("copy_keeps_concurrent_alias_update", func(t *testing.T) {
		cache := newCollectionCache(nil)
		cache.UpdateWriteTs(keyA, 10)
		aliasKey := newCollectionCacheKey("default", "alias_a")
		stop := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					cache.CopyWriteTs(keyA, aliasKey)
				}
			}
		}()
		defer wg.Wait()
		defer close(stop)
		// the source stays older than the alias, so a copy that is not atomic
		// shows up as an alias timestamp going backwards
		for ts := uint64(1000); ts < 11000; ts++ {
			cache.UpdateWriteTs(aliasKey, ts)
			if got := cache.GetWriteTs(aliasKey); got != ts {
				t.Fatalf("expected alias timestamp %d, got %d", ts, got)
			}
		}
	})

	t.Run("rename_write_ts", func(t *testing.T) {
		cache := newCollectionCache(nil)
		cache.UpdateWriteTs(keyA, 10)
		// the new name carries a stale, higher timestamp from a previously
		// cached collection that used the name; rename must replace it with the
		// renamed collection's real timestamp, not keep the stale max
		cache.UpdateWriteTs(keyB, 99)
		cache.RenameWriteTs(keyA, keyB)
		if got := cache.GetWriteTs(keyA); got != 0 {
			t.Fatalf("expected old name timestamp evicted, got %d", got)
		}
		if got := cache.GetWriteTs(keyB); got != 10 {
			t.Fatalf("expected new name timestamp 10 (stale 99 replaced), got %d", got)
		}
	})

	t.Run("copy_write_ts_atomic", func(t *testing.T) {
		cache := newCollectionCache(nil)
		cache.UpdateWriteTs(keyA, 10)
		aliasKey := newCollectionCacheKey("default", "alias_b")
		// Each writer copies after updating, so the maximum timestamp must
		// reach the alias regardless of how the writers are scheduled.
		const writers, maxTS = 4, 1999
		var wg sync.WaitGroup
		for i := range writers {
			wg.Go(func() {
				for ts := uint64(1000 + i); ts <= maxTS; ts += writers {
					cache.UpdateWriteTs(keyA, ts)
					cache.CopyWriteTs(keyA, aliasKey)
				}
			})
		}
		wg.Wait()
		if got := cache.GetWriteTs(aliasKey); got != maxTS {
			t.Fatalf("expected alias timestamp %d, got %d", maxTS, got)
		}
	})

	t.Run("invalidate_db", func(t *testing.T) {
		cache := newCollectionCache(nil)
		keyDefault := newCollectionCacheKey("default", "coll_a")
		keyOther := newCollectionCacheKey("other_db", "coll_a")
		cache.collections.Insert(keyDefault, &entity.Collection{Name: "coll_a"})
		cache.collections.Insert(keyOther, &entity.Collection{Name: "coll_a"})
		cache.UpdateWriteTs(keyDefault, 10)
		cache.UpdateWriteTs(keyOther, 20)
		cache.InvalidateDb("default")
		if _, ok := cache.collections.Get(keyDefault); ok {
			t.Fatalf("expected default db schema evicted")
		}
		if _, ok := cache.collections.Get(keyOther); !ok {
			t.Fatalf("expected other db schema kept")
		}
		if got := cache.GetWriteTs(keyDefault); got != 0 {
			t.Fatalf("expected 0 for default db ts, got %d", got)
		}
		if got := cache.GetWriteTs(keyOther); got != 20 {
			t.Fatalf("expected 20 for other db ts, got %d", got)
		}
	})

	t.Run("rename_migrates_write_ts", func(t *testing.T) {
		cache.UpdateWriteTs(keyA, 10)
		keyC := newCollectionCacheKey("default", "coll_c")
		cache.RenameWriteTs(keyA, keyC)
		if got := cache.GetWriteTs(keyA); got != 0 {
			t.Fatalf("expected 0 for old name after rename, got %d", got)
		}
		if got := cache.GetWriteTs(keyC); got != 10 {
			t.Fatalf("expected 10 for new name after rename, got %d", got)
		}
		// rename without a cached timestamp is a no-op
		cache.RenameWriteTs(keyB, keyC)
		if got := cache.GetWriteTs(keyC); got != 10 {
			t.Fatalf("expected 10 unchanged for unknown rename, got %d", got)
		}
	})
}

type CacheSuite struct {
	MockSuiteBase

	schema *entity.Schema
}

func (s *CacheSuite) SetupSuite() {
	s.MockSuiteBase.SetupSuite()
	s.schema = entity.NewSchema().
		WithField(entity.NewField().WithName("ID").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
		WithField(entity.NewField().WithName("Vector").WithDataType(entity.FieldTypeFloatVector).WithDim(128))
}

func (s *CacheSuite) newVector() entity.FloatVector {
	return entity.FloatVector(lo.RepeatBy(128, func(_ int) float32 {
		return rand.Float32()
	}))
}

func (s *CacheSuite) searchResults() *milvuspb.SearchResults {
	return &milvuspb.SearchResults{
		Status: merr.Success(),
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       1,
			Topks:      []int64{1},
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{1}},
				},
			},
			Scores: []float32{0.9},
			FieldsData: []*schemapb.FieldData{
				s.getInt64FieldData("ID", []int64{1}),
			},
		},
	}
}

func (s *CacheSuite) TestSearchGuaranteeTimestamp() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	collectionName := fmt.Sprintf("coll_%s", s.randString(6))
	s.setupCache(collectionName, s.schema)

	cases := []struct {
		name     string
		option   SearchOption
		expected uint64
	}{
		{"default", NewSearchOption(collectionName, 1, []entity.Vector{s.newVector()}), eventuallyTs},
		{"strong", NewSearchOption(collectionName, 1, []entity.Vector{s.newVector()}).WithConsistencyLevel(entity.ClStrong), 0},
		{"session", NewSearchOption(collectionName, 1, []entity.Vector{s.newVector()}).WithConsistencyLevel(entity.ClSession), eventuallyTs},
		{"bounded", NewSearchOption(collectionName, 1, []entity.Vector{s.newVector()}).WithConsistencyLevel(entity.ClBounded), boundedTs},
		{"eventually", NewSearchOption(collectionName, 1, []entity.Vector{s.newVector()}).WithConsistencyLevel(entity.ClEventually), eventuallyTs},
		{"customized", NewSearchOption(collectionName, 1, []entity.Vector{s.newVector()}).WithConsistencyLevel(entity.ClCustomized), eventuallyTs},
	}

	for _, tc := range cases {
		s.Run(tc.name, func() {
			s.mock.EXPECT().Search(mock.Anything, mock.Anything).RunAndReturn(func(c context.Context, sr *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
				s.Equal(tc.expected, sr.GetGuaranteeTimestamp())
				return s.searchResults(), nil
			}).Once()

			_, err := s.client.Search(ctx, tc.option)
			s.NoError(err)
		})
	}
}

func (s *CacheSuite) TestSearchGuaranteeTimestampWithCachedTs() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	collectionName := fmt.Sprintf("coll_%s", s.randString(6))
	s.setupCache(collectionName, s.schema)
	s.client.collCache.UpdateWriteTs(newCollectionCacheKey(s.client.getCurrentDB(), collectionName), 42)

	cases := []struct {
		name     string
		option   SearchOption
		expected uint64
	}{
		{"default", NewSearchOption(collectionName, 1, []entity.Vector{s.newVector()}), 42},
		{"session", NewSearchOption(collectionName, 1, []entity.Vector{s.newVector()}).WithConsistencyLevel(entity.ClSession), 42},
		{"strong", NewSearchOption(collectionName, 1, []entity.Vector{s.newVector()}).WithConsistencyLevel(entity.ClStrong), 0},
		{"bounded", NewSearchOption(collectionName, 1, []entity.Vector{s.newVector()}).WithConsistencyLevel(entity.ClBounded), boundedTs},
		{"eventually", NewSearchOption(collectionName, 1, []entity.Vector{s.newVector()}).WithConsistencyLevel(entity.ClEventually), eventuallyTs},
	}

	for _, tc := range cases {
		s.Run(tc.name, func() {
			s.mock.EXPECT().Search(mock.Anything, mock.Anything).RunAndReturn(func(c context.Context, sr *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
				s.Equal(tc.expected, sr.GetGuaranteeTimestamp())
				return s.searchResults(), nil
			}).Once()

			_, err := s.client.Search(ctx, tc.option)
			s.NoError(err)
		})
	}
}

func (s *CacheSuite) TestQueryGuaranteeTimestamp() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	collectionName := fmt.Sprintf("coll_%s", s.randString(6))
	s.setupCache(collectionName, s.schema)
	s.client.collCache.UpdateWriteTs(newCollectionCacheKey(s.client.getCurrentDB(), collectionName), 42)

	cases := []struct {
		name     string
		option   QueryOption
		expected uint64
	}{
		{"default", NewQueryOption(collectionName), 42},
		{"session", NewQueryOption(collectionName).WithConsistencyLevel(entity.ClSession), 42},
		{"strong", NewQueryOption(collectionName).WithConsistencyLevel(entity.ClStrong), 0},
		{"bounded", NewQueryOption(collectionName).WithConsistencyLevel(entity.ClBounded), boundedTs},
		{"eventually", NewQueryOption(collectionName).WithConsistencyLevel(entity.ClEventually), eventuallyTs},
		{"customized", NewQueryOption(collectionName).WithConsistencyLevel(entity.ClCustomized), eventuallyTs},
	}

	for _, tc := range cases {
		s.Run(tc.name, func() {
			s.mock.EXPECT().Query(mock.Anything, mock.Anything).RunAndReturn(func(c context.Context, qr *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
				s.Equal(tc.expected, qr.GetGuaranteeTimestamp())
				return &milvuspb.QueryResults{Status: merr.Success()}, nil
			}).Once()

			_, err := s.client.Query(ctx, tc.option)
			s.NoError(err)
		})
	}
}

func (s *CacheSuite) TestHybridSearchGuaranteeTimestamp() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	collectionName := fmt.Sprintf("coll_%s", s.randString(6))
	s.setupCache(collectionName, s.schema)
	s.client.collCache.UpdateWriteTs(newCollectionCacheKey(s.client.getCurrentDB(), collectionName), 42)

	annRequest := NewAnnRequest("Vector", 1, s.newVector())

	cases := []struct {
		name     string
		option   HybridSearchOption
		expected uint64
	}{
		{"default", NewHybridSearchOption(collectionName, 1, annRequest), 42},
		{"session", NewHybridSearchOption(collectionName, 1, annRequest).WithConsistencyLevel(entity.ClSession), 42},
		{"strong", NewHybridSearchOption(collectionName, 1, annRequest).WithConsistencyLevel(entity.ClStrong), 0},
		{"bounded", NewHybridSearchOption(collectionName, 1, annRequest).WithConsistencyLevel(entity.ClBounded), boundedTs},
		{"eventually", NewHybridSearchOption(collectionName, 1, annRequest).WithConsistencyLevel(entity.ClEventually), eventuallyTs},
		{"customized", NewHybridSearchOption(collectionName, 1, annRequest).WithConsistencyLevel(entity.ClCustomized), eventuallyTs},
	}

	for _, tc := range cases {
		s.Run(tc.name, func() {
			s.mock.EXPECT().HybridSearch(mock.Anything, mock.Anything).RunAndReturn(func(c context.Context, hsr *milvuspb.HybridSearchRequest) (*milvuspb.SearchResults, error) {
				s.Equal(tc.expected, hsr.GetGuaranteeTimestamp())
				return s.searchResults(), nil
			}).Once()

			_, err := s.client.HybridSearch(ctx, tc.option)
			s.NoError(err)
		})
	}
}

func (s *CacheSuite) TestMutationFeedsCollectionTs() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	collectionName := fmt.Sprintf("coll_%s", s.randString(6))
	s.setupCache(collectionName, s.schema)

	s.Run("insert", func() {
		s.mock.EXPECT().Insert(mock.Anything, mock.Anything).Return(&milvuspb.MutationResult{
			Status:    merr.Success(),
			InsertCnt: 1,
			Timestamp: 100,
			IDs: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{1}},
				},
			},
		}, nil).Once()

		_, err := s.client.Insert(ctx, NewColumnBasedInsertOption(collectionName).
			WithInt64Column("ID", []int64{1}).
			WithFloatVectorColumn("Vector", 128, [][]float32{s.newVector()}))
		s.NoError(err)
		s.EqualValues(100, s.client.collCache.GetWriteTs(newCollectionCacheKey(s.client.getCurrentDB(), collectionName)))
	})

	s.Run("upsert", func() {
		s.mock.EXPECT().Upsert(mock.Anything, mock.Anything).Return(&milvuspb.MutationResult{
			Status:    merr.Success(),
			UpsertCnt: 1,
			Timestamp: 200,
			IDs: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{1}},
				},
			},
		}, nil).Once()

		_, err := s.client.Upsert(ctx, NewColumnBasedInsertOption(collectionName).
			WithInt64Column("ID", []int64{1}).
			WithFloatVectorColumn("Vector", 128, [][]float32{s.newVector()}))
		s.NoError(err)
		s.EqualValues(200, s.client.collCache.GetWriteTs(newCollectionCacheKey(s.client.getCurrentDB(), collectionName)))
	})

	s.Run("delete", func() {
		s.mock.EXPECT().Delete(mock.Anything, mock.Anything).Return(&milvuspb.MutationResult{
			Status:    merr.Success(),
			DeleteCnt: 1,
			Timestamp: 300,
			IDs: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{1}},
				},
			},
		}, nil).Once()

		_, err := s.client.Delete(ctx, NewDeleteOption(collectionName).WithInt64IDs("ID", []int64{1}))
		s.NoError(err)
		s.EqualValues(300, s.client.collCache.GetWriteTs(newCollectionCacheKey(s.client.getCurrentDB(), collectionName)))
	})
}

func (s *CacheSuite) TestSchemaCacheInvalidation() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s.Run("drop_collection", func() {
		collName := fmt.Sprintf("coll_%s", s.randString(6))
		s.setupCache(collName, s.schema)
		s.mock.EXPECT().DropCollection(mock.Anything, mock.Anything).Return(merr.Success(), nil).Once()

		s.NoError(s.client.DropCollection(ctx, NewDropCollectionOption(collName)))
		_, ok := s.client.collCache.collections.Get(newCollectionCacheKey(s.client.getCurrentDB(), collName))
		s.False(ok)
	})

	s.Run("rename_collection", func() {
		oldName := fmt.Sprintf("coll_%s", s.randString(6))
		newName := fmt.Sprintf("coll_%s", s.randString(6))
		s.setupCache(oldName, s.schema)
		// pre-cache the new name as a stale entry (a reused collection name)
		s.client.collCache.collections.Insert(newCollectionCacheKey(s.client.getCurrentDB(), newName), &entity.Collection{Name: newName, Schema: s.schema})
		s.client.collCache.UpdateWriteTs(newCollectionCacheKey(s.client.getCurrentDB(), oldName), 42)
		s.mock.EXPECT().RenameCollection(mock.Anything, mock.Anything).Return(merr.Success(), nil).Once()

		s.NoError(s.client.RenameCollection(ctx, NewRenameCollectionOption(oldName, newName)))
		// both the old and the (possibly stale) new schema are evicted
		_, ok := s.client.collCache.collections.Get(newCollectionCacheKey(s.client.getCurrentDB(), oldName))
		s.False(ok)
		_, ok = s.client.collCache.collections.Get(newCollectionCacheKey(s.client.getCurrentDB(), newName))
		s.False(ok)
		// the write timestamp is migrated to the new name, not dropped
		s.EqualValues(0, s.client.collCache.GetWriteTs(newCollectionCacheKey(s.client.getCurrentDB(), oldName)))
		s.EqualValues(42, s.client.collCache.GetWriteTs(newCollectionCacheKey(s.client.getCurrentDB(), newName)))
	})

	s.Run("truncate_collection", func() {
		collName := fmt.Sprintf("coll_%s", s.randString(6))
		s.setupCache(collName, s.schema)
		s.client.collCache.UpdateWriteTs(newCollectionCacheKey(s.client.getCurrentDB(), collName), 42)
		s.mock.EXPECT().TruncateCollection(mock.Anything, mock.Anything).
			Return(&milvuspb.TruncateCollectionResponse{Status: merr.Success()}, nil).Once()

		s.NoError(s.client.TruncateCollection(ctx, NewTruncateCollectionOption(collName)))
		// truncate clears the rows so the stale write timestamp is dropped,
		// while the schema (unchanged by truncate) stays cached
		_, ok := s.client.collCache.collections.Get(newCollectionCacheKey(s.client.getCurrentDB(), collName))
		s.True(ok)
		s.EqualValues(0, s.client.collCache.GetWriteTs(newCollectionCacheKey(s.client.getCurrentDB(), collName)))
	})

	s.Run("alter_collection_properties", func() {
		collName := fmt.Sprintf("coll_%s", s.randString(6))
		s.setupCache(collName, s.schema)
		s.mock.EXPECT().AlterCollection(mock.Anything, mock.Anything).Return(merr.Success(), nil).Once()

		s.NoError(s.client.AlterCollectionProperties(ctx, NewAlterCollectionPropertiesOption(collName).WithProperty("key", "value")))
		_, ok := s.client.collCache.collections.Get(newCollectionCacheKey(s.client.getCurrentDB(), collName))
		s.False(ok)
	})

	s.Run("drop_collection_properties", func() {
		collName := fmt.Sprintf("coll_%s", s.randString(6))
		s.setupCache(collName, s.schema)
		s.mock.EXPECT().AlterCollection(mock.Anything, mock.Anything).Return(merr.Success(), nil).Once()

		s.NoError(s.client.DropCollectionProperties(ctx, NewDropCollectionPropertiesOption(collName, "key")))
		_, ok := s.client.collCache.collections.Get(newCollectionCacheKey(s.client.getCurrentDB(), collName))
		s.False(ok)
	})

	s.Run("alter_field_property", func() {
		collName := fmt.Sprintf("coll_%s", s.randString(6))
		s.setupCache(collName, s.schema)
		s.mock.EXPECT().AlterCollectionField(mock.Anything, mock.Anything).Return(merr.Success(), nil).Once()

		s.NoError(s.client.AlterCollectionFieldProperty(ctx, NewAlterCollectionFieldPropertiesOption(collName, "ID").WithProperty("key", "value")))
		_, ok := s.client.collCache.collections.Get(newCollectionCacheKey(s.client.getCurrentDB(), collName))
		s.False(ok)
	})

	s.Run("add_field", func() {
		collName := fmt.Sprintf("coll_%s", s.randString(6))
		s.setupCache(collName, s.schema)
		s.mock.EXPECT().AlterCollectionSchema(mock.Anything, mock.Anything).Return(&milvuspb.AlterCollectionSchemaResponse{
			AlterStatus: merr.Success(),
		}, nil).Once()

		field := entity.NewField().WithName("extra").WithDataType(entity.FieldTypeInt64)
		s.NoError(s.client.AddCollectionField(ctx, NewAddCollectionFieldOption(collName, field)))
		_, ok := s.client.collCache.collections.Get(newCollectionCacheKey(s.client.getCurrentDB(), collName))
		s.False(ok)
	})

	s.Run("add_collection_struct_field", func() {
		collName := fmt.Sprintf("coll_%s", s.randString(6))
		s.setupCache(collName, s.schema)
		s.client.collCache.UpdateWriteTs(newCollectionCacheKey(s.client.getCurrentDB(), collName), 42)
		s.mock.EXPECT().AddCollectionStructField(mock.Anything, mock.Anything).Return(merr.Success(), nil).Once()

		structSchema := entity.NewStructSchema().
			WithField(entity.NewField().WithName("tag").WithDataType(entity.FieldTypeVarChar).WithMaxLength(64)).
			WithField(entity.NewField().WithName("emb").WithDataType(entity.FieldTypeFloatVector).WithDim(8))
		field := entity.NewField().
			WithName("clips").
			WithDataType(entity.FieldTypeArray).
			WithElementType(entity.FieldTypeStruct).
			WithMaxCapacity(16).
			WithNullable(true).
			WithStructSchema(structSchema)

		s.NoError(s.client.AddCollectionStructField(ctx, NewAddCollectionStructFieldOption(collName, field)))
		// schema is evicted, write timestamp is preserved
		_, ok := s.client.collCache.collections.Get(newCollectionCacheKey(s.client.getCurrentDB(), collName))
		s.False(ok)
		s.EqualValues(42, s.client.collCache.GetWriteTs(newCollectionCacheKey(s.client.getCurrentDB(), collName)))
	})

	s.Run("schema_mutation_keeps_write_ts", func() {
		collName := fmt.Sprintf("coll_%s", s.randString(6))
		s.setupCache(collName, s.schema)
		s.client.collCache.UpdateWriteTs(newCollectionCacheKey(s.client.getCurrentDB(), collName), 42)
		s.mock.EXPECT().AlterCollection(mock.Anything, mock.Anything).Return(merr.Success(), nil).Once()

		s.NoError(s.client.AlterCollectionProperties(ctx, NewAlterCollectionPropertiesOption(collName).WithProperty("key", "value")))
		// schema is evicted, write timestamp is preserved for session consistency
		_, ok := s.client.collCache.collections.Get(newCollectionCacheKey(s.client.getCurrentDB(), collName))
		s.False(ok)
		s.EqualValues(42, s.client.collCache.GetWriteTs(newCollectionCacheKey(s.client.getCurrentDB(), collName)))
	})

	s.Run("drop_clears_write_ts", func() {
		collName := fmt.Sprintf("coll_%s", s.randString(6))
		s.setupCache(collName, s.schema)
		s.client.collCache.UpdateWriteTs(newCollectionCacheKey(s.client.getCurrentDB(), collName), 42)
		s.mock.EXPECT().DropCollection(mock.Anything, mock.Anything).Return(merr.Success(), nil).Once()

		s.NoError(s.client.DropCollection(ctx, NewDropCollectionOption(collName)))
		_, ok := s.client.collCache.collections.Get(newCollectionCacheKey(s.client.getCurrentDB(), collName))
		s.False(ok)
		s.EqualValues(0, s.client.collCache.GetWriteTs(newCollectionCacheKey(s.client.getCurrentDB(), collName)))
	})

	s.Run("create_index", func() {
		collName := fmt.Sprintf("coll_%s", s.randString(6))
		s.setupCache(collName, s.schema)
		s.mock.EXPECT().CreateIndex(mock.Anything, mock.Anything).Return(merr.Success(), nil).Once()

		// the cached collection meta carries no index info, so create index
		// must not evict the schema cache
		task, err := s.client.CreateIndex(ctx, NewCreateIndexOption(collName, "Vector", index.NewHNSWIndex(entity.L2, 32, 128)))
		s.NoError(err)
		s.NotNil(task)
		_, ok := s.client.collCache.collections.Get(newCollectionCacheKey(s.client.getCurrentDB(), collName))
		s.True(ok)
	})
}

// TestGetCollectionPinsRequestToKeyDatabase verifies that a schema cache miss
// fetches against the database recorded in the cache key, not the connection's
// current database: a concurrent UseDatabase must not move the in-flight fetch.
func (s *CacheSuite) TestGetCollectionPinsRequestToKeyDatabase() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	collName := fmt.Sprintf("coll_%s", s.randString(6))
	// cache miss on db "db1" while the connection's current database is "default"
	s.mock.EXPECT().DescribeCollection(mock.Anything, mock.Anything).RunAndReturn(func(c context.Context, req *milvuspb.DescribeCollectionRequest) (*milvuspb.DescribeCollectionResponse, error) {
		s.Equal("db1", req.GetDbName())
		s.Equal(collName, req.GetCollectionName())
		return &milvuspb.DescribeCollectionResponse{
			Status:       merr.Success(),
			CollectionID: 1,
			Schema:       s.schema.ProtoMessage(),
		}, nil
	}).Once()

	coll, err := s.client.collCache.GetCollection(ctx, newCollectionCacheKey("db1", collName), false)
	s.NoError(err)
	s.NotNil(coll)
	// the fetched schema is cached under the key's database
	_, ok := s.client.collCache.collections.Get(newCollectionCacheKey("db1", collName))
	s.True(ok)
}

// TestDqlRequestPinsCurrentDB verifies Search pins the request DbName to the
// captured database (same value used for the guarantee timestamp and the
// schema fetch), so a concurrent UseDatabase cannot route the RPC to another
// database.
func (s *CacheSuite) TestDqlRequestPinsCurrentDB() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	dbName := fmt.Sprintf("db_%s", s.randString(6))
	collName := fmt.Sprintf("coll_%s", s.randString(6))
	s.NoError(s.client.UseDatabase(ctx, NewUseDatabaseOption(dbName)))

	// schema cache miss on the pinned db -> DescribeCollection carries it
	s.mock.EXPECT().DescribeCollection(mock.Anything, mock.Anything).RunAndReturn(func(c context.Context, req *milvuspb.DescribeCollectionRequest) (*milvuspb.DescribeCollectionResponse, error) {
		s.Equal(dbName, req.GetDbName())
		return &milvuspb.DescribeCollectionResponse{Status: merr.Success(), CollectionID: 1, Schema: s.schema.ProtoMessage()}, nil
	}).Once()
	// the Search request is pinned to the captured db too
	s.mock.EXPECT().Search(mock.Anything, mock.Anything).RunAndReturn(func(c context.Context, sr *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
		s.Equal(dbName, sr.GetDbName())
		return s.searchResults(), nil
	}).Once()

	_, err := s.client.Search(ctx, NewSearchOption(collName, 1, []entity.Vector{s.newVector()}))
	s.NoError(err)
}

// TestDmlRequestPinsCurrentDB verifies Insert pins the request DbName to the
// captured database and records the write timestamp under that (database,
// collection) key.
func (s *CacheSuite) TestDmlRequestPinsCurrentDB() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	dbName := fmt.Sprintf("db_%s", s.randString(6))
	collName := fmt.Sprintf("coll_%s", s.randString(6))
	s.NoError(s.client.UseDatabase(ctx, NewUseDatabaseOption(dbName)))
	s.setupCache(collName, s.schema)

	s.mock.EXPECT().Insert(mock.Anything, mock.Anything).RunAndReturn(func(c context.Context, ir *milvuspb.InsertRequest) (*milvuspb.MutationResult, error) {
		s.Equal(dbName, ir.GetDbName())
		return &milvuspb.MutationResult{
			Status:    merr.Success(),
			InsertCnt: 1,
			Timestamp: 100,
			IDs:       &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}},
		}, nil
	}).Once()

	_, err := s.client.Insert(ctx, NewColumnBasedInsertOption(collName).
		WithInt64Column("ID", []int64{1}).
		WithFloatVectorColumn("Vector", 128, [][]float32{s.newVector()}))
	s.NoError(err)
	// the write timestamp is recorded under the captured (database, collection) key
	s.EqualValues(100, s.client.collCache.GetWriteTs(newCollectionCacheKey(dbName, collName)))
}

// TestAliasTsCache verifies the alias cache behavior mirrors java/cpp:
// create/alter alias copies the collection write timestamp to the alias and
// evicts the alias schema; drop alias clears the alias timestamp and schema.
func (s *CacheSuite) TestAliasTsCache() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s.Run("create_alias", func() {
		collName := fmt.Sprintf("coll_%s", s.randString(6))
		aliasName := fmt.Sprintf("alias_%s", s.randString(6))
		s.setupCache(collName, s.schema)
		s.client.collCache.UpdateWriteTs(newCollectionCacheKey(s.client.getCurrentDB(), collName), 42)
		s.mock.EXPECT().CreateAlias(mock.Anything, mock.Anything).Return(merr.Success(), nil).Once()

		s.NoError(s.client.CreateAlias(ctx, NewCreateAliasOption(collName, aliasName)))
		// the alias shares the collection write timestamp
		s.EqualValues(42, s.client.collCache.GetWriteTs(newCollectionCacheKey(s.client.getCurrentDB(), aliasName)))
	})

	s.Run("alter_alias", func() {
		collName := fmt.Sprintf("coll_%s", s.randString(6))
		aliasName := fmt.Sprintf("alias_%s", s.randString(6))
		s.setupCache(collName, s.schema)
		s.client.collCache.UpdateWriteTs(newCollectionCacheKey(s.client.getCurrentDB(), collName), 42)
		s.mock.EXPECT().AlterAlias(mock.Anything, mock.Anything).Return(merr.Success(), nil).Once()

		s.NoError(s.client.AlterAlias(ctx, NewAlterAliasOption(aliasName, collName)))
		s.EqualValues(42, s.client.collCache.GetWriteTs(newCollectionCacheKey(s.client.getCurrentDB(), aliasName)))
	})

	s.Run("drop_alias", func() {
		aliasName := fmt.Sprintf("alias_%s", s.randString(6))
		aliasKey := newCollectionCacheKey(s.client.getCurrentDB(), aliasName)
		// seed a stale alias schema and timestamp
		s.client.collCache.collections.Insert(aliasKey, &entity.Collection{Name: aliasName, Schema: s.schema})
		s.client.collCache.UpdateWriteTs(aliasKey, 42)
		s.mock.EXPECT().DropAlias(mock.Anything, mock.Anything).Return(merr.Success(), nil).Once()

		s.NoError(s.client.DropAlias(ctx, NewDropAliasOption(aliasName)))
		// the alias no longer resolves to any collection
		_, ok := s.client.collCache.collections.Get(aliasKey)
		s.False(ok)
		s.EqualValues(0, s.client.collCache.GetWriteTs(aliasKey))
	})
}

// TestDropDatabaseInvalidatesCache verifies DropDatabase clears all cached
// schemas and write timestamps of the dropped database, keeping other databases.
func (s *CacheSuite) TestDropDatabaseInvalidatesCache() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	dbName := fmt.Sprintf("db_%s", s.randString(6))
	keyA := newCollectionCacheKey(dbName, "coll_a")
	keyB := newCollectionCacheKey(dbName, "coll_b")
	otherKey := newCollectionCacheKey("default", "coll_a")
	s.client.collCache.collections.Insert(keyA, &entity.Collection{Name: "coll_a", Schema: s.schema})
	s.client.collCache.collections.Insert(keyB, &entity.Collection{Name: "coll_b", Schema: s.schema})
	s.client.collCache.collections.Insert(otherKey, &entity.Collection{Name: "coll_a", Schema: s.schema})
	s.client.collCache.UpdateWriteTs(keyA, 42)
	s.client.collCache.UpdateWriteTs(otherKey, 7)
	s.mock.EXPECT().DropDatabase(mock.Anything, mock.Anything).Return(merr.Success(), nil).Once()

	s.NoError(s.client.DropDatabase(ctx, NewDropDatabaseOption(dbName)))
	_, ok := s.client.collCache.collections.Get(keyA)
	s.False(ok)
	_, ok = s.client.collCache.collections.Get(keyB)
	s.False(ok)
	_, ok = s.client.collCache.collections.Get(otherKey)
	s.True(ok)
	s.EqualValues(0, s.client.collCache.GetWriteTs(keyA))
	s.EqualValues(7, s.client.collCache.GetWriteTs(otherKey))
}

// TestUseDatabaseKeepsCache verifies that switching the database does not reset
// the collection cache: entries are keyed by (database, collection), so the old
// database's entries remain isolated and usable, mirroring the java/cpp SDKs.
func (s *CacheSuite) TestUseDatabaseKeepsCache() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	dbName := fmt.Sprintf("db_%s", s.randString(6))
	keyA := newCollectionCacheKey(s.client.getCurrentDB(), "coll_a")
	s.client.collCache.collections.Insert(keyA, &entity.Collection{Name: "coll_a", Schema: s.schema})
	s.client.collCache.UpdateWriteTs(keyA, 42)

	s.NoError(s.client.UseDatabase(ctx, NewUseDatabaseOption(dbName)))

	_, ok := s.client.collCache.collections.Get(keyA)
	s.True(ok)
	s.EqualValues(42, s.client.collCache.GetWriteTs(keyA))
}

// TestCollectionSchemaCacheLRU verifies the capacity-bounded schema cache
// evicts the least-recently-accessed entry once full.
func TestCollectionSchemaCacheLRU(t *testing.T) {
	cache := newCollectionSchemaCache(2)
	keyA := newCollectionCacheKey("default", "a")
	keyB := newCollectionCacheKey("default", "b")
	keyC := newCollectionCacheKey("default", "c")

	cache.Insert(keyA, &entity.Collection{Name: "a"})
	cache.Insert(keyB, &entity.Collection{Name: "b"})
	// touch A so B becomes the least-recently-accessed entry
	if _, ok := cache.Get(keyA); !ok {
		t.Fatal("expected A cached")
	}
	cache.Insert(keyC, &entity.Collection{Name: "c"})
	if _, ok := cache.Get(keyB); ok {
		t.Fatal("expected B evicted as the LRU entry")
	}
	if _, ok := cache.Get(keyA); !ok {
		t.Fatal("expected A kept")
	}
	if _, ok := cache.Get(keyC); !ok {
		t.Fatal("expected C cached")
	}
	// re-inserting an existing key does not grow the cache
	cache.Insert(keyA, &entity.Collection{Name: "a2"})
	if len(cache.inner.entries) != 2 {
		t.Fatalf("expected 2 entries, got %d", len(cache.inner.entries))
	}
}

// TestCollectionCacheForceUpdate verifies forceUpdate bypasses the cached
// schema and reloads it through the fetcher, replacing the cache entry.
func TestCollectionCacheForceUpdate(t *testing.T) {
	loads := 0
	cc := newCollectionCache(func(ctx context.Context, _ string, collName string) (*entity.Collection, error) {
		loads++
		return &entity.Collection{Name: collName}, nil
	})
	key := newCollectionCacheKey("default", "coll")

	first, err := cc.GetCollection(context.Background(), key, false)
	if err != nil {
		t.Fatal(err)
	}
	if loads != 1 {
		t.Fatalf("expected 1 load, got %d", loads)
	}

	// cached hit does not reload
	cached, err := cc.GetCollection(context.Background(), key, false)
	if err != nil {
		t.Fatal(err)
	}
	if cached != first {
		t.Fatal("expected the same cached instance on a non-forced hit")
	}
	if loads != 1 {
		t.Fatalf("expected still 1 load, got %d", loads)
	}

	// forceUpdate reloads and replaces the cached entry
	force, err := cc.GetCollection(context.Background(), key, true)
	if err != nil {
		t.Fatal(err)
	}
	if force == first {
		t.Fatal("expected a fresh instance after forceUpdate")
	}
	if loads != 2 {
		t.Fatalf("expected 2 loads, got %d", loads)
	}

	// the forced result is now cached
	cached2, err := cc.GetCollection(context.Background(), key, false)
	if err != nil {
		t.Fatal(err)
	}
	if cached2 != force {
		t.Fatal("expected the forced instance to be cached")
	}
	if loads != 2 {
		t.Fatalf("expected still 2 loads, got %d", loads)
	}
}

func TestCollectionCacheCallerCancellation(t *testing.T) {
	for _, cancelFirst := range []bool{true, false} {
		t.Run(fmt.Sprintf("cancelFirst=%t", cancelFirst), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				release := make(chan struct{})
				var loads atomic.Int32
				cc := newCollectionCache(func(ctx context.Context, _, name string) (*entity.Collection, error) {
					loads.Add(1)
					select {
					case <-ctx.Done():
						return nil, ctx.Err()
					case <-release:
						return &entity.Collection{Name: name}, nil
					}
				})
				key := newCollectionCacheKey("db", "books")
				load := func(ctx context.Context) <-chan error {
					result := make(chan error, 1)
					go func() {
						_, err := cc.GetCollection(ctx, key, false)
						result <- err
					}()
					synctest.Wait()
					return result
				}

				ctx, cancel := context.WithCancel(context.Background())
				var canceled, live <-chan error
				if cancelFirst {
					canceled = load(ctx)
					live = load(context.Background())
				} else {
					live = load(context.Background())
					canceled = load(ctx)
				}
				cancel()
				synctest.Wait()
				select {
				case err := <-canceled:
					if !errors.Is(err, context.Canceled) {
						t.Errorf("canceled caller got %v", err)
					}
				default:
					t.Error("canceled caller still waiting for the schema")
				}
				close(release)
				if err := <-live; err != nil {
					t.Errorf("live caller got %v", err)
				}
				if loads.Load() != 1 {
					t.Errorf("expected one shared fetch, got %d", loads.Load())
				}
			})
		})
	}
}

func TestCollectionCacheAbandonedFetch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		key := newCollectionCacheKey("db", "books")
		release := make(chan struct{})
		var loads atomic.Int32
		cc := newCollectionCache(func(ctx context.Context, _, name string) (*entity.Collection, error) {
			if loads.Add(1) == 1 {
				<-ctx.Done()
				// Simulate a transport returning a late response after cancellation.
				<-release
				return &entity.Collection{Name: "stale"}, nil
			}
			return &entity.Collection{Name: name}, nil
		})

		ctx, cancel := context.WithCancel(context.Background())
		result := make(chan error, 1)
		go func() {
			_, err := cc.GetCollection(ctx, key, false)
			result <- err
		}()
		synctest.Wait()
		cancel()
		synctest.Wait()
		select {
		case err := <-result:
			if !errors.Is(err, context.Canceled) {
				t.Errorf("expected cancellation, got %v", err)
			}
		default:
			close(release)
			t.Fatal("last caller still waiting")
		}
		fresh, err := cc.GetCollection(context.Background(), key, false)
		close(release)
		synctest.Wait()
		if err != nil || fresh == nil || fresh.Name != "books" {
			t.Fatalf("replacement fetch returned %v, %v", fresh, err)
		}
		if cached, ok := cc.collections.Get(key); !ok || cached != fresh {
			t.Error("abandoned fetch replaced the fresh schema")
		}
	})
}

// A late return must not remove an in-flight replacement from singleflight.
func TestCollectionCacheAbandonedFetchDuringReplacement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		key := newCollectionCacheKey("db", "books")
		releaseOld := make(chan struct{})
		releaseFresh := make(chan struct{})
		var loads atomic.Int32
		cc := newCollectionCache(func(ctx context.Context, _, name string) (*entity.Collection, error) {
			if loads.Add(1) == 1 {
				<-ctx.Done()
				<-releaseOld
				return &entity.Collection{Name: "stale"}, nil
			}
			<-releaseFresh
			return &entity.Collection{Name: name}, nil
		})

		ctx, cancel := context.WithCancel(context.Background())
		go func() {
			_, err := cc.GetCollection(ctx, key, false)
			if !errors.Is(err, context.Canceled) {
				t.Errorf("expected cancellation, got %v", err)
			}
		}()
		synctest.Wait()
		cancel()
		synctest.Wait()

		fetch := func() {
			coll, err := cc.GetCollection(context.Background(), key, false)
			if err != nil || coll == nil || coll.Name != "books" {
				t.Errorf("expected fresh collection, got %v, %v", coll, err)
			}
		}
		go fetch()
		synctest.Wait()
		close(releaseOld)
		synctest.Wait()
		// The third caller must join the replacement while it is still blocked.
		go fetch()
		synctest.Wait()
		close(releaseFresh)
		synctest.Wait()
		if got := loads.Load(); got != 2 {
			t.Errorf("expected two fetches, got %d", got)
		}
	})
}

// TestCollectionCacheConcurrentSchemaFetch verifies that concurrent cache
// misses on the same key are coalesced by the singleflight: only one fetcher
// call runs and every caller shares the same cached schema instance.
func TestCollectionCacheConcurrentSchemaFetch(t *testing.T) {
	var mu sync.Mutex
	loads := 0
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	cc := newCollectionCache(func(ctx context.Context, _ string, collName string) (*entity.Collection, error) {
		mu.Lock()
		loads++
		mu.Unlock()
		select {
		case started <- struct{}{}:
		default:
		}
		<-release
		return &entity.Collection{Name: collName}, nil
	})
	key := newCollectionCacheKey("default", "coll")

	const n = 16
	var wg sync.WaitGroup
	results := make([]*entity.Collection, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			coll, err := cc.GetCollection(context.Background(), key, false)
			if err != nil {
				t.Errorf("GetCollection error: %v", err)
				return
			}
			results[idx] = coll
		}(i)
	}

	// the leader is blocked inside the fetcher; give the other callers time
	// to pile up on the in-flight singleflight call before releasing it
	<-started
	time.Sleep(50 * time.Millisecond)
	close(release)
	wg.Wait()

	mu.Lock()
	gotLoads := loads
	mu.Unlock()
	if gotLoads != 1 {
		t.Fatalf("expected exactly 1 load (singleflight coalescing), got %d", gotLoads)
	}
	for i := 1; i < n; i++ {
		if results[i] != results[0] {
			t.Fatal("expected all callers to share the same schema instance")
		}
	}

	// a later access hits the cache without reloading
	cached, err := cc.GetCollection(context.Background(), key, false)
	if err != nil {
		t.Fatal(err)
	}
	if cached != results[0] {
		t.Fatal("expected the cached instance to be returned")
	}
	mu.Lock()
	gotLoads = loads
	mu.Unlock()
	if gotLoads != 1 {
		t.Fatalf("expected still 1 load after cache hit, got %d", gotLoads)
	}
}

// TestCollectionCacheConcurrentMixedAccess hammers the schema cache and the
// write-timestamp cache from many goroutines at once. It is intended to run
// under -race: it must neither deadlock nor lose the monotonic write-ts
// invariant.
func TestCollectionCacheConcurrentMixedAccess(t *testing.T) {
	cc := newCollectionCache(func(ctx context.Context, _ string, collName string) (*entity.Collection, error) {
		return &entity.Collection{Name: collName}, nil
	})
	key := newCollectionCacheKey("default", "coll")

	var wg sync.WaitGroup
	// concurrent schema reads (populate the cache through the singleflight)
	// mixed with monotonic write-ts updates
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(n uint64) {
			defer wg.Done()
			if _, err := cc.GetCollection(context.Background(), key, false); err != nil {
				t.Errorf("GetCollection error: %v", err)
			}
			cc.UpdateWriteTs(key, n)
		}(uint64(1000 - i))
	}
	// concurrent evictions racing with the fetches
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cc.Evict(key)
			cc.EvictWriteTs(key)
		}()
	}
	wg.Wait()

	// a deterministic final write-ts must be observed after every racy update
	cc.UpdateWriteTs(key, 1000)
	if got := cc.GetWriteTs(key); got != 1000 {
		t.Fatalf("expected 1000, got %d", got)
	}
	// a final schema read must succeed even if evictions raced with the fetch
	if _, err := cc.GetCollection(context.Background(), key, false); err != nil {
		t.Fatal(err)
	}
}

// TestCollectionTsCacheLRU verifies the write-ts cache is independently bounded
// by its own capacity (mirroring pymilvus CollectionTsCache, default 4096): a
// new key inserted at capacity evicts the least-recently-accessed entry, and
// updates are monotonic.
func TestCollectionTsCacheLRU(t *testing.T) {
	cc := newCollectionCache(func(ctx context.Context, _ string, collName string) (*entity.Collection, error) {
		return &entity.Collection{Name: collName}, nil
	})
	// small capacity to force LRU eviction quickly
	cc.writeTs = newCollectionTsCache(2)
	keyA := newCollectionCacheKey("default", "a")
	keyB := newCollectionCacheKey("default", "b")
	keyC := newCollectionCacheKey("default", "c")

	cc.UpdateWriteTs(keyA, 10)
	cc.UpdateWriteTs(keyB, 20)
	// touch A so B becomes the least-recently-accessed entry
	if got := cc.GetWriteTs(keyA); got != 10 {
		t.Fatalf("expected A ts 10, got %d", got)
	}
	// inserting C evicts B (LRU), releasing B's timestamp
	cc.UpdateWriteTs(keyC, 30)
	if got := cc.GetWriteTs(keyB); got != 0 {
		t.Fatalf("expected B ts released after LRU eviction, got %d", got)
	}
	if got := cc.GetWriteTs(keyA); got != 10 {
		t.Fatalf("expected A ts 10, got %d", got)
	}
	if got := cc.GetWriteTs(keyC); got != 30 {
		t.Fatalf("expected C ts 30, got %d", got)
	}

	// monotonic update within the capacity: a newer value wins, an older one
	// does not regress
	cc.UpdateWriteTs(keyC, 25)
	if got := cc.GetWriteTs(keyC); got != 30 {
		t.Fatalf("expected C ts stays 30, got %d", got)
	}
	cc.UpdateWriteTs(keyC, 40)
	if got := cc.GetWriteTs(keyC); got != 40 {
		t.Fatalf("expected C ts 40, got %d", got)
	}
}

// TestCollectionCacheResetConcurrent exercises Reset concurrently with
// GetCollection/UpdateWriteTs/Evict. Reset clears the caches in place, so it
// must be safe under -race (no field reassignment data race).
func TestCollectionCacheResetConcurrent(t *testing.T) {
	cc := newCollectionCache(func(ctx context.Context, _ string, collName string) (*entity.Collection, error) {
		return &entity.Collection{Name: collName}, nil
	})
	key := newCollectionCacheKey("default", "coll")

	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(n uint64) {
			defer wg.Done()
			cc.UpdateWriteTs(key, n)
			if _, err := cc.GetCollection(context.Background(), key, false); err != nil {
				t.Errorf("GetCollection error: %v", err)
			}
		}(uint64(i))
	}
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cc.Reset()
			cc.Evict(key)
		}()
	}
	wg.Wait()
}

// TestCollectionCacheCompat verifies the deprecated exported CollectionCache /
// NewCollectionCache wrapper keeps its string-keyed API working (source
// compatibility for code that constructs the cache directly).
func TestCollectionCacheCompat(t *testing.T) {
	loads := 0
	cache := NewCollectionCache(func(ctx context.Context, collName string) (*entity.Collection, error) {
		loads++
		return &entity.Collection{Name: collName}, nil
	})

	first, err := cache.GetCollection(context.Background(), "books")
	if err != nil {
		t.Fatal(err)
	}
	if first.Name != "books" {
		t.Fatalf("expected books, got %s", first.Name)
	}
	if loads != 1 {
		t.Fatalf("expected 1 load, got %d", loads)
	}

	cached, err := cache.GetCollection(context.Background(), "books")
	if err != nil {
		t.Fatal(err)
	}
	if cached != first {
		t.Fatal("expected cached instance on second hit")
	}
	if loads != 1 {
		t.Fatalf("expected still 1 load, got %d", loads)
	}

	cache.Evict("books")
	cache.Reset()
	if _, err := cache.GetCollection(context.Background(), "books"); err != nil {
		t.Fatal(err)
	}
	if loads != 2 {
		t.Fatalf("expected 2 loads after evict+reset, got %d", loads)
	}
}

func TestCacheFunc(t *testing.T) {
	suite.Run(t, new(CacheSuite))
}
