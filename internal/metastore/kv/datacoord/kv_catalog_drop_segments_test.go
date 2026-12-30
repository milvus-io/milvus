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
	"fmt"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	memkv "github.com/milvus-io/milvus/internal/kv/mem"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/storagecommon"
	basekv "github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

var segmentBinlogRoots = []string{
	metastore.InsertBinlogType.Root,
	metastore.DeltaBinlogType.Root,
	metastore.StatsBinlogType.Root,
	metastore.BM25BinlogType.Root,
}

func testSegmentRecordKey(collID, partID, segID int64) string {
	return fmt.Sprintf("%s/%d/%d/%d", metastore.SegmentType.Root, collID, partID, segID)
}

// Exercise real in-memory deletes while injecting bounded backend failures.
type segmentDeleteKV struct {
	basekv.MetaKv
	data          *memkv.MemoryKV
	limit         int
	prefixCalls   int
	recordCalls   int
	failPrefix    int
	failRecord    int
	afterPrefixes func()
	beforeRecords func()
	failure       error
}

func (s *segmentDeleteKV) MaxTxnOps() int { return s.limit }

func (s *segmentDeleteKV) MultiSaveAndRemoveWithPrefix(ctx context.Context, saves map[string]string, prefixes []string, preds ...predicates.Predicate) error {
	s.prefixCalls++
	if s.prefixCalls == s.failPrefix {
		return s.failure
	}
	if len(prefixes) > s.limit {
		panic("prefix transaction exceeds limit")
	}
	if err := s.data.MultiSaveAndRemoveWithPrefix(ctx, saves, prefixes, preds...); err != nil {
		return err
	}
	if s.afterPrefixes != nil {
		s.afterPrefixes()
	}
	return nil
}

func (s *segmentDeleteKV) MultiSaveAndRemove(ctx context.Context, saves map[string]string, keys []string, preds ...predicates.Predicate) error {
	s.recordCalls++
	if s.beforeRecords != nil {
		s.beforeRecords()
	}
	if s.recordCalls == s.failRecord {
		return s.failure
	}
	if len(saves)+len(keys) > s.limit {
		panic("record transaction exceeds limit")
	}
	return s.data.MultiSaveAndRemove(ctx, saves, keys, preds...)
}

func newSegmentDeleteFixture(t *testing.T, limit int) (*Catalog, *segmentDeleteKV, []*datapb.SegmentInfo, []string) {
	t.Helper()
	ctx := context.Background()
	store := &segmentDeleteKV{data: memkv.NewMemoryKV(), limit: limit, failure: errors.New("injected delete failure")}
	segments := []*datapb.SegmentInfo{
		{CollectionID: 1, PartitionID: 2, ID: 12},
		{CollectionID: 1, PartitionID: 2, ID: 14},
		{CollectionID: 1, PartitionID: 2, ID: 16},
	}
	all := append(append([]*datapb.SegmentInfo{}, segments...), &datapb.SegmentInfo{CollectionID: 1, PartitionID: 2, ID: 123})
	var logs []string
	for _, seg := range all {
		require.NoError(t, store.data.Save(ctx, testSegmentRecordKey(1, 2, seg.ID), "segment"))
		for _, namespace := range segmentBinlogRoots {
			key := fmt.Sprintf("%s/1/2/%d/100", namespace, seg.ID)
			require.NoError(t, store.data.Save(ctx, key, "log"))
			if seg.ID != 123 {
				logs = append(logs, key)
			}
		}
	}
	return &Catalog{MetaKv: store}, store, segments, logs
}

func assertSegmentRecordExists(t *testing.T, store *segmentDeleteKV, id int64, expected bool) {
	t.Helper()
	exists, err := store.data.Has(context.Background(), testSegmentRecordKey(1, 2, id))
	require.NoError(t, err)
	require.Equal(t, expected, exists, "segment %d", id)
}

func TestCatalogDropSegmentsTwoPhases(t *testing.T) {
	catalog, store, segments, logs := newSegmentDeleteFixture(t, 2)
	store.afterPrefixes = func() {
		for _, seg := range segments {
			assertSegmentRecordExists(t, store, seg.ID, true)
		}
	}
	store.beforeRecords = func() {
		for _, key := range logs {
			exists, err := store.data.Has(context.Background(), key)
			require.NoError(t, err)
			require.False(t, exists, "all binlog namespaces must be removed before any segment record")
		}
	}
	require.NoError(t, metastore.DropSegments(context.Background(), catalog, append(segments, nil, segments[0])))
	require.Equal(t, 6, store.prefixCalls)
	require.Equal(t, 2, store.recordCalls)
	for _, seg := range segments {
		assertSegmentRecordExists(t, store, seg.ID, false)
	}
	assertSegmentRecordExists(t, store, 123, true)
	for _, namespace := range segmentBinlogRoots {
		exists, err := store.data.Has(context.Background(), namespace+"/1/2/123/100")
		require.NoError(t, err)
		require.True(t, exists, "slash-terminated prefix must preserve sibling segment logs")
	}
}

func TestCatalogDropSegmentsFailureAndRetry(t *testing.T) {
	for _, phase := range []string{"prefix", "record", "cancel before records"} {
		t.Run(phase, func(t *testing.T) {
			catalog, store, segments, _ := newSegmentDeleteFixture(t, 2)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			switch phase {
			case "prefix":
				store.failPrefix = 2
			case "record":
				store.failRecord = 2
			default:
				store.afterPrefixes = func() {
					if store.prefixCalls == 6 {
						cancel()
					}
				}
			}
			err := metastore.DropSegments(ctx, catalog, segments)
			if phase == "cancel before records" {
				require.ErrorIs(t, err, context.Canceled)
			} else {
				require.ErrorIs(t, err, store.failure)
			}
			if phase == "record" {
				assertSegmentRecordExists(t, store, 12, false)
				assertSegmentRecordExists(t, store, 14, false)
				assertSegmentRecordExists(t, store, 16, true)
			} else {
				require.Zero(t, store.recordCalls)
				for _, seg := range segments {
					assertSegmentRecordExists(t, store, seg.ID, true)
				}
			}
			store.afterPrefixes = nil
			store.failPrefix, store.failRecord = 0, 0
			require.NoError(t, metastore.DropSegments(context.Background(), catalog, segments))
			for _, seg := range segments {
				assertSegmentRecordExists(t, store, seg.ID, false)
			}
			assertSegmentRecordExists(t, store, 123, true)
		})
	}
}

func TestCatalogDropSegmentsNoWritesForInvalidLimitOrCanceledContext(t *testing.T) {
	for _, limit := range []int{0, -1, 2} {
		catalog, store, segments, _ := newSegmentDeleteFixture(t, limit)
		ctx, cancel := context.WithCancel(context.Background())
		if limit > 0 {
			cancel()
		}
		require.Error(t, metastore.DropSegments(ctx, catalog, segments))
		cancel()
		require.Zero(t, store.prefixCalls)
		require.Zero(t, store.recordCalls)
		for _, seg := range segments {
			assertSegmentRecordExists(t, store, seg.ID, true)
		}
	}
	catalog, store, _, _ := newSegmentDeleteFixture(t, 2)
	require.NoError(t, metastore.DropSegment(context.Background(), catalog, nil))
	require.NoError(t, metastore.DropSegments(context.Background(), catalog, nil))
	require.NoError(t, metastore.DropSegments(context.Background(), catalog, []*datapb.SegmentInfo{nil}))
	require.Zero(t, store.prefixCalls)
	require.Zero(t, store.recordCalls)
}

func TestCatalogDropSegmentsSkipsBinlogSubtreeForCleanStorageV3(t *testing.T) {
	ctx := context.Background()
	newV3Segment := func(id int64) *datapb.SegmentInfo {
		return &datapb.SegmentInfo{
			CollectionID:   1,
			PartitionID:    2,
			ID:             id,
			StorageVersion: storagecommon.StorageV3,
			ManifestPath:   fmt.Sprintf(`{"base_path":"insert_log/1/2/%d","ver":1}`, id),
		}
	}

	t.Run("clean StorageV3 batch skips all binlog subtree scans", func(t *testing.T) {
		store := &segmentDeleteKV{data: memkv.NewMemoryKV(), limit: 64}
		catalog := &Catalog{MetaKv: store}
		segs := []*datapb.SegmentInfo{newV3Segment(12), newV3Segment(14), newV3Segment(16)}
		for _, seg := range segs {
			require.NoError(t, store.data.Save(ctx, testSegmentRecordKey(1, 2, seg.ID), "segment"))
		}
		require.NoError(t, store.data.Save(ctx, testSegmentRecordKey(1, 2, 123), "sibling"))

		require.NoError(t, metastore.DropSegments(ctx, catalog, segs))
		require.Zero(t, store.prefixCalls, "clean StorageV3 segments should skip Phase 1 binlog prefix scans")
		require.Equal(t, 1, store.recordCalls, "all clean StorageV3 main records should delete in one exact batch")
		for _, seg := range segs {
			assertSegmentRecordExists(t, store, seg.ID, false)
		}
		assertSegmentRecordExists(t, store, 123, true)
	})

	t.Run("clean StorageV3 DropSegment skips binlog subtree scan", func(t *testing.T) {
		store := &segmentDeleteKV{data: memkv.NewMemoryKV(), limit: 64}
		catalog := &Catalog{MetaKv: store}
		seg := newV3Segment(20)
		require.NoError(t, store.data.Save(ctx, testSegmentRecordKey(1, 2, seg.ID), "segment"))

		require.NoError(t, metastore.DropSegment(ctx, catalog, seg))
		require.Zero(t, store.prefixCalls)
		require.Equal(t, 1, store.recordCalls)
		assertSegmentRecordExists(t, store, seg.ID, false)
	})

	t.Run("StorageV3 with legacy binlogs or empty manifest still runs Phase 1", func(t *testing.T) {
		cases := []struct {
			name   string
			mutate func(*datapb.SegmentInfo)
		}{
			{name: "non-empty Binlogs", mutate: func(s *datapb.SegmentInfo) { s.Binlogs = []*datapb.FieldBinlog{{FieldID: 100}} }},
			{name: "non-empty Deltalogs", mutate: func(s *datapb.SegmentInfo) { s.Deltalogs = []*datapb.FieldBinlog{{FieldID: 100}} }},
			{name: "non-empty Statslogs", mutate: func(s *datapb.SegmentInfo) { s.Statslogs = []*datapb.FieldBinlog{{FieldID: 100}} }},
			{name: "non-empty Bm25Statslogs", mutate: func(s *datapb.SegmentInfo) { s.Bm25Statslogs = []*datapb.FieldBinlog{{FieldID: 100}} }},
			{name: "empty ManifestPath", mutate: func(s *datapb.SegmentInfo) { s.ManifestPath = "" }},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				store := &segmentDeleteKV{data: memkv.NewMemoryKV(), limit: 64}
				catalog := &Catalog{MetaKv: store}
				seg := newV3Segment(30)
				tc.mutate(seg)
				require.NoError(t, store.data.Save(ctx, testSegmentRecordKey(1, 2, seg.ID), "segment"))
				for _, namespace := range segmentBinlogRoots {
					require.NoError(t, store.data.Save(ctx, fmt.Sprintf("%s/1/2/%d/100", namespace, seg.ID), "log"))
				}

				require.NoError(t, metastore.DropSegments(ctx, catalog, []*datapb.SegmentInfo{seg}))
				require.Equal(t, 1, store.prefixCalls, "must still run Phase 1 subtree delete")
				require.Equal(t, 1, store.recordCalls)
				assertSegmentRecordExists(t, store, seg.ID, false)
				for _, namespace := range segmentBinlogRoots {
					exists, err := store.data.Has(ctx, fmt.Sprintf("%s/1/2/%d/100", namespace, seg.ID))
					require.NoError(t, err)
					require.False(t, exists)
				}
			})
		}
	})

	t.Run("mixed V2 and clean StorageV3 batch scans prefixes only for V2", func(t *testing.T) {
		store := &segmentDeleteKV{data: memkv.NewMemoryKV(), limit: 4}
		catalog := &Catalog{MetaKv: store}
		v2Seg := &datapb.SegmentInfo{CollectionID: 1, PartitionID: 2, ID: 40, StorageVersion: storagecommon.StorageV2}
		v3Seg := newV3Segment(41)
		for _, seg := range []*datapb.SegmentInfo{v2Seg, v3Seg} {
			require.NoError(t, store.data.Save(ctx, testSegmentRecordKey(1, 2, seg.ID), "segment"))
		}
		for _, namespace := range segmentBinlogRoots {
			require.NoError(t, store.data.Save(ctx, fmt.Sprintf("%s/1/2/%d/100", namespace, v2Seg.ID), "log"))
		}

		require.NoError(t, metastore.DropSegments(ctx, catalog, []*datapb.SegmentInfo{v2Seg, v3Seg}))
		require.Equal(t, 1, store.prefixCalls, "only the single V2 segment (4 prefixes == limit 4) should trigger Phase 1")
		require.Equal(t, 1, store.recordCalls)
		assertSegmentRecordExists(t, store, v2Seg.ID, false)
		assertSegmentRecordExists(t, store, v3Seg.ID, false)
		for _, namespace := range segmentBinlogRoots {
			exists, err := store.data.Has(ctx, fmt.Sprintf("%s/1/2/%d/100", namespace, v2Seg.ID))
			require.NoError(t, err)
			require.False(t, exists)
		}
	})
}
