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

package meta

import (
	"context"
	"math"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

func TestL0UpdateCounts(t *testing.T) {
	cases := []struct {
		name           string
		files          []*datapb.Binlog
		deletes, total int64
	}{
		{"legacy", []*datapb.Binlog{{EntriesNum: 7}}, 7, 7},

		{"typed update", []*datapb.Binlog{{EntriesNum: 1, UpdateKeys: 11}}, 0, 11},
		{"mixed", []*datapb.Binlog{{EntriesNum: 7}, {EntriesNum: 2, UpdateKeys: 11}}, 7, 18},
		{"legacy and repeated updates", []*datapb.Binlog{{EntriesNum: 7}, {EntriesNum: 1, UpdateKeys: 11}, {EntriesNum: 1, UpdateKeys: 11}}, 7, 29},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			seg := &datapb.SegmentInfo{Level: datapb.SegmentLevel_L0, Deltalogs: []*datapb.FieldBinlog{{Binlogs: c.files}}}
			for _, persisted := range []bool{false, true} {
				info := proto.Clone(seg).(*datapb.SegmentInfo)
				if persisted {
					info.Stats = storage.BuildStatsFromFieldBinlogs(info.GetBinlogs(), info.GetStatslogs(), info.GetBm25Statslogs(), info.GetDeltalogs())
				}
				s := NewSegmentInfo(info)
				require.Equal(t, c.deletes, s.EnsureStats().GetDeleteNumRows())
				require.Equal(t, c.total, s.GetL0DeltaCount())
			}
		})
	}
}

func TestL0UpdatesQuotaMetrics(t *testing.T) {
	for _, cache := range []string{"false", "true"} {
		t.Run("cache="+cache, func(t *testing.T) {
			setQuotaTestParam(t, &Params.QuotaConfig.CollectionStatsCacheEnabled, cache)
			checkL0UpdateQuota(t)
		})
	}
}

func checkL0UpdateQuota(t *testing.T) {
	previous := metrics.CollectionLevelMetricsMode()
	t.Cleanup(func() {
		metrics.SetCollectionLevelMetricsMode(previous)
		resetQuotaDisplayMetrics()
		reportDeltalogMetrics(nil)
		metrics.DataCoordL0DeltalogFileNum.Reset()
	})
	store := metacache.NewMetaStore(nil)
	m := &Meta{MetaStore: store, Segments: NewSegmentsInfo(store)}
	store.PutCollection(&CollectionInfo{ID: 1, DatabaseName: "quota-db"})
	store.PutCollection(&CollectionInfo{ID: 2, DatabaseName: "quota-db"})
	for _, c := range []struct {
		id, coll, del, upd int64
		level              datapb.SegmentLevel
		state              commonpb.SegmentState
		importing          bool
	}{
		{1, 1, 7, 11, datapb.SegmentLevel_L0, commonpb.SegmentState_Flushed, false},
		{2, 2, 0, 22, datapb.SegmentLevel_L0, commonpb.SegmentState_Flushed, false},
		{3, 1, 100, 200, datapb.SegmentLevel_L1, commonpb.SegmentState_Flushed, false},
		{4, 1, 100, 200, datapb.SegmentLevel_L0, commonpb.SegmentState_Dropped, false},
		{5, 1, 100, 200, datapb.SegmentLevel_L0, commonpb.SegmentState_Flushed, true},
		{6, 999, 0, 33, datapb.SegmentLevel_L0, commonpb.SegmentState_Flushed, false},
	} {
		s := NewSegmentInfo(&datapb.SegmentInfo{ID: c.id, CollectionID: c.coll, Level: c.level, State: c.state, IsImporting: c.importing, Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{EntriesNum: c.del}, {EntriesNum: 1, UpdateKeys: c.upd}}}}})
		m.Segments.SetSegment(c.id, s)
	}
	for _, mode := range []string{metrics.CollectionLevelMetricsModeFull, metrics.CollectionLevelMetricsModeAggregate, metrics.CollectionLevelMetricsModeFull} {
		metrics.SetCollectionLevelMetricsMode(mode)
		require.Equal(t, map[int64]int64{1: 18, 2: 22, 999: 33}, m.GetQuotaInfo().CollectionL0RowCount)
		if mode == metrics.CollectionLevelMetricsModeAggregate {
			require.Equal(t, float64(7), testutil.ToFloat64(metrics.DataCoordL0DeleteEntriesNum.WithLabelValues("quota-db", metrics.AllLabel)))
		} else {
			require.Equal(t, float64(7), testutil.ToFloat64(metrics.DataCoordL0DeleteEntriesNum.WithLabelValues("quota-db", "1")))
			require.Zero(t, testutil.ToFloat64(metrics.DataCoordL0DeleteEntriesNum.WithLabelValues("quota-db", "2")))
		}
	}
	// Both files are representable on their own. Their combined count must not wrap.
	overflow := NewSegmentInfo(&datapb.SegmentInfo{
		ID: 7, CollectionID: 1, Level: datapb.SegmentLevel_L0, State: commonpb.SegmentState_Flushed,
		Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{EntriesNum: 1, UpdateKeys: math.MaxInt64}}}},
	})
	m.Segments.SetSegment(7, overflow)
	require.EqualValues(t, math.MaxInt64, m.GetQuotaInfo().CollectionL0RowCount[1], "L0 quota overflow")
	require.Equal(t, float64(7), testutil.ToFloat64(metrics.DataCoordL0DeleteEntriesNum.WithLabelValues("quota-db", "1")))
	require.Equal(t, float64(math.MaxInt64), testutil.ToFloat64(metrics.DataCoordL0UpdateEntriesNum.WithLabelValues("quota-db", "1")))
	m.Segments.DropSegment(7)
	require.EqualValues(t, 18, m.GetQuotaInfo().CollectionL0RowCount[1])
	m.Segments.DropSegment(2)
	require.NotContains(t, m.GetQuotaInfo().CollectionL0RowCount, int64(2))
}

func TestL0UpdatesPersistAndRetry(t *testing.T) {
	ctx := context.Background()
	m, err := NewMemoryMeta(t)
	require.NoError(t, err)
	s := NewSegmentInfo(&datapb.SegmentInfo{ID: 91, CollectionID: 1, PartitionID: 10, Level: datapb.SegmentLevel_L0, State: commonpb.SegmentState_Flushed, StorageVersion: storage.StorageV2, Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogID: 100, EntriesNum: 7}}}}})
	require.NoError(t, m.AddSegment(ctx, s))
	logs := []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogID: 100, EntriesNum: 7}, {LogID: 101, EntriesNum: 1, UpdateKeys: 20}}}}
	for range 2 {
		require.NoError(t, m.UpdateSegmentsInfo(ctx, UpdateBinlogsFromSaveBinlogPathsOperator(91, nil, nil, logs, nil), UpdateSegmentStats(91, nil)))
		require.Equal(t, int64(27), m.GetSegment(ctx, 91).GetL0DeltaCount())
	}
	restored, err := metastore.ListSegments(ctx, m.Catalog, 1, "")
	require.NoError(t, err)
	require.Len(t, restored, 1)
	loaded := NewSegmentInfo(restored[0])
	require.Equal(t, int64(27), loaded.GetL0DeltaCount())
	require.Equal(t, int64(7), loaded.EnsureStats().GetDeleteNumRows())
	m.Segments.SetSegment(91, loaded)
	require.NoError(t, m.UpdateSegmentsInfo(ctx, UpdateBinlogsFromSaveBinlogPathsOperator(91, nil, nil, logs, nil), UpdateSegmentStats(91, nil)))
	require.Equal(t, int64(27), m.GetQuotaInfo().CollectionL0RowCount[1])
}
