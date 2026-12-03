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
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

func TestL0GaugeRegistryAndRetirement(t *testing.T) {
	for _, cache := range []string{"true", "false"} {
		for _, mode := range []string{metrics.CollectionLevelMetricsModeFull, metrics.CollectionLevelMetricsModeAggregate} {
			t.Run(cache+"_"+mode, func(t *testing.T) {
				setQuotaTestParam(t, &Params.QuotaConfig.CollectionStatsCacheEnabled, cache)
				prev := metrics.CollectionLevelMetricsMode()
				metrics.SetCollectionLevelMetricsMode(mode)
				resetQuotaDisplayMetrics()
				t.Cleanup(func() {
					metrics.SetCollectionLevelMetricsMode(prev)
					resetQuotaDisplayMetrics()
					reportDeltalogMetrics(nil)
				})
				registry := prometheus.NewRegistry()
				metrics.RegisterDataCoord(registry)
				store := metacache.NewMetaStore(nil)
				m := &Meta{MetaStore: store, Segments: NewSegmentsInfo(store)}
				store.PutCollection(&CollectionInfo{ID: 1, DatabaseName: "db"})
				add := func(id, collID, entries, updates int64, level datapb.SegmentLevel, state commonpb.SegmentState, importing bool) {
					seg := NewSegmentInfo(&datapb.SegmentInfo{ID: id, CollectionID: collID, Level: level, State: state, IsImporting: importing, Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogID: id, EntriesNum: entries, UpdateKeys: updates}}}}})
					m.Segments.SetSegment(id, seg)
				}
				add(1, 1, 1, 11, datapb.SegmentLevel_L0, commonpb.SegmentState_Flushed, false)
				add(2, 1, 2, 400, datapb.SegmentLevel_L1, commonpb.SegmentState_Flushed, false)
				add(3, 1, 3, 500, datapb.SegmentLevel_L0, commonpb.SegmentState_Dropped, false)
				add(4, 1, 4, 600, datapb.SegmentLevel_L0, commonpb.SegmentState_Flushed, true)
				add(5, 999, 5, 700, datapb.SegmentLevel_L0, commonpb.SegmentState_Flushed, false)
				const name = "milvus_datacoord_l0_update_entries_num"
				label := "1"
				if mode == metrics.CollectionLevelMetricsModeAggregate {
					label = metrics.AllLabel
				}
				publish := func() {
					if cache == "true" {
						snapshot := m.ReadQuotaSnapshot(false)
						m.Segments.AcknowledgeQuotaSnapshot(snapshot)
					} else {
						m.GetQuotaInfo()
					}
				}
				check := func(value string, deletes float64) {
					t.Helper()
					want := "# HELP " + name + " Number of UPDATE primary key operations in Level zero segments\n# TYPE " + name + " gauge\n" + name + "{collection_id=\"" + label + "\",db_name=\"db\"} " + value + "\n"
					require.NoError(t, testutil.GatherAndCompare(registry, strings.NewReader(want), name))
					require.Equal(t, deletes, testutil.ToFloat64(metrics.DataCoordL0DeleteEntriesNum.WithLabelValues("db", label)))
				}
				publish()
				check("11", 0)
				add(6, 1, 1, 11, datapb.SegmentLevel_L0, commonpb.SegmentState_Flushed, false)
				add(7, 1, 3, 0, datapb.SegmentLevel_L0, commonpb.SegmentState_Flushed, false)
				publish()
				check("22", 3)
				publish()
				check("22", 3)
				m.Segments.DropSegment(1)
				publish()
				check("11", 3)
				m.Segments.DropSegment(6)
				publish()
				require.Zero(t, testutil.CollectAndCount(metrics.DataCoordL0UpdateEntriesNum))
				require.Equal(t, float64(3), testutil.ToFloat64(metrics.DataCoordL0DeleteEntriesNum.WithLabelValues("db", label)))
				if cache == "true" {
					for key := range m.quotaDisplay.series {
						require.NotEqualValues(t, 5, key.family)
					}
				}
				m.Segments.DropSegment(7)
				publish()
				require.Zero(t, testutil.CollectAndCount(metrics.DataCoordL0UpdateEntriesNum))
				require.Zero(t, testutil.CollectAndCount(metrics.DataCoordL0DeleteEntriesNum))
				add(8, 1, 2, 20, datapb.SegmentLevel_L0, commonpb.SegmentState_Flushed, false)
				publish()
				check("20", 0)
				metrics.CleanupDataCoordWithCollectionID(1)
				if mode == metrics.CollectionLevelMetricsModeFull {
					require.Zero(t, testutil.CollectAndCount(metrics.DataCoordL0UpdateEntriesNum))
				} else {
					check("20", 0)
				}
				store.RemoveCollection(1)
				publish()
				require.Zero(t, testutil.CollectAndCount(metrics.DataCoordL0UpdateEntriesNum))
			})
		}
	}
}
