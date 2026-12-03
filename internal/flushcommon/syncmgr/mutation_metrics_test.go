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

package syncmgr

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/flushcommon/metacache"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestSyncTaskMutationMetrics(t *testing.T) {
	paramtable.Init()
	source := t.Name()
	t.Cleanup(func() {
		metrics.DataNodeWriteDataCount.DeletePartialMatch(prometheus.Labels{"data_source": source})
	})
	cache := metacache.NewMockMetaCache(t)
	seg := metacache.NewSegmentInfo(&datapb.SegmentInfo{ID: 99, CollectionID: 177, StorageVersion: storage.StorageV2}, nil, nil, metacache.NewEmptySegmentStats())
	cache.EXPECT().GetSegmentByID(int64(99)).Return(seg, true)
	cache.EXPECT().UpdateSegments(mock.Anything, mock.Anything).Return()
	var deltas *datapb.FieldBinlog
	patch := mockey.Mock((*BulkPackWriterV2).Write).To(func(_ *BulkPackWriterV2, _ context.Context, _ *SyncPack) (map[int64]*datapb.FieldBinlog, *datapb.FieldBinlog, map[int64]*datapb.FieldBinlog, map[int64]*datapb.FieldBinlog, string, int64, *datapb.Statistics, error) {
		return nil, deltas, nil, nil, "", 0, nil, nil
	}).Build()
	defer patch.UnPatch()
	r := prometheus.NewRegistry()
	r.MustRegister(metrics.DataNodeWriteDataCount)
	check := func(want map[string]float64) {
		t.Helper()
		list, err := r.Gather()
		require.NoError(t, err)
		got := map[string]float64{}
		for _, family := range list {
			for _, m := range family.Metric {
				labels := map[string]string{}
				for _, pair := range m.Label {
					labels[pair.GetName()] = pair.GetValue()
				}
				if labels["data_source"] == source {
					got[labels["data_type"]] = m.GetCounter().GetValue()
				}
			}
		}
		require.Equal(t, want, got)
	}
	run := func(inserts int64, d *datapb.Binlog) {
		t.Helper()
		deltas = nil
		if d != nil {
			deltas = &datapb.FieldBinlog{Binlogs: []*datapb.Binlog{d}}
		}
		task := NewSyncTask().WithSyncPack(&SyncPack{collectionID: 177, segmentID: 99, batchRows: inserts, dataSource: source}).WithMetaCache(cache)
		require.NoError(t, task.Run(t.Context()))
	}
	run(2, nil)
	check(map[string]float64{metrics.InsertLabel: 2, metrics.DeleteLabel: 0})
	run(0, &datapb.Binlog{EntriesNum: 5})
	check(map[string]float64{metrics.InsertLabel: 2, metrics.DeleteLabel: 5})
	run(0, &datapb.Binlog{EntriesNum: 2, UpdateKeys: 7})
	check(map[string]float64{metrics.InsertLabel: 2, metrics.DeleteLabel: 5, metrics.UpdateLabel: 7})
	run(0, &datapb.Binlog{EntriesNum: 1})
	check(map[string]float64{metrics.InsertLabel: 2, metrics.DeleteLabel: 6, metrics.UpdateLabel: 7})
}
