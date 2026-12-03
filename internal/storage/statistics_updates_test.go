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

package storage

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	snapshotio "github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
)

func TestUpdateStatisticsRestoreAndAccumulate(t *testing.T) {
	deltas := []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{EntriesNum: 7, TimestampFrom: 100, TimestampTo: 110}, {EntriesNum: 2, TimestampFrom: 120, TimestampTo: 130, UpdateKeys: 100}}}}
	stats := BuildStatsFromFieldBinlogs(nil, nil, nil, deltas)
	require.EqualValues(t, 7, stats.GetDeleteNumRows())
	require.EqualValues(t, 100, stats.GetUpdateNumRows())
	raw, err := proto.Marshal(stats)
	require.NoError(t, err)
	restored := &datapb.Statistics{}
	require.NoError(t, proto.Unmarshal(raw, restored))
	collector := NewStatisticsCollectorFromStats(restored, 0)
	require.True(t, proto.Equal(restored, collector.Publish()))
	collector.Digest(nil, deltas[0], 0, 0, 0, 0)
	total := collector.Publish()
	require.EqualValues(t, 14, total.GetDeleteNumRows())
	require.EqualValues(t, 200, total.GetUpdateNumRows())
	require.EqualValues(t, 4, total.GetDeltaBinlogCount())
	require.EqualValues(t, 100, total.GetDeltaTimestampFrom())
	require.EqualValues(t, 130, total.GetDeltaTimestampTo())
	AccumulateDeltaStatistics(restored, deltas)
	require.Equal(t, restored.GetUpdateNumRows(), total.GetUpdateNumRows())
	require.Equal(t, restored.GetDeleteNumRows(), total.GetDeleteNumRows())
}

func TestSnapshotUpdateKeysPreserveDeltaStatistics(t *testing.T) {
	segment := &datapb.SegmentDescription{
		SegmentId: 111, PartitionId: 222, SegmentLevel: datapb.SegmentLevel_L0,
		Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{
			{EntriesNum: 7, TimestampFrom: 100, TimestampTo: 110},
			{EntriesNum: 2, UpdateKeys: 1000, TimestampFrom: 120, TimestampTo: 130},
		}}},
	}
	data, err := snapshotio.MarshalSegmentManifest(segment)
	require.NoError(t, err)
	restored, err := snapshotio.ParseSegmentManifest(data, snapshotio.SnapshotFormatVersion)
	require.NoError(t, err)
	files := restored.GetDeltalogs()[0].GetBinlogs()
	require.EqualValues(t, 7, DeleteKeyCount(files[0]))
	require.Zero(t, DeleteKeyCount(files[1]))
	stats := BuildStatsFromFieldBinlogs(nil, nil, nil, restored.GetDeltalogs())
	require.EqualValues(t, 7, stats.GetDeleteNumRows())
	require.EqualValues(t, 1000, stats.GetUpdateNumRows())
	require.EqualValues(t, 100, stats.GetDeltaTimestampFrom())
	require.EqualValues(t, 130, stats.GetDeltaTimestampTo())
	collector := NewStatisticsCollectorFromStats(stats, 0)
	require.True(t, proto.Equal(stats, collector.Publish()))
}

func TestFlatUpdateKeysRoundTripAndDeleteCount(t *testing.T) {
	cases := []struct {
		name    string
		file    *datapb.Binlog
		deletes int64
	}{
		{"nil", nil, 0},
		{"legacy delete", &datapb.Binlog{EntriesNum: 7}, 7},
		{"update", &datapb.Binlog{EntriesNum: 1, UpdateKeys: 11}, 0},
		{"shared assignments", &datapb.Binlog{EntriesNum: 2, UpdateKeys: 100}, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.deletes, DeleteKeyCount(tc.file))
			raw, err := proto.Marshal(tc.file)
			require.NoError(t, err)
			restored := &datapb.Binlog{}
			require.NoError(t, proto.Unmarshal(raw, restored))
			require.Equal(t, tc.file.GetUpdateKeys(), restored.GetUpdateKeys())
			require.Equal(t, tc.deletes, DeleteKeyCount(restored))
		})
	}
}
