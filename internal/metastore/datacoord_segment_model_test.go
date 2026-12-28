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

package metastore

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

func TestMarshalSegmentRecord(t *testing.T) {
	logs := []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 1, EntriesNum: 5}}}}
	segment := &datapb.SegmentInfo{
		ID: 10, NumOfRows: 20, StorageVersion: 2,
		Binlogs: logs, Deltalogs: logs, Statslogs: logs, Bm25Statslogs: logs,
		IndexSummaries: []*datapb.SegmentIndexSummary{{IndexId: 10, NumRows: proto.Int64(0)}},
		TextStatsLogs: map[int64]*datapb.TextIndexStats{
			100: {Files: []string{"files/text_log/index.bin"}},
		},
		JsonKeyStats: map[int64]*datapb.JsonKeyStats{
			101: {Files: []string{"files/insert_log/2/1/10/_stats/json_stats.101/shredding_data/data.parquet"}},
		},
	}
	segment.ProtoReflect().SetUnknown([]byte{0xa0, 0x06, 0x01})
	original := proto.CloneOf(segment)
	want := proto.CloneOf(segment)
	want.Binlogs, want.Deltalogs, want.Statslogs, want.Bm25Statslogs = nil, nil, nil, nil
	want.NumOfRows = 5
	want.TextStatsLogs[100].Files = []string{"index.bin"}
	want.JsonKeyStats[101].Files = []string{"shredding_data/data.parquet"}

	value, err := SegmentType.Marshal(segment)
	require.NoError(t, err)
	got := &datapb.SegmentInfo{}
	require.NoError(t, proto.Unmarshal(value, got))
	require.True(t, proto.Equal(want, got), "unexpected record: %v", got)
	require.True(t, proto.Equal(original, segment), "marshaling changed the input segment")
}

func TestMarshalSegmentRecordPreservesPositionsAndIndexSummaries(t *testing.T) {
	// Without text or JSON paths the encoder can share the caller's nested
	// messages. Compare protobuf contents independently of runtime caches.
	for _, withLogs := range []bool{false, true} {
		t.Run(fmt.Sprintf("withLogs=%t", withLogs), func(t *testing.T) {
			segment := &datapb.SegmentInfo{
				ID: 10, NumOfRows: 20, StorageVersion: 3, ManifestPath: "files/insert_log/2/1/10",
				StartPosition:  &msgpb.MsgPosition{MsgID: []byte{1, 2, 3}},
				DmlPosition:    &msgpb.MsgPosition{MsgID: []byte{4, 5, 6}, Timestamp: 100},
				IndexSummaries: []*datapb.SegmentIndexSummary{{IndexId: 10, NumRows: proto.Int64(0)}},
			}
			want := proto.CloneOf(segment)
			if withLogs {
				segment.Binlogs = []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 1, EntriesNum: 5}}}}
			}
			original := proto.CloneOf(segment)
			data, err := SegmentType.Marshal(segment)
			require.NoError(t, err)
			got := &datapb.SegmentInfo{}
			require.NoError(t, proto.Unmarshal(data, got))
			require.True(t, proto.Equal(want, got), "unexpected record: %v", got)
			require.True(t, proto.Equal(original, segment), "marshaling changed the input segment")
		})
	}
}

func BenchmarkMarshalSegmentRecord(b *testing.B) {
	for _, groups := range []int{0, 1, 32} {
		b.Run(fmt.Sprintf("binlogs=%d", groups*128), func(b *testing.B) {
			segment := &datapb.SegmentInfo{
				ID: 101, CollectionID: 102, PartitionID: 103, NumOfRows: 128,
				StorageVersion: 3, ManifestPath: "files/insert_log/102/103/101",
			}
			for i := range groups {
				field := &datapb.FieldBinlog{FieldID: int64(i), ChildFields: []int64{int64(i)}}
				for j := range 128 {
					field.Binlogs = append(field.Binlogs, &datapb.Binlog{
						LogID: int64(i*128 + j + 1), EntriesNum: 1, LogSize: 8192, MemorySize: 16384,
						TimestampFrom: 1, TimestampTo: 2, FieldNullCounts: map[int64]int64{int64(i): 0},
					})
				}
				segment.Binlogs = append(segment.Binlogs, field)
			}
			b.ReportAllocs()
			for b.Loop() {
				if _, err := SegmentType.Marshal(segment); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
