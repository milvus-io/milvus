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

package taskresource

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestTextFallbackFieldSize(t *testing.T) {
	paramtable.Init()
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "body", DataType: schemapb.DataType_Text},
	}}
	for _, tc := range []struct {
		name     string
		rows     int64
		recorded int64
		want     int64
	}{
		{name: "encoded references", rows: 100_000, recorded: 8 << 20, want: 6_553_600_000},
		{name: "missing recorded size", rows: 100_000, want: 6_553_600_000},
		{name: "larger recorded input", rows: 100_000, recorded: 10 << 30, want: 10 << 30},
		{name: "empty input", want: 0},
		{name: "saturated row estimate", rows: math.MaxInt64, want: math.MaxInt64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			segment := &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
				ID: 1, StorageVersion: storage.StorageV3, NumOfRows: tc.rows,
				ManifestPath: "unread/manifest/1",
				Stats: &datapb.Statistics{
					InsertBinlogSize: tc.recorded,
					LoadResource: &datapb.LoadResourceStatistics{ColumnGroups: []*datapb.ColumnGroupStatistics{
						{GroupId: 0, FieldIds: []int64{100}, MemorySize: tc.recorded},
					}},
				},
			}}
			assert.Equal(t, tc.want, EstimateFieldSize(segment, schema, 100))
		})
	}
}

func TestTextFallbackStatsBypassesEncodedGroupCap(t *testing.T) {
	paramtable.Init()
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{
			FieldID: 100, Name: "body", DataType: schemapb.DataType_Text,
			TypeParams: []*commonpb.KeyValuePair{{Key: "enable_match", Value: "true"}},
		},
		{
			FieldID: 101, Name: "title", DataType: schemapb.DataType_VarChar,
			TypeParams: []*commonpb.KeyValuePair{{Key: "enable_match", Value: "true"}, {Key: "max_length", Value: "64"}},
		},
	}}
	segment := &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
		ID: 1, StorageVersion: storage.StorageV3, NumOfRows: 100_000,
		ManifestPath: "unread/manifest/1",
		Stats: &datapb.Statistics{
			InsertBinlogSize: 8 << 20,
			LoadResource: &datapb.LoadResourceStatistics{ColumnGroups: []*datapb.ColumnGroupStatistics{
				{GroupId: 0, FieldIds: []int64{100, 101}, MemorySize: 8 << 20},
			}},
		},
	}}
	// TEXT contributes 6,553,600,000 bytes; VARCHAR contributes its 6,800,000-byte
	// schema bound. The 8 MiB encoded group must not cap the TEXT bodies.
	input, readBasis := StatsInputSizes(segment, schema, indexpb.StatsSubJob_TextIndexJob)
	assert.EqualValues(t, 6_560_400_000, input)
	assert.EqualValues(t, 8<<20, readBasis)
	// A retained binlog view of the same group must not charge either field twice.
	segment.Binlogs = []*datapb.FieldBinlog{{
		FieldID: 0, ChildFields: []int64{100, 101},
		Binlogs: []*datapb.Binlog{{MemorySize: 8 << 20}},
	}}
	input, readBasis = StatsInputSizes(segment, schema, indexpb.StatsSubJob_TextIndexJob)
	assert.EqualValues(t, 6_560_400_000, input)
	assert.EqualValues(t, 8<<20, readBasis)
	// With no group metadata, the non-TEXT field retains its segment cap.
	segment.Binlogs = nil
	segment.Stats.LoadResource = nil
	segment.Stats.InsertBinlogSize = 1_000
	input, readBasis = StatsInputSizes(segment, schema, indexpb.StatsSubJob_TextIndexJob)
	assert.EqualValues(t, 6_553_601_000, input)
	assert.EqualValues(t, 2_000, readBasis)
	input, readBasis = StatsInputSizes(segment, schema, indexpb.StatsSubJob_Sort)
	assert.EqualValues(t, 1_000, input)
	assert.EqualValues(t, 1_000, readBasis)
}

func TestTextFallbackMemorySaturates(t *testing.T) {
	paramtable.Init()
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{
			FieldID: 100, DataType: schemapb.DataType_Text,
			TypeParams: []*commonpb.KeyValuePair{{Key: "enable_match", Value: "true"}},
		},
		{
			FieldID: 101, DataType: schemapb.DataType_Text,
			TypeParams: []*commonpb.KeyValuePair{{Key: "enable_match", Value: "true"}},
		},
	}}
	segment := &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{StorageVersion: storage.StorageV3, NumOfRows: math.MaxInt64}}
	input, readBasis := StatsInputSizes(segment, schema, indexpb.StatsSubJob_TextIndexJob)
	assert.EqualValues(t, math.MaxInt64, input)
	assert.EqualValues(t, 0, readBasis)
	assert.EqualValues(t, math.MaxInt64, Index(math.MaxInt64, false).Memory)
	assert.EqualValues(t, math.MaxInt64, Stats(math.MaxInt64).Memory)
}
