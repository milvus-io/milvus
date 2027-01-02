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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestSchemaDropRejectsInvalidResult(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100}, {FieldID: 101}, {FieldID: 102}}}
	groups := []packed.ColumnGroupEntry{{Columns: []string{"100"}}, {Columns: []string{"101", "102", "103"}}}
	for _, tc := range []struct {
		name   string
		drop   int64
		output string
		rows   int64
	}{
		{"live", 100, "", 0},
		{"system", 1, "", 0},
		{"missing", 104, "", 0},
		{"unaffected", 103, "100", 3},
		{"partial", 103, "101", 3},
		{"wrong row count", 103, "101", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			delta := &datapb.SegmentManifestDelta{DroppedFieldIds: []int64{tc.drop}}
			result := &datapb.CompactionSegment{NumOfRows: 3, ManifestDelta: delta}
			if tc.output != "" {
				delta.ColumnGroups = []*datapb.ManifestColumnGroup{{Columns: []string{tc.output}, Files: []*datapb.ManifestColumnGroupFile{{EndIndex: tc.rows}}}}
				result.Stats = &datapb.Statistics{InsertBinlogCount: 1, LoadResource: &datapb.LoadResourceStatistics{ColumnGroups: []*datapb.ColumnGroupStatistics{{FieldIds: []int64{101}}}}}
			}
			_, err := planSchemaDrop(groups, schema, result)
			require.ErrorIs(t, err, merr.ErrIllegalCompactionPlan)
		})
	}
}

func TestSchemaDropLegacyAccounting(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100}, {FieldID: 101}, {FieldID: 103}}}
	groups := []packed.ColumnGroupEntry{{Columns: []string{"100", "102"}}, {Columns: []string{"103"}}}
	result := &datapb.CompactionSegment{NumOfRows: 3, ManifestDelta: &datapb.SegmentManifestDelta{
		DroppedFieldIds: []int64{102},
		ColumnGroups: []*datapb.ManifestColumnGroup{
			{Columns: []string{"100"}, Files: []*datapb.ManifestColumnGroupFile{{EndIndex: 3}}},
			{Columns: []string{"101"}, Files: []*datapb.ManifestColumnGroupFile{{EndIndex: 3}}},
		},
	}, Stats: &datapb.Statistics{
		InsertBinlogSize: 40, InsertBinlogCount: 2,
		LoadResource: &datapb.LoadResourceStatistics{ColumnGroups: []*datapb.ColumnGroupStatistics{
			{GroupId: 100, FieldIds: []int64{100}, MemorySize: 30},
			{GroupId: 101, FieldIds: []int64{101}, MemorySize: 10},
		}},
	}}
	change, err := planSchemaDrop(groups, schema, result)
	require.NoError(t, err)
	for _, tc := range []struct {
		name    string
		binlogs []*datapb.FieldBinlog
	}{
		{name: "after restart"},
		{name: "after additive bump", binlogs: []*datapb.FieldBinlog{
			{FieldID: 103, ChildFields: []int64{103}, Binlogs: []*datapb.Binlog{{MemorySize: 5, EntriesNum: 3}}},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			segment := NewSegmentInfo(&datapb.SegmentInfo{
				ID: 1, StorageVersion: storage.StorageV3, NumOfRows: 3,
				Binlogs: tc.binlogs, Stats: &datapb.Statistics{InsertBinlogSize: 55},
			})
			require.NoError(t, change.projectStats(t.Context(), segment, result))
			// Keep the old aggregate (including 103) and add only the new field 101.
			require.EqualValues(t, 65, segment.GetStats().GetInsertBinlogSize())
			require.Nil(t, segment.GetStats().GetLoadResource())
		})
	}
}
