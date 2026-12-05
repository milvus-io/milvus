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

package bulkimport

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func setSegmentMaxRows(t *testing.T, value string) {
	paramtable.Init()
	key := paramtable.Get().DataCoordCfg.SegmentMaxRows.Key
	paramtable.Get().Save(key, value)
	t.Cleanup(func() { paramtable.Get().Reset(key) })
}

func rowCapTestJob() *Job {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
	}}
	return &Job{ImportJob: &datapb.ImportJob{
		JobID: 1, CollectionID: 2, Schema: schema, Vchannels: []string{"v0"}, PartitionIDs: []int64{3},
		Files: []*internalpb.ImportFile{{Id: 1, Paths: []string{"a.parquet"}}},
	}}
}

// A fragment is never split by segment planning, so under the row cap the
// fragment target must stay below one segment's worth of rows.
func TestImportV3FragmentSizeRowCap(t *testing.T) {
	const mib = int64(1024 * 1024)
	paramtable.Init()
	job := rowCapTestJob()
	cfg := getImportV3Config()
	configured, err := importFragmentSizeBytes(cfg)
	require.NoError(t, err)

	// 2.4 M rows of 36 decoded bytes.
	const bytes, rows = int64(86_400_000), int64(2_400_000)

	setSegmentMaxRows(t, "0")
	got, err := importV3FragmentSize(job, cfg, bytes, rows)
	require.NoError(t, err)
	require.Equal(t, configured, got, "no cap: the configured fragment size")

	setSegmentMaxRows(t, "400000")
	got, err = importV3FragmentSize(job, cfg, bytes, rows)
	require.NoError(t, err)
	require.Equal(t, int64(400_000*36/2), got, "half the bytes of maxRows rows")

	// Wide rows: maxRows rows take more than the configured fragment, which is kept.
	got, err = importV3FragmentSize(job, cfg, 400_000*4096, 400_000)
	require.NoError(t, err)
	require.Equal(t, configured, got)

	// No decoded size (a backup job): nothing to estimate from.
	got, err = importV3FragmentSize(job, cfg, 0, 0)
	require.NoError(t, err)
	require.Equal(t, configured, got)

	// A tiny cap still yields a positive target.
	setSegmentMaxRows(t, "1")
	got, err = importV3FragmentSize(job, cfg, 10, 100)
	require.NoError(t, err)
	require.Equal(t, int64(1), got)

	setSegmentMaxRows(t, "400000")
	plan, err := reshardPlan(job, &datapb.ReshardTask{JobId: 1, TaskId: 10, CollectionId: 2, FileIds: []int64{1}}, cfg, bytes, rows)
	require.NoError(t, err)
	require.Equal(t, int64(400_000*36/2), plan.GetFragmentSize())
	require.Less(t, plan.GetFragmentSize(), 128*mib)
}

// With fragments of the row capped target, segment planning keeps every
// segment within maxRows; with the configured 128 MiB fragment one fragment
// alone exceeds it.
func TestImportV3RowCappedFragmentsPackWithinCap(t *testing.T) {
	setSegmentMaxRows(t, "400000")
	job := rowCapTestJob()
	cfg := getImportV3Config()
	const rowSize, total = int64(36), int64(2_400_000)
	segmentTarget := CapSegmentMaxSizeByRows(job, 1024*1024*1024, rowSize*total, total)

	fragments := func(fragmentBytes int64) []importV3PlanningFragment {
		perFragment := max(fragmentBytes/rowSize, 1)
		out := make([]importV3PlanningFragment, 0)
		for seq, left := int64(0), total; left > 0; seq++ {
			rows := min(perFragment, left)
			out = append(out, importV3PlanningFragment{
				sourceID: 1, partitionID: 3, seq: seq, path: fmt.Sprintf("f%d", seq), rows: rows, bytes: rows * rowSize,
			})
			left -= rows
		}
		return out
	}
	maxPlanRows := func(plans []importTaskV3Spec) int64 {
		var m int64
		for _, p := range plans {
			m = max(m, p.rows)
		}
		return m
	}

	fragmentSize, err := importV3FragmentSize(job, cfg, rowSize*total, total)
	require.NoError(t, err)
	plans := buildImportV3SegmentPlans(fragments(fragmentSize), []string{"v0"}, segmentTarget)
	require.LessOrEqual(t, maxPlanRows(plans), int64(400_000))
	require.Len(t, plans, 6)

	configured, err := importFragmentSizeBytes(cfg)
	require.NoError(t, err)
	plans = buildImportV3SegmentPlans(fragments(configured), []string{"v0"}, segmentTarget)
	require.Equal(t, total, maxPlanRows(plans), "one 128 MiB fragment holds the whole job")
}

func TestPreImportV3Totals(t *testing.T) {
	tasks := []ImportTask{
		newPreImportTaskV3(&datapb.PreImportTaskV3{FileStats: []*datapb.ImportV3FileStats{
			{FileId: 1, TotalRows: 100, TotalMemorySize: 3600},
			{FileId: 2, TotalRows: 50, TotalMemorySize: 1800},
		}}, nil),
		newPreImportTaskV3(&datapb.PreImportTaskV3{FileStats: []*datapb.ImportV3FileStats{
			// Sized by physical bytes only (backup path): not counted.
			{FileId: 3, TotalRows: 0, FileSize: 999},
			{FileId: 4, TotalRows: 70, TotalMemorySize: 0, FileSize: 999},
		}}, nil),
	}
	bytes, rows := preImportV3Totals(tasks)
	require.Equal(t, int64(5400), bytes)
	require.Equal(t, int64(150), rows)

	bytes, rows = preImportV3Totals(nil)
	require.Zero(t, bytes)
	require.Zero(t, rows)
}
