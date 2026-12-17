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

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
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

// A fragment is never split by segment planning, so under the row cap a
// fragment is limited to half the cap in rows; the byte target is lowered as
// well for a DataNode that cuts on bytes alone.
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
	require.Zero(t, importV3FragmentMaxRows(job), "no cap: no row limit")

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
	require.Equal(t, int64(200_000), plan.GetFragmentMaxRows(), "half the row cap")
	require.Less(t, plan.GetFragmentSize(), 128*mib)
}

// Segment planning closes a plan on the counted rows of its fragments, so a
// plan stays within maxRows whatever the row sizes are. A byte target derived
// from the job's average row size does not: a partition of rows narrower than
// the average packs more than maxRows rows into those bytes.
func TestImportV3SegmentPlansPackByRows(t *testing.T) {
	const maxRows = int64(400_000)
	// Partition 3 holds 2.4 M rows of 20 bytes, partition 4 holds 2.4 M rows
	// of 180 bytes: the job average is 100 bytes. Fragments hold 200,000 rows.
	var fragments []importV3PlanningFragment
	var totalBytes, totalRows int64
	for _, part := range []struct{ id, rowSize int64 }{{3, 20}, {4, 180}} {
		for seq := int64(0); seq < 12; seq++ {
			f := importV3PlanningFragment{
				sourceID: 1, partitionID: part.id, seq: seq, path: fmt.Sprintf("p%d-f%d", part.id, seq),
				rows: 200_000, bytes: 200_000 * part.rowSize,
			}
			fragments = append(fragments, f)
			totalBytes += f.bytes
			totalRows += f.rows
		}
	}
	rowsByPartition := func(plans []importTaskV3Spec) map[int64][]int64 {
		out := make(map[int64][]int64)
		for _, p := range plans {
			out[p.partitionID] = append(out[p.partitionID], p.rows)
		}
		return out
	}
	const segmentSize = int64(1024 * 1024 * 1024)

	plans := buildImportV3SegmentPlans(fragments, []string{"v0"}, segmentSize, maxRows)
	got := rowsByPartition(plans)
	full := []int64{400_000, 400_000, 400_000, 400_000, 400_000, 400_000}
	require.Equal(t, full, got[3])
	require.Equal(t, full, got[4])

	// The same fragments packed on bytes alone, with the byte target of
	// maxRows rows of the average size: the narrow partition exceeds the cap
	// five times over and the wide one fills segments to half of it.
	setSegmentMaxRows(t, "400000")
	estimated := CapSegmentMaxSizeByRows(rowCapTestJob(), segmentSize, totalBytes, totalRows)
	require.Equal(t, maxRows*100, estimated)
	got = rowsByPartition(buildImportV3SegmentPlans(fragments, []string{"v0"}, estimated, 0))
	require.Equal(t, []int64{2_000_000, 400_000}, got[3])
	require.Equal(t, int64(200_000), got[4][0])

	// A fragment above the cap is not split and is a plan of its own.
	big := []importV3PlanningFragment{
		{sourceID: 1, partitionID: 3, seq: 0, path: "a", rows: 100_000, bytes: 1},
		{sourceID: 1, partitionID: 3, seq: 1, path: "big", rows: 900_000, bytes: 1},
		{sourceID: 1, partitionID: 3, seq: 2, path: "c", rows: 100_000, bytes: 1},
	}
	plans = buildImportV3SegmentPlans(big, []string{"v0"}, segmentSize, maxRows)
	require.Equal(t, []int64{100_000, 900_000, 100_000}, rowsByPartition(plans)[3])

	// Without a cap only the bytes close a plan.
	plans = buildImportV3SegmentPlans(big, []string{"v0"}, segmentSize, 0)
	require.Len(t, plans, 1)
}

func TestImportSegmentMaxRows(t *testing.T) {
	job := rowCapTestJob()
	setSegmentMaxRows(t, "0")
	require.Zero(t, importSegmentMaxRows(job))
	require.Zero(t, importV3FragmentMaxRows(job))
	setSegmentMaxRows(t, "400000")
	require.Equal(t, int64(400_000), importSegmentMaxRows(job))
	require.Equal(t, int64(200_000), importV3FragmentMaxRows(job))
	setSegmentMaxRows(t, "1")
	require.Equal(t, int64(1), importV3FragmentMaxRows(job), "a tiny cap still yields a positive limit")

	l0 := rowCapTestJob()
	l0.Options = []*commonpb.KeyValuePair{{Key: "l0_import", Value: "true"}}
	setSegmentMaxRows(t, "400000")
	require.Zero(t, importSegmentMaxRows(l0), "an L0 import is not row capped")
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
