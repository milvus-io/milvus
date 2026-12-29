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
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// segmentWriteFailingCatalog fails the writes of segment records on demand.
type segmentWriteFailingCatalog struct {
	metastore.GenericCatalog
	fail bool
}

func (c *segmentWriteFailingCatalog) Update(ctx context.Context, actions ...metastore.UpdateAction) error {
	if c.fail && metastore.Writes(actions, metastore.SegmentType) {
		return context.DeadlineExceeded
	}
	return c.GenericCatalog.Update(ctx, actions...)
}

func TestCheckImportingJobDropsUnusedSegments(t *testing.T) {
	const (
		written = int64(10)
		unused  = int64(11)
		other   = int64(12)
	)
	segment := func(id int64, state commonpb.SegmentState, rows int64, level datapb.SegmentLevel) *meta.SegmentInfo {
		return &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: id, CollectionID: 100, PartitionID: 1, InsertChannel: "ch1",
			State: state, NumOfRows: rows, Level: level, IsImporting: true,
		}}
	}
	addTask := func(t *testing.T, imports ImportMeta, id int64, state datapb.ImportTaskStateV2, source datapb.ImportTaskSourceV2, segments ...int64) {
		task := &Task{}
		task.Task.Store(&datapb.ImportTaskV2{
			JobID: 1, TaskID: id, CollectionID: 100, Source: source, State: state, SegmentIDs: segments,
		})
		require.NoError(t, imports.AddTask(t.Context(), task))
	}
	setup := func(t *testing.T, option string) (*Job, *meta.Meta, ImportMeta, func()) {
		job, mt, _, imports := newImportMeteringJob(t, internalpb.ImportVersion_ImportVersionV2, option)
		return job, mt, imports, func() {
			(&Checker{Ctx: t.Context(), Meta: mt, ImportMeta: imports}).CheckImportingJob(job)
		}
	}
	state := func(t *testing.T, mt *meta.Meta, id int64) commonpb.SegmentState {
		return mt.GetSegment(t.Context(), id).GetState()
	}
	jobState := func(t *testing.T, imports ImportMeta) internalpb.ImportJobState {
		return imports.GetJob(t.Context(), 1).GetState()
	}

	t.Run("a reserved segment without data is dropped before sorting", func(t *testing.T) {
		job, mt, imports, tick := setup(t, "")
		mt.Segments.SetSegment(written, segment(written, commonpb.SegmentState_Flushed, 5, datapb.SegmentLevel_L1))
		mt.Segments.SetSegment(unused, segment(unused, commonpb.SegmentState_Importing, 0, datapb.SegmentLevel_L1))
		// Segment 13 has no record at all, like one whose allocation never landed.
		addTask(t, imports, 1, datapb.ImportTaskStateV2_Completed, datapb.ImportTaskSourceV2_Request, written, unused, 13)

		tick()
		require.Equal(t, internalpb.ImportJobState_Sorting, jobState(t, imports))
		require.Equal(t, commonpb.SegmentState_Flushed, state(t, mt, written))
		require.Equal(t, commonpb.SegmentState_Dropped, state(t, mt, unused))
		droppedAt := mt.GetSegment(t.Context(), unused).GetDroppedAt()
		require.NotZero(t, droppedAt)
		// The later stages only see the written segment.
		require.Nil(t, mt.GetHealthySegment(t.Context(), unused))
		require.Len(t, completedImportSegments(mt, imports.GetTaskByJob(t.Context(), job.GetJobID())), 1)

		// Running the step again changes nothing.
		tick()
		require.Equal(t, commonpb.SegmentState_Dropped, state(t, mt, unused))
		require.Equal(t, droppedAt, mt.GetSegment(t.Context(), unused).GetDroppedAt())
		require.Equal(t, commonpb.SegmentState_Flushed, state(t, mt, written))
	})

	t.Run("nothing is dropped while a task is still running", func(t *testing.T) {
		_, mt, imports, tick := setup(t, "")
		mt.Segments.SetSegment(written, segment(written, commonpb.SegmentState_Flushed, 5, datapb.SegmentLevel_L1))
		mt.Segments.SetSegment(unused, segment(unused, commonpb.SegmentState_Importing, 0, datapb.SegmentLevel_L1))
		mt.Segments.SetSegment(other, segment(other, commonpb.SegmentState_Importing, 0, datapb.SegmentLevel_L1))
		addTask(t, imports, 1, datapb.ImportTaskStateV2_Completed, datapb.ImportTaskSourceV2_Request, written, unused)
		addTask(t, imports, 2, datapb.ImportTaskStateV2_InProgress, datapb.ImportTaskSourceV2_Request, other)

		tick()
		require.Equal(t, internalpb.ImportJobState_Importing, jobState(t, imports))
		require.Equal(t, commonpb.SegmentState_Importing, state(t, mt, unused))
		require.Equal(t, commonpb.SegmentState_Importing, state(t, mt, other))
	})

	t.Run("segments of tasks outside the completion check are left alone", func(t *testing.T) {
		_, mt, imports, tick := setup(t, "")
		mt.Segments.SetSegment(written, segment(written, commonpb.SegmentState_Flushed, 5, datapb.SegmentLevel_L1))
		mt.Segments.SetSegment(unused, segment(unused, commonpb.SegmentState_Importing, 0, datapb.SegmentLevel_L1))
		mt.Segments.SetSegment(other, segment(other, commonpb.SegmentState_Importing, 0, datapb.SegmentLevel_L1))
		addTask(t, imports, 1, datapb.ImportTaskStateV2_Completed, datapb.ImportTaskSourceV2_Request, written, unused)
		// CheckImportingJob does not wait for this task, so it may still write.
		addTask(t, imports, 2, datapb.ImportTaskStateV2_InProgress, datapb.ImportTaskSourceV2_L0Compaction, other)

		tick()
		require.Equal(t, internalpb.ImportJobState_Sorting, jobState(t, imports))
		require.Equal(t, commonpb.SegmentState_Dropped, state(t, mt, unused))
		require.Equal(t, commonpb.SegmentState_Importing, state(t, mt, other))
	})

	t.Run("an accepted L0 segment without rows is kept", func(t *testing.T) {
		_, mt, imports, tick := setup(t, importutilv2.L0Import)
		// An L0 import segment carries deletes; its row count stays zero.
		mt.Segments.SetSegment(written, segment(written, commonpb.SegmentState_Flushed, 0, datapb.SegmentLevel_L0))
		mt.Segments.SetSegment(unused, segment(unused, commonpb.SegmentState_Importing, 0, datapb.SegmentLevel_L0))
		addTask(t, imports, 1, datapb.ImportTaskStateV2_Completed, datapb.ImportTaskSourceV2_Request, written, unused)

		tick()
		require.Equal(t, internalpb.ImportJobState_Sorting, jobState(t, imports))
		require.Equal(t, commonpb.SegmentState_Flushed, state(t, mt, written))
		require.Equal(t, commonpb.SegmentState_Dropped, state(t, mt, unused))
	})

	t.Run("a segment that reported rows but was not accepted fails the job", func(t *testing.T) {
		_, mt, imports, tick := setup(t, "")
		mt.Segments.SetSegment(written, segment(written, commonpb.SegmentState_Flushed, 5, datapb.SegmentLevel_L1))
		mt.Segments.SetSegment(unused, segment(unused, commonpb.SegmentState_Importing, 0, datapb.SegmentLevel_L1))
		mt.Segments.SetSegment(other, segment(other, commonpb.SegmentState_Importing, 3, datapb.SegmentLevel_L1))
		addTask(t, imports, 1, datapb.ImportTaskStateV2_Completed, datapb.ImportTaskSourceV2_Request, written, unused, other)

		// A server-side inconsistency, not a problem with the imported data.
		_, err := unusedImportSegments(t.Context(), mt, imports.GetTaskByJob(t.Context(), 1))
		require.ErrorIs(t, err, merr.ErrImportSysFailed)
		require.NotErrorIs(t, err, merr.ErrImportFailed)

		tick()
		got := imports.GetJob(t.Context(), 1)
		require.Equal(t, internalpb.ImportJobState_Failed, got.GetState())
		require.Contains(t, got.GetReason(), "segment 12 of completed import task 1 reported 3 rows")
		// Nothing is dropped once the task result is known to be incomplete.
		require.Equal(t, commonpb.SegmentState_Importing, state(t, mt, unused))
		require.Equal(t, commonpb.SegmentState_Importing, state(t, mt, other))
	})

	t.Run("the job waits when the drop cannot be stored", func(t *testing.T) {
		_, mt, imports, tick := setup(t, "")
		catalog := &segmentWriteFailingCatalog{GenericCatalog: mt.Catalog, fail: true}
		mt.Catalog = catalog
		mt.Segments.SetSegment(written, segment(written, commonpb.SegmentState_Flushed, 5, datapb.SegmentLevel_L1))
		mt.Segments.SetSegment(unused, segment(unused, commonpb.SegmentState_Importing, 0, datapb.SegmentLevel_L1))
		addTask(t, imports, 1, datapb.ImportTaskStateV2_Completed, datapb.ImportTaskSourceV2_Request, written, unused)

		tick()
		require.Equal(t, internalpb.ImportJobState_Importing, jobState(t, imports))
		require.Equal(t, commonpb.SegmentState_Importing, state(t, mt, unused))

		catalog.fail = false
		tick()
		require.Equal(t, internalpb.ImportJobState_Sorting, jobState(t, imports))
		require.Equal(t, commonpb.SegmentState_Dropped, state(t, mt, unused))
	})
}
