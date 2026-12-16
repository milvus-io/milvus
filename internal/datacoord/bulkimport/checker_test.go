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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
)

func TestJobIDRangesSet_NilCheckNotEmptyCheck(t *testing.T) {
	job := &Job{ImportJob: &datapb.ImportJob{Files: []*internalpb.ImportFile{
		{Id: 1, IdRange: &commonpb.IDRange{Begin: 5, End: 5}}, // empty range counts as set
		{Id: 2},
	}}}
	assert.False(t, JobIDRangesSet(job))
	job.GetFiles()[1].IdRange = &commonpb.IDRange{Begin: 5, End: 9}
	assert.True(t, JobIDRangesSet(job))
}

func TestUpdateJobIDRanges_SetsRangesAndPersists(t *testing.T) {
	ctx := context.Background()
	var saved []*datapb.ImportJob
	importMeta := NewCapturingImportMeta(t, &saved)

	job := &Job{
		ImportJob: &datapb.ImportJob{
			JobID: 1,
			State: internalpb.ImportJobState_PreImporting,
			Files: []*internalpb.ImportFile{{Id: 10}, {Id: 11}},
		},
		Tr: timerecord.NewTimeRecorder("test"),
	}
	require.NoError(t, importMeta.AddJob(ctx, job))

	ranges := []*commonpb.IDRange{
		{Begin: 100, End: 110},
		{Begin: 110, End: 110}, // zero-row file keeps its empty range
	}
	require.NoError(t, importMeta.UpdateJob(ctx, 1, UpdateJobIDRanges(ranges)))

	// Survives re-GetJob: ranges by position.
	got := importMeta.GetJob(ctx, 1)
	require.NotNil(t, got)
	assert.EqualValues(t, 100, got.GetFiles()[0].GetIdRange().GetBegin())
	assert.EqualValues(t, 110, got.GetFiles()[0].GetIdRange().GetEnd())
	assert.EqualValues(t, 110, got.GetFiles()[1].GetIdRange().GetBegin())
	assert.EqualValues(t, 110, got.GetFiles()[1].GetIdRange().GetEnd())

	// Persisted: the proto handed to the catalog carries the ranges.
	require.NotEmpty(t, saved)
	last := saved[len(saved)-1]
	assert.EqualValues(t, 100, last.GetFiles()[0].GetIdRange().GetBegin())
	assert.EqualValues(t, 110, last.GetFiles()[0].GetIdRange().GetEnd())
	assert.EqualValues(t, 110, last.GetFiles()[1].GetIdRange().GetBegin())
	assert.EqualValues(t, 110, last.GetFiles()[1].GetIdRange().GetEnd())
}

func TestImportLoadDemandAfterCommit(t *testing.T) {
	for _, version := range []internalpb.ImportVersion{internalpb.ImportVersion_ImportVersionV2, internalpb.ImportVersion_ImportVersionV3} {
		t.Run(version.String(), func(t *testing.T) {
			ctx := context.Background()
			job := &Job{
				ImportJob: &datapb.ImportJob{
					JobID: 1, CollectionID: 2, Version: version, State: internalpb.ImportJobState_Committing,
					Vchannels: []string{"a", "b"}, CommittedVchannels: []string{"a"},
				},
				Tr: timerecord.NewTimeRecorder("job"),
			}
			im := NewMockImportMeta(t)
			var recorded [][]int64
			hooks := ImportCheckerHooks{GetLoadDemandRecorder: func(_ context.Context, collectionID int64) func([]int64) {
				require.Equal(t, job.GetCollectionID(), collectionID)
				return func(ids []int64) { recorded = append(recorded, ids) }
			}}
			var tasks []ImportTask
			var expected []int64
			var check func(ImportJob)
			if version == internalpb.ImportVersion_ImportVersionV3 {
				check = (&importCheckerV3{ctx: ctx, importMeta: im, hooks: hooks}).checkJob
				tasks = []ImportTask{
					NewImportTaskV3(&datapb.ImportTaskV3{State: datapb.ImportTaskStateV2_Completed, SegmentId: 30, OldSegmentIds: []int64{29}}, im, nil, nil),
					NewImportTaskV3(&datapb.ImportTaskV3{State: datapb.ImportTaskStateV2_Completed}, im, nil, nil),
					NewImportTaskV3(&datapb.ImportTaskV3{State: datapb.ImportTaskStateV2_Retry, SegmentId: 31}, im, nil, nil),
				}
				expected = []int64{30}
			} else {
				check = (&Checker{ctx: ctx, importMeta: im, Hooks: hooks}).CheckCommittingJob
				task := &Task{}
				task.Task.Store(&datapb.ImportTaskV2{SegmentIDs: []int64{10}, SortedSegmentIDs: []int64{20}})
				tasks = []ImportTask{task}
				expected = []int64{10, 20}
			}

			check(job) // still waiting for channel b
			job.CommittedVchannels = append(job.CommittedVchannels, "b")
			im.EXPECT().UpdateJob(ctx, job.GetJobID(), mock.Anything, mock.Anything).Return(context.DeadlineExceeded).Once()
			check(job)
			require.Empty(t, recorded)

			im.EXPECT().UpdateJob(ctx, job.GetJobID(), mock.Anything, mock.Anything).Return(nil).Once()
			im.EXPECT().GetTaskByJob(ctx, job.GetJobID()).Return(tasks).Once()
			check(job)
			require.Equal(t, [][]int64{expected}, recorded)
		})
	}
}
