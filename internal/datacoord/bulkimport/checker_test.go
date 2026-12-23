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

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/compaction"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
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

func TestImportCheckerSortingCollection(t *testing.T) {
	paramtable.Init()
	type handler struct{ meta.Handler }
	type inspector struct{ compaction.CompactionInspector }
	type alloc struct{ allocator.Allocator }
	created := &meta.CollectionInfo{ID: 1}
	invalidTTL := &meta.CollectionInfo{ID: 1, Properties: map[string]string{common.CollectionTTLConfigKey: "invalid"}}
	for _, tc := range []struct {
		name                            string
		rows                            int64
		compacting, sorted              bool
		options                         importutilv2.Options
		collection                      *meta.CollectionInfo
		lookupErr, allocErr, enqueueErr error
		wantLookups                     int
		wantState                       internalpb.ImportJobState
		wantInputs                      []int64
	}{
		{name: "empty", rows: 0, wantState: internalpb.ImportJobState_IndexBuilding},
		{name: "L0", rows: 100, options: importutilv2.Options{{Key: importutilv2.L0Import, Value: "true"}}, wantState: internalpb.ImportJobState_IndexBuilding},
		{name: "sorted", rows: 100, sorted: true, wantState: internalpb.ImportJobState_IndexBuilding},
		{name: "compacting", rows: 100, compacting: true, wantState: internalpb.ImportJobState_Sorting},
		{name: "missing", rows: 100, lookupErr: merr.WrapErrCollectionNotFound(1), wantLookups: 1, wantState: internalpb.ImportJobState_Failed},
		{name: "nil collection", rows: 100, wantLookups: 1, wantState: internalpb.ImportJobState_Failed},
		{name: "transient", rows: 100, lookupErr: merr.ErrServiceUnavailable, wantLookups: 1, wantState: internalpb.ImportJobState_Sorting},
		{name: "healthy", rows: 100, collection: created, wantLookups: 1, wantState: internalpb.ImportJobState_Sorting, wantInputs: []int64{10, 11}},
		{name: "invalid TTL", rows: 100, collection: invalidTTL, wantLookups: 1, wantState: internalpb.ImportJobState_Sorting},
		{name: "allocation failed", rows: 100, collection: created, allocErr: merr.ErrServiceUnavailable, wantLookups: 1, wantState: internalpb.ImportJobState_Sorting},
		{name: "enqueue failed", rows: 100, collection: created, enqueueErr: merr.ErrServiceUnavailable, wantLookups: 1, wantState: internalpb.ImportJobState_Sorting, wantInputs: []int64{10, 11}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			mt, err := meta.NewMemoryMeta(t)
			require.NoError(t, err)
			job := &Job{ImportJob: &datapb.ImportJob{JobID: 2, CollectionID: 1, State: internalpb.ImportJobState_Sorting, Options: tc.options}}
			im := NewMetaForTest(mt.Catalog, job)
			for _, id := range []int64{10, 11} {
				task := &Task{}
				task.Task.Store(&datapb.ImportTaskV2{
					JobID: 2, TaskID: id, CollectionID: 1, State: datapb.ImportTaskStateV2_Completed,
					// The second origin was already dropped by a previous tick.
					SegmentIDs: []int64{id, id + 100}, SortedSegmentIDs: []int64{id + 10, id + 110},
				})
				require.NoError(t, im.AddTask(ctx, task))
				require.NoError(t, mt.AddSegment(ctx, &meta.SegmentInfo{IsCompacting: tc.compacting, SegmentInfo: &datapb.SegmentInfo{
					ID: id, CollectionID: 1, State: commonpb.SegmentState_Flushed, NumOfRows: tc.rows, IsImporting: true,
				}}))
				if tc.sorted {
					require.NoError(t, mt.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
						ID: id + 10, CollectionID: 1, State: commonpb.SegmentState_Flushed, IsSorted: true,
					}}))
				}
			}
			lookup := mockey.Mock((*handler).GetCollection).Return(tc.collection, tc.lookupErr).Build()
			defer lookup.UnPatch()
			ids := mockey.Mock((*alloc).AllocN).Return(int64(100), int64(102), tc.allocErr).Build()
			defer ids.UnPatch()
			var inputs []int64
			enqueue := mockey.Mock((*inspector).EnqueueCompaction).To(func(_ *inspector, task *datapb.CompactionTask) error {
				inputs = append(inputs, task.GetInputSegments()...)
				return tc.enqueueErr
			}).Build()
			defer enqueue.UnPatch()

			checker := &Checker{ctx: ctx, Meta: mt, IndexMeta: &index.IndexMeta{}, importMeta: im, handler: &handler{}, alloc: &alloc{}, Ci: &inspector{}}
			checker.CheckSortingJob(job)
			got := im.GetJob(ctx, job.GetJobID())
			if tc.rows == 0 {
				assert.Equal(t, commonpb.SegmentState_Dropped, mt.GetSegment(ctx, 10).GetState())
				assert.Equal(t, commonpb.SegmentState_Dropped, mt.GetSegment(ctx, 11).GetState())
			}
			assert.Equal(t, tc.wantLookups, lookup.Times())
			assert.Equal(t, tc.wantState, got.GetState())
			if tc.wantState == internalpb.ImportJobState_Failed {
				assert.Equal(t, "collection 1 dropped", got.GetReason())
			}
			assert.Equal(t, len(tc.wantInputs), enqueue.Times())
			assert.ElementsMatch(t, tc.wantInputs, inputs)
		})
	}
}
