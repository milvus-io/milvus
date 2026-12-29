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

package copysegment

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metastore"
	kvdatacoord "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestRestoreCopyReplayPreservesNewerManifest(t *testing.T) {
	for _, failure := range []string{"text index metadata", "task completion"} {
		for _, recoverTask := range []bool{false, true} {
			t.Run(failure+map[bool]string{false: "/same task", true: "/recovered task"}[recoverTask], func(t *testing.T) {
				mockey.PatchConvey("retry completes missing metadata without reverting a newer manifest", t, func() {
					ctx := t.Context()
					task := CreateTestCopyTask(100, 2001).(*Task)
					copies, m := NewCopySegmentTaskTestMeta(t, task)
					task.CopyMeta, task.Meta = copies, m
					job := NewTestCopyJob(100, datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
					job.CreatesCollection = true
					require.NoError(t, copies.AddJob(ctx, job))
					segment := NewTestCopySegment(2001)
					segment.StorageVersion = storage.StorageV3
					require.NoError(t, m.AddSegment(ctx, segment))
					copied := packed.MarshalManifestPath("files/2001", 1)
					newer := packed.MarshalManifestPath("files/2001", 2)
					response := &datapb.QueryCopySegmentResponse{
						TaskID: task.GetTaskId(), State: datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
						SegmentResults: []*datapb.CopySegmentResult{{
							SegmentId: 2001, ManifestPath: copied, ManifestIndexRewritten: proto.Bool(true),
							TextIndexInfos: map[int64]*datapb.TextIndexStats{101: {FieldID: 101}},
						}},
					}
					var patch *mockey.Mocker
					if failure == "text index metadata" {
						patch = mockey.Mock((*meta.Meta).UpdateSegment).Return(merr.ErrServiceUnavailable).Build()
					} else {
						patch = mockey.Mock((*kvdatacoord.Catalog).Update).When(
							func(_ context.Context, actions ...metastore.UpdateAction) bool {
								for _, action := range actions {
									if task, ok := action.Entry.(*datapb.CopySegmentTask); ok && task.GetState() == datapb.CopySegmentTaskState_CopySegmentTaskCompleted {
										return true
									}
								}
								return false
							}).Return(merr.ErrServiceUnavailable).Build()
					}
					require.ErrorIs(t, SyncCopySegmentTask(ctx, task, response, copies, m, nil), merr.ErrServiceUnavailable)
					patch.UnPatch()
					if failure == "task completion" {
						require.Equal(t, copied, m.GetSegment(ctx, 2001).GetManifestPath())
						require.Equal(t, commonpb.SegmentState_Flushed, m.GetSegment(ctx, 2001).GetState())
						require.NoError(t, m.UpdateSegmentsInfo(ctx, meta.UpdateManifest(2001, newer)))
					} else {
						require.Equal(t, commonpb.SegmentState_Importing, m.GetSegment(ctx, 2001).GetState())
						require.Empty(t, m.GetSegment(ctx, 2001).GetManifestPath())
					}
					require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskInProgress, copies.GetTask(ctx, task.GetTaskId()).GetState())
					require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobExecuting, copies.GetJob(ctx, 100).GetState())
					if recoverTask {
						var err error
						copies, err = NewCopySegmentMeta(ctx, m.Catalog, m, nil, nil, nil)
						require.NoError(t, err)
						task = copies.GetTask(ctx, 1001).(*Task)
					}
					require.NoError(t, SyncCopySegmentTask(ctx, task, response, copies, m, nil))
					installed := m.GetSegment(ctx, 2001)
					expectedManifest := copied
					if failure == "task completion" {
						expectedManifest = newer
					}
					require.Equal(t, expectedManifest, installed.GetManifestPath())
					require.Contains(t, installed.GetTextStatsLogs(), int64(101), "a newer pointer must not skip unfinished index metadata")
					require.True(t, installed.GetIsImporting())
					require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskCompleted, copies.GetTask(ctx, 1001).GetState())
				})
			})
		}
	}
}
