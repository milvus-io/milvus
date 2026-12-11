// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package querynodev2

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v2/commonpb"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/querynodev2/tasks"
	"github.com/milvus-io/milvus/internal/util/searchutil/scheduler"
	"github.com/milvus-io/milvus/pkg/v2/metrics"
	"github.com/milvus-io/milvus/pkg/v2/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v2/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v2/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v2/util/lifetime"
	"github.com/milvus-io/milvus/pkg/v2/util/merr"
	"github.com/milvus-io/milvus/pkg/v2/util/paramtable"
)

// No segment execution is needed to verify the handler's admission contract.
type queueLabelCollections struct{ segments.CollectionManager }

func (queueLabelCollections) Ref(int64, uint32) bool         { return true }
func (queueLabelCollections) Get(int64) *segments.Collection { return nil }
func (queueLabelCollections) Unref(int64, uint32) bool       { return false }

type queueLabelScheduler struct {
	scheduler.Scheduler
	task scheduler.Task
}

func (s *queueLabelScheduler) Add(task scheduler.Task) error {
	s.task = task
	task.Done(context.Canceled)
	return nil
}

func TestQueryStreamPreservesQueueLabel(t *testing.T) {
	paramtable.Init()
	for _, label := range []string{metrics.DeleteQueryLabel, metrics.ReQueryLabel, metrics.QueryLabel, ""} {
		t.Run(label, func(t *testing.T) {
			capture := &queueLabelScheduler{}
			node := &QueryNode{manager: &segments.Manager{Collection: queueLabelCollections{}}, scheduler: capture}
			err := node.queryStreamSegments(t.Context(), &querypb.QueryRequest{
				Req: &internalpb.RetrieveRequest{CollectionID: 1, QueryLabel: label},
			}, nil)
			require.ErrorIs(t, err, context.Canceled)
			require.IsType(t, &tasks.QueryStreamTask{}, capture.task)
			want := label
			if want == "" {
				want = metrics.QueryLabel
			}
			require.Equal(t, want, contextutil.GetQueryLabel(capture.task.Context()))
		})
	}
}

func TestQuerySegmentsPreservesQueueLabel(t *testing.T) {
	paramtable.Init()
	for _, label := range []string{metrics.DeleteQueryLabel, metrics.ReQueryLabel, metrics.QueryLabel, ""} {
		t.Run(label, func(t *testing.T) {
			capture := &queueLabelScheduler{}
			node := &QueryNode{
				lifetime:  lifetime.NewLifetime(commonpb.StateCode_Healthy),
				manager:   &segments.Manager{Collection: queueLabelCollections{}},
				scheduler: capture,
			}
			resp, err := node.QuerySegments(t.Context(), &querypb.QueryRequest{
				DmlChannels: []string{"ch"},
				Req:         &internalpb.RetrieveRequest{Base: &commonpb.MsgBase{}, CollectionID: 1, QueryLabel: label},
			})
			require.NoError(t, err)
			require.Equal(t, merr.CanceledCode, resp.GetStatus().GetCode())
			require.ErrorContains(t, merr.Error(resp.GetStatus()), context.Canceled.Error())
			require.IsType(t, &tasks.QueryTask{}, capture.task)
			want := label
			if want == "" {
				want = metrics.QueryLabel
			}
			require.Equal(t, want, contextutil.GetQueryLabel(capture.task.Context()))
		})
	}
}
