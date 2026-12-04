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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestTaskResource_CopySegment(t *testing.T) {
	paramtable.Init()
	copyTask := &Task{Times: taskcommon.NewTimes()}
	copyTask.Task.Store(&datapb.CopySegmentTask{TaskId: 1, JobId: 2})
	assert.EqualValues(t, 1<<30, copyTask.GetTaskResource().Memory)
}

func TestAssembleCopySegmentRequest_PreCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	copyTask := &Task{Ctx: ctx, Times: taskcommon.NewTimes()}
	copyTask.Task.Store(&datapb.CopySegmentTask{TaskId: 1, JobId: 2})
	req, err := AssembleCopySegmentRequest(copyTask, &Job{CopySegmentJob: &datapb.CopySegmentJob{JobId: 2}})
	require.ErrorIs(t, err, context.Canceled)
	assert.Nil(t, req)
}
