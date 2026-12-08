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

package index

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v2/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v2/schemapb"
	"github.com/milvus-io/milvus/pkg/v2/common"
	"github.com/milvus-io/milvus/pkg/v2/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v2/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v2/util/indexparams"
	"github.com/milvus-io/milvus/pkg/v2/util/merr"
	"github.com/milvus-io/milvus/pkg/v2/util/paramtable"
)

func TestJSONFlatIndexOldCoordinatorWorkerRetry(t *testing.T) {
	paramtable.Init()
	for _, legacy := range []bool{false, true} {
		t.Run(map[bool]string{false: "schema field", true: "legacy field metadata"}[legacy], func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			req := &workerpb.CreateJobRequest{
				ClusterID: "flat-retirement", BuildID: 1000, CollectionID: 1,
				Field: &schemapb.FieldSchema{FieldID: 101, DataType: schemapb.DataType_JSON},
				IndexParams: []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: "INVERTED"},
					{Key: common.JSONCastTypeKey, Value: "JSON"},
				},
			}
			if legacy {
				req.Field = nil
				req.FieldID = 101
				req.FieldType = schemapb.DataType_JSON
			}
			manager := NewTaskManager(ctx)
			require.Nil(t, manager.LoadOrStoreIndexTask(req.ClusterID, req.BuildID, &IndexTaskInfo{State: commonpb.IndexState_Unissued}))
			build := NewIndexBuildTask(ctx, cancel, req, nil, manager, nil)
			err := build.PreExecute(ctx)
			require.ErrorIs(t, err, merr.ErrServiceUnavailable)
			assert.Equal(t, merr.SystemError, merr.GetErrorType(err))
			assert.Equal(t, indexpb.JobState_JobStateRetry, getStateFromError(err))

			// Exercise the real scheduler and the same result projection used by
			// QueryJobsV2. An old coordinator must receive Retry, never Failed.
			scheduler := NewTaskScheduler(ctx)
			scheduler.processTask(build)
			manager.ForeachIndexTaskInfo(func(clusterID string, buildID int64, info *IndexTaskInfo) {
				result := info.ToIndexTaskInfo(buildID)
				assert.Equal(t, req.ClusterID, clusterID)
				assert.Equal(t, commonpb.IndexState_Retry, result.GetState())
				assert.Contains(t, result.GetFailReason(), "JSON flat index building is retired")
				assert.Empty(t, result.GetIndexFileKeys())
			})
		})
	}
}

func TestJSONFlatIndexWorkerPreservesOtherIndexTypes(t *testing.T) {
	paramtable.Init()
	for _, scenario := range []struct {
		name      string
		dataType  schemapb.DataType
		indexType string
		cast      string
	}{
		{"typed JSON path", schemapb.DataType_JSON, "INVERTED", "DOUBLE"},
		{"scalar ignored JSON extras", schemapb.DataType_Int64, "INVERTED", "JSON"},
		{"vector FLAT", schemapb.DataType_FloatVector, "FLAT", ""},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			req := &workerpb.CreateJobRequest{
				BuildID: 1000, CollectionID: 1,
				Field:       &schemapb.FieldSchema{FieldID: 101, DataType: scenario.dataType},
				IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: scenario.indexType}, {Key: common.JSONCastTypeKey, Value: scenario.cast}},
			}
			build := NewIndexBuildTask(ctx, cancel, req, nil, NewTaskManager(ctx), nil)
			require.NoError(t, build.PreExecute(ctx))
			assert.False(t, indexparams.IsJSONFlatIndex(req.GetField().GetDataType(), req.GetIndexParams()))
		})
	}
}
