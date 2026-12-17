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

package queryclient

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestRetainedSearchReadUsesWinningBinding(t *testing.T) {
	parent := searchCollection(t, 0)
	now := time.Unix(1700000000, 0)
	b := &frame.ReadBinding{
		CollectionID: parent.CollectionID, DBName: "origin", ResolvedCollectionName: "books",
		ReadSchema: parent.Schema.CollectionSchema, BeginTs: tsoutil.ComposeTSByTime(now), GuaranteeTimestamp: tsoutil.ComposeTSByTime(now.Add(time.Second)),
		CollectionTTLTimestamps: tsoutil.ComposeTSByTime(now.Add(-time.Minute)), EntityTTLPhysicalTime: uint64(now.Add(time.Second).UnixMicro()),
		ConsistencyLevel: commonpb.ConsistencyLevel_Strong, PartitionIDs: []int64{7}, VChannels: []string{"p_1v0"},
	}
	ids := makeTestIntIDs([]int64{1})
	fields := []string{"id", "tenant"}
	var calls int
	// A retained read must succeed without metadata, even for an alias that
	// now names another collection and even when no shards won.
	client := testViewClient(t, ViewQueryClientConfig{})
	compiler := &searchCompiler{client: client, request: booksSearch(t)}
	scan := mockey.Mock((*shardScanner).scanQuery).To(func(_ context.Context, request *queryScanRequest) (*queryScanResult, error) {
		calls++
		r := request.Req
		assert.Equal(t, metrics.ReQueryLabel, r.QueryLabel)
		assert.Equal(t, b.CollectionID, r.CollectionID)
		assert.Equal(t, b.PartitionIDs, r.PartitionIDs)
		assert.Same(t, b.ReadSchema, request.Schema)
		assert.EqualValues(t, 0, r.SchemaVersion)
		assert.Equal(t, b.GuaranteeTimestamp, r.GuaranteeTimestamp)
		assert.Equal(t, b.EntityTTLPhysicalTime, r.EntityTtlPhysicalTime)
		assert.Equal(t, b.CollectionTTLTimestamps, r.CollectionTtlTimestamps)
		assert.EqualValues(t, typeutil.Unlimited, r.Limit)
		assert.NotNil(t, request.Plans)
		assert.False(t, request.AllowStreaming)
		if len(request.Plans) == 0 {
			return scanResult(), nil
		}
		row := booksRows(1)
		row.ScannedRemoteBytes, row.ScannedTotalBytes = 10, 17
		return scanResult(row), nil
	}).Build()
	defer scan.UnPatch()
	_, _, err := compiler.fetchFields(t.Context(), frame.ExecutionMeta{Binding: b}, ids, fields)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.Zero(t, calls)
	for _, plans := range [][]frame.ShardPlan{{}, {{ShardID: qviews.ShardID{VChannel: "p_1v0"}, Mvcc: &viewpb.QueryPlanMVCC{TransformingTimetick: 17, GrowingTimetick: 19}}}} {
		result, cost, err := compiler.fetchFields(t.Context(), frame.NewExecutionMeta(b, plans), ids, fields)
		require.NoError(t, err)
		require.Equal(t, frame.FieldsFromRetainedRead, result.Source)
		if len(plans) > 0 {
			require.EqualValues(t, 10, cost.ScannedRemoteBytes)
			require.EqualValues(t, 17, cost.ScannedTotalBytes)
		}
	}
	require.Equal(t, 2, calls)
}
