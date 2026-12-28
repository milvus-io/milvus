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

package rootcoord

import (
	"context"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/server/mock_broadcaster"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type dropSplitRecorder struct {
	SplitCoordinator
	beginCalls    int
	completeCalls int
	beginErr      error
	collection    int64
	err           error
}

func (r *dropSplitRecorder) BeginDroppedShardSplit(_ context.Context, collection int64) error {
	r.beginCalls++
	r.collection = collection
	return r.beginErr
}

func (r *dropSplitRecorder) CompleteDroppedShardSplit(_ context.Context, collection int64) error {
	r.completeCalls++
	r.collection = collection
	return r.err
}

func TestDropSplitUsesEachLocalWALResult(t *testing.T) {
	core := newTestCore(withValidMixCoord(), withValidProxyManager(), withTsoAllocator(withOkTso(t)))
	pending := merr.WrapErrServiceUnavailableMsg("split task cleanup failed")
	split := &dropSplitRecorder{err: pending}
	core.SetSplitCoordinator(split)
	callback := &DDLCallback{Core: core}
	channels := []string{"p_19v0", "q_19v1", "r_19v2"}
	raw := message.NewDropCollectionMessageBuilderV1().WithHeader(&message.DropCollectionMessageHeader{CollectionId: 19}).
		WithBody(&msgpb.DropCollectionRequest{CollectionID: 19, CollectionName: "split", DbName: "db"}).
		WithBroadcast(channels).MustBuildBroadcast()
	result := message.BroadcastResultDropCollectionMessageV1{
		Message: message.MustAsBroadcastDropCollectionMessageV1(raw),
		Results: map[string]*message.AppendResult{channels[0]: {TimeTick: 51}, channels[1]: {TimeTick: 49}, channels[2]: {TimeTick: 92}},
	}
	// If the coordinator loses the request before the ordinary broadcast is
	// durable, Drop has made no persistent change to the running split.
	beforeSave := merr.WrapErrServiceUnavailableMsg("broadcast task was not persisted")
	transport := mock_broadcaster.NewMockBroadcastAPI(t)
	transport.EXPECT().Broadcast(mock.Anything, raw).Return(nil, beforeSave)
	api := &splitAdmissionBroadcast{BroadcastAPI: transport, coord: split}
	_, err := api.Broadcast(t.Context(), raw)
	require.ErrorIs(t, err, beforeSave)
	require.Zero(t, split.beginCalls)

	// Once journalled, both preemption and final cleanup failures surface
	// from the replayable callback and are retried before Drop completes.
	split.beginErr = beforeSave
	require.ErrorIs(t, callback.dropCollectionV1AckCallback(t.Context(), result), beforeSave)
	require.Zero(t, split.completeCalls)
	split.beginErr = nil
	require.ErrorIs(t, callback.dropCollectionV1AckCallback(t.Context(), result), pending)
	require.EqualValues(t, 19, split.collection)
	require.Equal(t, 1, split.completeCalls)
	split.err = nil
	require.NoError(t, callback.dropCollectionV1AckCallback(t.Context(), result))
	require.Equal(t, 3, split.beginCalls)
	require.Equal(t, 2, split.completeCalls)
}

type splitOpChecker struct {
	SplitCoordinator
	checkedColl int64
	checkedOp   string
	err         error
}

func (c *splitOpChecker) CheckShardSplitOperation(_ context.Context, collection int64, op string) error {
	c.checkedColl = collection
	c.checkedOp = op
	return c.err
}

func TestSplitAdmissionBroadcastRejectsNonSchemaAlterCollection(t *testing.T) {
	checker := &splitOpChecker{err: merr.WrapErrServiceNotReadyMsg("splitting")}
	transport := mock_broadcaster.NewMockBroadcastAPI(t)
	api := &splitAdmissionBroadcast{BroadcastAPI: transport, coord: checker}

	// Non-schema property change (e.g., collection properties / load config) must be rejected.
	alterProp := message.NewAlterCollectionMessageBuilderV2().
		WithHeader(&message.AlterCollectionMessageHeader{
			CollectionId: 42,
			UpdateMask:   &fieldmaskpb.FieldMask{Paths: []string{message.FieldMaskCollectionProperties}},
		}).
		WithBody(&message.AlterCollectionMessageBody{}).
		WithBroadcast([]string{"p_42v0"}).MustBuildBroadcast()
	_, err := api.Broadcast(t.Context(), alterProp)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	require.EqualValues(t, 42, checker.checkedColl)
	require.Equal(t, "AlterCollection", checker.checkedOp)

	// RenameCollection via AlterCollection message is also rejected.
	renameMsg := message.NewAlterCollectionMessageBuilderV2().
		WithHeader(&message.AlterCollectionMessageHeader{
			CollectionId: 43,
			UpdateMask:   &fieldmaskpb.FieldMask{Paths: []string{message.FieldMaskCollectionName}},
		}).
		WithBody(&message.AlterCollectionMessageBody{}).
		WithBroadcast([]string{"p_43v0"}).MustBuildBroadcast()
	_, err = api.Broadcast(t.Context(), renameMsg)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	require.EqualValues(t, 43, checker.checkedColl)
	require.Equal(t, "AlterCollection", checker.checkedOp)
}
