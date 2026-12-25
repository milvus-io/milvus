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

//go:build test && dynamic

package growingruntime

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/util/mock_segcore"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func newGrowingUpdate(ts uint64, partition, pk int64, value int32) message.ImmutableMessage {
	return message.NewUpdateMessageBuilderV2().WithVChannel("v1").
		WithHeader(&messagespb.UpdateMessageHeader{CollectionId: 1, PartitionId: partition, SchemaVersion: proto.Int32(1)}).
		WithBody(&messagespb.UpdateMessageBody{
			PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{pk}}}},
			Assignments: []*messagespb.UpdateAssignment{{FieldId: 103, Literal: &schemapb.UpdateLiteral{
				Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: &schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: value}}},
			}}},
		}).MustBuildMutable().WithTimeTick(ts).WithLastConfirmedUseMessageID().IntoImmutableMessage(rmq.NewRmqID(int64(ts)))
}

func growingUpdateReplay(t *testing.T, msgs ...message.ImmutableMessage) walview.VChannelWALView {
	t.Helper()
	manager := walsummary.NewManager(walsummary.ManagerConfig{PChannel: "p1"})
	for _, msg := range msgs {
		manager.ObserveMessage(t.Context(), msg)
	}
	stream := walsummary.NewStream(manager)
	t.Cleanup(func() { stream.Close() })
	ts := msgs[len(msgs)-1].TimeTick()
	return walview.VChannelWALView{
		VChannel: "v1", CollectionID: 1, TransformLogStream: stream,
		BaseGrowingTimeTick: ts, BaseTransformTimeTick: ts,
	}
}

func TestGrowingUpdateVisibility(t *testing.T) {
	initSegcoreForRuntimeTest(t)
	schema := mock_segcore.GenTestCollectionSchema("growing-update", schemapb.DataType_Int64, false)
	// The fixture produces PKs 0 and 1 with matching INT32 values in field 103.
	insert := newTestSegmentInsertMessage(t, "v1", 1, 2, 100, schema)
	update := newGrowingUpdate(110, 10, 1, 21)
	txn := liveDeleteTxn(t, newGrowingUpdate(120, 10, 1, 35), newGrowingUpdate(130, common.AllPartitionsID, 0, 42))
	for _, mode := range []string{"live", "replay"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			r := newRuntime()
			defer r.Close()
			view := walview.VChannelWALView{CollectionID: 1, VChannel: "v1", BaseGrowingTimeTick: 100}
			if mode == "replay" {
				view = growingUpdateReplay(t, update, txn)
			}
			view.Schema = schema
			view.SegmentSnapshot.Segments = []walview.VisibleSegment{{
				SegmentID: 1, PartitionID: 10, Data: walview.SegmentSnapshotData{InsertMessages: []message.ImmutableMessage{insert}},
			}}
			require.NoError(t, r.Prepare(ctx, view))
			if mode == "live" {
				for _, msg := range []message.ImmutableMessage{update, txn} {
					require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: msg}))
				}
			}
			require.NoError(t, r.WaitMVCCVisible(ctx, 200, 200))
			segment, ok := r.Segment(1)
			require.True(t, ok)
			expr, err := proto.Marshal(&planpb.PlanNode{
				Node: &planpb.PlanNode_Query{Query: &planpb.QueryPlanNode{}}, OutputFieldIds: []int64{103},
			})
			require.NoError(t, err)
			check := func(ts uint64, want ...int32) {
				t.Helper()
				plan, err := segcore.NewRetrievePlan(r.collection, expr, ts, 1, 0, 0, 0)
				require.NoError(t, err)
				defer plan.Delete()
				res, err := segment.RetrieveByOffsets(ctx, &segcore.RetrievePlanWithOffsets{RetrievePlan: plan, Offsets: []int64{0, 1}})
				require.NoError(t, err)
				defer res.Release()
				rows, err := res.GetResult()
				require.NoError(t, err)
				require.Len(t, rows.GetFieldsData(), 1)
				require.Equal(t, want, rows.GetFieldsData()[0].GetScalars().GetIntData().GetData())
			}
			check(109, 0, 1)
			check(110, 0, 21)
			check(199, 0, 21)
			check(200, 42, 35)
		})
	}
}

func TestGrowingUpdateDispatch(t *testing.T) {
	for _, mode := range []string{"live", "replay"} {
		for _, fail := range []bool{false, true} {
			t.Run(mode+map[bool]string{false: "/success", true: "/apply_error"}[fail], func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				r := newRuntime()
				defer r.Close()
				r.markTimeTicks(100, 100)
				var applied []int64
				for _, partition := range []int64{10, 20} {
					s := newGrowingSegment(nil, partition, partition)
					s.segment = fakeCSegment{applyUpdates: func(ts uint64, body *messagespb.UpdateMessageBody) error {
						require.Equal(t, uint64(200), ts)
						require.Equal(t, int64(10), partition)
						applied = append(applied, body.GetPrimaryKeys().GetIntId().GetData()[0])
						if fail {
							return merr.ErrSegmentNotLoaded
						}
						return nil
					}}
					require.True(t, r.addSegment(s))
				}
				txn := liveDeleteTxn(t, newGrowingUpdate(110, 10, 1, 21), newGrowingUpdate(120, 10, 2, 35))
				var err error
				if mode == "live" {
					err = r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: txn})
				} else {
					err = r.prepareSegments(ctx, growingUpdateReplay(t, txn))
				}
				if fail {
					require.ErrorIs(t, err, merr.ErrSegmentNotLoaded)
					require.Equal(t, []int64{1}, applied)
					require.Equal(t, uint64(100), r.AppliedGrowingTimeTick())
					require.Equal(t, uint64(100), r.AppliedTransformTimeTick())
					return
				}
				require.NoError(t, err)
				require.NoError(t, r.WaitMVCCVisible(ctx, 200, 200))
				// Catch-up can redeliver the last committed message.
				require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: txn}))
				require.Equal(t, []int64{1, 2}, applied)
			})
		}
	}
}
