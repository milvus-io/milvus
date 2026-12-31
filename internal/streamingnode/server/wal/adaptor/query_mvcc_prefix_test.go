package adaptor

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick/mvcc"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestQueryMVCCWaitsForCompletePrefix(t *testing.T) {
	resource.InitForTest(t)
	for _, confirmed := range []bool{false, true} {
		t.Run(strconv.FormatBool(confirmed), func(t *testing.T) {
			mockey.PatchConvey("independent append maxima are not a query snapshot", t, func() {
				manager := mvcc.NewMVCCManager(100)
				manager.ApplyRecoveryBarrier("v", 100)

				msg := func(ts uint64, kind message.MessageType) message.MutableMessage {
					return message.NewMutableMessageBeforeAppend(nil, map[string]string{"_t": strconv.FormatInt(int64(kind), 10), "_vc": "v"}).WithTimeTick(ts)
				}
				manager.QueryMVCC().Publish(nil, 100, nil)
				insert := msg(200, message.MessageTypeInsert)
				manager.UpdateMVCC(insert)
				if confirmed {
					// Append-side confirmation can precede publication of its projection.
					manager.UpdateMVCC(message.NewTimeTickMessageBuilderV1().WithHeader(&message.TimeTickMessageHeader{}).WithBody(&message.TimeTickMsg{}).WithAllVChannel().MustBuildMutable().WithTimeTick(200))
				}
				channel := types.PChannelInfo{Name: "query-mvcc-prefix", AccessMode: types.AccessModeRW}
				mockey.Mock((*roWALAdaptorImpl).Channel).Return(channel).Build()
				syncing := make(chan struct{}, 1)
				syncMock := mockey.Mock(mockey.GetMethod(resource.Resource().TimeTickInspector(), "TriggerSync")).To(func(got types.PChannelInfo, persisted bool) {
					require.Equal(t, channel, got)
					require.False(t, persisted)
					syncing <- struct{}{}
				}).Build()
				w := &walAdaptorImpl{roWALAdaptorImpl: &roWALAdaptorImpl{availableCtx: t.Context(), lifetime: typeutil.NewLifetime()}, param: &interceptors.InterceptorBuildParam{MVCCManager: manager}}
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				type result struct {
					plan *viewpb.QueryPlanMVCC
					err  error
				}
				done := make(chan result, 1)
				go func() { plan, err := w.GetLatestQueryPlanMVCC(ctx, "v"); done <- result{plan, err} }()
				select {
				case <-syncing:
				case <-ctx.Done():
					t.Fatal("query did not request prefix publication")
				}
				// Publish the missing Delete before the Insert in WAL order. A newer
				// append remains outside this prefix and must not raise the fixed wait target.
				deletion := msg(150, message.MessageTypeDelete)
				manager.UpdateMVCC(deletion)
				later := msg(250, message.MessageTypeInsert)
				manager.UpdateMVCC(later)
				manager.QueryMVCC().Publish(queryMVCCMessages([]message.ImmutableMessage{deletion.IntoImmutableMessage(nil), insert.IntoImmutableMessage(nil)}), 200, nil)
				got := <-done
				require.NoError(t, got.err)
				require.EqualValues(t, 200, got.plan.GetGrowingTimetick())
				require.EqualValues(t, 150, got.plan.GetTransformingTimetick())
				require.Equal(t, 1, syncMock.Times())
				// Subsequent Growing-only progress preserves the QueryNode wait target.
				manager.QueryMVCC().Publish(queryMVCCMessages([]message.ImmutableMessage{later.IntoImmutableMessage(nil)}), 300, nil)
				next, err := w.GetLatestQueryPlanMVCC(ctx, "v")
				require.NoError(t, err)
				require.EqualValues(t, 250, next.GetGrowingTimetick())
				require.EqualValues(t, 150, next.GetTransformingTimetick())
				require.Equal(t, 1, syncMock.Times(), "an adequate published prefix requires no sync")
			})
		})
	}
}

func TestQueryMVCCPrefixWaitCancellation(t *testing.T) {
	resource.InitForTest(t)
	for _, ownerShutdown := range []bool{false, true} {
		t.Run(strconv.FormatBool(ownerShutdown), func(t *testing.T) {
			mockey.PatchConvey("prefix waits must release the WAL lifetime", t, func() {
				manager := mvcc.NewMVCCManager(100)
				manager.ApplyRecoveryBarrier("v", 100)
				manager.UpdateMVCC(message.NewMutableMessageBeforeAppend(nil, map[string]string{"_t": strconv.FormatInt(int64(message.MessageTypeInsert), 10), "_vc": "v"}).WithTimeTick(200))
				ownerCtx, stopOwner := context.WithCancel(t.Context())
				defer stopOwner()
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				mockey.Mock((*roWALAdaptorImpl).Channel).Return(types.PChannelInfo{AccessMode: types.AccessModeRW}).Build()
				mockey.Mock(mockey.GetMethod(resource.Resource().TimeTickInspector(), "TriggerSync")).To(func(types.PChannelInfo, bool) {
					if ownerShutdown {
						stopOwner()
					} else {
						cancel()
					}
				}).Build()
				w := &walAdaptorImpl{roWALAdaptorImpl: &roWALAdaptorImpl{availableCtx: ownerCtx, lifetime: typeutil.NewLifetime()}, param: &interceptors.InterceptorBuildParam{MVCCManager: manager}}
				plan, err := w.GetLatestQueryPlanMVCC(ctx, "v")
				require.Nil(t, plan)
				if ownerShutdown {
					ve := viewerror.AsViewError(err)
					require.NotNil(t, ve)
					require.True(t, ve.IsOnShutdown())
				} else {
					require.ErrorIs(t, err, context.Canceled)
				}
				_, err = w.GetLatestQueryPlanMVCC(t.Context(), "unknown")
				require.True(t, viewerror.AsViewError(err).IsViewNotFound())
			})
		})
	}
}

func TestQueryMVCCConsistencySelectsCompleteSnapshots(t *testing.T) {
	resource.InitForTest(t)
	mockey.PatchConvey("all consistency levels sample completed writes on the writer", t, func() {
		manager := mvcc.NewMVCCManager(100)
		manager.ApplyRecoveryBarrier("v", 100)
		insert := message.NewMutableMessageBeforeAppend(nil, map[string]string{"_t": strconv.FormatInt(int64(message.MessageTypeInsert), 10), "_vc": "v"}).WithTimeTick(200)
		manager.UpdateMVCC(insert)
		mockey.Mock((*roWALAdaptorImpl).Channel).Return(types.PChannelInfo{AccessMode: types.AccessModeRW}).Build()
		syncs := mockey.Mock(mockey.GetMethod(resource.Resource().TimeTickInspector(), "TriggerSync")).To(func(types.PChannelInfo, bool) {
			tick := message.NewTimeTickMessageBuilderV1().WithHeader(&message.TimeTickMessageHeader{}).WithBody(&message.TimeTickMsg{}).WithAllVChannel().WithNotPersisted().MustBuildMutable().WithTimeTick(200)
			manager.QueryMVCC().Publish(queryMVCCMessages([]message.ImmutableMessage{insert.IntoImmutableMessage(nil)}), tick.TimeTick(), nil)
		}).Build()
		w := &walAdaptorImpl{roWALAdaptorImpl: &roWALAdaptorImpl{availableCtx: t.Context(), lifetime: typeutil.NewLifetime()}, param: &interceptors.InterceptorBuildParam{MVCCManager: manager}}
		for _, level := range []commonpb.ConsistencyLevel{commonpb.ConsistencyLevel_Bounded, commonpb.ConsistencyLevel_Session, commonpb.ConsistencyLevel_Eventually, commonpb.ConsistencyLevel_Strong} {
			req := &viewpb.GetQueryPlanRequest{
				Mvcc:    &viewpb.GetQueryPlanRequest_ConsistencyLevel{ConsistencyLevel: level},
				Request: &viewpb.GetQueryPlanRequest_LegacyRetrieveRequest{LegacyRetrieveRequest: &internalpb.RetrieveRequest{GuaranteeTimestamp: 300}},
			}
			got, err := w.resolveQueryPlanMVCC(t.Context(), req, "v")
			require.NoError(t, err)
			require.EqualValues(t, 200, got.GrowingTimetick)
			require.EqualValues(t, 100, got.TransformingTimetick)
			require.Equal(t, 1, syncs.Times())
		}
	})
}

func TestQueryMVCCBoundedReadsAppliedSnapshot(t *testing.T) {
	resource.InitForTest(t)
	tick := func(ts uint64, persisted bool) message.MutableMessage {
		b := message.NewTimeTickMessageBuilderV1().WithHeader(&message.TimeTickMessageHeader{}).WithBody(&message.TimeTickMsg{}).WithAllVChannel()
		if !persisted {
			b.WithNotPersisted()
		}
		return b.MustBuildMutable().WithTimeTick(ts)
	}
	for _, tc := range []struct {
		name      string
		level     commonpb.ConsistencyLevel
		guarantee uint64
		persisted uint64 // durable confirmation the local reader has yet to apply
		confirmed uint64 // volatile confirmation past the applied prefix
		noHistory bool   // the local reader has not established a baseline
		stopped   bool   // the local reader failed and no longer advances
		growing   uint64
		syncs     int
	}{
		{name: "eventually", level: commonpb.ConsistencyLevel_Eventually, guarantee: 1, growing: 150},
		{name: "bounded within the applied prefix", level: commonpb.ConsistencyLevel_Bounded, guarantee: 160, growing: 150},
		{name: "bounded on an idle channel", level: commonpb.ConsistencyLevel_Bounded, guarantee: 180, confirmed: 190, growing: 150},
		{name: "bounded beyond the allowed staleness", level: commonpb.ConsistencyLevel_Bounded, guarantee: 180, growing: 200, syncs: 1},
		{name: "bounded while trailing the durable prefix", level: commonpb.ConsistencyLevel_Bounded, guarantee: 180, persisted: 170, confirmed: 190, growing: 200, syncs: 1},
		{name: "eventually without a baseline", level: commonpb.ConsistencyLevel_Eventually, guarantee: 1, noHistory: true, growing: 200, syncs: 1},
		{name: "eventually after the local reader failed", level: commonpb.ConsistencyLevel_Eventually, guarantee: 1, stopped: true, growing: 200, syncs: 1},
		{name: "session", level: commonpb.ConsistencyLevel_Session, guarantee: 160, growing: 200, syncs: 1},
		{name: "strong", level: commonpb.ConsistencyLevel_Strong, guarantee: 160, growing: 200, syncs: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mockey.PatchConvey("a completed write at 200 is still unconfirmed", t, func() {
				manager := mvcc.NewMVCCManager(100)
				manager.ApplyRecoveryBarrier(replicaVC, 100)
				reader := newQueryReader(t, 90)
				if !tc.noHistory {
					reader.replicaBuffer.Observe([]message.ImmutableMessage{newScannerTestMessage(t, 100, "", message.MessageTypeRecoveryBarrier, true)}, 100)
					reader.replicaBuffer.Observe([]message.ImmutableMessage{newScannerTestMessage(t, 150, replicaVC, message.MessageTypeInsert, true)}, 160)
				}
				if tc.stopped {
					reader.availableCancel()
				}
				manager.UpdateMVCC(tick(max(160, tc.persisted), true))
				if tc.confirmed != 0 {
					manager.UpdateMVCC(tick(tc.confirmed, false))
				}
				insert := message.NewMutableMessageBeforeAppend(nil, map[string]string{"_t": strconv.FormatInt(int64(message.MessageTypeInsert), 10), "_vc": replicaVC}).WithTimeTick(200)
				manager.UpdateMVCC(insert)
				mockey.Mock((*roWALAdaptorImpl).Channel).Return(types.PChannelInfo{Name: "p", WALReplicaID: 42, AccessMode: types.AccessModeRW}).Build()
				channel := types.PChannelInfo{Name: "p", WALReplicaID: 42, AccessMode: types.AccessModeRW}
				syncs := mockey.Mock(mockey.GetMethod(resource.Resource().TimeTickInspector(), "EnsureBarrier")).To(func(_ context.Context, got types.PChannelInfo, vc string, target uint64) error {
					require.Equal(t, channel, got)
					require.Equal(t, replicaVC, vc)
					require.EqualValues(t, 200, target)
					manager.QueryMVCC().Publish(queryMVCCMessages([]message.ImmutableMessage{insert.IntoImmutableMessage(nil)}), 200, nil)
					return nil
				}).Build()
				w := &walAdaptorImpl{
					readSide:         reader,
					roWALAdaptorImpl: &roWALAdaptorImpl{availableCtx: t.Context(), lifetime: typeutil.NewLifetime()},
					param:            &interceptors.InterceptorBuildParam{MVCCManager: manager},
				}
				ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
				defer cancel()
				for _, req := range []*viewpb.GetQueryPlanRequest{
					{Request: &viewpb.GetQueryPlanRequest_LegacyRetrieveRequest{LegacyRetrieveRequest: &internalpb.RetrieveRequest{GuaranteeTimestamp: tc.guarantee}}},
					{Request: &viewpb.GetQueryPlanRequest_LegacySearchRequest{LegacySearchRequest: &internalpb.SearchRequest{GuaranteeTimestamp: tc.guarantee}}},
				} {
					req.Mvcc = &viewpb.GetQueryPlanRequest_ConsistencyLevel{ConsistencyLevel: tc.level}
					got, err := w.resolveQueryPlanMVCC(ctx, req, replicaVC)
					require.NoError(t, err)
					require.EqualValues(t, tc.growing, got.GrowingTimetick)
					require.EqualValues(t, 100, got.TransformingTimetick)
				}
				require.Equal(t, tc.syncs, syncs.Times())
			})
		})
	}
}

func TestStrongReadReportsUnavailableWriter(t *testing.T) {
	resource.InitForTest(t)
	defer resource.Resource().TimeTickInspector().Close()
	for _, cause := range []error{status.NewChannelFenced("p"), status.NewOnShutdownError("closing")} {
		mockey.PatchConvey(cause.Error(), t, func() {
			manager := mvcc.NewMVCCManager(100)
			manager.ApplyRecoveryBarrier(replicaVC, 100)
			manager.UpdateMVCC(message.NewMutableMessageBeforeAppend(nil, map[string]string{"_t": strconv.FormatInt(int64(message.MessageTypeInsert), 10), "_vc": replicaVC}).WithTimeTick(200))
			mockey.Mock((*roWALAdaptorImpl).Channel).Return(types.PChannelInfo{Name: "p", WALReplicaID: 42, AccessMode: types.AccessModeRW}).Build()
			mockey.Mock(mockey.GetMethod(resource.Resource().TimeTickInspector(), "EnsureBarrier")).Return(cause).Build()
			w := &walAdaptorImpl{roWALAdaptorImpl: &roWALAdaptorImpl{availableCtx: t.Context(), lifetime: typeutil.NewLifetime()}, param: &interceptors.InterceptorBuildParam{MVCCManager: manager}}
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			plan, err := w.GetLatestQueryPlanMVCC(ctx, replicaVC)
			require.Nil(t, plan)
			require.Error(t, err)
			require.True(t, viewerror.AsViewError(err).IsOnShutdown(), "the client must replan on the next writer: %v", err)
		})
	}
}

func queryMVCCMessages(messages []message.ImmutableMessage) func(func(message.ImmutableMessage, bool) bool) {
	return func(yield func(message.ImmutableMessage, bool) bool) {
		for _, msg := range messages {
			if !yield(msg, false) {
				return
			}
		}
	}
}
