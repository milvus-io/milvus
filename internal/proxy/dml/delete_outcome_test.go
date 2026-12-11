package dml

import (
	"context"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/proxy/scheduler"
	"github.com/milvus-io/milvus/internal/proxy/shardclient"
	"github.com/milvus-io/milvus/internal/proxy/taskmodel"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/internal/util/streamrpc"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func newOutcomeDeleteRunner(t *testing.T) *DeleteRunner {
	t.Helper()
	schema := mustNewSchemaInfo(&schemapb.CollectionSchema{
		Name: "outcome_delete", Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		},
	})
	plan, err := planparserv2.CreateRetrievePlan(schema.SchemaHelper, "pk < 1000", nil)
	require.NoError(t, err)
	return &DeleteRunner{
		schema: schema, plan: plan, collectionID: 1,
		vChannels: []string{"outcome-v1"},
		req:       &milvuspb.DeleteRequest{CollectionName: "outcome_delete", Expr: "pk < 1000"},
		result:    &milvuspb.MutationResult{}, queue: &scheduler.DmTaskQueue{},
		idAllocator: &mockIDAllocatorInterface{}, tsoAllocatorIns: &mockTsoAllocator{},
	}
}

func outcomeDeleteBatch(pk int64) *internalpb.RetrieveResults {
	return &internalpb.RetrieveResults{
		Status: merr.Success(),
		Ids:    &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{pk}}}},
	}
}

func newOutcomeDeleteRunnerWithLB(t *testing.T, policy string) *DeleteRunner {
	t.Helper()
	pt := paramtable.Get()
	key := pt.ProxyCfg.ReplicaSelectionPolicy.Key
	previous := pt.ProxyCfg.ReplicaSelectionPolicy.GetValue()
	require.NoError(t, pt.Save(key, policy))
	t.Cleanup(func() { pt.Save(key, previous) })

	qn := &mocks.MockQueryNodeClient{}
	mockey.Mock((*shardclient.MockShardClientManager).GetShardLeaderList).Return([]string{"outcome-v1"}, nil).Build()
	mockey.Mock((*shardclient.MockShardClientManager).GetShard).Return([]shardclient.NodeInfo{{NodeID: 1}, {NodeID: 2}}, nil).Build()
	mockey.Mock((*shardclient.MockShardClientManager).GetClient).Return(qn, nil).Build()
	dr := newOutcomeDeleteRunner(t)
	dr.lb = shardclient.NewLBPolicyImpl(&shardclient.MockShardClientManager{})
	return dr
}

func TestDeleteRunnerUnknownOutcomeDoesNotReplay(t *testing.T) {
	paramtable.Init()
	for _, policy := range []string{shardclient.LookAside, shardclient.LatencyWeighted} {
		t.Run(policy, func(t *testing.T) {
			mockey.PatchConvey("DeleteRunner through real LB and DeleteTask", t, func() {
				dr := newOutcomeDeleteRunnerWithLB(t, policy)
				queryCalls := 0
				mockey.Mock((*mocks.MockQueryNodeClient).QueryStream).To(func(_ *mocks.MockQueryNodeClient, ctx context.Context, _ *querypb.QueryRequest, _ ...grpc.CallOption) (querypb.QueryNode_QueryStreamClient, error) {
					queryCalls++
					client := streamrpc.NewLocalQueryClient(ctx)
					server := client.CreateServer()
					require.NoError(t, server.Send(outcomeDeleteBatch(1)))
					require.NoError(t, server.FinishSend(nil))
					return client, nil
				}).Build()
				wal := newPartialUpdateCASTestWAL(t, 1)
				wal.appendHook = func(_ context.Context, msgs ...message.MutableMessage) streaming.AppendResponses {
					results := make([]streaming.AppendResponse, len(msgs))
					for i := range results {
						results[i].Error = status.NewTransactionNotFound(42)
					}
					return streaming.AppendResponses{Responses: results}
				}
				old := streaming.WAL()
				streaming.SetWALForTest(wal)
				defer streaming.SetWALForTest(old)
				mockey.Mock((*scheduler.DmTaskQueue).Enqueue).To(func(_ *scheduler.DmTaskQueue, task taskmodel.Task) error {
					// Run the real DeleteTask serialization, WAL append and error projection.
					dt := task.(*DeleteTask)
					dt.Notify(dt.Execute(dt.TraceCtx()))
					return nil
				}).Build()
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				err := dr.Run(ctx)
				require.ErrorIs(t, err, merr.ErrServiceWriteOutcomeUnknown)
				require.Contains(t, err.Error(), "vchannel=outcome-v1")
				require.False(t, merr.Status(err).GetRetriable())
				require.Equal(t, 1, queryCalls)
				require.Equal(t, 1, wal.appendCalls)
				require.Zero(t, dr.result.DeleteCnt)
			})
		})
	}
}

func TestDeleteRunnerCountsRowsOnceOnShardRetry(t *testing.T) {
	paramtable.Init()
	for _, policy := range []string{shardclient.LookAside, shardclient.LatencyWeighted} {
		t.Run(policy, func(t *testing.T) {
			mockey.PatchConvey("retry reads both primary keys at the original timestamp", t, func() {
				dr := newOutcomeDeleteRunnerWithLB(t, policy)
				var timestamps []uint64
				mockey.Mock((*mocks.MockQueryNodeClient).QueryStream).To(func(_ *mocks.MockQueryNodeClient, ctx context.Context, req *querypb.QueryRequest, _ ...grpc.CallOption) (querypb.QueryNode_QueryStreamClient, error) {
					timestamps = append(timestamps, req.GetReq().GetMvccTimestamp())
					client := streamrpc.NewLocalQueryClient(ctx)
					server := client.CreateServer()
					require.NoError(t, server.Send(outcomeDeleteBatch(1)))
					require.NoError(t, server.Send(outcomeDeleteBatch(2)))
					require.NoError(t, server.FinishSend(nil))
					return client, nil
				}).Build()
				var first *DeleteTask
				var keys []int64
				mockey.Mock((*scheduler.DmTaskQueue).Enqueue).To(func(_ *scheduler.DmTaskQueue, task taskmodel.Task) error {
					dt := task.(*DeleteTask)
					pks := dt.primaryKeys.GetIntId().GetData()
					keys = append(keys, pks...)
					switch len(keys) {
					case 1:
						first = dt
						return nil
					case 2:
						// Fail the first batch once the second has been admitted.
						first.Notify(merr.ErrServiceNotReady)
					}
					dt.count = int64(len(pks))
					dt.Notify(nil)
					return nil
				}).Build()
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				require.NoError(t, dr.Run(ctx))
				require.Equal(t, []uint64{dr.ts, dr.ts}, timestamps)
				require.Equal(t, []int64{1, 2, 1, 2}, keys)
				require.EqualValues(t, 2, dr.result.DeleteCnt)
			})
		})
	}
}

func TestDeleteRunnerDrainsAdmittedBatches(t *testing.T) {
	paramtable.Init()
	for _, batchCount := range []int{2, 258} {
		for _, unknownFirst := range []bool{false, true} {
			t.Run(fmt.Sprintf("batches=%d/unknownFirst=%t", batchCount, unknownFirst), func(t *testing.T) {
				mockey.PatchConvey("a later admitted result cannot be hidden", t, func() {
					dr := newOutcomeDeleteRunner(t)
					qn := &mocks.MockQueryNodeClient{}
					var queryCtx context.Context
					mockey.Mock((*mocks.MockQueryNodeClient).QueryStream).To(func(_ *mocks.MockQueryNodeClient, ctx context.Context, _ *querypb.QueryRequest, _ ...grpc.CallOption) (querypb.QueryNode_QueryStreamClient, error) {
						queryCtx = ctx
						return streamrpc.NewLocalQueryClient(ctx), nil
					}).Build()
					received := 0
					mockey.Mock((*streamrpc.LocalQueryClient).Recv).To(func(client *streamrpc.LocalQueryClient) (*internalpb.RetrieveResults, error) {
						if received == batchCount {
							<-client.Context().Done()
							return nil, client.Context().Err()
						}
						received++
						return outcomeDeleteBatch(1), nil
					}).Build()
					unknown := merr.Wrap(merr.ErrServiceWriteOutcomeUnknown, "vchannel=outcome-v1")
					var firstErr, lastErr error = merr.ErrServiceNotReady, unknown
					if unknownFirst {
						firstErr, lastErr = lastErr, firstErr
					}
					var tasks []*DeleteTask
					finished := make(chan error, 1)
					mockey.Mock((*scheduler.DmTaskQueue).Enqueue).To(func(_ *scheduler.DmTaskQueue, task taskmodel.Task) error {
						dt := task.(*DeleteTask)
						tasks = append(tasks, dt)
						switch len(tasks) {
						case 1: // Wait until all target batches are admitted.
						case batchCount:
							tasks[0].Notify(firstErr)
							go func() {
								<-queryCtx.Done()
								// Internal read cancellation must not cancel this admitted write.
								err := dt.TraceCtx().Err()
								dt.Notify(lastErr)
								finished <- err
							}()
						default:
							dt.count = 1
							dt.Notify(nil)
						}
						return nil
					}).Build()
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					err := dr.getStreamingQueryAndDelteFunc(nil, nil)(ctx, 1, qn, "outcome-v1")
					require.Same(t, unknown, err)
					require.NoError(t, <-finished)
					require.Len(t, tasks, batchCount)
					require.Zero(t, dr.count.Load())
					require.NoError(t, ctx.Err())
				})
			})
		}
	}
}

func TestDeleteRunnerReadTermination(t *testing.T) {
	paramtable.Init()
	for _, readErr := range []error{io.EOF, merr.ErrServiceNotReady, context.Canceled} {
		t.Run(readErr.Error(), func(t *testing.T) {
			mockey.PatchConvey("receiver finishes without producing writes", t, func() {
				dr := newOutcomeDeleteRunner(t)
				qn := &mocks.MockQueryNodeClient{}
				mockey.Mock((*mocks.MockQueryNodeClient).QueryStream).To(func(_ *mocks.MockQueryNodeClient, ctx context.Context, _ *querypb.QueryRequest, _ ...grpc.CallOption) (querypb.QueryNode_QueryStreamClient, error) {
					return streamrpc.NewLocalQueryClient(ctx), nil
				}).Build()
				mockey.Mock((*streamrpc.LocalQueryClient).Recv).Return(nil, readErr).Build()
				err := dr.getStreamingQueryAndDelteFunc(nil, nil)(context.Background(), 1, qn, "outcome-v1")
				if readErr == io.EOF {
					require.NoError(t, err)
				} else {
					require.ErrorIs(t, err, readErr)
				}
				require.Zero(t, dr.count.Load())
			})
		})
	}
}

func TestDeleteRunnerCancellationPreservesCompletedOutcome(t *testing.T) {
	paramtable.Init()
	for _, completedUnknown := range []bool{false, true} {
		t.Run(fmt.Sprintf("completedUnknown=%t", completedUnknown), func(t *testing.T) {
			mockey.PatchConvey("caller cancellation does not classify a transaction", t, func() {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				dr := newOutcomeDeleteRunner(t)
				qn := &mocks.MockQueryNodeClient{}
				mockey.Mock((*mocks.MockQueryNodeClient).QueryStream).To(func(_ *mocks.MockQueryNodeClient, queryCtx context.Context, _ *querypb.QueryRequest, _ ...grpc.CallOption) (querypb.QueryNode_QueryStreamClient, error) {
					return streamrpc.NewLocalQueryClient(queryCtx), nil
				}).Build()
				mockey.Mock((*streamrpc.LocalQueryClient).Recv).Return(outcomeDeleteBatch(1), nil).Build()
				unknown := merr.Wrap(merr.ErrServiceWriteOutcomeUnknown, "vchannel=outcome-v1")
				mockey.Mock((*scheduler.DmTaskQueue).Enqueue).To(func(_ *scheduler.DmTaskQueue, task taskmodel.Task) error {
					if completedUnknown {
						task.Notify(unknown)
					}
					cancel()
					return nil
				}).Build()
				err := dr.getStreamingQueryAndDelteFunc(nil, nil)(ctx, 1, qn, "outcome-v1")
				if completedUnknown {
					require.Same(t, unknown, err)
				} else {
					require.ErrorIs(t, err, context.Canceled)
					require.NotErrorIs(t, err, merr.ErrServiceWriteOutcomeUnknown)
				}
			})
		})
	}
}
