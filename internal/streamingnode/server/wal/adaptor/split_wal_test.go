package adaptor_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/idempotency"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/lock"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/redo"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/replicate"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/registry"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

func TestPreparingSplitWALRejectsStaleSourceAndSilentTarget(t *testing.T) {
	walimplstest.Reset()
	initResourceForTest(t)
	message.RegisterDefaultWALName(message.WALNameTest)
	opener, err := registry.MustGetBuilder(message.WALNameTest, idempotency.NewInterceptorBuilder(), redo.NewInterceptorBuilder(), lock.NewInterceptorBuilder(), replicate.NewInterceptorBuilder(), timetick.NewInterceptorBuilder(), shard.NewInterceptorBuilder()).Build()
	require.NoError(t, err)
	defer opener.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	const s = "p_1v0"
	const a = "q_1v3"
	targets := []string{a, "r_1v4"}
	schema := &schemapb.CollectionSchema{Name: "split"}
	open := func(p string) wal.WAL {
		w, err := opener.Open(ctx, &wal.OpenOption{Channel: types.PChannelInfo{Name: p, Term: 1, AccessMode: types.AccessModeRW}, DisableFlusher: true})
		require.NoError(t, err)
		return w
	}
	source := open("p")
	defer source.Close()
	target := open("q")
	defer target.Close()
	_, err = source.Append(ctx, message.NewCreateCollectionMessageBuilderV1().WithVChannel(s).WithHeader(&message.CreateCollectionMessageHeader{CollectionId: 1, PartitionIds: []int64{2}}).WithBody(&msgpb.CreateCollectionRequest{CollectionSchema: schema}).MustBuildMutable())
	require.NoError(t, err)
	prepare := func(w wal.WAL, vc string) {
		_, e := w.Append(ctx, message.NewPrepareSplitMessageBuilderV2().WithVChannel(vc).WithHeader(&message.PrepareSplitMessageHeader{CollectionId: 1, SplitTaskId: 2, SourceVchannel: s, TargetVchannels: targets}).WithBody(&message.PrepareSplitMessageBody{Schema: schema, PartitionIds: []int64{2}}).MustBuildMutable())
		require.NoError(t, e)
	}
	prepare(source, s)
	prepare(target, a)
	remove := func(w wal.WAL, vc string, ordinal *uint32, tag string) error {
		_, e := w.Append(ctx, message.NewDeleteMessageBuilderV1().WithVChannel(vc).WithHeader(&message.DeleteMessageHeader{CollectionId: 1, SplitTargetOrdinal: ordinal, SplitTargetVchannel: tag}).WithBody(&msgpb.DeleteRequest{CollectionID: 1}).MustBuildMutable())
		return e
	}
	require.True(t, status.AsStreamingError(remove(source, s, nil, "")).IsRoutingStale())
	require.True(t, status.AsStreamingError(remove(target, a, nil, "")).IsShardFenced())
	_, err = target.Append(ctx, message.NewBeginTxnMessageBuilderV2().WithVChannel(a).WithHeader(&message.BeginTxnMessageHeader{}).WithBody(&message.BeginTxnMessageBody{}).MustBuildMutable())
	require.True(t, status.AsStreamingError(err).IsShardFenced())

	// Ordinary collection ManualFlush succeeds on preparing targets, while split preflush is fenced.
	_, err = target.Append(ctx, message.NewManualFlushMessageBuilderV2().WithUnreplicable().WithVChannel(a).WithHeader(&message.ManualFlushMessageHeader{CollectionId: 1}).WithBody(&message.ManualFlushMessageBody{}).MustBuildMutable())
	require.NoError(t, err)
	_, err = target.Append(ctx, message.NewManualFlushMessageBuilderV2().WithVChannel(a).WithHeader(&message.ManualFlushMessageHeader{CollectionId: 1, SplitTaskId: 2, SplitPreflushRound: 1}).WithBody(&message.ManualFlushMessageBody{}).MustBuildMutable())
	require.True(t, status.AsStreamingError(err).IsShardFenced())

	// After source shard retirement, ordinary unreplicable ManualFlush degrades to a no-op,
	// while GetCollectionSchema and RunAnalyzer return SHARD_FENCED so Proxy refreshes topology.
	armed, err := proto.Marshal(&datapb.ShardSplitTaskInfo{
		CollectionId:    1,
		TaskId:          2,
		SourceVchannel:  s,
		TargetVchannels: targets,
		State:           datapb.ShardSplitTaskState_ShardSplitFencing,
		FenceAttempt:    datapb.ShardSplitFenceAttempt_ShardSplitFenceIssued,
	})
	require.NoError(t, err)
	require.NoError(t, resource.Resource().MetaKV().Save(ctx, metautil.ShardSplitTaskKey(1, 2), string(armed)))
	fenced, err := source.Append(ctx, message.NewFenceSplitMessageBuilderV2().WithVChannel(s).WithHeader(&message.FenceSplitMessageHeader{CollectionId: 1, SplitTaskId: 2, SourceVchannel: s, TargetVchannels: targets}).WithBody(&message.FenceSplitMessageBody{}).MustBuildMutable())
	require.NoError(t, err)
	_, err = source.Append(ctx, message.NewActivateSplitMessageBuilderV2().WithVChannel(s).WithHeader(&message.ActivateSplitMessageHeader{CollectionId: 1, SplitTaskId: 2, SourceVchannel: s, TargetVchannels: targets, FenceTimeTick: fenced.TimeTick}).WithBody(&message.ActivateSplitMessageBody{}).MustBuildMutable())
	require.NoError(t, err)
	_, err = source.Append(ctx, message.NewRetireSplitShardMessageBuilderV2().WithVChannel(s).WithHeader(&message.RetireSplitShardMessageHeader{CollectionId: 1, SplitTaskId: 2, SourceVchannel: s}).WithBody(&message.RetireSplitShardMessageBody{}).MustBuildMutable())
	require.NoError(t, err)

	_, err = source.Append(ctx, message.NewManualFlushMessageBuilderV2().WithUnreplicable().WithVChannel(s).WithHeader(&message.ManualFlushMessageHeader{CollectionId: 1}).WithBody(&message.ManualFlushMessageBody{}).MustBuildMutable())
	require.NoError(t, err)
	metaWAL, ok := source.(interface {
		GetCollectionSchema(context.Context, *streamingpb.StreamingNodeGetCollectionSchemaRequest) (*streamingpb.StreamingNodeGetCollectionSchemaResponse, error)
		RunAnalyzer(context.Context, *streamingpb.StreamingNodeRunAnalyzerRequest) (*streamingpb.StreamingNodeRunAnalyzerResponse, error)
	})
	require.True(t, ok)
	_, err = metaWAL.GetCollectionSchema(ctx, &streamingpb.StreamingNodeGetCollectionSchemaRequest{
		Vchannel: s,
		Selector: &streamingpb.StreamingNodeGetCollectionSchemaRequest_CurrentWrite{CurrentWrite: true},
	})
	require.True(t, status.AsStreamingError(err).IsShardFenced())
	_, err = metaWAL.RunAnalyzer(ctx, &streamingpb.StreamingNodeRunAnalyzerRequest{
		Placeholder: [][]byte{[]byte("hello")},
		Source:      &streamingpb.StreamingNodeRunAnalyzerRequest_FieldAnalyzer{FieldAnalyzer: &streamingpb.StreamingFieldAnalyzer{CollectionId: 1, Vchannel: s, FieldId: 101}},
		Operation:   &streamingpb.StreamingNodeRunAnalyzerRequest_Tokenize{Tokenize: &streamingpb.TokenizeOptions{}},
	})
	require.True(t, status.AsStreamingError(err).IsShardFenced())
}
