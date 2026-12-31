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

package adaptor_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/idempotency"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/lock"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/redo"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/replicate"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/registry"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
)

func TestPreparingSplitWALRejectsStaleSourceAndSilentTarget(t *testing.T) {
	walimplstest.Reset()
	initResourceForTest(t)
	message.RegisterDefaultWALName(message.WALNameTest)
	opener, err := registry.MustGetBuilder(
		message.WALNameTest,
		idempotency.NewInterceptorBuilder(),
		redo.NewInterceptorBuilder(),
		lock.NewInterceptorBuilder(),
		replicate.NewInterceptorBuilder(),
		timetick.NewInterceptorBuilder(),
		shard.NewInterceptorBuilder(),
	).Build()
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
		_, e := w.Append(ctx, message.NewPrepareShardSplitMessageBuilderV2().WithVChannel(vc).WithHeader(&message.PrepareShardSplitMessageHeader{
			CollectionId:         1,
			SplitTaskId:          2,
			SourceVchannel:       s,
			TargetVchannels:      targets,
			ShardModulus:         2,
			FirstTargetResidues:  []uint32{0},
			SecondTargetResidues: []uint32{1},
		}).WithBody(&message.PrepareShardSplitMessageBody{Schema: schema, PartitionIds: []int64{2}}).MustBuildMutable())
		require.NoError(t, e)
	}
	prepare(source, s)
	prepare(target, a)

	// CurrentWrite schema query returns self-contained split state on preparing source and ShardFenced on silent target.
	type walSchemaReader interface {
		GetCollectionSchema(context.Context, *streamingpb.StreamingNodeGetCollectionSchemaRequest) (*streamingpb.StreamingNodeGetCollectionSchemaResponse, error)
	}
	srcWriteResp, err := wal.Unwrap(source).(walSchemaReader).GetCollectionSchema(ctx, &streamingpb.StreamingNodeGetCollectionSchemaRequest{
		Vchannel: s,
		Selector: &streamingpb.StreamingNodeGetCollectionSchemaRequest_CurrentWrite{CurrentWrite: true},
	})
	require.NoError(t, err)
	require.Equal(t, streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_SOURCE_PREPARING, srcWriteResp.GetVchannelState())
	require.EqualValues(t, 2, srcWriteResp.GetSplit().GetShardModulus())
	require.Equal(t, []uint32{0}, srcWriteResp.GetSplit().GetFirstTargetResidues())
	require.Equal(t, []uint32{1}, srcWriteResp.GetSplit().GetSecondTargetResidues())

	_, err = wal.Unwrap(target).(walSchemaReader).GetCollectionSchema(ctx, &streamingpb.StreamingNodeGetCollectionSchemaRequest{
		Vchannel: a,
		Selector: &streamingpb.StreamingNodeGetCollectionSchemaRequest_CurrentWrite{CurrentWrite: true},
	})
	require.True(t, status.AsStreamingError(err).IsShardFenced())
	remove := func(w wal.WAL, vc string, target *message.SplitTarget) error {
		b := message.NewDeleteMessageBuilderV1().WithVChannel(vc).WithHeader(&message.DeleteMessageHeader{CollectionId: 1}).WithBody(&msgpb.DeleteRequest{CollectionID: 1})
		if target != nil {
			b = b.WithSplitTarget(target)
		}
		_, e := w.Append(ctx, b.MustBuildMutable())
		return e
	}
	// Untagged DML on preparing source returns RoutingStale; tagged DML succeeds.
	require.True(t, status.AsStreamingError(remove(source, s, nil)).IsRoutingStale())
	require.NoError(t, remove(source, s, &message.SplitTarget{Ordinal: 0, Vchannel: a}))

	// Silent preparing target rejects DML and BeginTxn with ShardFenced.
	require.True(t, status.AsStreamingError(remove(target, a, nil)).IsShardFenced())
	_, err = target.Append(ctx, message.NewBeginTxnMessageBuilderV2().WithVChannel(a).WithHeader(&message.BeginTxnMessageHeader{}).WithBody(&message.BeginTxnMessageBody{}).MustBuildMutable())
	require.True(t, status.AsStreamingError(err).IsShardFenced())

	// Ordinary collection ManualFlush succeeds on preparing targets.
	_, err = target.Append(ctx, message.NewManualFlushMessageBuilderV2().WithUnreplicable().WithVChannel(a).WithHeader(&message.ManualFlushMessageHeader{CollectionId: 1}).WithBody(&message.ManualFlushMessageBody{}).MustBuildMutable())
	require.NoError(t, err)
}
