package shard

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

type splitFenceRecord struct {
	kv.MetaKv
	key, value string
	err        error
}

func (s splitFenceRecord) Load(_ context.Context, key string) (string, error) {
	if key != s.key {
		return "", merr.ErrIoKeyNotFound
	}
	return s.value, s.err
}

func TestOriginalSplitFenceRequiresArmedSource(t *testing.T) {
	task := &datapb.ShardSplitTaskInfo{CollectionId: 8, TaskId: 42, SourceVchannel: "src", TargetVchannels: []string{"a", "b"}, State: datapb.ShardSplitTaskState_ShardSplitFencing, FenceAttempt: datapb.ShardSplitFenceAttempt_ShardSplitFenceIssued}
	state := splitFenceRecord{key: metautil.ShardSplitTaskKey(8, 42)}
	call := func(n *datapb.ShardSplitTaskInfo) error {
		v, err := proto.Marshal(n)
		require.NoError(t, err)
		state.value = string(v)
		return checkOriginalSplitFence(t.Context(), state, 8, 42, "src", []string{"a", "b"})
	}
	require.NoError(t, call(task))
	for _, mutate := range []func(*datapb.ShardSplitTaskInfo){
		func(n *datapb.ShardSplitTaskInfo) {
			n.FenceAttempt = datapb.ShardSplitFenceAttempt_ShardSplitFenceNotIssued
		},
		func(n *datapb.ShardSplitTaskInfo) {
			n.FenceAttempt = datapb.ShardSplitFenceAttempt_ShardSplitFenceReconciling
		},
		func(n *datapb.ShardSplitTaskInfo) { n.State = datapb.ShardSplitTaskState_ShardSplitAborting },
		func(n *datapb.ShardSplitTaskInfo) { n.CollectionDropping = true },
		func(n *datapb.ShardSplitTaskInfo) { n.SourceVchannel = "stale" },
		func(n *datapb.ShardSplitTaskInfo) { n.TargetVchannels = []string{"b", "a"} },
		func(n *datapb.ShardSplitTaskInfo) { n.TaskId = 43 },
	} {
		n := proto.CloneOf(task)
		mutate(n)
		require.ErrorContains(t, call(n), "not armed")
	}
	state.err = merr.ErrServiceUnavailable
	require.ErrorIs(t, call(task), merr.ErrServiceUnavailable)
	state.err = merr.ErrIoKeyNotFound
	require.ErrorContains(t, call(task), "does not own")
	state.err = nil
	state.value = "invalid"
	require.Error(t, checkOriginalSplitFence(t.Context(), state, 8, 42, "src", task.TargetVchannels))
}
