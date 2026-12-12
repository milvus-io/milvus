package shard

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/metastore/kv/streamingcoord"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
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

type splitFenceMultiRecord struct {
	kv.MetaKv
	values map[string]string
	errs   map[string]error
}

func (s splitFenceMultiRecord) Load(_ context.Context, key string) (string, error) {
	if err := s.errs[key]; err != nil {
		return "", err
	}
	v, ok := s.values[key]
	if !ok {
		return "", merr.ErrIoKeyNotFound
	}
	return v, nil
}

func TestOriginalSplitFenceRejectsDelayedFenceAcrossDoubleRoleChange(t *testing.T) {
	cfgPrimaryC1 := &commonpb.ReplicateConfiguration{
		Clusters: []*commonpb.MilvusCluster{
			{ClusterId: "c1", Pchannels: []string{"p1"}},
			{ClusterId: "c2", Pchannels: []string{"q1"}},
		},
		CrossClusterTopology: []*commonpb.CrossClusterTopology{
			{SourceClusterId: "c1", TargetClusterId: "c2"},
		},
	}
	cfgPrimaryC2 := &commonpb.ReplicateConfiguration{
		Clusters: []*commonpb.MilvusCluster{
			{ClusterId: "c1", Pchannels: []string{"p1"}},
			{ClusterId: "c2", Pchannels: []string{"q1"}},
		},
		CrossClusterTopology: []*commonpb.CrossClusterTopology{
			{SourceClusterId: "c2", TargetClusterId: "c1"},
		},
	}
	v1, err := metautil.ShardSplitTopologyVersion(cfgPrimaryC1, 1)
	require.NoError(t, err)
	require.NotZero(t, v1)

	task := &datapb.ShardSplitTaskInfo{
		CollectionId:             8,
		TaskId:                   42,
		SourceVchannel:           "src",
		TargetVchannels:          []string{"a", "b"},
		State:                    datapb.ShardSplitTaskState_ShardSplitFencing,
		FenceAttempt:             datapb.ShardSplitFenceAttempt_ShardSplitFenceIssued,
		ReplicateTopologyVersion: v1,
	}
	taskRaw, err := proto.Marshal(task)
	require.NoError(t, err)

	marshalCfg := func(cfg *commonpb.ReplicateConfiguration, rev uint64) string {
		raw, err := proto.Marshal(&streamingpb.ReplicateConfigurationMeta{
			ReplicateConfiguration: cfg,
			LocalRevision:          rev,
		})
		require.NoError(t, err)
		return string(raw)
	}

	taskKey := metautil.ShardSplitTaskKey(8, 42)
	store := splitFenceMultiRecord{
		values: map[string]string{
			taskKey:                                  string(taskRaw),
			streamingcoord.ReplicateConfigurationKey: marshalCfg(cfgPrimaryC1, 1),
		},
		errs: map[string]error{},
	}

	// Matching revision 1 on c1 is accepted.
	require.NoError(t, checkOriginalSplitFence(t.Context(), store, 8, 42, "src", task.TargetVchannels))

	// Demotion to c2 (LocalRevision=2) rejects delayed fence.
	store.values[streamingcoord.ReplicateConfigurationKey] = marshalCfg(cfgPrimaryC2, 2)
	require.ErrorContains(t, checkOriginalSplitFence(t.Context(), store, 8, 42, "src", task.TargetVchannels), "replication topology changed")

	// Re-promotion back to c1 (c1 -> c2 -> c1, LocalRevision=3) still rejects
	// the delayed fence even though cluster topology equals cfgPrimaryC1 and
	// the etcd task still shows Fencing/Issued.
	store.values[streamingcoord.ReplicateConfigurationKey] = marshalCfg(cfgPrimaryC1, 3)
	require.ErrorContains(t, checkOriginalSplitFence(t.Context(), store, 8, 42, "src", task.TargetVchannels), "replication topology changed")

	// Standalone task (ReplicateTopologyVersion=0) rejects a delayed fence if
	// replication was enabled after the task started.
	standaloneTask := proto.CloneOf(task)
	standaloneTask.ReplicateTopologyVersion = 0
	standaloneRaw, err := proto.Marshal(standaloneTask)
	require.NoError(t, err)
	store.values[taskKey] = string(standaloneRaw)
	require.ErrorContains(t, checkOriginalSplitFence(t.Context(), store, 8, 42, "src", task.TargetVchannels), "replication topology changed")

	// Transient etcd error reading ReplicateConfigurationKey propagates as retriable.
	store.values[taskKey] = string(taskRaw)
	store.errs[streamingcoord.ReplicateConfigurationKey] = merr.ErrServiceUnavailable
	require.ErrorIs(t, checkOriginalSplitFence(t.Context(), store, 8, 42, "src", task.TargetVchannels), merr.ErrServiceUnavailable)
}
