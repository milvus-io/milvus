package shards

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/splitstate"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
)

func TestRecoveredWriteSchemaSnapshot(t *testing.T) {
	manager := &shardManagerImpl{collections: newCollectionInfosFromWritePathRecovery(map[string]moduleapi.VChannelWritePathRecoveryState{
		"p_1v0": {
			CollectionID: 1, VChannel: "p_1v0", Schema: &schemapb.CollectionSchema{Version: 3, Name: "before"}, SchemaTimeTick: 42,
		},
	})}
	snapshot, err := manager.GetWriteSchema(1, "p_1v0")
	require.NoError(t, err)
	require.EqualValues(t, 3, snapshot.Version)
	require.EqualValues(t, 42, manager.collections[1].Schema.CheckpointTimeTick)
	snapshot.Name = "after"
	again, err := manager.GetWriteSchema(1, "p_1v0")
	require.NoError(t, err)
	require.Equal(t, "before", again.Name)
	_, err = manager.GetWriteSchema(1, "p_1v1")
	require.True(t, status.AsStreamingError(err).IsUnrecoverable())
	_, err = manager.GetWriteSchema(2, "p_1v0")
	require.True(t, status.AsStreamingError(err).IsUnrecoverable())

	manager.splits = map[string]splitstate.State{
		"p_1v9": {
			VChannelState: streamingpb.VChannelState_VCHANNEL_STATE_SPLITTED,
			Split:         &streamingpb.VChannelSplitState{SourceVchannel: "p_1v9", SplitTaskId: 7},
		},
	}
	_, err = manager.GetWriteSchema(1, "p_1v9")
	require.True(t, status.AsStreamingError(err).IsShardFenced())
	require.True(t, status.AsStreamingError(err).IsUnrecoverable())
}
