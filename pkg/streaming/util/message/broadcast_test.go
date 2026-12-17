package message

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
)

func TestBroadcastResult(t *testing.T) {
	r := BroadcastResult[*CreateDatabaseMessageHeader, *CreateDatabaseMessageBody]{
		Message: nil,
		Results: map[string]*AppendResult{
			"v1":                                  {TimeTick: 1},
			"v2":                                  {TimeTick: 2},
			"abc" + funcutil.ControlChannelSuffix: {TimeTick: 3},
		},
	}

	assert.ElementsMatch(t, []string{"v1", "v2"}, r.GetVChannelsWithoutControlChannel())
	assert.NotNil(t, r.GetControlChannelResult())
	assert.Equal(t, uint64(3), r.GetMaxTimeTick())
}

func TestBroadcastCollectionID(t *testing.T) {
	control := funcutil.GetControlChannel("p")
	index := NewCreateIndexMessageBuilderV2().WithHeader(&CreateIndexMessageHeader{CollectionId: 42}).
		WithBody(&CreateIndexMessageBody{}).WithBroadcast([]string{control}).MustBuildBroadcast()
	assert.EqualValues(t, 42, BroadcastCollectionID(index))
	snapshot := NewCreateSnapshotMessageBuilderV2().WithHeader(&CreateSnapshotMessageHeader{CollectionId: 44, SnapshotId: 45}).
		WithBody(&CreateSnapshotMessageBody{}).WithBroadcast([]string{control, "p_44v0"}, OptBuildBroadcastAckBarrier()).MustBuildBroadcast()
	assert.EqualValues(t, 44, BroadcastCollectionID(snapshot))
	load := NewImportMessageBuilderV1().WithHeader(&ImportMessageHeader{}).
		WithBody(&msgpb.ImportMsg{}).WithBroadcast([]string{control, "p_43v0"}).MustBuildBroadcast()
	assert.EqualValues(t, 43, BroadcastCollectionID(load))
	db := NewCreateDatabaseMessageBuilderV2().WithHeader(&CreateDatabaseMessageHeader{}).
		WithBody(&CreateDatabaseMessageBody{}).WithBroadcast([]string{control}).MustBuildBroadcast()
	assert.Zero(t, BroadcastCollectionID(db))
}
