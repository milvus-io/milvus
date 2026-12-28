package meta

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
)

func TestReplicaSnapshot(t *testing.T) {
	pb := &querypb.Replica{ID: 1, ResourceGroup: "rg", Nodes: []int64{4}}
	replica := NewReplica(pb)
	pb.Nodes[0] = 5
	replica.GetNodes()[0] = 6
	assert.Equal(t, int64(1), replica.GetID())
	assert.Equal(t, "rg", replica.GetResourceGroup())
	assert.Equal(t, []int64{4}, replica.GetNodes())
	assert.True(t, replica.IsQueryVisible())
	assert.Equal(t, commonpb.LoadPriority_HIGH, replica.LoadPriority())
	assert.Equal(t, commonpb.LoadPriority_LOW, NewReplicaWithPriority(pb, commonpb.LoadPriority_LOW).LoadPriority())
}
