package meta

import (
	"slices"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
)

// Replica is a read-only snapshot of QueryView replica placement.
type Replica struct {
	id            int64
	resourceGroup string
	nodes         []int64
	loadPriority  commonpb.LoadPriority
}

func NewReplica(replica *querypb.Replica) *Replica {
	return NewReplicaWithPriority(replica, commonpb.LoadPriority_HIGH)
}

func NewReplicaWithPriority(replica *querypb.Replica, priority commonpb.LoadPriority) *Replica {
	return &Replica{
		id:            replica.GetID(),
		resourceGroup: replica.GetResourceGroup(),
		nodes:         slices.Clone(replica.GetNodes()),
		loadPriority:  priority,
	}
}

func (replica *Replica) LoadPriority() commonpb.LoadPriority {
	return replica.loadPriority
}

// QueryView publishes visible replicas in the management snapshot.
func (replica *Replica) IsQueryVisible() bool {
	return true
}

func (replica *Replica) GetID() int64 {
	return replica.id
}

func (replica *Replica) GetResourceGroup() string {
	return replica.resourceGroup
}

func (replica *Replica) GetNodes() []int64 {
	return slices.Clone(replica.nodes)
}
