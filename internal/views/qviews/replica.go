package qviews

import "github.com/milvus-io/milvus/pkg/v3/proto/viewpb"

// ReplicaSnapshot is a replacement routing hint. Valid distinguishes an empty candidate
// set from disconnected/uninitialized state. Replicas are owned by the receiver.
type ReplicaSnapshot struct {
	Replicas []Replica
	Valid    bool
}

// Replica describes a shard in the subscribed VChannel. A serving maximum or a
// failed maximum is a routing hint, not the version pinned by a particular query.
// Value fields keep snapshots independent without retaining mutable protobufs.
type Replica struct {
	ReplicaID            int64
	MaxUpViewVersion     QueryViewVersion
	MaxFailedViewVersion QueryViewVersion
}

func ReplicasFromProto(snapshot *viewpb.VChannelReplicas) []Replica {
	replicas := make([]Replica, len(snapshot.GetReplicas()), len(snapshot.GetReplicas())+len(snapshot.GetFailedReplicas()))
	for i, entry := range snapshot.GetReplicas() {
		replicas[i] = Replica{ReplicaID: entry.GetReplicaId(), MaxUpViewVersion: FromProtoQueryViewVersion(entry.GetMaxUpViewVersion())}
	}
	for _, entry := range snapshot.GetFailedReplicas() {
		replicas = append(replicas, Replica{ReplicaID: entry.GetReplicaId(), MaxFailedViewVersion: FromProtoQueryViewVersion(entry.GetMaxFailedViewVersion())})
	}
	return replicas
}
