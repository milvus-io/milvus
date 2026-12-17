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

package metastore

import (
	"context"
	"reflect"
	"strconv"

	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// WALTopologyType is the model type of WAL replica topologies, values of
// *streamingpb.WALReplicaTopology stored with proto.Marshal at
// streamingcoord-meta/wal-topology/{pchannel}, unchanged from the typed
// catalog. A record must name its pchannel and carry a positive revision,
// or it fails closed.
var WALTopologyType = func() *ModelType {
	t := protoModelType("streamingcoord-meta/wal-topology/{}",
		func(v *streamingpb.WALReplicaTopology) []string { return []string{v.GetPchannel()} })
	decode := t.Unmarshal
	t.Unmarshal = func(coordinate []string, value []byte) (any, error) {
		v, err := decode(coordinate, value)
		if err != nil {
			return nil, err
		}
		if v.(*streamingpb.WALReplicaTopology).GetRevision() <= 0 {
			return nil, merr.WrapErrDataIntegrityMsg("invalid WAL replica topology revision")
		}
		return v, nil
	}
	t.CheckCoordinate = true
	return RegisterModelType(t)
}()

// WALTopologyRevision is the revision fence of a pchannel's topology,
// stored as a bare decimal at
// streamingcoord-meta/wal-topology-revision/{pchannel}, outside the
// topology directory.
type WALTopologyRevision struct {
	PChannel string
	Revision int64
}

// WALTopologyRevisionType is the model type of WALTopologyRevision.
var WALTopologyRevisionType = RegisterModelType(ModelType{
	Layout: "streamingcoord-meta/wal-topology-revision/{}",
	GoType: reflect.TypeOf((*WALTopologyRevision)(nil)),
	Coordinate: func(v any) []string {
		return []string{v.(*WALTopologyRevision).PChannel}
	},
	Marshal: func(v any) ([]byte, error) {
		return []byte(strconv.FormatInt(v.(*WALTopologyRevision).Revision, 10)), nil
	},
	Unmarshal: func(coordinate []string, value []byte) (any, error) {
		revision, err := strconv.ParseInt(string(value), 10, 64)
		if err != nil {
			return nil, merr.WrapErrDataIntegrity(err, "invalid WAL topology revision")
		}
		return &WALTopologyRevision{PChannel: coordinate[0], Revision: revision}, nil
	},
})

// SaveWALTopology returns the actions that publish next, replacing
// previous, as one write: the topology, guarded by previous (or by its
// absence when previous has no revision), and its revision fence; the
// guard makes Update commit them in one txn. The guard compares the stored
// bytes with proto.Marshal(previous), as the typed catalog did: a stale
// coordinator cannot restore an old membership after a new leader has
// published.
func SaveWALTopology(previous, next *streamingpb.WALReplicaTopology) []UpdateAction {
	topology := UpdateAction{Type: ActionAdd, Entry: next}.If(NotExist())
	if previous.GetRevision() > 0 {
		topology = save(next).If(Equals(previous))
	}
	return []UpdateAction{
		topology,
		save(&WALTopologyRevision{PChannel: next.GetPchannel(), Revision: next.GetRevision()}),
	}
}

// GetWALTopology reads the topology of pchannel. A missing one fails with
// an error matching merr.ErrIoKeyNotFound.
func GetWALTopology(ctx context.Context, c GenericCatalog, pchannel string) (*streamingpb.WALReplicaTopology, error) {
	v, _, err := c.Get(ctx, WALTopologyType, []string{pchannel})
	if err != nil {
		return nil, err
	}
	return v.(*streamingpb.WALReplicaTopology), nil
}

// ListWALTopologies returns every topology by pchannel.
func ListWALTopologies(ctx context.Context, c GenericCatalog) (map[string]*streamingpb.WALReplicaTopology, error) {
	topologies, err := ListValues[*streamingpb.WALReplicaTopology](ctx, c, WALTopologyType, nil)
	if err != nil {
		return nil, err
	}
	result := make(map[string]*streamingpb.WALReplicaTopology, len(topologies))
	for _, t := range topologies {
		result[t.GetPchannel()] = t
	}
	return result, nil
}
