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

package metacache

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/mocks"
	streamingstatus "github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/rootcoordpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestSplitDescribeRefreshUsesCoherentImage(t *testing.T) {
	root := mocks.NewMockMixCoordClient(t)
	cache, err := NewMetaCache(root)
	require.NoError(t, err)
	defer cache.Close()
	probe := &milvuspb.DescribeCollectionResponse{Status: merr.Success(), CollectionID: 12, RoutingModulus: 2, UpdateTimestamp: 1}
	fresh := &milvuspb.DescribeCollectionResponse{Status: merr.Success(), DbName: "db", CollectionID: 12, RoutingModulus: 2, UpdateTimestamp: 2, VirtualChannelNames: []string{"a", "b"}, Schema: &schemapb.CollectionSchema{Name: "c", Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}}}}
	image := &etcdpb.ShardRoutingImage{ShardModulus: 2, VirtualChannelNames: []string{"a", "b"}, ShardInfos: []*etcdpb.CollectionShardInfo{{Residues: []uint32{0}}, {Residues: []uint32{1}}}, PublishedShardTopology: &etcdpb.PublishedShardTopology{ReadShardEpoch: 2, ReadVchannels: []string{"a", "b"}}}
	root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(probe, nil).Twice()
	root.EXPECT().DescribeCollectionForRouting(mock.Anything, mock.Anything).Return(&rootcoordpb.DescribeCollectionForRoutingResponse{Collection: fresh, Routing: image}, nil).Once()
	desc, got, err := cache.describeCollection(t.Context(), "db", "c", 0)
	require.NoError(t, err)
	require.Equal(t, uint64(2), desc.UpdateTimestamp)
	require.Same(t, image, got)
	root.EXPECT().DescribeCollectionForRouting(mock.Anything, mock.Anything).Return(&rootcoordpb.DescribeCollectionForRoutingResponse{Collection: fresh}, nil).Once()
	_, _, err = cache.describeCollection(t.Context(), "db", "c", 0)
	require.Error(t, err)
}

// The first Prepare publishes both logical children while preserving epoch zero
// and source-only reads. Fill the actual cache used by Insert/Upsert/Drop.
func TestPrepareCachesInitialReadEpoch(t *testing.T) {
	root := mocks.NewMockMixCoordClient(t)
	cache, err := NewMetaCache(root)
	require.NoError(t, err)
	defer cache.Close()
	schema := &schemapb.CollectionSchema{Name: "c", Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}}}
	desc := &milvuspb.DescribeCollectionResponse{Status: merr.Success(), CollectionID: 12, RoutingModulus: 2, DbName: "db", VirtualChannelNames: []string{"s"}, Schema: schema}
	info, err := NewSchemaInfo(schema)
	require.NoError(t, err)
	wal, client := &schemaTestWAL{}, &schemaTestClient{}
	p := mockey.Mock(streaming.WAL).Return(wal).Build()
	defer p.UnPatch()
	p = mockey.Mock((*schemaTestWAL).SchemaClient).Return(client).Build()
	defer p.UnPatch()
	p = mockey.Mock((*schemaTestClient).GetSchemaVersion).Return(info, nil).Build()
	defer p.UnPatch()
	image := &etcdpb.ShardRoutingImage{ShardModulus: 2, VirtualChannelNames: []string{"s", "a", "b"}, ShardInfos: []*etcdpb.CollectionShardInfo{{State: etcdpb.ShardState_ShardSplitSourcePreparing}, {State: etcdpb.ShardState_ShardSplitTargetPreparing, PhysicalWriteVchannel: "s", Residues: []uint32{0}}, {State: etcdpb.ShardState_ShardSplitTargetPreparing, PhysicalWriteVchannel: "s", Residues: []uint32{1}}}, PublishedShardTopology: &etcdpb.PublishedShardTopology{ReadVchannels: []string{"s"}}}
	root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(desc, nil).Twice()
	root.EXPECT().DescribeCollectionForRouting(mock.Anything, mock.Anything).Return(&rootcoordpb.DescribeCollectionForRoutingResponse{Collection: desc, Routing: image}, nil).Twice()
	coll, err := cache.GetCollectionInfo(t.Context(), "db", "c", 12)
	require.NoError(t, err)
	require.Zero(t, coll.ReadShardEpoch)
	require.Equal(t, []string{"s"}, coll.ReadVChannels)
	for _, child := range []string{"a", "b"} {
		require.Equal(t, "s", coll.WriteRoute.Target(child).PhysicalWriteVChannel)
	}
	cache.RemoveCollectionsByID(t.Context(), 12)
	image.PublishedShardTopology.ReadVchannels = nil
	_, err = cache.GetCollectionInfo(t.Context(), "db", "c", 12)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}

func TestMetaCacheFillRetriesLoadSchemaOnRetiredShard(t *testing.T) {
	require.False(t, IsSplitRefusalError(nil))
	require.False(t, IsSplitRefusalError(merr.ErrCollectionNotFound))
	require.True(t, IsSplitRefusalError(streamingstatus.NewShardFenced("retired")))
	require.True(t, IsSplitRefusalError(streamingstatus.NewRoutingStale("stale")))

	root := mocks.NewMockMixCoordClient(t)
	cache, err := NewMetaCache(root)
	require.NoError(t, err)
	defer cache.Close()
	schema := &schemapb.CollectionSchema{Name: "c", Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}}}
	staleDesc := &milvuspb.DescribeCollectionResponse{Status: merr.Success(), CollectionID: 12, RoutingModulus: 2, DbName: "db", VirtualChannelNames: []string{"s"}, Schema: schema, UpdateTimestamp: 1}
	freshDesc := &milvuspb.DescribeCollectionResponse{Status: merr.Success(), CollectionID: 12, RoutingModulus: 2, DbName: "db", VirtualChannelNames: []string{"a", "b"}, Schema: schema, UpdateTimestamp: 2}
	staleImage := &etcdpb.ShardRoutingImage{ShardModulus: 2, VirtualChannelNames: []string{"s", "a", "b"}, ShardInfos: []*etcdpb.CollectionShardInfo{{State: etcdpb.ShardState_ShardFenced}, {Residues: []uint32{0}}, {Residues: []uint32{1}}}, PublishedShardTopology: &etcdpb.PublishedShardTopology{ReadVchannels: []string{"s"}}}
	freshImage := &etcdpb.ShardRoutingImage{ShardModulus: 2, VirtualChannelNames: []string{"a", "b"}, ShardInfos: []*etcdpb.CollectionShardInfo{{Residues: []uint32{0}}, {Residues: []uint32{1}}}, PublishedShardTopology: &etcdpb.PublishedShardTopology{ReadShardEpoch: 1, ReadVchannels: []string{"a", "b"}}}
	info, err := NewSchemaInfo(schema)
	require.NoError(t, err)
	wal, client := &schemaTestWAL{}, &schemaTestClient{}
	p := mockey.Mock(streaming.WAL).Return(wal).Build()
	defer p.UnPatch()
	p = mockey.Mock((*schemaTestWAL).SchemaClient).Return(client).Build()
	defer p.UnPatch()
	var seen []string
	p = mockey.Mock((*schemaTestClient).GetSchemaVersion).To(func(_ *schemaTestClient, _ context.Context, req streaming.GetSchemaVersionRequest) (*SchemaInfo, error) {
		seen = append(seen, req.VChannel)
		if req.VChannel == "s" {
			return nil, streamingstatus.NewShardFenced("retired source")
		}
		return info, nil
	}).Build()
	defer p.UnPatch()
	root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(staleDesc, nil).Once()
	root.EXPECT().DescribeCollectionForRouting(mock.Anything, mock.Anything).Return(&rootcoordpb.DescribeCollectionForRoutingResponse{Collection: staleDesc, Routing: staleImage}, nil).Once()
	root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(freshDesc, nil).Once()
	root.EXPECT().DescribeCollectionForRouting(mock.Anything, mock.Anything).Return(&rootcoordpb.DescribeCollectionForRoutingResponse{Collection: freshDesc, Routing: freshImage}, nil).Once()

	coll, err := cache.GetCollectionInfo(t.Context(), "db", "c", 12)
	require.NoError(t, err)
	require.Equal(t, []string{"s", "a"}, seen)
	require.Equal(t, []string{"a", "b"}, coll.VChannels)
	require.Equal(t, uint64(1), coll.ReadShardEpoch)
}
