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

package snapshot

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/datacoord/meta"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
)

func TestSnapshotRestoresSplitResiduesWithPhysicalSegmentMapping(t *testing.T) {
	source := []string{"right", "sibling", "left"}
	targets := []string{"target2", "target0", "target1"}
	src := &datapb.SnapshotShardRouting{ShardModulus: 4, ChannelResidues: map[string]*datapb.Uint32List{"right": {Values: []uint32{2}}, "left": {Values: []uint32{0}}, "sibling": {Values: []uint32{1, 3}}}}
	m, err := snapshotChannelMapping(source, targets)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"left": "target0", "right": "target1", "sibling": "target2"}, m)
	got, err := remapSnapshotRouting(src, m, targets)
	require.NoError(t, err)
	require.Equal(t, src.ShardModulus, got.ShardModulus)
	for source, target := range m {
		require.True(t, proto.Equal(src.ChannelResidues[source], got.ChannelResidues[target]))
	}
	got.ChannelResidues["target0"].Values[0] = 3
	require.EqualValues(t, 0, src.ChannelResidues["left"].Values[0])
	_, err = snapshotChannelMapping(source, targets[:2])
	require.Error(t, err)
	for _, invalid := range []func(*datapb.SnapshotShardRouting){
		func(x *datapb.SnapshotShardRouting) { x.ShardModulus = 0 },
		func(x *datapb.SnapshotShardRouting) { delete(x.ChannelResidues, "left") },
		func(x *datapb.SnapshotShardRouting) { x.ChannelResidues["left"].Values = nil },
		func(x *datapb.SnapshotShardRouting) { x.ChannelResidues["left"].Values = []uint32{2} },
	} {
		bad := proto.CloneOf(src)
		invalid(bad)
		_, err = remapSnapshotRouting(bad, m, targets)
		require.Error(t, err)
	}
}

func TestBuildChannelMappingEnforcesShardModulusAndResidueIsomorphism(t *testing.T) {
	ctx := t.Context()
	makeManager := func(coll *meta.CollectionInfo) *Manager {
		return &Manager{
			meta: meta.NewMetaWithCollections(coll),
			getChannelsByCollectionID: func(context.Context, int64) ([]meta.RWChannel, error) {
				live := coll.DDLChannels()
				out := make([]meta.RWChannel, len(live))
				for i, name := range live {
					out[i] = &meta.ChannelMeta{Name: name}
				}
				return out, nil
			},
		}
	}

	splitSnapshot := &snapshotstorage.SnapshotData{
		Collection: &datapb.CollectionDescription{
			VirtualChannelNames: []string{"a_100v2", "b_100v3", "c_100v1"},
			ShardRouting: &datapb.SnapshotShardRouting{
				ShardModulus: 4,
				ChannelResidues: map[string]*datapb.Uint32List{
					"a_100v2": {Values: []uint32{0}},
					"b_100v3": {Values: []uint32{2}},
					"c_100v1": {Values: []uint32{1, 3}},
				},
			},
		},
		Segments: []*datapb.SegmentDescription{{SegmentId: 1, ChannelName: "a_100v2"}},
	}

	// 1. Isomorphic split->split restore matches by residue set even when target channel names sort in inverted order and target has a retired shard.
	isomorphicTarget := &meta.CollectionInfo{
		ID:            200,
		ShardModulus:  4,
		VChannelNames: []string{"retired_200v0", "z_200v2", "m_200v3", "a_200v1"},
		ShardInfos: []*etcdpb.CollectionShardInfo{
			{State: etcdpb.ShardState_ShardRetired},
			{State: etcdpb.ShardState_ShardNormal, Residues: []uint32{0}},
			{State: etcdpb.ShardState_ShardNormal, Residues: []uint32{2}},
			{State: etcdpb.ShardState_ShardNormal, Residues: []uint32{3, 1}},
		},
	}
	mapping, err := makeManager(isomorphicTarget).buildChannelMapping(ctx, splitSnapshot, 200)
	require.NoError(t, err)
	require.Equal(t, map[string]string{
		"a_100v2": "z_200v2",
		"b_100v3": "m_200v3",
		"c_100v1": "a_200v1",
	}, mapping)

	// 2. Split snapshot -> unsplit target with same channel count (3 vs mod 4) must be rejected.
	unsplitTarget := &meta.CollectionInfo{
		ID:            200,
		VChannelNames: []string{"p0_200v0", "p1_200v1", "p2_200v2"},
	}
	_, err = makeManager(unsplitTarget).buildChannelMapping(ctx, splitSnapshot, 200)
	require.ErrorContains(t, err, "shard modulus mismatch")

	// 3. Unsplit snapshot -> split target with same active channel count (3 vs mod 4) must be rejected.
	unsplitSnapshot := &snapshotstorage.SnapshotData{
		Collection: &datapb.CollectionDescription{
			VirtualChannelNames: []string{"p0_100v0", "p1_100v1", "p2_100v2"},
		},
		Segments: []*datapb.SegmentDescription{{SegmentId: 1, ChannelName: "p0_100v0"}},
	}
	_, err = makeManager(isomorphicTarget).buildChannelMapping(ctx, unsplitSnapshot, 200)
	require.ErrorContains(t, err, "cannot restore unsplit snapshot into split target")

	// 4. Same modulus & channel count, but non-isomorphic residue partition ({0,2}, {1}, {3} vs {0}, {2}, {1,3}) must be rejected.
	nonIsomorphicTarget := &meta.CollectionInfo{
		ID:            200,
		ShardModulus:  4,
		VChannelNames: []string{"t0_200v0", "t1_200v1", "t2_200v2"},
		ShardInfos: []*etcdpb.CollectionShardInfo{
			{State: etcdpb.ShardState_ShardNormal, Residues: []uint32{0, 2}},
			{State: etcdpb.ShardState_ShardNormal, Residues: []uint32{1}},
			{State: etcdpb.ShardState_ShardNormal, Residues: []uint32{3}},
		},
	}
	_, err = makeManager(nonIsomorphicTarget).buildChannelMapping(ctx, splitSnapshot, 200)
	require.ErrorContains(t, err, "no isomorphic target shard")

	// 5. Target collection currently in a transitional split state must be rejected.
	midSplitTarget := &meta.CollectionInfo{
		ID:            200,
		ShardModulus:  4,
		VChannelNames: []string{"s_200v0", "u_200v1", "t0_200v2", "t1_200v3"},
		ShardInfos: []*etcdpb.CollectionShardInfo{
			{State: etcdpb.ShardState_ShardSplitSourcePreparing},
			{State: etcdpb.ShardState_ShardNormal, Residues: []uint32{1, 3}},
			{State: etcdpb.ShardState_ShardSplitTargetPreparing, PhysicalWriteVchannel: "s_200v0", Residues: []uint32{0}},
			{State: etcdpb.ShardState_ShardSplitTargetPreparing, PhysicalWriteVchannel: "s_200v0", Residues: []uint32{2}},
		},
	}
	_, err = makeManager(midSplitTarget).buildChannelMapping(ctx, splitSnapshot, 200)
	require.ErrorContains(t, err, "transitional split state")

	// 6. Channel count mismatch, incomplete residue metadata, and invalid source/target routing tables are rejected.
	twoChannelTarget := &meta.CollectionInfo{
		ID:            200,
		ShardModulus:  4,
		VChannelNames: []string{"t0_200v0", "t1_200v1"},
		ShardInfos: []*etcdpb.CollectionShardInfo{
			{State: etcdpb.ShardState_ShardNormal, Residues: []uint32{0, 2}},
			{State: etcdpb.ShardState_ShardNormal, Residues: []uint32{1, 3}},
		},
	}
	_, err = makeManager(twoChannelTarget).buildChannelMapping(ctx, splitSnapshot, 200)
	require.ErrorContains(t, err, "channel count mismatch")

	incompleteSnap := proto.CloneOf(splitSnapshot.Collection)
	delete(incompleteSnap.ShardRouting.ChannelResidues, "a_100v2")
	_, err = makeManager(isomorphicTarget).buildChannelMapping(ctx, &snapshotstorage.SnapshotData{
		Collection: incompleteSnap,
		Segments:   splitSnapshot.Segments,
	}, 200)
	require.ErrorContains(t, err, "incomplete shard residue metadata")

	badSrcSnap := proto.CloneOf(splitSnapshot.Collection)
	badSrcSnap.ShardRouting.ChannelResidues["a_100v2"].Values = []uint32{99}
	_, err = makeManager(isomorphicTarget).buildChannelMapping(ctx, &snapshotstorage.SnapshotData{
		Collection: badSrcSnap,
		Segments:   splitSnapshot.Segments,
	}, 200)
	require.Error(t, err)

	badTarget := &meta.CollectionInfo{
		ID:            200,
		ShardModulus:  4,
		VChannelNames: []string{"t0_200v0", "t1_200v1", "t2_200v2"},
		ShardInfos: []*etcdpb.CollectionShardInfo{
			{State: etcdpb.ShardState_ShardNormal, Residues: []uint32{0}},
			{State: etcdpb.ShardState_ShardNormal, Residues: []uint32{2}},
			{State: etcdpb.ShardState_ShardNormal, Residues: []uint32{99}},
		},
	}
	_, err = makeManager(badTarget).buildChannelMapping(ctx, splitSnapshot, 200)
	require.Error(t, err)
}
