package routing

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
)

func TestImportRoutingPinsLogicalBucketsAndWALScope(t *testing.T) {
	table, err := Compile([]string{"s", "other", "a", "b"}, []*etcdpb.CollectionShardInfo{
		{State: etcdpb.ShardState_ShardSplitSourcePreparing},
		{Residues: []uint32{1, 3}},
		{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{0}, PhysicalWriteVchannel: "s"},
		{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{2}, PhysicalWriteVchannel: "s"},
	}, 4)
	require.NoError(t, err)
	route := table.ImportImage()
	require.NoError(t, ValidateImportImage(route))
	require.Equal(t, []string{"other", "a", "b"}, ImportChannels(route, nil))
	require.Equal(t, []string{"other", "s"}, ImportWALChannels(route, nil))
	for i, bucket := range route.ResidueToLogical {
		expected := table.LocateByHash(uint32(i))
		got, err := ImportSegmentRoute(route, route.LogicalVchannels[bucket])
		require.NoError(t, err)
		require.Equal(t, expected.LogicalVChannel, got.LogicalVChannel)
		require.Equal(t, expected.PhysicalWriteVChannel, got.PhysicalWriteVChannel)
	}
	_, err = ImportSegmentRoute(route, "s")
	require.Error(t, err)
	for _, mutate := range []func(*internalpb.ImportShardRouting){
		func(i *internalpb.ImportShardRouting) { i.PhysicalVchannels = nil }, func(i *internalpb.ImportShardRouting) { i.LogicalVchannels[0] = i.LogicalVchannels[1] }, func(i *internalpb.ImportShardRouting) { i.PhysicalVchannels[0] = "" }, func(i *internalpb.ImportShardRouting) { i.ResidueToLogical[0] = 9 }, func(i *internalpb.ImportShardRouting) { i.ResidueToLogical[0] = 0 },
	} {
		bad := proto.CloneOf(route)
		mutate(bad)
		require.Error(t, ValidateImportImage(bad))
	}
	require.NoError(t, ValidateImportImage(nil))
	require.Equal(t, []string{"legacy"}, ImportWALChannels(nil, []string{"legacy"}))
	require.Equal(t, []string{"legacy"}, ImportChannels(nil, []string{"legacy"}))
	out, err := ImportSegmentRoute(nil, "legacy")
	require.NoError(t, err)
	require.False(t, out.Preparing())
}
