//go:build test && dynamic

package viewquery

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

func TestSearchHitProofBindsViewAndRow(t *testing.T) {
	key := [32]byte{1}
	req := &viewpb.SearchOnViewRequest{ShardId: testShardID().IntoProto(), Version: testVersion().IntoProto(), Mvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 90, TransformingTimetick: 80}, LegacyReq: &internalpb.SearchRequest{CollectionID: 7, SchemaVersion: 2}}
	loc := &internalpb.SearchHitLocations{SegmentIds: []int64{42, 42}, SegmentOffsets: []int64{8, 9}}
	require.NoError(t, signSearchHits(key, req, loc))
	proof := func(id, off int64) []byte {
		mac, err := hitSigner(key, req.ShardId, req.Version, req.Mvcc, 7, 2)
		require.NoError(t, err)
		return rowProof(mac, id, off)
	}
	require.Equal(t, loc.RowProofs[0], proof(42, 8))
	require.Equal(t, loc.RowProofs[1], proof(42, 9))
	require.NotEqual(t, loc.RowProofs[0], proof(42, 9))
	require.NotEqual(t, loc.RowProofs[0], proof(43, 8))
	req.Mvcc.GrowingTimetick++
	require.NotEqual(t, loc.RowProofs[0], proof(42, 8))
	req.Mvcc.GrowingTimetick--
	key[0]++
	require.NotEqual(t, loc.RowProofs[0], proof(42, 8))
}
