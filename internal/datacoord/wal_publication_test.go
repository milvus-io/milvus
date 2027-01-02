package datacoord

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/coordinator/snmanager"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/balance"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type publisherBalancer struct {
	balancer.Balancer
	nodes map[int64]*types.StreamingNodeInfoWithResourceGroup
	err   error
}

func (b *publisherBalancer) GetAllStreamingNodes(context.Context) (map[int64]*types.StreamingNodeInfoWithResourceGroup, error) {
	return b.nodes, b.err
}

func TestSaveBinlogPathsDistinguishesWALOwnership(t *testing.T) {
	unavailable := merr.WrapErrChannelNotAvailable("v1")
	for _, tc := range []struct {
		name        string
		dropped     bool
		owner       int64
		lookupErr   error
		version     string
		sessionErr  error
		balancerErr error
		invalidPath bool
		want        error
	}{
		{name: "retired channel", dropped: true, lookupErr: context.DeadlineExceeded, want: merr.ErrChannelNotFound},
		{name: "owner changed", owner: 2, want: merr.ErrChannelMisrouted},
		{name: "assignment unavailable", lookupErr: unavailable, want: merr.ErrChannelNotAvailable},
		{name: "legacy draining", version: "3.0.8", lookupErr: unavailable, want: merr.ErrChannelNotFound},
		{name: "legacy replaced", version: "3.0.8", owner: 2, want: merr.ErrChannelNotFound},
		{name: "recovering writer", version: "3.1.0-beta", lookupErr: unavailable, want: merr.ErrChannelNotAvailable},
		{name: "modern replaced", version: "3.1.0-beta", owner: 2, want: merr.ErrChannelMisrouted},
		{name: "session lookup failed", version: "3.0.8", sessionErr: context.Canceled, owner: 2, want: merr.ErrChannelMisrouted},
		{name: "balancer unavailable during version lookup", balancerErr: context.Canceled, lookupErr: unavailable, want: merr.ErrChannelNotAvailable},
		{name: "current legacy writer must validate binlogs", version: "3.0.8", owner: 1, invalidPath: true, want: merr.ErrDataIntegrity},
		{name: "lookup timeout", lookupErr: context.DeadlineExceeded, want: context.DeadlineExceeded},
		{name: "current owner reaches segment lookup", owner: 1, want: merr.ErrSegmentNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			b := &publisherBalancer{nodes: map[int64]*types.StreamingNodeInfoWithResourceGroup{
				1: {Version: tc.version}, 2: {Version: "3.1.0-beta"},
			}, err: tc.sessionErr}
			defer mockey.Mock(balance.GetWithContext).When(func(c context.Context) bool {
				return c == ctx
			}).Return(b, tc.balancerErr).Build().UnPatch()
			s := &Server{meta: &meta.Meta{}}
			s.stateCode.Store(commonpb.StateCode_Healthy)
			var checkpoint *msgpb.MsgPosition
			if tc.dropped {
				checkpoint = &msgpb.MsgPosition{Timestamp: funcutil.DroppedChannelCheckpointTimestamp}
			}
			patchCP := mockey.Mock((*meta.Meta).GetChannelCheckpoint).Return(checkpoint).Build()
			defer patchCP.UnPatch()
			lookups := 0
			patchOwner := mockey.Mock((*snmanager.StreamingNodeManager).GetLatestWALLocated).To(func(_ *snmanager.StreamingNodeManager, _ context.Context, _ string) (int64, error) {
				lookups++
				return tc.owner, tc.lookupErr
			}).Build()
			defer patchOwner.UnPatch()
			patchSegment := mockey.Mock((*meta.Meta).GetSegment).Return(nil).Build()
			defer patchSegment.UnPatch()
			req := &datapb.SaveBinlogPathsRequest{
				Base: &commonpb.MsgBase{SourceID: 1}, Channel: "v1", SegmentID: 10, SegLevel: datapb.SegmentLevel_L1,
			}
			if tc.invalidPath {
				req.Field2BinlogPaths = []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: "insert/not-an-id"}}}}
			}
			status, err := s.SaveBinlogPaths(ctx, req)
			require.NoError(t, err)
			// Compare the encoded result as well: ownership survives the RPC wire.
			require.Equal(t, merr.Code(tc.want), status.GetCode())
			if tc.dropped {
				require.Zero(t, lookups)
			} else {
				require.Equal(t, 1, lookups)
			}
		})
	}
}
