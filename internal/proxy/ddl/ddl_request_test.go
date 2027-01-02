package ddl

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	grpcmixcoordclient "github.com/milvus-io/milvus/internal/distributed/mixcoord/client"
	"github.com/milvus-io/milvus/internal/util/ddlrequest"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/rootcoordpb"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestDDLCreateCollectionBinding(t *testing.T) {
	ctx := ddlrequest.Ingress(t.Context(), "v1/CreateCollection", nil)
	st := merr.Success()
	st.ExtraInfo = map[string]string{ddlrequest.CreatedCollectionID: "42", "other": "keep"}
	defer mockey.Mock((*grpcmixcoordclient.Client).CreateCollection).Return(st, nil).Build().UnPatch()
	create := &CreateCollectionTask{mixCoord: &grpcmixcoordclient.Client{}, CreateCollectionRequest: &milvuspb.CreateCollectionRequest{}}
	require.NoError(t, create.Execute(ctx))
	require.Equal(t, map[string]string{"other": "keep"}, create.Result().GetExtraInfo())
	require.NoError(t, ddlrequest.CheckCreatedCollection(ctx, 42))

	// No index or load was attempted on the original collection. The
	// binding must protect both tasks even without a receipt of their own.
	base := baseTask{MetaCache: &MetaCache{}}
	defer mockey.Mock((*MetaCache).GetCollectionID).Return(int64(43), nil).Build().UnPatch()
	index := &CreateIndexTask{baseTask: base, req: &milvuspb.CreateIndexRequest{CollectionName: "reused"}}
	require.ErrorIs(t, index.PreExecute(ddlrequest.WithStep(ctx, "1")), merr.ErrParameterInvalid)
	load := &LoadCollectionTask{baseTask: base, LoadCollectionRequest: &milvuspb.LoadCollectionRequest{CollectionName: "reused"}}
	require.ErrorIs(t, load.Execute(ctx), merr.ErrParameterInvalid)
}

func TestDDLAlterLoadedCollection(t *testing.T) {
	ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(util.HeaderIdempotencyKey, "alter"))
	base := baseTask{MetaCache: &MetaCache{}}
	client := &grpcmixcoordclient.Client{}
	info := &collectionInfo{Schema: &schemaInfo{CollectionSchema: &schemapb.CollectionSchema{Name: "orders"}}}
	defer mockey.Mock((*MetaCache).GetCollectionID).Return(int64(42), nil).Build().UnPatch()
	defer mockey.Mock((*MetaCache).GetCollectionInfo).Return(info, nil).Build().UnPatch()
	defer mockey.Mock(isCollectionLoaded).Return(true, nil).Build().UnPatch()
	params := []*commonpb.KeyValuePair{{Key: common.MmapEnabledKey, Value: "true"}}
	alter := &milvuspb.AlterCollectionRequest{CollectionName: "orders", Properties: params}
	index := &milvuspb.AlterIndexRequest{CollectionName: "orders", IndexName: "vec", ExtraParams: params}
	for _, tc := range []struct {
		reply   *commonpb.Status
		wantErr error
	}{
		{merr.Success(), nil},
		{ddlrequest.LookupMiss(), merr.ErrCollectionLoaded},
		{merr.Status(ddlrequest.Conflict()), merr.ErrParameterInvalid},
	} {
		func() {
			collectionRPC := mockey.Mock((*grpcmixcoordclient.Client).AlterCollection).Return(tc.reply, nil).Build()
			defer collectionRPC.UnPatch()
			indexRPC := mockey.Mock((*grpcmixcoordclient.Client).AlterIndex).Return(tc.reply, nil).Build()
			defer indexRPC.UnPatch()
			collectionTask := &AlterCollectionTask{baseTask: base, mixCoord: client, AlterCollectionRequest: alter}
			indexTask := &AlterIndexTask{baseTask: base, mixCoord: client, req: index}
			collectionCtx := ddlrequest.Ingress(ctx, "AlterCollection", alter)
			indexCtx := ddlrequest.Ingress(ctx, "AlterIndex", index)
			require.ErrorIs(t, collectionTask.PreExecute(collectionCtx), tc.wantErr)
			require.ErrorIs(t, indexTask.PreExecute(indexCtx), tc.wantErr)
			if tc.wantErr == nil {
				require.NoError(t, collectionTask.Execute(collectionCtx))
				require.NoError(t, indexTask.Execute(indexCtx))
			}
			require.Equal(t, 1, collectionRPC.Times())
			require.Equal(t, 1, indexRPC.Times())
		}()
	}
}

func TestDDLPartitionPublished(t *testing.T) {
	st := merr.Success()
	st.ExtraInfo = map[string]string{ddlrequest.PartitionPublished: "true", "other": "keep"}
	resp := &rootcoordpb.CreatePartitionResponse{Status: st, PartitionID: 86}
	defer mockey.Mock((*grpcmixcoordclient.Client).CreatePartitionV2).Return(resp, nil).Build().UnPatch()
	// There is no meta cache here. Even if the collection name has been
	// reused, a completed callback must not trigger a second lookup or sync.
	task := &CreatePartitionTask{mixCoord: &grpcmixcoordclient.Client{}, CreatePartitionRequest: &milvuspb.CreatePartitionRequest{CollectionName: "reused"}}
	require.NoError(t, task.Execute(t.Context()))
	require.True(t, merr.Ok(task.result))
	require.Equal(t, map[string]string{"other": "keep"}, task.result.ExtraInfo)
}

func TestDDLFlushAliases(t *testing.T) {
	req := &milvuspb.FlushRequest{CollectionNames: []string{"a", "alias", "b"}}
	ctx := ddlrequest.Ingress(metadata.NewIncomingContext(t.Context(), metadata.Pairs(util.HeaderIdempotencyKey, "batch")), "Flush", req)
	aliasID := int64(10)
	task := &FlushTask{baseTask: baseTask{MetaCache: &MetaCache{}}, FlushRequest: req, ctx: ctx, mixCoord: &grpcmixcoordclient.Client{}}
	defer mockey.Mock((*MetaCache).GetCollectionID).To(func(_ *MetaCache, _ context.Context, _, name string) (int64, error) {
		if name == "alias" {
			return aliasID, nil
		}
		if name == "b" {
			return 11, nil
		}
		return 10, nil
	}).Build().UnPatch()
	var ids []ddlrequest.Identity
	defer mockey.Mock((*grpcmixcoordclient.Client).Flush).To(func(_ *grpcmixcoordclient.Client, ctx context.Context, req *datapb.FlushRequest, _ ...grpc.CallOption) (*datapb.FlushResponse, error) {
		out, err := ddlrequest.Outgoing(ctx, datapb.DataCoord_Flush_FullMethodName, req, true)
		require.NoError(t, err)
		md, _ := metadata.FromOutgoingContext(out)
		id, _, err := ddlrequest.Incoming(metadata.NewIncomingContext(ctx, md))
		require.True(t, id.Valid())
		ids = append(ids, id)
		return &datapb.FlushResponse{Status: merr.Success()}, err
	}).Build().UnPatch()
	require.NoError(t, task.Execute(ctx))
	require.Len(t, ids, 3)
	require.Equal(t, ids[0], ids[1])
	require.NotEqual(t, ids[0].Key, ids[2].Key)
	// The first collection is unchanged, but the second name now
	// targets a different object. Detect this on the very first step.
	aliasID = 12
	require.NoError(t, task.Execute(ctx))
	require.Len(t, ids, 6)
	require.Equal(t, ids[0].Key, ids[3].Key)
	require.NotEqual(t, ids[0].Digest, ids[3].Digest)
	require.NotEqual(t, ids[3].Key, ids[4].Key)
}
