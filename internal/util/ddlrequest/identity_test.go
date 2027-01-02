package ddlrequest

import (
	"context"
	"encoding/base64"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/rootcoordpb"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func send(t *testing.T, ctx context.Context, method string, id int64) Identity {
	t.Helper()
	out, err := Outgoing(ctx, method, &datapb.FlushRequest{CollectionID: id}, true)
	require.NoError(t, err)
	md, _ := metadata.FromOutgoingContext(out)
	identity, _, err := Incoming(metadata.NewIncomingContext(ctx, md))
	require.NoError(t, err)
	return identity
}

func TestDDLProxyIdentity(t *testing.T) {
	const flush = datapb.DataCoord_Flush_FullMethodName
	ctx := t.Context()
	var call context.Context
	_, err := ProxyInterceptor(ctx, &milvuspb.FlushRequest{}, &grpc.UnaryServerInfo{FullMethod: "/milvus.proto.milvus.MilvusService/Flush"}, func(c context.Context, req any) (any, error) {
		call = c
		return nil, nil
	})
	require.NoError(t, err)
	original := send(t, call, flush, 10)
	require.True(t, original.Valid())
	require.Equal(t, original, send(t, call, flush, 10))
	require.NotEqual(t, original, send(t, Ingress(ctx, "Flush", nil), flush, 10))
	require.Zero(t, send(t, ctx, flush, 10))
	require.Zero(t, send(t, call, "/other/Flush", 10))
	require.Zero(t, send(t, WithStep(Ingress(ctx, "Search", nil), "s"), flush, 10))
	require.NotEqual(t, send(t, WithStep(call, "first"), flush, 10), send(t, WithStep(call, "second"), flush, 10))
	require.NotEqual(t, original.Key, send(t, call, datapb.DataCoord_FlushAll_FullMethodName, 10).Key)
	// An incoming internal header must never override the public request.
	user := func(name, db string) context.Context {
		return metadata.NewIncomingContext(ctx, metadata.Pairs(util.HeaderIdempotencyKey, "user-key", header, "forged", util.HeaderAuthorize, base64.StdEncoding.EncodeToString([]byte(name+":pw")), util.HeaderDBName, db))
	}
	truncate := &milvuspb.TruncateCollectionRequest{DbName: "sales", CollectionName: "orders"}
	cut := func(db string) Identity {
		return send(t, Ingress(user("u", db), "TruncateCollection", truncate), rootcoordpb.RootCoord_TruncateCollection_FullMethodName, 10)
	}
	sales := cut("sales")
	require.True(t, sales.Valid())
	require.Equal(t, sales, cut("default"))
	truncate.DbName = "archive"
	require.NotEqual(t, sales.Key, cut("sales").Key)
	cred := &milvuspb.UpdateCredentialRequest{Username: "alice"}
	credential := func(db string) Identity {
		return send(t, Ingress(user("u", db), "UpdateCredential", cred), rootcoordpb.RootCoord_UpdateCredential_FullMethodName, 0)
	}
	require.True(t, credential("sales").Valid())
	require.Equal(t, credential("sales"), credential("default"))
	flushAll := func(db string) Identity {
		return send(t, Ingress(user("u", db), "FlushAll", &milvuspb.FlushAllRequest{}), datapb.DataCoord_FlushAll_FullMethodName, 0)
	}
	require.True(t, flushAll("sales").Valid())
	require.Equal(t, flushAll("sales"), flushAll("default"))
	req := &milvuspb.FlushRequest{Base: &commonpb.MsgBase{MsgID: 1}, CollectionNames: []string{"a"}}
	first := send(t, Ingress(user("u", "db"), "Flush", req), flush, 10)
	req.Base.MsgID++
	require.Equal(t, first, send(t, Ingress(user("u", "db"), "Flush", req), flush, 10))
	require.NotEqual(t, first.Key, send(t, Ingress(user("v", "db"), "Flush", req), flush, 10).Key)
	require.NotEqual(t, first.Key, send(t, Ingress(user("u", "db2"), "Flush", req), flush, 10).Key)
	require.NotEqual(t, first.Digest, send(t, Ingress(user("u", "db"), "Flush", req), flush, 11).Digest)
	req.CollectionNames = []string{"b"}
	changed := send(t, Ingress(user("u", "db"), "Flush", req), flush, 10)
	require.Equal(t, first.Key, changed.Key)
	require.NotEqual(t, first.Digest, changed.Digest)
	rest := Ingress(user("u", "db"), "v2/CreateIndex", map[string]string{"a": "b"})
	require.True(t, send(t, rest, datapb.DataCoord_CreateIndex_FullMethodName, 0).Valid())
	bad := Ingress(user("u", "db"), "v2/CreateIndex", func() {})
	_, err = Outgoing(bad, flush, nil, true)
	require.Error(t, err)
	expired := Ingress(ctx, "Flush", nil)
	expired.Value(rootKey{}).(root).attempts.Insert(flush, firstAttempt{replay: true})
	_, err = Outgoing(expired, flush, nil, true)
	require.Error(t, err)
	_, err = Outgoing(WithStep(expired, "next"), flush, nil, true)
	require.NoError(t, err)
}

func TestDDLBinding(t *testing.T) {
	op := &Operation{Identity: Identity{Key: hash("key"), Digest: hash("parameters")}}
	require.NoError(t, Prepare(t.Context(), nil))
	ctx := Attach(t.Context(), op)
	require.Same(t, op, Current(ctx))
	response := &datapb.FlushResponse{FlushTs: 100}
	require.NoError(t, Prepare(ctx, response))
	id, data, err := ParseBinding(op.Binding())
	require.NoError(t, err)
	require.Equal(t, op.Identity, id)
	var replay datapb.FlushResponse
	require.NoError(t, proto.Unmarshal(data, &replay))
	require.True(t, proto.Equal(response, &replay))
	for _, invalid := range []string{"", op.Key + ":" + strings.Repeat("z", 64) + ":", op.Binding() + "!"} {
		_, _, err = ParseBinding(invalid)
		require.Error(t, err)
	}
	for _, value := range []string{"malformed", "a:b:c", op.Key + ":" + op.Digest + ":0", fmt.Sprintf("%s:%s:%d", op.Key, op.Digest, time.Now().Add(2*Retention).UnixMilli())} {
		_, _, err = Incoming(metadata.NewIncomingContext(ctx, metadata.Pairs(header, value)))
		require.Error(t, err)
	}
	require.ErrorIs(t, Conflict(), merr.ErrParameterInvalid)
}

func TestDDLImportIdentity(t *testing.T) {
	ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(util.HeaderIdempotencyKey, "import"))
	input := &internalpb.ImportRequestInternal{
		CollectionID: 10, CollectionName: "old", PartitionIDs: []int64{2, 1},
		Files:   []*internalpb.ImportFile{{Paths: []string{"a"}}},
		Options: []*commonpb.KeyValuePair{{Key: "b", Value: "1"}, {Key: "a", Value: "2"}},
	}
	sendImport := func(name string) Identity {
		out, err := Outgoing(Ingress(ctx, name, input), datapb.DataCoord_ImportV2_FullMethodName, input, true)
		require.NoError(t, err)
		md, ok := metadata.FromOutgoingContext(out)
		require.True(t, ok)
		id, _, err := Incoming(metadata.NewIncomingContext(ctx, md))
		require.NoError(t, err)
		return id
	}
	first := sendImport("ImportV2")
	require.Equal(t, "b", input.Options[0].GetKey())
	require.EqualValues(t, 2, input.PartitionIDs[0])
	input.CollectionName = "renamed"
	input.Options[0], input.Options[1] = input.Options[1], input.Options[0]
	input.PartitionIDs = []int64{1, 2}
	require.Equal(t, first, sendImport("/rest/Import"))
	input.Files[0].Paths[0] = "b"
	changed := sendImport("ImportV2")
	require.Equal(t, first.Key, changed.Key)
	require.NotEqual(t, first.Digest, changed.Digest)
	input.CollectionID++
	require.NotEqual(t, first.Key, sendImport("ImportV2").Key)
	input.CollectionID--
	ctx = metadata.NewIncomingContext(t.Context(), metadata.Pairs(util.HeaderIdempotencyKey, "import",
		util.HeaderAuthorize, base64.StdEncoding.EncodeToString([]byte("other:pw"))))
	require.NotEqual(t, changed.Key, sendImport("ImportV2").Key)
}

func TestDDLMixedVersions(t *testing.T) {
	for _, supports := range []bool{false, true} {
		method := datapb.DataCoord_CreateSnapshot_FullMethodName
		ctx := Ingress(t.Context(), "CreateSnapshot", nil)
		for range 2 {
			out, err := Outgoing(ctx, method, nil, supports)
			require.NoError(t, err)
			md, _ := metadata.FromOutgoingContext(out)
			require.Equal(t, supports, len(md.Get(header)) == 1)
		}
		_, err := Outgoing(ctx, method, nil, !supports)
		require.ErrorContains(t, err, "capability changed")
		// Only a retry of this step is unsafe across a version change.
		_, err = Outgoing(WithStep(ctx, "second"), method, nil, !supports)
		require.NoError(t, err)
		_, err = Outgoing(ctx, datapb.DataCoord_CreateIndex_FullMethodName, nil, !supports)
		require.NoError(t, err)
		// Read-only calls never opt in, even on the replacement connection.
		out, err := Outgoing(ctx, datapb.DataCoord_DescribeSnapshot_FullMethodName, nil, !supports)
		require.NoError(t, err)
		require.Same(t, ctx, out)
	}
}

func TestDDLResolvedTargets(t *testing.T) {
	grant := &milvuspb.OperatePrivilegeRequest{Entity: &milvuspb.GrantEntity{DbName: "db", ObjectName: "before"}}
	require.Equal(t, "db", requestDatabase(t.Context(), "OperatePrivilege", grant))
	before := target(grant)
	grant.Entity.ObjectName = "after"
	require.NotEqual(t, before, target(grant))
	grant.Entity.ObjectName, grant.Entity.DbName = "before", "other"
	require.NotEqual(t, before, target(grant))
	require.NotEqual(t, target(&datapb.RestoreSnapshotRequest{SourceCollectionId: 1}), target(&datapb.RestoreSnapshotRequest{SourceCollectionId: 2}))
	index := &indexpb.CreateIndexRequest{CollectionID: 1, FieldID: 100}
	field := target(index)
	index.FieldID++
	require.NotEqual(t, field, target(index))
	req := &querypb.ReleasePartitionsRequest{CollectionID: 1, PartitionIDs: []int64{20, 10}}
	original := target(req)
	require.Equal(t, []int64{20, 10}, req.GetPartitionIDs())
	require.Equal(t, original, target(&querypb.LoadPartitionsRequest{CollectionID: 1, PartitionIDs: []int64{10, 20}}))
	req.PartitionIDs[0]++
	require.NotEqual(t, original, target(req))
	require.Equal(t, "5", target(&datapb.ExportSnapshotRequest{CollectionId: 5}))
}

func TestDDLCreationResult(t *testing.T) {
	require.NoError(t, BindCreatedCollection(t.Context(), merr.Success()))
	require.ErrorIs(t, BindCreatedCollection(t.Context(), nil), merr.ErrDataIntegrity)
	for _, supports := range []bool{true, false} {
		ctx := Ingress(t.Context(), "CreateCollection", nil)
		_, err := Outgoing(ctx, rootcoordpb.RootCoord_CreateCollection_FullMethodName, nil, supports)
		require.NoError(t, err)
		if !supports {
			require.NoError(t, BindCreatedCollection(ctx, merr.Success()))
			require.NoError(t, CheckCreatedCollection(ctx, 5))
			continue
		}
		for _, value := range []string{"", "0", "-1", "not-a-number"} {
			st := merr.Success()
			st.ExtraInfo = map[string]string{CreatedCollectionID: value}
			require.ErrorIs(t, BindCreatedCollection(ctx, st), merr.ErrDataIntegrity)
		}
	}
}

func TestDDLPreflight(t *testing.T) {
	req := &indexpb.DropIndexRequest{CollectionID: 42}
	method := datapb.DataCoord_DropIndex_FullMethodName
	unkeyed := Ingress(t.Context(), "DropIndex", req)
	require.Nil(t, Lookup(unkeyed, nil))
	_, ok := DropIndexNoop(unkeyed)
	require.False(t, ok)
	ctx := Ingress(metadata.NewIncomingContext(t.Context(), metadata.Pairs(util.HeaderIdempotencyKey, "drop")), "DropIndex", req)
	receive := func(ctx context.Context, mode Mode) Identity {
		out, err := Outgoing(ctx, method, req, true)
		require.NoError(t, err)
		md, ok := metadata.FromOutgoingContext(out)
		require.True(t, ok)
		id, received, err := Incoming(metadata.NewIncomingContext(t.Context(), md))
		require.NoError(t, err)
		require.Equal(t, mode, received)
		return id
	}
	original := receive(ctx, "")
	require.Nil(t, Lookup(ctx, func(ctx context.Context) (*commonpb.Status, error) {
		require.Equal(t, original, receive(ctx, LookupOnly))
		return LookupMiss(), nil
	}))
	noop, ok := DropIndexNoop(ctx)
	require.True(t, ok)
	require.Equal(t, original, receive(noop, RecordNoop))
	req.IndexName = "new"
	require.Equal(t, original, receive(ctx, ""))
	req.CollectionID++
	require.NotEqual(t, original, receive(ctx, ""))
	require.ErrorIs(t, merr.Error(Lookup(ctx, func(context.Context) (*commonpb.Status, error) {
		return nil, merr.ErrServiceUnavailable
	})), merr.ErrServiceUnavailable)
	require.Error(t, merr.Error(Lookup(ctx, func(context.Context) (*commonpb.Status, error) {
		return nil, nil
	})))
	require.False(t, RecordNoop.Allowed(rootcoordpb.RootCoord_DropCollection_FullMethodName))
	require.False(t, LookupOnly.Allowed(datapb.DataCoord_Flush_FullMethodName))
	require.ErrorIs(t, LookupOnly.CheckReply(nil), merr.ErrDataIntegrity)
	require.ErrorIs(t, LookupOnly.CheckReply(merr.Success()), merr.ErrDataIntegrity)
	require.ErrorIs(t, RecordNoop.CheckReply(LookupMiss()), merr.ErrDataIntegrity)
	require.NoError(t, LookupOnly.CheckReply(LookupMiss()))
	require.NoError(t, RecordNoop.CheckReply(merr.Status(merr.ErrIoFailed)))
	st := merr.Success()
	RecordNoop.Confirm(st)
	require.ErrorIs(t, LookupOnly.CheckReply(st), merr.ErrDataIntegrity)
	require.NoError(t, RecordNoop.CheckReply(st))
	require.Empty(t, st.GetExtraInfo())
}

func TestDDLConcurrentSteps(t *testing.T) {
	md := metadata.Pairs("other", "value")
	ctx := Ingress(metadata.NewOutgoingContext(t.Context(), md), "Flush", nil)
	const method = datapb.DataCoord_Flush_FullMethodName
	type attempt struct {
		id  Identity
		err error
	}
	results := make(chan attempt, 16)
	for i := range cap(results) {
		go func() {
			out, err := Outgoing(WithStep(ctx, fmt.Sprint(i%2)), method, nil, true)
			if err != nil {
				results <- attempt{err: err}
				return
			}
			wire, _ := metadata.FromOutgoingContext(out)
			id, _, err := Incoming(metadata.NewIncomingContext(ctx, wire))
			results <- attempt{id, err}
		}()
	}
	counts := map[Identity]int{}
	for range cap(results) {
		res := <-results
		require.NoError(t, res.err)
		counts[res.id]++
	}
	require.Len(t, counts, 2)
	for _, count := range counts {
		require.Equal(t, 8, count)
	}
	require.Equal(t, metadata.Pairs("other", "value"), md)
}
