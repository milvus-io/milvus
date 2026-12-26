package sqscheduler

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

func TestNQSignatureSegmentScan(t *testing.T) {
	req := &querypb.SearchRequest{Req: &internalpb.SearchRequest{PartitionIDs: []int64{33, 34}, SerializedExprPlan: []byte{1}}, DmlChannels: []string{"v1"}}
	check := func(want bool, mutate func(*querypb.SearchRequest)) {
		t.Helper()
		other := proto.CloneOf(req)
		mutate(other)
		a, b := makeNQSignature(req, nil), makeNQSignature(other, nil)
		require.Equal(t, want, a.equal(b))
		if want {
			require.Equal(t, a.hash, b.hash)
		}
	}
	check(true, func(r *querypb.SearchRequest) {
		r.Req.PartitionIDs = []int64{34}
		r.SegmentIDs = []int64{99}
		r.DmlChannels = nil
		r.Req.DbID++
		r.Req.CollectionID++
		r.Req.DslType++
		r.Req.Username = "another user"
		r.Req.Base = nil
		r.Req.Topk++
		r.Req.Nq++
		r.Req.GuaranteeTimestamp++
		r.Req.EntityTtlPhysicalTime++
		r.Req.ProtoReflect().SetUnknown([]byte{0xf8, 0x7f, 1})
	})
	for _, change := range []func(*querypb.SearchRequest){
		func(r *querypb.SearchRequest) { r.FilterOnly = true },
		func(r *querypb.SearchRequest) { r.EnableExprCache = true },
		func(r *querypb.SearchRequest) { r.Req.ConsistencyLevel = commonpb.ConsistencyLevel_Bounded },
		func(r *querypb.SearchRequest) { r.Req.MvccTimestamp++ },
		func(r *querypb.SearchRequest) { r.Req.CollectionTtlTimestamps++ },
		func(r *querypb.SearchRequest) { r.Req.SerializedExprPlan[0]++ },
	} {
		check(false, change)
	}
}

func TestNQSignatureEffectiveTTL(t *testing.T) {
	schema := &schemapb.CollectionSchema{Properties: []*commonpb.KeyValuePair{{Key: common.CollectionTTLFieldKey, Value: "expires_at"}}}
	req := &querypb.SearchRequest{Req: &internalpb.SearchRequest{MvccTimestamp: tsoutil.ComposeTS(42, 7), CollectionTtlTimestamps: 13}}
	implicit := makeNQSignature(req, schema)
	req.Req.EntityTtlPhysicalTime = 42000
	explicit := makeNQSignature(req, schema)
	require.True(t, implicit.equal(explicit))
	require.Equal(t, implicit.hash, explicit.hash)
	req.Req.EntityTtlPhysicalTime++
	require.False(t, implicit.equal(makeNQSignature(req, schema)))
	req.Req.EntityTtlPhysicalTime = 0
	req.Req.CollectionTtlTimestamps++
	require.False(t, implicit.equal(makeNQSignature(req, schema)))
}
