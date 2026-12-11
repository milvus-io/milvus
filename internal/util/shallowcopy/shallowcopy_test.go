package shallowcopy

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
)

func TestMessageSharesPayloadAndOwnsTopLevelFields(t *testing.T) {
	src := &internalpb.SearchRequest{Topk: 2, Base: &commonpb.MsgBase{Properties: map[string]string{"a": "b"}}, PartitionIDs: []int64{1, 2}, PlaceholderGroup: []byte{9}}
	src.ProtoReflect().SetUnknown([]byte{0xa0, 0x06, 0x01})
	dst := Message(src)
	assert.True(t, proto.Equal(src, dst))
	assert.NotSame(t, src, dst)
	assert.Same(t, src.Base, dst.Base)
	assert.Same(t, &src.PartitionIDs[0], &dst.PartitionIDs[0])
	assert.Same(t, &src.PlaceholderGroup[0], &dst.PlaceholderGroup[0])
	assert.Same(t, &src.ProtoReflect().GetUnknown()[0], &dst.ProtoReflect().GetUnknown()[0])
	dst.Topk = 4
	dst.PartitionIDs = nil
	assert.EqualValues(t, 2, src.Topk)
	assert.Len(t, src.PartitionIDs, 2)
	base := Message(src.Base)
	assert.Equal(t, src.Base.Properties, base.Properties)
	base.Properties["check"] = "shared"
	assert.Equal(t, "shared", src.Base.Properties["check"])
	base.Properties = nil
	assert.Equal(t, "b", src.Base.Properties["a"])
	assert.True(t, proto.Equal(&internalpb.SearchRequest{}, Message((*internalpb.SearchRequest)(nil))))
}
