package shallowcopy

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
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

func TestShallowCopyLoadSegmentsRequest(t *testing.T) {
	assert.Nil(t, ShallowCopyLoadSegmentsRequest(nil))

	src := &querypb.LoadSegmentsRequest{}
	populateAllProtoFields(src)
	dst := ShallowCopyLoadSegmentsRequest(src)

	require.True(t, proto.Equal(src, dst))
	assert.NotSame(t, src, dst)
	assert.Same(t, src.GetBase(), dst.GetBase())
	assert.Same(t, src.GetInfos()[0], dst.GetInfos()[0])
	assert.Same(t, src.GetSchema(), dst.GetSchema())
	assert.Same(t, src.GetIndexInfoList()[0], dst.GetIndexInfoList()[0])
}

func TestShallowCopySegmentLoadInfo(t *testing.T) {
	assert.Nil(t, ShallowCopySegmentLoadInfo(nil))

	src := &querypb.SegmentLoadInfo{}
	populateAllProtoFields(src)
	dst := ShallowCopySegmentLoadInfo(src)

	require.True(t, proto.Equal(src, dst))
	assert.NotSame(t, src, dst)
	assert.Same(t, src.GetBinlogPaths()[0], dst.GetBinlogPaths()[0])
	assert.Same(t, src.GetIndexInfos()[0], dst.GetIndexInfos()[0])
	assert.Same(t, src.GetStats(), dst.GetStats())
}

func TestShallowCopyFieldIndexInfo(t *testing.T) {
	assert.Nil(t, ShallowCopyFieldIndexInfo(nil))

	src := &querypb.FieldIndexInfo{}
	populateAllProtoFields(src)
	dst := ShallowCopyFieldIndexInfo(src)

	require.True(t, proto.Equal(src, dst))
	assert.NotSame(t, src, dst)
	assert.Same(t, src.GetIndexParams()[0], dst.GetIndexParams()[0])
	assert.True(t, &src.IndexFilePaths[0] == &dst.IndexFilePaths[0])
}
