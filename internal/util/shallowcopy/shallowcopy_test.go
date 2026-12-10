package shallowcopy

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
)

func TestShallowCopySearchRequest(t *testing.T) {
	t.Run("nil input", func(t *testing.T) {
		assert.Nil(t, ShallowCopySearchRequest(nil, 1))
	})

	t.Run("copies all fields and sets targetID", func(t *testing.T) {
		src := &internalpb.SearchRequest{
			Base:                    &commonpb.MsgBase{TargetID: 100, SourceID: 200},
			ReqID:                   1,
			DbID:                    2,
			CollectionID:            3,
			SchemaVersion:           7,
			PartitionIDs:            []int64{10, 20},
			Dsl:                     "dsl",
			PlaceholderGroup:        []byte("placeholder"),
			SerializedExprPlan:      []byte("plan"),
			OutputFieldsId:          []int64{1, 2},
			MvccTimestamp:           100,
			Nq:                      5,
			Topk:                    10,
			MetricType:              "L2",
			IgnoreGrowing:           true,
			Username:                "user",
			IsAdvanced:              true,
			Offset:                  5,
			GroupByFieldId:          7,
			GroupByFieldIds:         []int64{7, 9},
			GroupSize:               3,
			FieldId:                 8,
			IsTopkReduce:            true,
			IsRecallEvaluation:      true,
			IsIterator:              true,
			AnalyzerName:            "analyzer",
			CollectionTtlTimestamps: 999,
			EntityTtlPhysicalTime:   888,
			CollectSearchReadUsage:  true,
			SearchReadFieldIds:      []int64{101, 101},
		}

		dst := ShallowCopySearchRequest(src, 42)

		// Base is new with correct TargetID
		assert.Equal(t, int64(42), dst.Base.TargetID)
		// Original Base not modified
		assert.Equal(t, int64(100), src.Base.TargetID)

		// Scalar fields copied
		assert.Equal(t, src.ReqID, dst.ReqID)
		assert.Equal(t, src.CollectionID, dst.CollectionID)
		assert.Equal(t, src.SchemaVersion, dst.SchemaVersion)
		assert.Equal(t, src.Nq, dst.Nq)
		assert.Equal(t, src.Topk, dst.Topk)
		assert.Equal(t, src.IsIterator, dst.IsIterator)
		assert.Equal(t, src.AnalyzerName, dst.AnalyzerName)
		assert.Equal(t, src.EntityTtlPhysicalTime, dst.EntityTtlPhysicalTime)

		// Slices share underlying array (shallow copy)
		assert.Equal(t, src.PartitionIDs, dst.PartitionIDs)
		assert.Equal(t, src.PlaceholderGroup, dst.PlaceholderGroup)
		assert.Equal(t, src.SerializedExprPlan, dst.SerializedExprPlan)
		assert.Equal(t, src.GroupByFieldIds, dst.GroupByFieldIds)
		assert.True(t, dst.GetCollectSearchReadUsage())
		assert.Equal(t, src.GetSearchReadFieldIds(), dst.GetSearchReadFieldIds())
	})
}

func TestShallowCopyRetrieveRequest(t *testing.T) {
	t.Run("nil input", func(t *testing.T) {
		assert.Nil(t, ShallowCopyRetrieveRequest(nil, 1))
	})

	t.Run("copies all fields and sets targetID", func(t *testing.T) {
		src := &internalpb.RetrieveRequest{
			Base:                    &commonpb.MsgBase{TargetID: 100},
			ReqID:                   1,
			CollectionID:            3,
			SchemaVersion:           7,
			PartitionIDs:            []int64{10, 20},
			SerializedExprPlan:      []byte("plan"),
			OutputFieldsId:          []int64{1, 2},
			MvccTimestamp:           100,
			Limit:                   50,
			IgnoreGrowing:           true,
			IsCount:                 true,
			Username:                "user",
			IsIterator:              true,
			CollectionTtlTimestamps: 999,
			EntityTtlPhysicalTime:   888,
			QueryLabel:              "query",
			CollectQueryReadUsage:   true,
			QueryReadFieldIds:       []int64{10},
		}

		dst := ShallowCopyRetrieveRequest(src, 42)
		assert.True(t, dst.GetCollectQueryReadUsage())
		assert.Equal(t, src.GetQueryReadFieldIds(), dst.GetQueryReadFieldIds())

		assert.Equal(t, int64(42), dst.Base.TargetID)
		assert.Equal(t, int64(100), src.Base.TargetID)
		assert.Equal(t, src.ReqID, dst.ReqID)
		assert.Equal(t, src.CollectionID, dst.CollectionID)
		assert.Equal(t, src.SchemaVersion, dst.SchemaVersion)
		assert.Equal(t, src.Limit, dst.Limit)
		assert.Equal(t, src.IsIterator, dst.IsIterator)
		assert.Equal(t, src.EntityTtlPhysicalTime, dst.EntityTtlPhysicalTime)
		assert.Equal(t, src.QueryLabel, dst.QueryLabel)
		assert.Equal(t, src.PartitionIDs, dst.PartitionIDs)
	})
}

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
