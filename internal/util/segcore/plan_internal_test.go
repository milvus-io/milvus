package segcore

import (
	"math"
	"sync/atomic"
	"testing"
	"unsafe"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/testutils"
)

func TestNewSearchRequestPlaceholderOwnership(t *testing.T) {
	paramtable.Init()

	const dim = 128
	schema := &schemapb.CollectionSchema{
		Name:   "plan-internal-suite",
		AutoID: false,
		Fields: []*schemapb.FieldSchema{
			{
				FieldID:      100,
				Name:         "pk",
				DataType:     schemapb.DataType_Int64,
				IsPrimaryKey: true,
				AutoID:       false,
			},
			{
				FieldID:  101,
				Name:     "fakevec",
				DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.DimKey, Value: "128"},
				},
			},
		},
	}
	indexMeta := &segcorepb.CollectionIndexMeta{
		IndexMetas: []*segcorepb.FieldIndexMeta{
			{
				CollectionID: 100,
				FieldID:      101,
				IndexName:    "fakevec",
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.DimKey, Value: "128"},
				},
				IndexParams: []*commonpb.KeyValuePair{
					{Key: common.MetricTypeKey, Value: "L2"},
				},
			},
		},
	}
	collection, err := CreateCCollection(&CreateCCollectionRequest{
		CollectionID: 100,
		Schema:       schema,
		IndexMeta:    indexMeta,
	})
	require.NoError(t, err)
	defer collection.Release()

	vec := testutils.GenerateFloatVectors(1, dim)
	var searchRawData []byte
	for i, ele := range vec {
		buf := make([]byte, 4)
		common.Endian.PutUint32(buf, math.Float32bits(ele+float32(i*2)))
		searchRawData = append(searchRawData, buf...)
	}

	placeholderValue := commonpb.PlaceholderValue{
		Tag:    "$0",
		Type:   commonpb.PlaceholderType_FloatVector,
		Values: [][]byte{searchRawData},
	}
	placeholderGroup := commonpb.PlaceholderGroup{
		Placeholders: []*commonpb.PlaceholderValue{&placeholderValue},
	}
	placeholderGroupBytes, err := proto.Marshal(&placeholderGroup)
	require.NoError(t, err)

	planStr := `vector_anns: <
                 field_id: 101
                 query_info: <
                   topk: 10
                   round_decimal: 6
                   metric_type: "L2"
                   search_params: "{\"nprobe\": 10}"
                 >
                 placeholder_tag: "$0"
               >`
	var planNode planpb.PlanNode
	err = prototext.Unmarshal([]byte(planStr), &planNode)
	require.NoError(t, err)

	serializedPlan, err := proto.Marshal(&planNode)
	require.NoError(t, err)

	mockey.PatchConvey("metric mismatch happens before placeholder parsing", t, func() {
		var cleaned atomic.Int32
		mockey.Mock(deletePlaceholderGroup).To(func(_ unsafe.Pointer) {
			cleaned.Add(1)
		}).Build()

		_, err = NewSearchRequest(collection, &querypb.SearchRequest{
			Req: &internalpb.SearchRequest{
				SerializedExprPlan: serializedPlan,
				MetricType:         "IP",
			},
		}, placeholderGroupBytes)

		require.Error(t, err)
		require.Contains(t, err.Error(), "metric type not match")
		require.Zero(t, cleaned.Load())
	})
	t.Run("a physical scan borrows the plan and owns separate vectors", func(t *testing.T) {
		req, err := NewSearchRequest(collection, &querypb.SearchRequest{Req: &internalpb.SearchRequest{SerializedExprPlan: serializedPlan, MetricType: "L2"}}, placeholderGroupBytes)
		require.NoError(t, err)
		defer req.Delete()
		original := req.PlaceholderGroup()
		visit := func(scan *SearchRequest) error {
			require.Same(t, req.Plan(), scan.Plan())
			require.NotEqual(t, original, scan.PlaceholderGroup())
			require.Equal(t, original, req.PlaceholderGroup())
			return nil
		}
		for _, blob := range [][]byte{nil, {0xff}} {
			require.Error(t, req.WithPlaceholderGroup(blob, visit))
		}
		require.NoError(t, req.WithPlaceholderGroup(placeholderGroupBytes, visit))
		require.Equal(t, original, req.PlaceholderGroup())
		require.EqualValues(t, 1, req.GetNumOfQuery())
	})
	t.Run("the scans of a search share each parsed score function", func(t *testing.T) {
		req, err := NewSearchRequest(collection, &querypb.SearchRequest{Req: &internalpb.SearchRequest{SerializedExprPlan: serializedPlan, MetricType: "L2"}}, placeholderGroupBytes)
		require.NoError(t, err)
		first, second := &planpb.ScoreFunction{Weight: 2}, &planpb.ScoreFunction{Weight: 2}
		scorers := make([]unsafe.Pointer, 32)
		var group errgroup.Group
		for i := range scorers {
			group.Go(func() error {
				function := first
				if i%2 == 1 {
					function = second
				}
				scorer, err := req.scorers.get(req.plan, function)
				scorers[i] = unsafe.Pointer(scorer)
				return err
			})
		}
		require.NoError(t, group.Wait())
		require.Len(t, req.scorers.scorers, 2)
		require.NotEqual(t, scorers[0], scorers[1])
		for i, scorer := range scorers {
			require.Equal(t, scorers[i%2], scorer)
		}
		require.NoError(t, req.WithPlaceholderGroup(placeholderGroupBytes, func(scan *SearchRequest) error {
			require.Same(t, req.scorers, scan.scorers)
			return nil
		}))

		// A score function that cannot be parsed fails every segment alike, and as
		// a mistake in the request. It is not parsed again, which would succeed here.
		invalid := &planpb.ScoreFunction{
			Type:   planpb.FunctionType_FunctionTypeRandom,
			Params: []*commonpb.KeyValuePair{{Key: "seed", Value: "not a number"}},
		}
		_, err = req.scorers.get(req.plan, invalid)
		require.ErrorContains(t, err, "parse boost random seed params failed")
		require.Equal(t, merr.InputError, merr.GetErrorType(err))
		invalid.Params[0].Value = "1"
		_, again := req.scorers.get(req.plan, invalid)
		require.Equal(t, err, again)
		_, err = req.scorers.get(req.plan, &planpb.ScoreFunction{})
		require.ErrorContains(t, err, "empty score function")

		var deleted []unsafe.Pointer
		var origin func(unsafe.Pointer)
		patch := mockey.Mock(deleteScorer).Origin(&origin).To(func(scorer unsafe.Pointer) {
			deleted = append(deleted, scorer)
			origin(scorer)
		}).Build()
		defer patch.UnPatch()
		req.Delete()
		require.ElementsMatch(t, scorers[:2], deleted)
		require.Empty(t, req.scorers.scorers)
	})
}

// ParsedScorers returns how many score functions req has parsed, for the tests
// outside the package.
func (req *SearchRequest) ParsedScorers() int {
	return len(req.scorers.scorers)
}
