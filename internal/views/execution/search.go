package execution

import (
	"context"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
)

// Search holds the inputs and per-member results of one physical search.
type Search struct {
	ctx                    context.Context
	collection             *segments.Collection
	req                    *querypb.SearchRequest
	serverID               int64
	result                 *internalpb.SearchResults
	nq, topk               int64
	originNqs, originTopks []int64
	placeholderGroup       []byte
	others                 []*Search
	tr                     *timerecord.TimeRecorder
	// placementItems are the plan's virtual columns this layer computes.
	placementItems []*planpb.ProjectionItem
	// placement is set while a request with placementItems is reduced.
	placement *searchPlacement
}

func NewSearch(ctx context.Context, collection *segments.Collection, req *querypb.SearchRequest, nodeID int64) *Search {
	input := req.GetReq()
	return &Search{
		ctx:              ctx,
		collection:       collection,
		req:              req,
		serverID:         nodeID,
		nq:               input.GetNq(),
		topk:             input.GetTopk(),
		originNqs:        []int64{input.GetNq()},
		originTopks:      []int64{input.GetTopk()},
		placeholderGroup: input.GetPlaceholderGroup(),
		tr:               timerecord.NewTimeRecorderWithTrace(ctx, "searchTask"),
	}
}

// AddMember records an already admitted member in result order.
func (t *Search) AddMember(other *Search) {
	t.topk = max(t.topk, other.topk)
	t.nq += other.nq
	t.originTopks = append(t.originTopks, other.originTopks...)
	t.originNqs = append(t.originNqs, other.originNqs...)
	t.others = append(t.others, other)
}

// subTaskAt returns the i-th sub-task: the receiver itself for i==0,
// otherwise t.others[i-1]. Sub-tasks index in lock-step with originNqs.
func (t *Search) subTaskAt(i int) *Search {
	if i == 0 {
		return t
	}
	return t.others[i-1]
}

func (t *Search) SearchResult() *internalpb.SearchResults {
	if t.result != nil {
		channelsMvcc := make(map[string]uint64)
		for _, ch := range t.req.GetDmlChannels() {
			channelsMvcc[ch] = t.req.GetReq().GetMvccTimestamp()
		}
		t.result.ChannelsMvcc = channelsMvcc
	}
	return t.result
}

// combinePlaceHolderGroups combine all the placeholder groups.
func (t *Search) combinePlaceHolderGroups() error {
	if len(t.others) == 0 {
		return nil
	}

	ret := &commonpb.PlaceholderGroup{}
	if err := proto.Unmarshal(t.placeholderGroup, ret); err != nil {
		return merr.WrapErrParameterInvalidMsg("invalid search vector placeholder: %v", err)
	}

	if len(ret.GetPlaceholders()) == 0 {
		return merr.WrapErrParameterInvalidMsg("empty search vector is not allowed")
	}
	for _, t := range t.others {
		x := &commonpb.PlaceholderGroup{}
		if err := proto.Unmarshal(t.placeholderGroup, x); err != nil {
			return merr.WrapErrParameterInvalidMsg("invalid search vector placeholder: %v", err)
		}
		if len(x.GetPlaceholders()) == 0 {
			return merr.WrapErrParameterInvalidMsg("empty search vector is not allowed")
		}
		ret.Placeholders[0].Values = append(ret.Placeholders[0].Values, x.Placeholders[0].Values...)
	}
	t.placeholderGroup, _ = proto.Marshal(ret)
	return nil
}
