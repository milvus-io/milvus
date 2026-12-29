package qviews

import (
	"bytes"

	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type queryPayloadSource interface {
	GetStatisticsRequest() *viewpb.StatisticsRequest
	GetLegacySearchRequest() *internalpb.SearchRequest
	GetLegacyRetrieveRequest() *internalpb.RetrieveRequest
}

// Later groups borrow the complete first group, which in turn borrows the input.
func OmitUnchangedQueryPayloads(response *viewpb.GetQueryPlanResponse, original *viewpb.GetQueryPlanRequest) {
	groups := response.GetGroups()
	for i := len(groups) - 1; i >= 0; i-- {
		var source queryPayloadSource = original
		if i > 0 {
			source = groups[0]
		}
		omitGroup(groups[i], source)
	}
}

func omitGroup(plan *viewpb.QueryPlanGroup, source queryPayloadSource) {
	if plan == nil || plan.GetStatisticsRequest() != nil {
		return
	}
	reuse := &viewpb.QueryPayloadReuse{}
	if search := plan.GetLegacySearchRequest(); search != nil {
		input := source.GetLegacySearchRequest()
		if len(input.GetSubReqs()) != len(search.SubReqs) {
			return
		}
		reuse.PlaceholderGroup = omitPayload(input.GetPlaceholderGroup(), &search.PlaceholderGroup)
		reuse.SerializedExprPlan = omitPayload(input.GetSerializedExprPlan(), &search.SerializedExprPlan)
		for i, sub := range search.GetSubReqs() {
			if sub == nil {
				sub = &internalpb.SubSearchRequest{Skip: true}
				search.SubReqs[i] = sub
			}
			before := input.GetSubReqs()[i]
			reuse.SubRequests = append(reuse.SubRequests, &viewpb.QueryPayloadReuse{
				PlaceholderGroup:   omitPayload(before.GetPlaceholderGroup(), &sub.PlaceholderGroup),
				SerializedExprPlan: omitPayload(before.GetSerializedExprPlan(), &sub.SerializedExprPlan),
			})
		}
	} else if query := plan.GetLegacyRetrieveRequest(); query != nil {
		reuse.SerializedExprPlan = omitPayload(source.GetLegacyRetrieveRequest().GetSerializedExprPlan(), &query.SerializedExprPlan)
	}
	if plan.ClientOptimizeInfo == nil {
		plan.ClientOptimizeInfo = &viewpb.QueryPlanClientOptimizeInfo{}
	}
	plan.ClientOptimizeInfo.ReusedPayloads = reuse
}

func omitPayload(original []byte, optimized *[]byte) bool {
	if len(original) == 0 || !bytes.Equal(original, *optimized) {
		return false
	}
	*optimized = nil
	return true
}

// RestoreQueryPlanPayloads resolves every group before local route filtering.
func RestoreQueryPlanPayloads(response *viewpb.GetQueryPlanResponse, original *viewpb.GetQueryPlanRequest) error {
	groups := response.GetGroups()
	if response.GetMvcc() == nil || len(groups) == 0 || len(groups) > 2 {
		return merr.WrapErrServiceInternalMsg("invalid query plan snapshot or group count")
	}
	for i, g := range groups {
		if g.GetDataVersion() == nil || len(g.GetRoutes()) == 0 {
			return merr.WrapErrServiceInternalMsg("empty query plan group")
		}
		var source queryPayloadSource = original
		if i > 0 {
			if g.LoadInfoVersion != groups[0].LoadInfoVersion || !FromProtoDataVersion(groups[0].DataVersion).GT(FromProtoDataVersion(g.DataVersion)) {
				return merr.WrapErrServiceInternalMsg("inconsistent query plan generation")
			}
			source = groups[0]
		}
		if err := restoreGroup(g, source); err != nil {
			return err
		}
		if g.ClientOptimizeInfo != nil {
			g.ClientOptimizeInfo.ReusedPayloads = nil
		}
	}
	return nil
}

func restoreGroup(g *viewpb.QueryPlanGroup, source queryPayloadSource) error {
	reuse := g.GetClientOptimizeInfo().GetReusedPayloads()
	invalid := func() error { return merr.WrapErrServiceInternalMsg("invalid query plan request or payload reuse") }
	if g.GetStatisticsRequest() != nil {
		if source.GetStatisticsRequest() == nil || reuse != nil || g.GetGrowingInlineResponse().GetStatisticsResponse() == nil {
			return merr.WrapErrServiceInternalMsg("statistics response misses growing result or partition scope")
		}
		return nil
	}
	if g.GrowingInlineResponse != nil {
		return invalid()
	}
	if r := g.GetLegacyRetrieveRequest(); r != nil {
		before := source.GetLegacyRetrieveRequest()
		if before == nil || reuse.GetPlaceholderGroup() || len(reuse.GetSubRequests()) != 0 || !restoreBytes(reuse.GetSerializedExprPlan(), before.SerializedExprPlan, &r.SerializedExprPlan) {
			return invalid()
		}
		return nil
	}
	search, input := g.GetLegacySearchRequest(), source.GetLegacySearchRequest()
	if search == nil || input == nil || input.IsAdvanced != search.IsAdvanced {
		return invalid()
	}
	if len(search.SubReqs) != len(input.SubReqs) || (len(reuse.GetSubRequests()) != 0 && len(reuse.SubRequests) != len(input.SubReqs)) {
		return merr.WrapErrServiceInternalMsg("query plan payload reuse does not match sub-search count")
	}
	if !restoreBytes(reuse.GetPlaceholderGroup(), input.PlaceholderGroup, &search.PlaceholderGroup) || !restoreBytes(reuse.GetSerializedExprPlan(), input.SerializedExprPlan, &search.SerializedExprPlan) {
		return invalid()
	}
	for i, sub := range search.SubReqs {
		before := input.SubReqs[i]
		if sub == nil || before.GetSkip() && !sub.Skip {
			return invalid()
		}
		if len(reuse.GetSubRequests()) == 0 {
			continue
		}
		flags := reuse.SubRequests[i]
		if len(flags.GetSubRequests()) != 0 || !restoreBytes(flags.GetPlaceholderGroup(), before.GetPlaceholderGroup(), &sub.PlaceholderGroup) || !restoreBytes(flags.GetSerializedExprPlan(), before.GetSerializedExprPlan(), &sub.SerializedExprPlan) {
			return invalid()
		}
	}
	return nil
}

func restoreBytes(reuse bool, before []byte, dst *[]byte) bool {
	if !reuse {
		return true
	}
	if len(before) == 0 || len(*dst) != 0 {
		return false
	}
	*dst = before
	return true
}
