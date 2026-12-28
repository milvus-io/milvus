package qviews

import (
	"bytes"

	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// The primary borrows from GetQueryPlanRequest. The mirror borrows from the
// optimized primary QueryPlan, including payloads rewritten by the optimizer.
type queryPayloadSource interface {
	GetLegacySearchRequest() *internalpb.SearchRequest
	GetLegacyRetrieveRequest() *internalpb.RetrieveRequest
}

// OmitUnchangedQueryPayloads consumes the independently planned requests.
// Compare the mirror before removing any fields from its source.
func OmitUnchangedQueryPayloads(response *viewpb.GetQueryPlanResponse, original *viewpb.GetQueryPlanRequest) {
	omitPlannedQueryPayloads(response.GetMirror().GetTarget(), response.GetPrimary().GetPlan())
	omitPlannedQueryPayloads(response.GetPrimary(), original)
}

func omitPlannedQueryPayloads(planned *viewpb.PlannedQuery, source queryPayloadSource) {
	if planned == nil {
		return
	}
	plan := planned.GetPlan()
	reuse := &viewpb.QueryPayloadReuse{}
	if search := plan.GetLegacySearchRequest(); search != nil {
		input := source.GetLegacySearchRequest()
		reuse.PlaceholderGroup = omitPayload(input.GetPlaceholderGroup(), &search.PlaceholderGroup)
		reuse.SerializedExprPlan = omitPayload(input.GetSerializedExprPlan(), &search.SerializedExprPlan)
		for i, sub := range search.GetSubReqs() {
			before := input.GetSubReqs()[i]
			reuse.SubRequests = append(reuse.SubRequests, &viewpb.QueryPayloadReuse{
				PlaceholderGroup:   omitPayload(before.GetPlaceholderGroup(), &sub.PlaceholderGroup),
				SerializedExprPlan: omitPayload(before.GetSerializedExprPlan(), &sub.SerializedExprPlan),
			})
		}
	} else if query := plan.GetLegacyRetrieveRequest(); query != nil {
		reuse.SerializedExprPlan = omitPayload(source.GetLegacyRetrieveRequest().GetSerializedExprPlan(), &query.SerializedExprPlan)
	}
	if planned.ClientOptimizeInfo == nil {
		planned.ClientOptimizeInfo = &viewpb.QueryPlanClientOptimizeInfo{}
	}
	planned.ClientOptimizeInfo.ReusedPayloads = reuse
}

func omitPayload(original []byte, optimized *[]byte) bool {
	if len(original) == 0 || !bytes.Equal(original, *optimized) {
		return false
	}
	*optimized = nil
	return true
}

// RestoreQueryPlanPayloads restores the primary first so the mirror can
// borrow its immutable bytes. Phase 2 clones each worker's request.
func RestoreQueryPlanPayloads(response *viewpb.GetQueryPlanResponse, original *viewpb.GetQueryPlanRequest) error {
	if err := restorePlannedQueryPayloads(response.GetPrimary(), original); err != nil {
		return err
	}
	return restorePlannedQueryPayloads(response.GetMirror().GetTarget(), response.GetPrimary().GetPlan())
}

func restorePlannedQueryPayloads(planned *viewpb.PlannedQuery, source queryPayloadSource) error {
	plan, info := planned.GetPlan(), planned.GetClientOptimizeInfo()
	reuse := info.GetReusedPayloads()
	if search := plan.GetLegacySearchRequest(); search != nil {
		input := source.GetLegacySearchRequest()
		if reuse.GetPlaceholderGroup() {
			search.PlaceholderGroup = input.GetPlaceholderGroup()
		}
		if reuse.GetSerializedExprPlan() {
			search.SerializedExprPlan = input.GetSerializedExprPlan()
		}
		if len(reuse.GetSubRequests()) > 0 && (len(reuse.GetSubRequests()) != len(search.GetSubReqs()) || len(search.GetSubReqs()) != len(input.GetSubReqs())) {
			return merr.WrapErrServiceInternalMsg("query plan payload reuse does not match sub-search count")
		}
		for i, subReuse := range reuse.GetSubRequests() {
			sub, before := search.GetSubReqs()[i], input.GetSubReqs()[i]
			if subReuse.GetPlaceholderGroup() {
				sub.PlaceholderGroup = before.GetPlaceholderGroup()
			}
			if subReuse.GetSerializedExprPlan() {
				sub.SerializedExprPlan = before.GetSerializedExprPlan()
			}
		}
	} else if query := plan.GetLegacyRetrieveRequest(); query != nil && reuse.GetSerializedExprPlan() {
		query.SerializedExprPlan = source.GetLegacyRetrieveRequest().GetSerializedExprPlan()
	}
	if info != nil {
		info.ReusedPayloads = nil
	}
	return nil
}
