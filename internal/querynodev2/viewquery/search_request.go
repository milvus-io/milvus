package viewquery

import (
	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
)

func buildQNSearchRequest(req *internalpb.SearchRequest, handles []qnview.SealedSegmentHandle) *querypb.SearchRequest {
	return &querypb.SearchRequest{
		Req:         req,
		SegmentIDs:  segmentIDsFromHandles(handles),
		DmlChannels: dmlChannelsFromHandles(handles),
		Scope:       querypb.DataScope_Historical,
	}
}
