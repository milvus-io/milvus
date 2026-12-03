package viewquery

import (
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
)

// TODO(#40451): remove the legacy QueryNode request envelope when the shared
// QueryView execution layer consumes the query plan and selected handles directly.
func buildSNSearchRequest(req *internalpb.SearchRequest, vchannel string, handles []snview.GrowingSegmentHandle) *querypb.SearchRequest {
	return &querypb.SearchRequest{
		Req:         req,
		SegmentIDs:  segmentIDsFromHandles(handles),
		DmlChannels: dmlChannelsFromVChannel(vchannel),
		Scope:       querypb.DataScope_Streaming,
	}
}
