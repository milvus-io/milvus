package httpserver

import (
	"context"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/proxy"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type collectionPinReq struct {
	CollectionNameReq
	Duration string `json:"duration"`
}

type collectionPinner interface {
	CollectionPin(context.Context, string, string, querypb.CollectionPinRequest_Action, int64) (*querypb.CollectionPinResponse, error)
}

var _ collectionPinner = (*proxy.Proxy)(nil)

func pinDuration(value string) (int64, error) {
	if value == "never" {
		return -1, nil
	}
	duration, err := time.ParseDuration(value)
	if err != nil || duration <= 0 || duration%time.Millisecond != 0 {
		return 0, merr.WrapErrParameterInvalidMsg("duration must be never or a positive duration in whole milliseconds")
	}
	return duration.Milliseconds(), nil
}

func (h *HandlersV2) collectionPin(action querypb.CollectionPinRequest_Action) handlerFuncV2 {
	return func(ctx context.Context, c *gin.Context, raw any, db string) (any, error) {
		req := raw.(*collectionPinReq)
		var auth any
		var method string
		switch action {
		case querypb.CollectionPinRequest_Pin:
			method = "LoadCollection"
			auth = &milvuspb.LoadCollectionRequest{DbName: db, CollectionName: req.CollectionName}
		case querypb.CollectionPinRequest_Unpin:
			method = "ReleaseCollection"
			auth = &milvuspb.ReleaseCollectionRequest{DbName: db, CollectionName: req.CollectionName}
		default:
			method = "GetLoadState"
			auth = &milvuspb.GetLoadStateRequest{DbName: db, CollectionName: req.CollectionName}
		}
		c.Set(ContextRequest, auth)
		resp, err := h.wrapperProxyWithLimit(ctx, c, auth, h.checkAuth, false, "/milvus.proto.milvus.MilvusService/"+method, action != querypb.CollectionPinRequest_Get, h.proxy, func(ctx context.Context, _ any) (any, error) {
			p, ok := h.proxy.(collectionPinner)
			if !ok {
				return nil, merr.ErrServiceUnimplemented
			}
			if len(req.PartitionNames) != 0 {
				return nil, merr.WrapErrParameterInvalidMsg("pin operations apply to a whole collection")
			}
			var duration int64
			if action == querypb.CollectionPinRequest_Pin {
				d, err := pinDuration(req.Duration)
				if err != nil {
					return nil, err
				}
				duration = d
			}
			return p.CollectionPin(ctx, db, req.CollectionName, action, duration)
		})
		if err == nil {
			state, ok := resp.(*querypb.CollectionPinResponse)
			if !ok || state == nil {
				err = merr.WrapErrServiceInternalMsg("unexpected collection pin response %T", resp)
				HTTPAbortReturn(c, http.StatusOK, gin.H{HTTPReturnCode: merr.Code(err), HTTPReturnMessage: err.Error()})
				return nil, err
			}
			HTTPReturn(c, http.StatusOK, gin.H{HTTPReturnCode: merr.Code(nil), HTTPReturnData: gin.H{
				"state": state.State, "progress": state.Progress, "durationMs": state.DurationMs,
				"readyAtUnixMs": state.ReadyAtUnixMs, "expiresAtUnixMs": state.ExpiresAtUnixMs, "errorCode": state.ErrorCode,
			}})
		}
		return resp, err
	}
}
