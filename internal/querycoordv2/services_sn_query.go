package querycoordv2

import (
	"context"

	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// GetQueryViewLoadInfo exposes the collection load configuration shared by SN and QN.
func (s *Server) GetQueryViewLoadInfo(ctx context.Context, req *querypb.GetQueryViewLoadInfoRequest) (*querypb.GetQueryViewLoadInfoResponse, error) {
	resp := &querypb.GetQueryViewLoadInfoResponse{
		Status:       merr.Success(),
		CollectionID: req.GetCollectionID(),
	}
	if err := merr.CheckHealthy(s.State()); err != nil {
		resp.Status = merr.Status(err)
		return resp, nil
	}
	if req.GetCollectionID() == 0 {
		resp.Status = merr.Status(merr.WrapErrParameterInvalidMsg("collection id is zero"))
		return resp, nil
	}
	if s.qviewsRuntime == nil || s.qviewsRuntime.loadConfigStore == nil {
		resp.Status = merr.Status(merr.WrapErrServiceInternalMsg("query view load metadata is not initialized"))
		return resp, nil
	}
	info, err := s.qviewsRuntime.loadConfigStore.GetLoadInfo(ctx, req.GetCollectionID(), req.GetVersion())
	if err != nil {
		// CollectionNotLoaded means the collection has no active load
		// configuration. Without automatic loading only the user loads and
		// releases collections, so the request is at fault. With it the system
		// must load the collection, and may have released it as well: the error
		// stays a system error, and the Proxy loads the collection and retries.
		// Only version zero can return this error. The worker nodes ask for an
		// exact version and get ServiceNotReady instead.
		if !paramtable.Get().ProxyCfg.EnableAutoLoad.GetAsBool() {
			err = merr.WrapErrAsInputErrorWhen(err, merr.ErrCollectionNotLoaded)
		}
		resp.Status = merr.Status(err)
		return resp, nil
	}
	return info, nil
}
