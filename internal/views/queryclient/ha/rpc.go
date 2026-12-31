package ha

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func CountHedge(decision string) {
	metrics.ProxyReplicaHedgeCount.WithLabelValues(paramtable.GetStringNodeID(), decision).Inc()
}

func IsInputError(err error) bool {
	return status.Code(err) == codes.InvalidArgument || merr.GetErrorType(err) == merr.InputError ||
		merr.GetErrorType(BusinessCause(err)) == merr.InputError
}

// BusinessCause also accepts a plain status returned directly by a gRPC stub.
// ViewClientStatus already exposes the same commonpb.Status via Unwrap.
func BusinessCause(err error) error {
	if merr.IsMilvusError(err) {
		return err
	}
	if st, ok := status.FromError(err); ok {
		for _, detail := range st.Details() {
			if business, ok := detail.(*commonpb.Status); ok && !merr.Ok(business) {
				return RestoreBusinessError(business)
			}
		}
	}
	return err
}

func RestoreBusinessError(business *commonpb.Status) error {
	err := merr.Error(business)
	switch business.GetCode() {
	case merr.CanceledCode:
		return merr.Mark(err, context.Canceled)
	case merr.TimeoutCode:
		return merr.Mark(err, context.DeadlineExceeded)
	default:
		return err
	}
}
