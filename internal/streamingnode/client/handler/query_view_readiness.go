package handler

import (
	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"

	"github.com/milvus-io/milvus/internal/views/viewerror"
)

// Used by the WAL handler's existing assignment loop.
func queryViewRPCNeedsWaitForReady(err error) bool {
	if err == nil {
		return false
	}
	viewErr := viewerror.AsViewError(err)
	return viewErr.IsOnShutdown() || viewErr.IsNotPrimary() || grpcstatus.Code(err) == codes.Unavailable
}
