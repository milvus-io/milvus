package queryclient

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// RunSearchAttempts runs a collection Search through its final projection.
// finish consumes the unary or streaming results and performs every projection
// while the attempt owns its pins. No result or pin can escape a failed attempt.
func RunSearchAttempts(ctx context.Context, req LegacySearchRequest, attempts int, open func(context.Context, *LegacySearchRequest) (*LegacySearchResult, error), finish func(*LegacySearchResult) error) error {
	var err error
	for range max(1, attempts) {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var result *LegacySearchResult
		result, err = open(ctx, &req)
		if err == nil {
			if result == nil || result.Hits == nil {
				return merr.WrapErrServiceInternalMsg("pinned Search returned no hit session")
			}
			err = func() error {
				defer func() {
					if closeErr := result.Hits.session.Close(ctx); closeErr != nil {
						mlog.Warn(ctx, "failed to release Search hit pins", mlog.Err(closeErr))
					}
				}()
				return finish(result)
			}()
		}
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !viewerror.AsViewError(err).IsRetryable() && status.Code(err) != codes.Unavailable {
			break
		}
		req.RetryErrors = append(req.RetryErrors, err)
	}
	return ToMilvusError(err)
}
