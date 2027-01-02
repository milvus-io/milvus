package orchestration

import (
	"context"

	"golang.org/x/time/rate"

	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

var failureLogLimiter = rate.NewLimiter(1, 1)

// Apply retains the post-native source when optimization fails.
// The returned expression and validator view must be treated as immutable.
func Apply(source *planpb.Expr, schema *typeutil.SchemaHelper, validate func(*planpb.Expr) error) *planpb.Expr {
	candidate, err := Optimize(source, schema, validate)
	if err != nil || candidate == nil {
		if failureLogLimiter.Allow() {
			mlog.Warn(context.Background(), "built-in predicate optimization failed; retaining original")
		}
		return source
	}
	return candidate
}
