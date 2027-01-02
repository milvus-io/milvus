package planparserv2_test

import (
	"testing"

	"github.com/bytedance/mockey"
	"google.golang.org/protobuf/proto"

	builtin "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Observe the real Optimize call and real parser validator, without substituting
// a candidate. Apply remains the serving boundary, so fallback is observable too.
func observeParserAttempt(t *testing.T) *parserAttempt {
	t.Helper()
	observation := &parserAttempt{}
	var original func(*planpb.Expr, *typeutil.SchemaHelper, func(*planpb.Expr) error) (*planpb.Expr, error)
	patch := mockey.Mock(builtin.Optimize).Origin(&original).To(func(source *planpb.Expr, schema *typeutil.SchemaHelper, validate func(*planpb.Expr) error) (*planpb.Expr, error) {
		observation.attempts++
		observation.source = source
		observation.snapshot = proto.Clone(source).(*planpb.Expr)
		observation.candidate, observation.err = original(source, schema, func(candidate *planpb.Expr) error {
			observation.validations++
			return validate(candidate)
		})
		return observation.candidate, observation.err
	}).Build()
	t.Cleanup(func() { patch.UnPatch() })
	return observation
}

type parserAttempt struct {
	source, snapshot, candidate *planpb.Expr
	err                         error
	attempts, validations       int
}
