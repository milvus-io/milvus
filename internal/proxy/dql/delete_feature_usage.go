package dql

import (
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/featureusage"
	"github.com/milvus-io/milvus/internal/views/queryclient/frontend"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

// ExprFeatureObserver and RecordExprTemplateFeatures are the expression hooks
// for the dml package, whose delete path parses a plan outside the dql tasks
// and counts in one place: the observer marks into the set while the parser
// runs, and the record call adds the template features and flushes.
func ExprFeatureObserver(set *featureusage.FeatureSet) func(*planpb.Expr) {
	if !featureusage.Enabled() {
		return nil
	}
	return frontend.ExprFeatureObserver(set)
}

func RecordExprTemplateFeatures(set *featureusage.FeatureSet, exprTemplateValues map[string]*schemapb.TemplateValue) {
	frontend.RecordExprTemplateFeatures(set, exprTemplateValues)
}
