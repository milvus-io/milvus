package fact_extraction

import (
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/facts"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
)

// Distinguishes an exact summary from unsupported extraction.
// Zero is invalid; neither status is a predicate truth value.
type AnalysisStatus uint8

const (
	Exact AnalysisStatus = iota + 1
	Unsupported
)

// Retains the source with either an exact summary or an unsupported reason.
// Operational failures remain errors; construction is required.
type AnalysisResult struct {
	// Exact or unsupported outcome.
	status AnalysisStatus
	// Shared original predicate.
	source expressions.Expression
	// Present only for exact analysis.
	summary *facts.PredicateSummary
	// Nonempty only for unsupported analysis.
	reason string
}

// Shares a constructed summary and its source, trusting the producer’s exactness claim.
func NewExactAnalysisResult(summary *facts.PredicateSummary) AnalysisResult {
	return AnalysisResult{status: Exact, source: summary.Source(), summary: summary}
}

// Preserves a Boolean source and a nonempty diagnostic reason without a summary.
// Requires a constructed Boolean source and a nonempty reason.
func NewUnsupportedAnalysisResult(source expressions.Expression, reason string) AnalysisResult {
	assertions.True(source != nil, "expected a constructed source")
	assertions.True(source.Type().Kind() == schemapb.DataType_Bool, "analysis source must have Boolean type")
	assertions.True(reason != "", "unsupported analysis requires a diagnostic reason")
	return AnalysisResult{status: Unsupported, source: source, reason: reason}
}

// Returns whether analysis is exact or unsupported.
func (r AnalysisResult) Status() AnalysisStatus { r.assertConstructed(); return r.status }

// Returns the shared original predicate.
func (r AnalysisResult) Source() expressions.Expression { r.assertConstructed(); return r.source }

// Returns the source’s full Boolean result Type.
func (r AnalysisResult) Type() *semantics.Type { r.assertConstructed(); return r.source.Type() }

// Returns the exact summary when present.
func (r AnalysisResult) Summary() utils.Optional[*facts.PredicateSummary] {
	r.assertConstructed()
	if r.status == Exact {
		return utils.Some(r.summary)
	}
	return utils.Optional[*facts.PredicateSummary]{}
}

// Returns the diagnostic reason for unsupported analysis.
func (r AnalysisResult) Reason() utils.Optional[string] {
	r.assertConstructed()
	if r.status == Unsupported {
		return utils.Some(r.reason)
	}
	return utils.Optional[string]{}
}

func (r AnalysisResult) assertConstructed() {
	assertions.True(r.status == Exact || r.status == Unsupported, "expected a constructed analysis result")
}
