// Package orchestration coordinates complete predicate optimization attempts.
package orchestration

import (
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/runtime"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	functioncontext "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/translation"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// RoundTrip exports a stable, acyclic post-native Boolean predicate without rewriting.
// It borrows a stable schema and returns an immutable candidate or a cause-preserving error.
// The validator and caller must not mutate the candidate, including after validation returns.
// The candidate can share submessages between occurrences and with the validator's view.
func RoundTrip(source *planpb.Expr, schema *typeutil.SchemaHelper, validate func(*planpb.Expr) error) (*planpb.Expr, error) {
	return attempt(source, schema, validate, nil)
}

// attempt imports the predicate and optionally rewrites it before export and validation.
func attempt(source *planpb.Expr, schema *typeutil.SchemaHelper, validate func(*planpb.Expr) error,
	rewrite func(expressions.Expression, *functioncontext.FunctionContext) (expressions.Expression, error),
) (*planpb.Expr, error) {
	if source == nil || schema == nil || validate == nil {
		return nil, merr.WrapErrServiceInternalMsg("predicate orchestration: missing source, schema or validator")
	}
	context := runtime.SharedFunctionContext()
	root, err := translation.NewTranslator(schema, context).FromExpr(source, semantics.BoolType)
	if err != nil {
		return nil, merr.Wrap(err, "predicate orchestration: import")
	}
	if err := expressions.CheckSanity(root); err != nil {
		return nil, merr.Wrap(err, "predicate orchestration: sanity")
	}
	if rewrite != nil {
		root, err = rewrite(root, context)
		if err != nil {
			return nil, merr.Wrap(err, "predicate orchestration: rewrite")
		}
	}
	return exportAndValidate(root, validate)
}

// exportAndValidate returns the validated export under the immutable-candidate contract.
func exportAndValidate(root expressions.Expression, validate func(*planpb.Expr) error) (*planpb.Expr, error) {
	candidate, err := root.ToExpr()
	if err != nil {
		return nil, merr.Wrap(err, "predicate orchestration: export")
	}
	if candidate == nil {
		return nil, merr.WrapErrServiceInternalMsg("predicate orchestration: missing export candidate")
	}
	if err := validate(candidate); err != nil {
		return nil, merr.Wrap(err, "predicate orchestration: validation")
	}
	return candidate, nil
}
