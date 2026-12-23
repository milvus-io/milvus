package functions

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	fu "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Probes retain precise refusal codes while checked adapters preserve the existing diagnostics and error categories.
func TestBindingCheckCompatibility(t *testing.T) {
	metadata := NewFunctionMetadata(NewFunctionSignature([]*semantics.Type{semantics.Int64Type}, semantics.BoolType), "test", utils.Optional[fu.BuiltInFunctionName]{}, utils.Optional[fu.OperatorType]{}, []fu.NullPolicy{fu.NullPolicyUnspecified})
	for _, tc := range []struct {
		args    []*semantics.Type
		code    BindingCode
		message string
	}{
		{[]*semantics.Type{semantics.Int64Type}, BindingSupported, ""},
		{nil, CallArityMismatch, "predicate_opt: call arity does not match"},
		{[]*semantics.Type{semantics.BoolType}, CallArgumentTypeMismatch, "predicate_opt: call argument 0 is unsupported"},
		{[]*semantics.Type{semantics.Int64TypeNullable}, CallNullPolicyUnspecified, "predicate_opt: call argument 0 is unsupported"},
	} {
		check := metadata.ProbeFunctionBinding(tc.args)
		require.Equal(t, tc.code, check.Code())
		_, boundErr := metadata.BindFunctionSignature(tc.args)
		for _, err := range []error{check.Err(), boundErr} {
			if tc.code == BindingSupported {
				require.NoError(t, err)
				continue
			}
			var failure *FunctionBindingError
			require.ErrorAs(t, err, &failure)
			require.Equal(t, tc.code, failure.Code())
			require.True(t, failure.Unsupported())
			require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
			require.Equal(t, merr.Wrap(merr.ErrServiceUnimplemented, tc.message).Error(), err.Error())
		}
	}
	check := BindingCheck{code: DeclarationArgumentsMismatch}
	var declaration *DeclarationBindingError
	require.ErrorAs(t, check.Err(), &declaration)
	require.True(t, declaration.Unsupported())
	require.Equal(t, merr.Wrap(merr.ErrServiceUnimplemented, "predicate_opt: declaration argument domains or arity do not match").Error(), declaration.Error())
	// Rejected call probing must not allocate errors, messages or effective signatures.
	args := []*semantics.Type{semantics.BoolType}
	require.Zero(t, testing.AllocsPerRun(100, func() {
		if metadata.ProbeFunctionBinding(args).Code() != CallArgumentTypeMismatch {
			panic("unexpected binding code")
		}
	}))
}

type bindingCountedCause struct{ calls int }

func (e *bindingCountedCause) Error() string { e.calls++; return "resolution failed" }
func (*bindingCountedCause) Unwrap() error   { return merr.ErrServiceInternal }

// Classification and error materialization preserve the cause without rendering it; only Error formats the message.
func TestBindingDiagnosticIsDeferred(t *testing.T) {
	for _, code := range []BindingCode{DeclarationArgumentResolution, DeclarationResultResolution} {
		cause := &bindingCountedCause{}
		check := BindingCheck{code: code, argument: 2, cause: cause}
		require.False(t, check.Supported())
		require.False(t, check.Unsupported())
		err := check.Err()
		var failure *DeclarationBindingError
		require.ErrorAs(t, err, &failure)
		require.Equal(t, code, failure.Code())
		require.ErrorIs(t, err, cause)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
		require.Zero(t, cause.calls)
		message := "predicate_opt: declaration result: resolution failed"
		if code == DeclarationArgumentResolution {
			message = "predicate_opt: declaration argument 2: resolution failed"
		}
		require.Equal(t, message, err.Error())
		require.Equal(t, 1, cause.calls)
	}
}
