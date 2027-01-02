package context

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/declarations"
	functionutils "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func catalogDeclaration(variable string) declarations.FunctionDeclaration {
	text := declarations.NewParameterizedTypeSignature(semantics.NewVarCharType(nil, false), []declarations.TypeSignatureParameter{declarations.VariableParameter(variable)}, false)
	return declarations.NewFunctionDeclaration(
		functionutils.NewFunctionName("test", "equal"),
		declarations.NewDeclarationSignature([]*declarations.TypeSignature{text, text}, declarations.NewConcreteTypeSignature(semantics.BoolType)),
		"first",
		utils.Some(functionutils.BuiltInFunctionName("text_equal")),
		utils.Some(functionutils.Equal),
		[]functionutils.NullPolicy{functionutils.PropagateNull, functionutils.PropagateNull},
	)
}

// Verify canonical registration order, alpha-equivalent deduplication and independent input ownership.
func TestFunctionCatalogConstruction(t *testing.T) {
	first := catalogDeclaration("n")
	duplicate := catalogDeclaration("m")
	duplicate.DisplayName = "duplicate"
	other := catalogDeclaration("p")
	other.Name = functionutils.NewFunctionName("test", "other")
	plain := functions.DeclarationFromMetadata(functionutils.NewFunctionName("test", "constant"), functions.NewFunctionMetadata(functions.NewFunctionSignature(nil, semantics.BoolType), "", utils.Optional[functionutils.BuiltInFunctionName]{}, utils.Optional[functionutils.OperatorType]{}, nil))
	definitions := []declarations.FunctionDeclaration{first, duplicate, other, plain}
	catalog := NewFunctionCatalog(definitions)
	require.Len(t, catalog.entries, 3)
	require.Equal(t, []int{0}, catalog.byName[first.Name])
	require.Equal(t, []int{1}, catalog.byName[other.Name])
	require.Equal(t, []int{2}, catalog.byName[plain.Name])
	require.Equal(t, []int{0, 1}, catalog.byBuiltIn["text_equal"])
	require.Equal(t, []int{0, 1}, catalog.byOperator[functionutils.Equal])
	require.Len(t, catalog.byBuiltIn, 1)
	require.Len(t, catalog.byOperator, 1)
	require.Same(t, first.Signature, catalog.entries[0].Signature)
	require.Equal(t, "first", catalog.entries[0].DisplayName)
	definitions[0].Name.Name = "changed"
	first.NullPolicies[0] = functionutils.NullPolicyUnspecified
	require.Equal(t, "equal", catalog.entries[0].Name.Name)
	require.Equal(t, functionutils.PropagateNull, catalog.entries[0].NullPolicies[0])
	empty := NewFunctionCatalog(nil)
	require.Empty(t, empty.entries)
	require.NotNil(t, empty.byName)
	require.NotNil(t, empty.byBuiltIn)
	require.NotNil(t, empty.byOperator)
}

// Verify conflicting duplicates assert only in debug builds.
func TestFunctionCatalogAssertions(t *testing.T) {
	if !assertions.Enabled {
		t.Skip("requires debug assertions")
	}
	for _, mutate := range []func(*declarations.FunctionDeclaration){
		func(d *declarations.FunctionDeclaration) { d.NullPolicies[0] = functionutils.NullPolicyUnspecified },
		func(d *declarations.FunctionDeclaration) {
			d.BuiltInName = utils.Some(functionutils.BuiltInFunctionName("other"))
		},
		func(d *declarations.FunctionDeclaration) { d.Operator = utils.Some(functionutils.NotEqual) },
	} {
		first, conflict := catalogDeclaration("n"), catalogDeclaration("m")
		mutate(&conflict)
		require.Panics(t, func() { NewFunctionCatalog([]declarations.FunctionDeclaration{first, conflict}) })
	}
}

func requireLookupError(t *testing.T, err error, category CatalogErrorCategory) {
	t.Helper()
	var failure *CatalogError
	require.ErrorAs(t, err, &failure)
	require.Equal(t, category, failure.Category())
	require.Equal(t, category != ContractViolation, failure.Unsupported())
}

// Verify all routes return the same resolved identity while preserving effective-call nullability separately.
func TestCatalogLookupRoutes(t *testing.T) {
	definition := catalogDeclaration("n")
	unary := functions.DeclarationFromMetadata(functionutils.NewFunctionName("test", "negate"), functions.NewFunctionMetadata(functions.NewFunctionSignature([]*semantics.Type{semantics.Int64Type}, semantics.Int64Type), "", utils.Optional[functionutils.BuiltInFunctionName]{}, utils.Some(functionutils.Negate), []functionutils.NullPolicy{functionutils.PropagateNull}))
	zero := functions.DeclarationFromMetadata(functionutils.NewFunctionName("test", "constant"), functions.NewFunctionMetadata(functions.NewFunctionSignature(nil, semantics.BoolType), "", utils.Optional[functionutils.BuiltInFunctionName]{}, utils.Optional[functionutils.OperatorType]{}, nil))
	catalog := NewFunctionCatalog([]declarations.FunctionDeclaration{definition, unary, zero})
	bound := uint64(32)
	text := semantics.NewVarCharType(&bound, false)
	arguments := []*semantics.Type{text.WithNullability(true), text}
	named, err := catalog.LookupFunction(definition.Name, arguments)
	require.NoError(t, err)
	builtin, err := catalog.LookupBuiltInFunction("text_equal", arguments)
	require.NoError(t, err)
	comparison, err := catalog.ComparisonFunction(functionutils.Equal, arguments)
	require.NoError(t, err)
	require.True(t, named.Equal(builtin))
	require.True(t, named.Equal(comparison))
	require.False(t, named.Signature().ResultType().Nullable())
	effective, err := named.metadata.BindFunctionSignature(arguments)
	require.NoError(t, err)
	require.True(t, effective.ResultType().Nullable())
	require.True(t, effective.ArgumentTypeAt(0).Nullable())
	_, err = catalog.ArithmeticFunction(functionutils.Negate, []*semantics.Type{semantics.Int64TypeNullable})
	require.NoError(t, err)
	_, err = catalog.LookupFunction(zero.Name, nil)
	require.NoError(t, err)
	for _, lookup := range []func() (*FunctionHandle, error){
		func() (*FunctionHandle, error) { return catalog.LookupBuiltInFunction("missing", arguments) },
		func() (*FunctionHandle, error) { return catalog.LookupFunction(definition.Name, nil) },
		func() (*FunctionHandle, error) {
			return catalog.LookupFunction(definition.Name, []*semantics.Type{semantics.Int64Type, semantics.Int64Type})
		},
		func() (*FunctionHandle, error) { return catalog.ArithmeticFunction(functionutils.Equal, arguments) },
		func() (*FunctionHandle, error) { return catalog.ArithmeticFunction(functionutils.Negate, arguments) },
		func() (*FunctionHandle, error) { return catalog.ComparisonFunction(functionutils.Add, arguments) },
		func() (*FunctionHandle, error) { return catalog.ComparisonFunction(functionutils.Equal, nil) },
		func() (*FunctionHandle, error) { return catalog.ComparisonFunction(functionutils.Equal, arguments[:1]) },
		func() (*FunctionHandle, error) {
			return catalog.ComparisonFunction(functionutils.Equal, []*semantics.Type{text, text, text})
		},
	} {
		handle, err := lookup()
		require.Nil(t, handle)
		requireLookupError(t, err, UnsupportedLookup)
	}
}

// Verify overlap remains ambiguous in either order and repeated variables retain exact bounds.
func TestCatalogLookupAmbiguity(t *testing.T) {
	generic := catalogDeclaration("n")
	bound := uint64(32)
	text := semantics.NewVarCharType(&bound, false)
	arguments := []*semantics.Type{text, text}
	fixed := generic
	fixed.Signature = functions.DeclarationFromSignature(functions.NewFunctionSignature(arguments, semantics.BoolType))
	for _, definitions := range [][]declarations.FunctionDeclaration{{generic, fixed}, {fixed, generic}} {
		_, err := NewFunctionCatalog(definitions).LookupFunction(generic.Name, arguments)
		requireLookupError(t, err, AmbiguousLookup)
	}
	catalog := NewFunctionCatalog([]declarations.FunctionDeclaration{generic, catalogDeclaration("m")})
	first, err := catalog.LookupFunction(generic.Name, arguments)
	require.NoError(t, err)
	bound = 64
	other := semantics.NewVarCharType(&bound, false)
	second, err := catalog.LookupFunction(generic.Name, []*semantics.Type{other, other})
	require.NoError(t, err)
	require.False(t, first.Equal(second))
	_, err = catalog.LookupFunction(generic.Name, []*semantics.Type{text, other})
	requireLookupError(t, err, UnsupportedLookup)
	generic.NullPolicies = []functionutils.NullPolicy{functionutils.NullPolicyUnspecified, functionutils.PropagateNull}
	_, err = NewFunctionCatalog([]declarations.FunctionDeclaration{generic}).LookupFunction(generic.Name, []*semantics.Type{text.WithNullability(true), text})
	requireLookupError(t, err, UnsupportedLookup)
}

// Verify policy adaptation retains intrinsic nullability and never relaxes nested domains.
func TestCallBindingPolicies(t *testing.T) {
	for _, policy := range []functionutils.NullPolicy{functionutils.NullPolicyUnspecified, functionutils.PropagateNull, functionutils.PassNull} {
		metadata := functions.NewFunctionMetadata(functions.NewFunctionSignature([]*semantics.Type{semantics.Int64TypeNullable}, semantics.BoolType), "", utils.Optional[functionutils.BuiltInFunctionName]{}, utils.Optional[functionutils.OperatorType]{}, []functionutils.NullPolicy{policy})
		effective, err := metadata.BindFunctionSignature([]*semantics.Type{semantics.Int64TypeNullable})
		if policy == functionutils.NullPolicyUnspecified {
			require.Error(t, err)
		} else {
			require.NoError(t, err)
			require.Equal(t, policy == functionutils.PropagateNull, effective.ResultType().Nullable())
		}
		_, err = metadata.BindFunctionSignature([]*semantics.Type{semantics.Int64Type})
		require.NoError(t, err)
		_, err = metadata.BindFunctionSignature(nil)
		require.Error(t, err)
	}
	array := semantics.NewArrayType(semantics.Int64Type, false)
	metadata := functions.NewFunctionMetadata(functions.NewFunctionSignature([]*semantics.Type{array}, semantics.BoolTypeNullable), "", utils.Optional[functionutils.BuiltInFunctionName]{}, utils.Optional[functionutils.OperatorType]{}, []functionutils.NullPolicy{functionutils.PropagateNull})
	effective, err := metadata.BindFunctionSignature([]*semantics.Type{array})
	require.NoError(t, err)
	require.True(t, effective.ResultType().Nullable())
	_, err = metadata.BindFunctionSignature([]*semantics.Type{semantics.NewArrayType(semantics.Int64TypeNullable, false)})
	require.Error(t, err)
}

// Inject an unbound result variable in release to ensure ambiguity cannot conceal a declaration failure.
func TestCatalogLookupContractFailure(t *testing.T) {
	if assertions.Enabled {
		t.Skip("declaration constructor rejects unbound result variables in debug")
	}
	first := catalogDeclaration("n")
	second := first
	second.Name = functionutils.NewFunctionName("test", "other")
	broken := first
	missing := declarations.NewParameterizedTypeSignature(semantics.NewVarCharType(nil, false), []declarations.TypeSignatureParameter{declarations.VariableParameter("missing")}, false)
	broken.Signature = declarations.NewDeclarationSignature(first.Signature.Arguments(), missing)
	catalog := NewFunctionCatalog([]declarations.FunctionDeclaration{first, second, broken})
	text := semantics.NewVarCharType(nil, false)
	_, err := catalog.LookupBuiltInFunction("text_equal", []*semantics.Type{text, text})
	requireLookupError(t, err, ContractViolation)
	var cause *functions.DeclarationBindingError
	require.ErrorAs(t, err, &cause)
	require.False(t, cause.Unsupported())
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}

// Verify queries share resolved metadata, distinguish operator families and enforce handle ownership.
func TestCatalogInspection(t *testing.T) {
	comparison := catalogDeclaration("n")
	arithmetic := functions.DeclarationFromMetadata(functionutils.NewFunctionName("test", "negate"), functions.NewFunctionMetadata(functions.NewFunctionSignature([]*semantics.Type{semantics.Int64Type}, semantics.Int64Type), "", utils.Optional[functionutils.BuiltInFunctionName]{}, utils.Some(functionutils.Negate), []functionutils.NullPolicy{functionutils.PropagateNull}))
	plain := functions.DeclarationFromMetadata(functionutils.NewFunctionName("test", "constant"), functions.NewFunctionMetadata(functions.NewFunctionSignature(nil, semantics.BoolType), "", utils.Optional[functionutils.BuiltInFunctionName]{}, utils.Optional[functionutils.OperatorType]{}, nil))
	catalog := NewFunctionCatalog([]declarations.FunctionDeclaration{comparison, arithmetic, plain})
	text := semantics.NewVarCharType(nil, false)
	for _, tc := range []struct {
		definition             declarations.FunctionDeclaration
		arguments              []*semantics.Type
		arithmetic, comparison bool
	}{
		{comparison, []*semantics.Type{text, text}, false, true},
		{arithmetic, []*semantics.Type{semantics.Int64TypeNullable}, true, false},
		{plain, nil, false, false},
	} {
		handle, err := catalog.LookupFunction(tc.definition.Name, tc.arguments)
		require.NoError(t, err)
		metadata, err := catalog.Metadata(handle)
		require.NoError(t, err)
		require.Same(t, handle.metadata, metadata)
		require.Same(t, handle.Signature(), metadata.Signature())
		require.Equal(t, tc.arithmetic, catalog.IsArithmeticFunction(handle))
		require.Equal(t, tc.comparison, catalog.IsComparisonFunction(handle))
		foreign := NewFunctionCatalog([]declarations.FunctionDeclaration{tc.definition})
		value, err := foreign.Metadata(handle)
		require.Nil(t, value)
		var failure *CatalogError
		require.ErrorAs(t, err, &failure)
		require.Equal(t, IncompatibleHandle, failure.Category())
		require.False(t, failure.Unsupported())
		if assertions.Enabled {
			require.Panics(t, func() { foreign.IsArithmeticFunction(handle) })
			require.Panics(t, func() { foreign.IsComparisonFunction(handle) })
		}
		for _, index := range []int{-1, len(catalog.entries)} {
			invalid := *handle
			invalid.index = index
			value, err = catalog.Metadata(&invalid)
			require.Nil(t, value)
			require.ErrorAs(t, err, &failure)
			require.Equal(t, UnknownHandle, failure.Category())
			require.False(t, failure.Unsupported())
			if assertions.Enabled {
				require.Panics(t, func() { catalog.IsArithmeticFunction(&invalid) })
				require.Panics(t, func() { catalog.IsComparisonFunction(&invalid) })
			}
		}
	}
	if assertions.Enabled {
		require.Panics(t, func() { catalog.Metadata(nil) })
		require.Panics(t, func() { catalog.IsArithmeticFunction(nil) })
		require.Panics(t, func() { catalog.IsComparisonFunction(nil) })
	}
}

// Concrete lookups share immutable implementation metadata while binding call nullability independently.
func TestConcreteCatalogLookupReuse(t *testing.T) {
	metadata := functions.NewFunctionMetadata(functions.NewFunctionSignature([]*semantics.Type{semantics.Int64Type}, semantics.BoolType), "fixed", utils.Optional[functionutils.BuiltInFunctionName]{}, utils.Optional[functionutils.OperatorType]{}, []functionutils.NullPolicy{functionutils.PropagateNull})
	definition := functions.DeclarationFromMetadata(functionutils.NewFunctionName("test", "fixed"), metadata)
	catalog := NewFunctionCatalog([]declarations.FunctionDeclaration{definition})
	arguments := []*semantics.Type{semantics.Int64Type}
	first, err := catalog.LookupFunction(definition.Name, arguments)
	require.NoError(t, err)
	allocs := testing.AllocsPerRun(100, func() {
		handle, err := catalog.LookupFunction(definition.Name, arguments)
		if err != nil || handle != first {
			t.Fatal("expected the shared concrete handle")
		}
	})
	require.Zero(t, allocs)
	arguments[0] = semantics.Int64TypeNullable
	nullable, err := catalog.LookupFunction(definition.Name, arguments)
	require.NoError(t, err)
	require.Same(t, first, nullable)
	effective, err := nullable.metadata.BindFunctionSignature(arguments)
	require.NoError(t, err)
	require.True(t, effective.ResultType().Nullable())
	require.False(t, first.Signature().ResultType().Nullable())
	arguments[0] = semantics.BoolType
	_, err = catalog.LookupFunction(definition.Name, arguments)
	requireLookupError(t, err, UnsupportedLookup)
}

func TestCatalogWholeTypeVariables(t *testing.T) {
	definition := func(name string) declarations.FunctionDeclaration {
		variable := declarations.NewTypeVariableSignature(name, false)
		array := declarations.NewParameterizedTypeSignature(semantics.NewArrayType(semantics.BoolType, false), []declarations.TypeSignatureParameter{declarations.TypeParameter(variable)}, false)
		return declarations.NewFunctionDeclaration(
			functionutils.NewFunctionName("test", "array_item"),
			declarations.NewDeclarationSignature([]*declarations.TypeSignature{array, variable}, variable),
			"array_item", utils.Some(functionutils.BuiltInFunctionName("array_item")),
			utils.Optional[functionutils.OperatorType]{},
			[]functionutils.NullPolicy{functionutils.PropagateNull, functionutils.PropagateNull},
		)
	}
	generic := definition("T")
	catalog := NewFunctionCatalog([]declarations.FunctionDeclaration{generic, definition("U")})
	require.Len(t, catalog.entries, 1)
	limit := uint64(16)
	for _, domain := range []*semantics.Type{semantics.Int64Type, semantics.NewVarCharType(&limit, false)} {
		arguments := []*semantics.Type{semantics.NewArrayType(domain, false), domain.WithNullability(true)}
		handle, err := catalog.LookupFunction(generic.Name, arguments)
		require.NoError(t, err)
		builtin, err := catalog.LookupBuiltInFunction("array_item", arguments)
		require.NoError(t, err)
		require.True(t, handle.Equal(builtin))
		require.True(t, handle.Signature().ArgumentTypeAt(0).Equal(arguments[0]))
		require.True(t, handle.Signature().ArgumentTypeAt(1).Equal(domain))
		require.True(t, handle.Signature().ResultType().Equal(domain))
		effective, err := handle.metadata.BindFunctionSignature(arguments)
		require.NoError(t, err)
		require.True(t, effective.ResultType().Equal(domain.WithNullability(true)))
		for _, invalid := range [][]*semantics.Type{
			{arguments[0], semantics.BoolType},
			{semantics.NewArrayType(domain.WithNullability(true), false), domain},
		} {
			refused, err := catalog.LookupFunction(generic.Name, invalid)
			require.Nil(t, refused)
			requireLookupError(t, err, UnsupportedLookup)
		}
		fixed := generic
		fixed.Signature = functions.DeclarationFromSignature(handle.Signature())
		for _, definitions := range [][]declarations.FunctionDeclaration{{generic, fixed}, {fixed, generic}} {
			_, err := NewFunctionCatalog(definitions).LookupFunction(generic.Name, arguments)
			requireLookupError(t, err, AmbiguousLookup)
		}
	}
}

func operatorDeclaration(name string, operator functionutils.OperatorType, typ *declarations.TypeSignature, requirements ...declarations.OperatorDependency) declarations.FunctionDeclaration {
	classification := utils.Optional[functionutils.OperatorType]{}
	if operator != 0 {
		classification = utils.Some(operator)
	}
	return declarations.NewFunctionDeclaration(functionutils.NewFunctionName("test", name),
		declarations.NewDeclarationSignature([]*declarations.TypeSignature{typ, typ}, declarations.NewConcreteTypeSignature(semantics.BoolType)), name,
		utils.Some(functionutils.BuiltInFunctionName(name)), classification,
		[]functionutils.NullPolicy{functionutils.PropagateNull, functionutils.PropagateNull}, requirements...)
}

func dependency(operator functionutils.OperatorType, typ *declarations.TypeSignature) declarations.OperatorDependency {
	return declarations.NewOperatorDependency(operator, []*declarations.TypeSignature{typ, typ})
}

func TestCatalogOperatorDependencies(t *testing.T) {
	variable := declarations.NewTypeVariableSignature("T", false)
	parent := operatorDeclaration("parent", 0, variable, dependency(functionutils.Equal, variable), dependency(functionutils.LessThan, variable))
	renamed := declarations.NewTypeVariableSignature("U", false)
	duplicate := operatorDeclaration("parent", 0, renamed, dependency(functionutils.Equal, renamed), dependency(functionutils.LessThan, renamed))
	equal := operatorDeclaration("equal", functionutils.Equal, variable)
	less := operatorDeclaration("less", functionutils.LessThan, variable, dependency(functionutils.Equal, variable))
	catalog := NewFunctionCatalog([]declarations.FunctionDeclaration{parent, duplicate, less, equal})
	require.Len(t, catalog.entries, 3)
	bound := uint64(16)
	for _, typ := range []*semantics.Type{semantics.Int64Type, semantics.NewVarCharType(&bound, false)} {
		arguments := []*semantics.Type{typ.WithNullability(true), typ}
		handle, err := catalog.LookupFunction(parent.Name, arguments)
		require.NoError(t, err)
		builtin, err := catalog.LookupBuiltInFunction("parent", arguments)
		require.NoError(t, err)
		require.True(t, handle.Equal(builtin))
		require.Len(t, handle.Dependencies(), 2)
		for i, operator := range []functionutils.OperatorType{functionutils.Equal, functionutils.LessThan} {
			expected, err := catalog.ComparisonFunction(operator, []*semantics.Type{typ, typ})
			require.NoError(t, err)
			require.True(t, handle.Dependencies()[i].Equal(expected))
			require.True(t, handle.Dependencies()[i].Signature().ArgumentTypeAt(0).Equal(typ))
		}
		require.True(t, handle.Dependencies()[1].Dependencies()[0].Equal(handle.Dependencies()[0]))
	}
}

func TestConcreteDependenciesAndRefusal(t *testing.T) {
	typ := declarations.NewConcreteTypeSignature(semantics.Int64Type)
	parent := operatorDeclaration("parent", 0, typ, dependency(functionutils.Equal, typ), dependency(functionutils.LessThan, typ))
	equal := operatorDeclaration("equal", functionutils.Equal, typ)
	less := operatorDeclaration("less", functionutils.LessThan, typ)
	arguments := []*semantics.Type{semantics.Int64Type, semantics.Int64Type}
	catalog := NewFunctionCatalog([]declarations.FunctionDeclaration{parent, equal})
	require.Nil(t, catalog.fixed[0], "concrete requirements must not bypass lookup")
	require.NotNil(t, catalog.fixed[1])
	for range 2 {
		handle, err := catalog.LookupFunction(parent.Name, arguments)
		require.Nil(t, handle)
		requireLookupError(t, err, UnsupportedLookup)
		require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
		require.ErrorContains(t, err, "dependency 1")
	}
	complete := NewFunctionCatalog([]declarations.FunctionDeclaration{parent, equal, less})
	handle, err := complete.LookupFunction(parent.Name, arguments)
	require.NoError(t, err)
	require.Len(t, handle.Dependencies(), 2)
	require.Same(t, complete.fixed[1], handle.Dependencies()[0])

	ambiguousEqual := operatorDeclaration("other_equal", functionutils.Equal, typ)
	ambiguous := NewFunctionCatalog([]declarations.FunctionDeclaration{parent, equal, ambiguousEqual, less})
	handle, err = ambiguous.LookupFunction(parent.Name, arguments)
	require.Nil(t, handle)
	requireLookupError(t, err, AmbiguousLookup)
	require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
	// A refused generic candidate does not suppress an independent valid overload.
	variable := declarations.NewTypeVariableSignature("T", false)
	generic := operatorDeclaration("fallback", 0, variable, dependency(functionutils.Equal, variable))
	fallback := operatorDeclaration("fallback", 0, typ)
	catalog = NewFunctionCatalog([]declarations.FunctionDeclaration{generic, fallback})
	handle, err = catalog.LookupFunction(fallback.Name, arguments)
	require.NoError(t, err)
	require.Empty(t, handle.Dependencies())
}

func TestDependencyCyclesAndContractPrecedence(t *testing.T) {
	variable := declarations.NewTypeVariableSignature("T", false)
	self := operatorDeclaration("self", functionutils.Equal, variable, dependency(functionutils.Equal, variable))
	indirect := operatorDeclaration("indirect", functionutils.Equal, variable, dependency(functionutils.LessThan, variable))
	less := operatorDeclaration("less", functionutils.LessThan, variable, dependency(functionutils.Equal, variable))
	// Refusal must not hide a cycle in a later requirement.
	refused := operatorDeclaration("refused", functionutils.Equal, variable, dependency(functionutils.GreaterThan, variable), dependency(functionutils.Equal, variable))
	// Re-entering a declaration with expanding types must terminate too.
	array := declarations.NewParameterizedTypeSignature(semantics.NewArrayType(semantics.BoolType, false), []declarations.TypeSignatureParameter{declarations.TypeParameter(variable)}, false)
	expanding := operatorDeclaration("expanding", functionutils.Equal, variable, dependency(functionutils.Equal, array))
	arguments := []*semantics.Type{semantics.Int64Type, semantics.Int64Type}
	for _, definitions := range [][]declarations.FunctionDeclaration{{self}, {indirect, less}, {refused}, {expanding}} {
		catalog := NewFunctionCatalog(definitions)
		for range 2 {
			handle, err := catalog.ComparisonFunction(functionutils.Equal, arguments)
			require.Nil(t, handle)
			requireLookupError(t, err, ContractViolation)
			require.ErrorIs(t, err, merr.ErrServiceInternal)
			require.ErrorContains(t, err, "recursive operator dependency")
		}
	}
	// An otherwise ambiguous candidate set must still expose the recursive contract failure.
	first := operatorDeclaration("first", functionutils.Equal, variable)
	second := operatorDeclaration("second", functionutils.Equal, variable)
	for _, definitions := range [][]declarations.FunctionDeclaration{{first, second, self}, {self, second, first}} {
		_, err := NewFunctionCatalog(definitions).ComparisonFunction(functionutils.Equal, arguments)
		requireLookupError(t, err, ContractViolation)
	}
}

func TestDependencyDuplicateContracts(t *testing.T) {
	if !assertions.Enabled {
		t.Skip("requires debug assertions")
	}
	variable := declarations.NewTypeVariableSignature("T", false)
	first := operatorDeclaration("parent", 0, variable, dependency(functionutils.Equal, variable))
	conflict := operatorDeclaration("parent", 0, variable, dependency(functionutils.LessThan, variable))
	require.Panics(t, func() { NewFunctionCatalog([]declarations.FunctionDeclaration{first, conflict}) })
}

func TestUnboundDependencyContract(t *testing.T) {
	if assertions.Enabled {
		t.Skip("constructor assertions reject this malformed declaration")
	}
	typ := declarations.NewConcreteTypeSignature(semantics.Int64Type)
	missing := declarations.NewTypeVariableSignature("missing", false)
	parent := operatorDeclaration("parent", 0, typ, dependency(functionutils.Equal, missing))
	handle, err := NewFunctionCatalog([]declarations.FunctionDeclaration{parent}).LookupFunction(parent.Name, []*semantics.Type{semantics.Int64Type, semantics.Int64Type})
	require.Nil(t, handle)
	requireLookupError(t, err, ContractViolation)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.ErrorContains(t, err, "unbound type variable")
}

func TestArrayElementDependencyBinding(t *testing.T) {
	variable := declarations.NewTypeVariableSignature("T", false)
	array := declarations.NewParameterizedTypeSignature(semantics.NewArrayType(semantics.BoolType, false), []declarations.TypeSignatureParameter{declarations.TypeParameter(variable)}, false)
	parent := declarations.NewFunctionDeclaration(functionutils.NewFunctionName("test", "array_item"),
		declarations.NewDeclarationSignature([]*declarations.TypeSignature{array, variable}, declarations.NewConcreteTypeSignature(semantics.BoolType)), "array_item",
		utils.Optional[functionutils.BuiltInFunctionName]{}, utils.Optional[functionutils.OperatorType]{},
		[]functionutils.NullPolicy{functionutils.PropagateNull, functionutils.PropagateNull}, dependency(functionutils.Equal, variable))
	integer := declarations.NewConcreteTypeSignature(semantics.Int64Type)
	equal := operatorDeclaration("equal", functionutils.Equal, integer)
	catalog := NewFunctionCatalog([]declarations.FunctionDeclaration{parent, equal})
	handle, err := catalog.LookupFunction(parent.Name, []*semantics.Type{semantics.NewArrayType(semantics.Int64Type, true), semantics.Int64TypeNullable})
	require.NoError(t, err)
	require.Len(t, handle.Dependencies(), 1)
	require.True(t, handle.Dependencies()[0].Signature().ArgumentTypeAt(0).Equal(semantics.Int64Type))
	context := NewFunctionContext(catalog, nil)
	value := semantics.NewInteger(semantics.Int64Type, 1)
	_, err = context.Evaluate(handle.Dependencies()[0], []*semantics.Value{value, value})
	requireEvaluationCategory(t, err, EvaluationUnavailable)
	for _, arguments := range [][]*semantics.Type{
		{semantics.NewArrayType(semantics.Int64TypeNullable, false), semantics.Int64Type},
		{semantics.NewArrayType(semantics.Float64Type, false), semantics.Float64Type},
	} {
		refused, err := catalog.LookupFunction(parent.Name, arguments)
		require.Nil(t, refused)
		requireLookupError(t, err, UnsupportedLookup)
	}
}

func TestUnaryArithmeticDependency(t *testing.T) {
	variable := declarations.NewTypeVariableSignature("T", false)
	negation := declarations.NewOperatorDependency(functionutils.Negate, []*declarations.TypeSignature{variable})
	parent := operatorDeclaration("parent", 0, variable, negation)
	negate := declarations.NewFunctionDeclaration(functionutils.NewFunctionName("test", "negate"),
		declarations.NewDeclarationSignature([]*declarations.TypeSignature{variable}, variable), "negate",
		utils.Optional[functionutils.BuiltInFunctionName]{}, utils.Some(functionutils.Negate), []functionutils.NullPolicy{functionutils.PropagateNull})
	catalog := NewFunctionCatalog([]declarations.FunctionDeclaration{parent, negate})
	handle, err := catalog.LookupFunction(parent.Name, []*semantics.Type{semantics.Int64Type, semantics.Int64Type})
	require.NoError(t, err)
	expected, err := catalog.ArithmeticFunction(functionutils.Negate, []*semantics.Type{semantics.Int64Type})
	require.NoError(t, err)
	require.True(t, handle.Dependencies()[0].Equal(expected))
}
