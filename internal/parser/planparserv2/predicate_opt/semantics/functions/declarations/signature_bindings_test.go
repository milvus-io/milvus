package declarations

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Verify exact bounds, repeated-variable conflicts and isolation from other calls and caller slices.
func TestBindTypeSignatures(t *testing.T) {
	n := textSignature("n")
	bound := uint64(32)
	text := semantics.NewVarCharType(&bound, true)
	signatures, actual := []*TypeSignature{n, n}, []*semantics.Type{text, text}
	bindings, ok := BindTypeSignatures(signatures, actual)
	require.True(t, ok)
	signatures[0] = textSignature("changed")
	actual[0] = semantics.BoolType
	resolved, err := bindings.Resolve(n)
	require.NoError(t, err)
	require.True(t, resolved.Equal(text.WithNullability(false)))
	require.True(t, text.Nullable())
	otherBound := uint64(64)
	for _, other := range []*semantics.Type{semantics.NewVarCharType(&otherBound, false), semantics.NewVarCharType(nil, false), semantics.BoolType} {
		partial, ok := BindTypeSignatures([]*TypeSignature{n, n}, []*semantics.Type{text, other})
		require.False(t, ok)
		require.Nil(t, partial)
	}
	for _, limit := range []*uint64{new(uint64), &otherBound, nil} {
		typ := semantics.NewVarCharType(limit, false)
		independent, ok := BindTypeSignatures([]*TypeSignature{n}, []*semantics.Type{typ})
		require.True(t, ok)
		got, err := independent.Resolve(n)
		require.NoError(t, err)
		require.True(t, got.Equal(typ))
	}
	again, err := bindings.Resolve(n)
	require.NoError(t, err)
	require.True(t, again.Equal(resolved))
	failed, ok := BindTypeSignatures([]*TypeSignature{n}, nil)
	require.False(t, ok)
	require.Nil(t, failed)
}

// Verify recursive binding preserves exact nested nullability, field names and shared variables.
func TestBindNestedSignatures(t *testing.T) {
	base := semantics.NewVarCharType(nil, false)
	n := NewParameterizedTypeSignature(base, []TypeSignatureParameter{VariableParameter("n")}, true)
	array := NewParameterizedTypeSignature(semantics.NewArrayType(base, false), []TypeSignatureParameter{TypeParameter(n)}, false)
	record := NewParameterizedTypeSignature(semantics.NewStructType(nil, false), []TypeSignatureParameter{NamedTypeParameter("items", array), NamedTypeParameter("name", n)}, false)
	limit := uint64(12)
	text := semantics.NewVarCharType(&limit, true)
	actual := semantics.NewStructType([]semantics.StructField{{Name: "items", Type: semantics.NewArrayType(text, false)}, {Name: "name", Type: text}}, true)
	bindings, ok := BindTypeSignatures([]*TypeSignature{record}, []*semantics.Type{actual})
	require.True(t, ok)
	resolved, err := bindings.Resolve(record)
	require.NoError(t, err)
	require.True(t, resolved.Equal(actual.WithNullability(false)))
	fields := actual.Fields()
	for _, change := range []func([]semantics.StructField){
		func(f []semantics.StructField) { f[0].Name = "other" },
		func(f []semantics.StructField) { f[0], f[1] = f[1], f[0] },
		func(f []semantics.StructField) { f[0].Type = f[0].Type.WithNullability(true) },
		func(f []semantics.StructField) {
			f[0].Type = semantics.NewArrayType(text.WithNullability(false), false)
		},
		func(f []semantics.StructField) {
			other := uint64(13)
			f[1].Type = semantics.NewVarCharType(&other, true)
		},
	} {
		changed := append([]semantics.StructField(nil), fields...)
		change(changed)
		failed, ok := BindTypeSignatures([]*TypeSignature{record}, []*semantics.Type{semantics.NewStructType(changed, false)})
		require.False(t, ok)
		require.Nil(t, failed)
	}
	// Fixed nested domains also retain nullability, unlike the argument root.
	fixedArray := NewParameterizedTypeSignature(semantics.NewArrayType(base, false), []TypeSignatureParameter{TypeParameter(NewConcreteTypeSignature(text))}, false)
	_, ok = BindTypeSignatures([]*TypeSignature{fixedArray}, []*semantics.Type{semantics.NewArrayType(text.WithNullability(false), false)})
	require.False(t, ok)
}

// Verify concrete resolution covers finite extremes, unboundedness, empty composites and parameterless scalars.
func TestResolveTypes(t *testing.T) {
	bindings, ok := BindTypeSignatures(nil, nil)
	require.True(t, ok)
	base := semantics.NewVarCharType(nil, false)
	for _, number := range []uint64{0, 32, ^uint64(0)} {
		signature := NewParameterizedTypeSignature(base, []TypeSignatureParameter{LiteralParameter(number)}, true)
		typ, err := bindings.Resolve(signature)
		require.NoError(t, err)
		require.True(t, typ.Equal(semantics.NewVarCharType(&number, true)))
		_, ok := BindTypeSignatures([]*TypeSignature{signature}, []*semantics.Type{typ})
		require.True(t, ok)
		_, ok = BindTypeSignatures([]*TypeSignature{signature}, []*semantics.Type{semantics.NewVarCharType(nil, false)})
		require.False(t, ok)
	}
	unbounded := NewParameterizedTypeSignature(base, []TypeSignatureParameter{UnboundedParameter()}, false)
	typ, err := bindings.Resolve(unbounded)
	require.NoError(t, err)
	require.True(t, typ.Equal(base))
	_, ok = BindTypeSignatures([]*TypeSignature{unbounded}, []*semantics.Type{base})
	require.True(t, ok)
	for _, base := range []*semantics.Type{semantics.BoolType, semantics.Int64Type, semantics.Float32Type, semantics.NewStructType(nil, false)} {
		signature := NewParameterizedTypeSignature(base, nil, true)
		typ, err := bindings.Resolve(signature)
		require.NoError(t, err)
		require.True(t, typ.Equal(base.WithNullability(true)))
		_, ok := BindTypeSignatures([]*TypeSignature{signature}, []*semantics.Type{typ})
		require.True(t, ok)
	}
	fixed := NewConcreteTypeSignature(semantics.Int8TypeNullable)
	typ, err = bindings.Resolve(fixed)
	require.NoError(t, err)
	require.Same(t, semantics.Int8TypeNullable, typ)
}

// Verify missing variables retain their cause through nested resolution.
func TestResolveFailures(t *testing.T) {
	bindings, _ := BindTypeSignatures(nil, nil)
	text := semantics.NewVarCharType(nil, false)
	missing := textSignature("missing")
	nested := NewParameterizedTypeSignature(semantics.NewArrayType(text, false), []TypeSignatureParameter{TypeParameter(missing)}, false)
	typ, err := bindings.Resolve(nested)
	require.Nil(t, typ)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.ErrorContains(t, err, "array element")
}

// Concrete declaration binding needs only its result wrapper, with no map or argument-slice copy.
func TestConcreteDeclarationBindingAllocations(t *testing.T) {
	fixed := NewConcreteTypeSignature(semantics.Int64Type)
	declaration := NewDeclarationSignature([]*TypeSignature{fixed}, fixed)
	actual := []*semantics.Type{semantics.Int64TypeNullable}
	var bindings *SignatureBindings
	allocs := testing.AllocsPerRun(100, func() {
		var ok bool
		bindings, ok = declaration.BindArguments(actual)
		if !ok {
			t.Fatal("expected a concrete match ignoring outer nullability")
		}
	})
	require.Equal(t, float64(1), allocs)
	resolved, err := bindings.Resolve(declaration.Result())
	require.NoError(t, err)
	require.Same(t, semantics.Int64Type, resolved)
}

func arraySignature(element *TypeSignature) *TypeSignature {
	return NewParameterizedTypeSignature(semantics.NewArrayType(semantics.BoolType, false), []TypeSignatureParameter{TypeParameter(element)}, false)
}

func TestBindTypeVariables(t *testing.T) {
	variable := NewTypeVariableSignature("T", false)
	limit := uint64(32)
	text := semantics.NewVarCharType(&limit, false)
	for _, domain := range []*semantics.Type{
		semantics.BoolType, semantics.Int8Type, semantics.Int64Type, semantics.Float32Type,
		text, semantics.NewVarCharType(nil, false),
		semantics.NewArrayType(semantics.Int64TypeNullable, false),
		semantics.NewStructType([]semantics.StructField{{Name: "value", Type: text.WithNullability(true)}}, false),
	} {
		bindings, ok := BindTypeSignatures([]*TypeSignature{variable, variable}, []*semantics.Type{domain, domain.WithNullability(true)})
		require.True(t, ok)
		for _, nullable := range []bool{false, true} {
			resolved, err := bindings.Resolve(NewTypeVariableSignature("T", nullable))
			require.NoError(t, err)
			require.True(t, resolved.Equal(domain.WithNullability(nullable)))
		}
		resolved, err := bindings.Resolve(arraySignature(variable))
		require.NoError(t, err)
		require.True(t, resolved.Equal(semantics.NewArrayType(domain, false)))
	}
	otherLimit := uint64(64)
	for _, pair := range [][2]*semantics.Type{
		{semantics.Int8Type, semantics.Int64Type},
		{semantics.Int64Type, semantics.Float64Type},
		{text, semantics.NewVarCharType(&otherLimit, false)},
		{text, semantics.NewVarCharType(nil, false)},
		{semantics.NewArrayType(semantics.Int64Type, false), semantics.NewArrayType(semantics.Int64TypeNullable, false)},
		{semantics.NewStructType([]semantics.StructField{{Name: "a", Type: text}}, false), semantics.NewStructType([]semantics.StructField{{Name: "b", Type: text}}, false)},
	} {
		bindings, ok := BindTypeSignatures([]*TypeSignature{variable, variable}, pair[:])
		require.False(t, ok)
		require.Nil(t, bindings)
	}
}

func TestTypeVariableOccurrenceNullability(t *testing.T) {
	for _, declaredNullable := range []bool{false, true} {
		variable := NewTypeVariableSignature("T", declaredNullable)
		for _, elementNullable := range []bool{false, true} {
			for _, candidateNullable := range []bool{false, true} {
				array := semantics.NewArrayType(semantics.Int64Type.WithNullability(elementNullable), true)
				candidate := semantics.Int64Type.WithNullability(candidateNullable)
				for _, reverse := range []bool{false, true} {
					signatures := []*TypeSignature{arraySignature(variable), variable}
					actual := []*semantics.Type{array, candidate}
					if reverse {
						signatures[0], signatures[1] = signatures[1], signatures[0]
						actual[0], actual[1] = actual[1], actual[0]
					}
					bindings, ok := BindTypeSignatures(signatures, actual)
					require.Equal(t, declaredNullable == elementNullable, ok)
					if !ok {
						require.Nil(t, bindings)
						continue
					}
					resolved, err := bindings.Resolve(arraySignature(variable))
					require.NoError(t, err)
					require.True(t, resolved.Equal(array.WithNullability(false)))
				}
			}
		}
	}
}

func TestTypeAndLiteralBindingsAreIndependent(t *testing.T) {
	variable, text := NewTypeVariableSignature("T", false), textSignature("T")
	limit := uint64(12)
	actualText := semantics.NewVarCharType(&limit, false)
	bindings, ok := BindTypeSignatures([]*TypeSignature{variable, text}, []*semantics.Type{semantics.Int64Type, actualText})
	require.True(t, ok)
	result := NewParameterizedTypeSignature(semantics.NewStructType(nil, false), []TypeSignatureParameter{NamedTypeParameter("item", variable), NamedTypeParameter("label", text)}, false)
	resolved, err := bindings.Resolve(result)
	require.NoError(t, err)
	require.True(t, resolved.Equal(semantics.NewStructType([]semantics.StructField{{Name: "item", Type: semantics.Int64Type}, {Name: "label", Type: actualText}}, false)))
	independent, ok := BindTypeSignatures([]*TypeSignature{variable}, []*semantics.Type{semantics.BoolType})
	require.True(t, ok)
	got, err := independent.Resolve(variable)
	require.NoError(t, err)
	require.True(t, got.Equal(semantics.BoolType))
	got, err = bindings.Resolve(variable)
	require.NoError(t, err)
	require.True(t, got.Equal(semantics.Int64Type))

	empty, _ := BindTypeSignatures(nil, nil)
	got, err = empty.Resolve(arraySignature(variable))
	require.Nil(t, got)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.ErrorContains(t, err, "array element")
	require.ErrorContains(t, err, "unbound type variable")
}
