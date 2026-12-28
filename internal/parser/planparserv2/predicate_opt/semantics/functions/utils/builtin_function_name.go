// Package utils defines function identities, operator classifications and NULL policies.
package utils

// Identifies a built-in semantic operation independently of namespace or display spelling.
// Names alone establish neither signature support nor rewrite safety.
type BuiltInFunctionName string

const (
	BuiltInArrayContains    BuiltInFunctionName = "array_contains"
	BuiltInArrayContainsAny BuiltInFunctionName = "array_contains_any"
	BuiltInArrayContainsAll BuiltInFunctionName = "array_contains_all"
	BuiltInArrayLength      BuiltInFunctionName = "array_length"
)

// Typed operator identities omit nullability and do not imply evaluator availability.
const (
	BuiltInBoolEqual               BuiltInFunctionName = "bool.equal"
	BuiltInInt64Add                BuiltInFunctionName = "int64.add"
	BuiltInInt64Subtract           BuiltInFunctionName = "int64.subtract"
	BuiltInInt64Multiply           BuiltInFunctionName = "int64.multiply"
	BuiltInInt64Divide             BuiltInFunctionName = "int64.divide"
	BuiltInInt64Modulus            BuiltInFunctionName = "int64.modulus"
	BuiltInInt64Equal              BuiltInFunctionName = "int64.equal"
	BuiltInInt64NotEqual           BuiltInFunctionName = "int64.not_equal"
	BuiltInInt64LessThan           BuiltInFunctionName = "int64.less_than"
	BuiltInInt64LessThanOrEqual    BuiltInFunctionName = "int64.less_than_or_equal"
	BuiltInInt64GreaterThan        BuiltInFunctionName = "int64.greater_than"
	BuiltInInt64GreaterThanOrEqual BuiltInFunctionName = "int64.greater_than_or_equal"
	BuiltInVarCharEqual            BuiltInFunctionName = "varchar.equal"
	BuiltInFloat32Add              BuiltInFunctionName = "float32.add"
	BuiltInFloat32Subtract         BuiltInFunctionName = "float32.subtract"
	BuiltInFloat32Multiply         BuiltInFunctionName = "float32.multiply"
	BuiltInFloat32Divide           BuiltInFunctionName = "float32.divide"
	BuiltInFloat32Equal            BuiltInFunctionName = "float32.equal"
	BuiltInFloat64Equal            BuiltInFunctionName = "float64.equal"
)
