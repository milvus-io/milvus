# Contextual type inference

A JSON path has no single scalar type in the schema. The optimizer determines
its type from the operation that consumes it. For example, [normalization](../../normalization/normalization.go)
can split `doc["p"] IN [1, "a"]` into two terms that share a `ColumnInfo`
pointer. The numeric term needs a numeric domain and the string term needs
VARCHAR. Keying by column alone would conflate those uses.

## Inference and lifetime

[Translator.FromExpr](../translation/translation.go) creates private inference
state for each import. Collection, resolution and translation use the same
immutable native tree. Do not clone nodes between these steps: lookup depends
on the identity of both the column and its consuming expression.

1. [Collect](collect.go) traverses the native tree in postorder. It records the
   consuming expressions for each JSON-path column and caches [known types](known_types.go)
   derived from metadata, literals and already visited children. A known result
   type does not imply that an operator can be bound or exported.
2. [Resolve](resolve.go) computes one nullable type per distinct
   `(*planpb.ColumnInfo, *planpb.Expr)` pair. It publishes results only when
   every context resolves. A bare path with no consuming context is unresolved.
3. [ResolvedType](type_inference.go) supplies the contextual type to translation.
   Translation retains the native column descriptor and binds supported
   operators. Inference does not cast literals, evaluate calls or rewrite the
   source.

Each collection resets prior state. If either phase fails, `Infer` discards
the attempt's results. Collection also visits opaque bodies, so an unresolved
JSON use inside a call, MATCH or sampling predicate can prevent optimization
of the entire predicate. The [parser fallback](../orchestration/integration.go)
then retains the normalized input.

## JSON-path domains

| Consuming operation | Resolved domain |
| --- | --- |
| Numeric comparison | `Union{Int64, Double}`; preserve the literal's concrete type |
| String comparison or supported pattern match | Unbounded VARCHAR |
| Boolean equality or inequality | Bool; ordering is unsupported |
| Binary range | Both bounds must select the same numeric or string domain |
| Nonempty forward membership | Union of scalar domains; each numeric literal contributes `Union{Int64, Double}` |
| Arithmetic with a known numeric peer | Int64 or Double according to the peer; modulo and bitwise operations require an integer peer |
| Array length, EXISTS, NULL test or JSON containment | JSON; these operations do not establish a scalar leaf type |

All resolved path types are nullable even when the base column is not.
Missing paths, nulls and type mismatches must not be treated as ordinary
non-null values. Ordered NaN bounds, incompatible range bounds, field-to-field
JSON comparisons and unsupported contexts refuse inference.

Numeric comparisons do not widen integer literals to Double. Numeric and
string uses of the same path do not share facts. Resolving a heterogeneous
membership type does not make it eligible for scalar domain merging.

## Verification

[Collection tests](collect_test.go) cover protobuf traversal and shared
pointers. [Resolution tests](resolve_test.go) cover domain selection and failure
cleanup. [Translation tests](../translation/inference_test.go) verify that
successive imports do not share inference state.
