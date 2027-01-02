# Native expression utilities

Shared parser utilities independent of both optimizer packages:

- `CompareRangeValues` compares supported numeric or string bounds, preserving exact mixed integer/float ordering and refusing NaN or incompatible literals.
- `BalanceLogicalExpr` flattens and rebuilds a root AND/OR chain in source order, without constant folding or changing its operands.
- `FlattenLogicalExpr` iteratively collects a same-operator chain; `BuildBalancedBinary` pairs adjacent operands into a logarithmic-height tree and propagates template flags.

Pre-binding parser balancing must retain all operands so deferred template validation still runs. Mandatory membership lowering and the legacy visitor share the builder; optional constant folding remains the visitor's responsibility.

Existing parser range, logical-chain and deferred-template tests cover the public parser behavior. Rewriter balance and omission tests retain source-order, tree-depth, protobuf round-trip and template-boundary assertions.
