# Decimal128 SDK write path (Stanford D01)

- Issue: [#53838](https://github.com/milvus-io/milvus/issues/53838)
- Status: proposal; the 16-byte width is **not** an agreed contract yet
- Related: Decimal type PR [#51636](https://github.com/milvus-io/milvus/pull/51636) (Decimal64 server path), milvus-proto [#630](https://github.com/milvus-io/milvus-proto/pull/630) (`Decimal = 30`), [#650](https://github.com/milvus-io/milvus-proto/pull/650) (8-byte wire encoding)

## Goal

Accept exact `Decimal(p, s)` values for `p <= 38` in one client (the Go SDK) and send them to the server in a fixed-width binary form. Invalid precision/scale, overflowing values and values that would need rounding must fail before an insert request is built.

This is a bounded component. It does not make Decimal usable end to end. Server-side acceptance, storage (D02), filtering and projection (D03) and indexing (D04) are separate work.

## Type contract

- Type params: `precision` and `scale`, carried in `FieldSchema.type_params` like `max_length` and `dim`.
- Valid specs: `1 <= precision <= 38`, `0 <= scale <= precision`. Negative scale is not supported.
- A value `v` is representable iff `u = v * 10^scale` is an integer with `|u| < 10^precision`. Equivalently, it has at most `precision - scale` integer digits (after leading zeros are removed) and at most `scale` fractional digits.

## Wire encoding

Each row of `ScalarField.bytes_data` holds the signed unscaled integer `u` as little-endian two's complement with a width fixed by the precision:

| precision | width | status |
|---|---|---|
| 1–18 | 8 bytes (int64) | canonical, as documented in milvus-proto #650 |
| 19–38 | 16 bytes (int128) | **proposed extension** |

- Precision 1–18 keeps exactly the existing 8-byte contract, so the extension breaks nothing already agreed. This follows the review request on #51636 that Decimal64 leave a path to Decimal128 without a breaking change.
- The width depends only on the schema's precision, never on the value, so rows stay fixed width and directly indexable.
- `10^38 - 1 < 2^127`, so every Decimal(38, s) value fits in 16 bytes.
- A decoder rejects a payload whose length is not the schema width, and a decoded value with `|u| >= 10^precision`.
- Null rows carry an empty placeholder and are marked invalid in `valid_data` (both the legacy and the field-level location). Decoders must not parse placeholders.

## Parsing rules

- Syntax: `[+-]digits[.digits]` with ASCII digits only. Rejected: exponents, whitespace, digit separators, `NaN`, infinities, `.5`, `5.`.
- **No rounding.** Fractional digits beyond the scale are accepted only when they are all zero (`"19.990"` in Decimal(5, 2) is exact). Anything else is an error.
- **Overflow** is checked on the integer digits against `precision - scale`, so `"12345"` fails in Decimal(5, 2) and `"0.001"` passes in Decimal(3, 3).
- `-0` is normalized to `0`; there is no negative zero.
- All arithmetic uses `math/big` integers. No floating-point value is produced or accepted: a `float64` input is rejected, and the column refuses `GetAsDouble`/`GetAsInt64`.

## SDK API (Go)

```go
field := entity.NewField().WithName("price").
	WithDataType(entity.FieldTypeDecimal).WithDecimal(10, 2)

price, err := column.NewNullableColumnDecimal("price", entity.DecimalSpec{Precision: 10, Scale: 2},
	[]string{"19.99", "-0.01"}, []bool{true, false, true})

// Precision 19–38 requires an explicit opt-in to the experimental width.
big, err := column.NewColumnDecimal("amount", entity.DecimalSpec{Precision: 38, Scale: 4},
	values, column.WithExperimentalDecimal128())
```

- Values are validated and encoded when added to the column.
- At insert/upsert time the SDK also checks that the column's precision/scale equal the collection field's type params.
- The experimental gate is client side: without `WithExperimentalDecimal128()`, precision above 18 is refused, so nobody depends on the unagreed width by accident.

## Validation

- Golden vectors for positive, negative, zero and ±max at both widths, generated independently with Python's `int.to_bytes(..., "little", signed=True)`.
- A randomized round trip across every precision 1–38 at scales 0, p/2 and p, checked against an exact `big.Rat` oracle.
- Boundary tests: precision/scale limits, overflow, rejected rounding, malformed literals, wrong payload width, nullable placeholders, the experimental gate, and the insert-time spec check.

## Open questions

1. Is the "width from precision" rule (8 bytes up to 18, 16 bytes up to 38) acceptable, or should Decimal128 use a different representation?
2. Should the server side gate (once it exists) be a paramtable switch, mirroring the SDK opt-in?
3. How should this plug into #51636, which implements the Decimal64 server path?
