// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package column

import (
	"math/big"
	"slices"
	"strings"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/client/v3/entity"
)

// Decimal wire encoding (see docs/design-docs/design_docs/20261129-decimal128-sdk-write-path.md):
// each value is its signed unscaled integer u = v * 10^scale, written as a
// fixed-width little-endian two's complement integer. The width is 8 bytes for
// precision <= 18, which is the canonical contract documented in milvus-proto,
// and 16 bytes for precision 19..38, which is the experimental Decimal128
// extension. Null rows carry an empty placeholder and are marked invalid in
// valid_data. All arithmetic is on integers; no floating-point value is ever
// produced or consumed.

// DecimalOption configures a Decimal column.
type DecimalOption func(*decimalOptions)

type decimalOptions struct {
	allowDecimal128 bool
}

// WithExperimentalDecimal128 enables precision 19..38, encoded with the
// experimental 16-byte wire width. Without it, only precision <= 18 (the
// canonical 8-byte contract) is accepted.
func WithExperimentalDecimal128() DecimalOption {
	return func(o *decimalOptions) { o.allowDecimal128 = true }
}

func checkDecimalSpec(spec entity.DecimalSpec, opts decimalOptions) error {
	if err := spec.Validate(); err != nil {
		return err
	}
	if spec.Precision > entity.DecimalMaxPrecision64 && !opts.allowDecimal128 {
		return errors.Newf("decimal precision %d needs the experimental Decimal128 encoding; pass WithExperimentalDecimal128()", spec.Precision)
	}
	return nil
}

var bigTen = big.NewInt(10)

// ParseDecimalUnscaled parses an exact decimal literal into its unscaled
// integer under spec. Accepted syntax is [+-]digits[.digits]; exponents,
// whitespace, separators, NaN and infinities are rejected. Fractional digits
// beyond the scale are accepted only when they are all zero, because the value
// is then exact; anything else is an error, never a rounding.
func ParseDecimalUnscaled(literal string, spec entity.DecimalSpec) (*big.Int, error) {
	if err := spec.Validate(); err != nil {
		return nil, err
	}
	body := literal
	negative := false
	if body != "" && (body[0] == '+' || body[0] == '-') {
		negative = body[0] == '-'
		body = body[1:]
	}
	intPart, fracPart, hasDot := strings.Cut(body, ".")
	if intPart == "" || (hasDot && fracPart == "") || !isDigits(intPart) || !isDigits(fracPart) {
		return nil, errors.Newf("invalid decimal literal %q", literal)
	}

	if len(fracPart) > spec.Scale {
		if strings.Trim(fracPart[spec.Scale:], "0") != "" {
			return nil, errors.Newf("decimal %q has %d fractional digits but scale is %d; rounding is not performed",
				literal, len(fracPart), spec.Scale)
		}
		fracPart = fracPart[:spec.Scale]
	}
	intPart = strings.TrimLeft(intPart, "0")
	if maxInt := spec.Precision - spec.Scale; len(intPart) > maxInt {
		return nil, errors.Newf("decimal %q overflows Decimal(%d, %d): %d integer digits, at most %d allowed",
			literal, spec.Precision, spec.Scale, len(intPart), maxInt)
	}

	digits := intPart + fracPart + strings.Repeat("0", spec.Scale-len(fracPart))
	unscaled := new(big.Int)
	if digits != "" {
		unscaled.SetString(digits, 10)
	}
	if negative {
		unscaled.Neg(unscaled) // -0 stays 0: there is no negative zero
	}
	return unscaled, nil
}

func isDigits(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// EncodeDecimalUnscaled writes unscaled as spec.WireWidth() bytes of
// little-endian two's complement. It fails if |unscaled| >= 10^precision.
func EncodeDecimalUnscaled(unscaled *big.Int, spec entity.DecimalSpec) ([]byte, error) {
	if err := spec.Validate(); err != nil {
		return nil, err
	}
	limit := new(big.Int).Exp(bigTen, big.NewInt(int64(spec.Precision)), nil)
	if new(big.Int).Abs(unscaled).Cmp(limit) >= 0 {
		return nil, errors.Newf("unscaled decimal %s does not fit precision %d", unscaled.String(), spec.Precision)
	}
	width := spec.WireWidth()
	v := new(big.Int).Set(unscaled)
	if v.Sign() < 0 {
		v.Add(v, new(big.Int).Lsh(big.NewInt(1), uint(8*width)))
	}
	out := v.FillBytes(make([]byte, width)) // big-endian
	slices.Reverse(out)
	return out, nil
}

// DecodeDecimalUnscaled reads a fixed-width little-endian two's complement
// value and checks that it fits spec.
func DecodeDecimalUnscaled(encoded []byte, spec entity.DecimalSpec) (*big.Int, error) {
	if err := spec.Validate(); err != nil {
		return nil, err
	}
	width := spec.WireWidth()
	if len(encoded) != width {
		return nil, errors.Newf("decimal value has %d bytes, Decimal(%d, %d) uses %d", len(encoded), spec.Precision, spec.Scale, width)
	}
	be := slices.Clone(encoded)
	slices.Reverse(be)
	v := new(big.Int).SetBytes(be)
	if be[0]&0x80 != 0 {
		v.Sub(v, new(big.Int).Lsh(big.NewInt(1), uint(8*width)))
	}
	limit := new(big.Int).Exp(bigTen, big.NewInt(int64(spec.Precision)), nil)
	if new(big.Int).Abs(v).Cmp(limit) >= 0 {
		return nil, errors.Newf("decoded decimal %s does not fit precision %d", v.String(), spec.Precision)
	}
	return v, nil
}

// FormatDecimalUnscaled renders unscaled with exactly scale fractional digits.
func FormatDecimalUnscaled(unscaled *big.Int, scale int) string {
	digits := new(big.Int).Abs(unscaled).String()
	if scale > 0 {
		if len(digits) <= scale {
			digits = strings.Repeat("0", scale-len(digits)+1) + digits
		}
		digits = digits[:len(digits)-scale] + "." + digits[len(digits)-scale:]
	}
	if unscaled.Sign() < 0 {
		return "-" + digits
	}
	return digits
}

// EncodeDecimal parses a decimal literal and returns its wire bytes.
func EncodeDecimal(literal string, spec entity.DecimalSpec) ([]byte, error) {
	unscaled, err := ParseDecimalUnscaled(literal, spec)
	if err != nil {
		return nil, err
	}
	return EncodeDecimalUnscaled(unscaled, spec)
}

// DecodeDecimal turns wire bytes back into a canonical decimal string.
func DecodeDecimal(encoded []byte, spec entity.DecimalSpec) (string, error) {
	unscaled, err := DecodeDecimalUnscaled(encoded, spec)
	if err != nil {
		return "", err
	}
	return FormatDecimalUnscaled(unscaled, spec.Scale), nil
}

var _ Column = (*ColumnDecimal)(nil)

// ColumnDecimal is an experimental insert column for a Decimal(p, s) field.
// Every value is validated and encoded when it is added, so a malformed,
// overflowing or over-scaled value fails before any request is built.
//
// Values are stored per logical row: null rows keep an empty placeholder, so
// FieldData always matches the wire contract (placeholder plus valid_data).
type ColumnDecimal struct {
	name     string
	spec     entity.DecimalSpec
	opts     decimalOptions
	encoded  [][]byte
	nullable bool
	valid    []bool
}

// NewColumnDecimal builds a non-nullable Decimal column from literals such as
// "19.99". It returns an error for any value that does not fit spec.
func NewColumnDecimal(name string, spec entity.DecimalSpec, values []string, opts ...DecimalOption) (*ColumnDecimal, error) {
	col, err := newDecimalColumn(name, spec, opts)
	if err != nil {
		return nil, err
	}
	for _, v := range values {
		if err := col.AppendValue(v); err != nil {
			return nil, err
		}
	}
	return col, nil
}

// NewNullableColumnDecimal builds a nullable Decimal column. valid has one
// entry per row; values holds only the valid rows, in order.
func NewNullableColumnDecimal(name string, spec entity.DecimalSpec, values []string, valid []bool, opts ...DecimalOption) (*ColumnDecimal, error) {
	col, err := newDecimalColumn(name, spec, opts)
	if err != nil {
		return nil, err
	}
	col.nullable = true
	next := 0
	for _, ok := range valid {
		if !ok {
			_ = col.AppendNull()
			continue
		}
		if next >= len(values) {
			return nil, errors.Newf("decimal column %s: %d values for %d valid rows", name, len(values), countTrue(valid))
		}
		if err := col.AppendValue(values[next]); err != nil {
			return nil, err
		}
		next++
	}
	if next != len(values) {
		return nil, errors.Newf("decimal column %s: %d values for %d valid rows", name, len(values), countTrue(valid))
	}
	return col, nil
}

func newDecimalColumn(name string, spec entity.DecimalSpec, opts []DecimalOption) (*ColumnDecimal, error) {
	var o decimalOptions
	for _, opt := range opts {
		opt(&o)
	}
	if err := checkDecimalSpec(spec, o); err != nil {
		return nil, errors.Wrapf(err, "decimal column %s", name)
	}
	return &ColumnDecimal{name: name, spec: spec, opts: o}, nil
}

func countTrue(bs []bool) int {
	n := 0
	for _, b := range bs {
		if b {
			n++
		}
	}
	return n
}

func (c *ColumnDecimal) Name() string             { return c.name }
func (c *ColumnDecimal) Type() entity.FieldType   { return entity.FieldTypeDecimal }
func (c *ColumnDecimal) Len() int                 { return len(c.encoded) }
func (c *ColumnDecimal) Spec() entity.DecimalSpec { return c.spec }
func (c *ColumnDecimal) Nullable() bool           { return c.nullable }

// Encoded returns the wire bytes of each row (empty for null rows).
func (c *ColumnDecimal) Encoded() [][]byte { return c.encoded }

// AppendValue appends a decimal literal (string) or nil for a null row.
func (c *ColumnDecimal) AppendValue(v interface{}) error {
	if v == nil {
		return c.AppendNull()
	}
	literal, ok := v.(string)
	if !ok {
		return errors.Newf("decimal column %s accepts string literals, got %T", c.name, v)
	}
	encoded, err := EncodeDecimal(literal, c.spec)
	if err != nil {
		return errors.Wrapf(err, "decimal column %s", c.name)
	}
	c.encoded = append(c.encoded, encoded)
	if c.nullable {
		c.valid = append(c.valid, true)
	}
	return nil
}

func (c *ColumnDecimal) AppendNull() error {
	if !c.nullable {
		return errors.Newf("append null to non-nullable decimal column %s", c.name)
	}
	c.encoded = append(c.encoded, []byte{})
	c.valid = append(c.valid, false)
	return nil
}

func (c *ColumnDecimal) rangeCheck(idx int) error {
	if idx < 0 || idx >= c.Len() {
		return errors.Newf("index %d out of range[0, %d)", idx, c.Len())
	}
	return nil
}

func (c *ColumnDecimal) IsNull(idx int) (bool, error) {
	if err := c.rangeCheck(idx); err != nil {
		return false, err
	}
	return c.nullable && !c.valid[idx], nil
}

// Get returns the canonical decimal string of a row, or nil for a null row.
func (c *ColumnDecimal) Get(idx int) (interface{}, error) {
	if null, err := c.IsNull(idx); err != nil || null {
		return nil, err
	}
	return DecodeDecimal(c.encoded[idx], c.spec)
}

func (c *ColumnDecimal) GetAsString(idx int) (string, error) {
	v, err := c.Get(idx)
	if err != nil {
		return "", err
	}
	if v == nil {
		return "", errors.Newf("decimal column %s row %d is null", c.name, idx)
	}
	return v.(string), nil
}

// GetAsInt64 and GetAsDouble are rejected: converting would round or truncate.
func (c *ColumnDecimal) GetAsInt64(int) (int64, error) {
	return 0, errors.Newf("decimal column %s cannot be read as int64 without losing exactness", c.name)
}

func (c *ColumnDecimal) GetAsDouble(int) (float64, error) {
	return 0, errors.Newf("decimal column %s cannot be read as float64 without losing exactness", c.name)
}

func (c *ColumnDecimal) GetAsBool(int) (bool, error) {
	return false, errors.Newf("decimal column %s cannot be read as bool", c.name)
}

func (c *ColumnDecimal) Slice(start, end int) Column {
	start, end = normalizeSliceRange(start, end, c.Len())
	out := &ColumnDecimal{
		name:     c.name,
		spec:     c.spec,
		opts:     c.opts,
		encoded:  slices.Clone(c.encoded[start:end]),
		nullable: c.nullable,
	}
	if c.nullable {
		out.valid = slices.Clone(c.valid[start:end])
	}
	return out
}

// SetNullable switches the column to nullable (all existing rows valid) or
// back to non-nullable, which is only allowed when no row is null.
func (c *ColumnDecimal) SetNullable(nullable bool) {
	if nullable && !c.nullable {
		c.valid = make([]bool, len(c.encoded))
		for i := range c.valid {
			c.valid[i] = true
		}
	}
	if !nullable {
		c.valid = nil
	}
	c.nullable = nullable
}

func (c *ColumnDecimal) ValidateNullable() error {
	if !c.nullable {
		for i, b := range c.encoded {
			if len(b) == 0 {
				return errors.Newf("decimal column %s row %d is empty but the column is not nullable", c.name, i)
			}
		}
		return nil
	}
	if len(c.valid) != len(c.encoded) {
		return errors.Newf("decimal column %s has %d rows but %d validity flags", c.name, len(c.encoded), len(c.valid))
	}
	for i, ok := range c.valid {
		if ok == (len(c.encoded[i]) == 0) {
			return errors.Newf("decimal column %s row %d placeholder does not match its validity", c.name, i)
		}
	}
	return nil
}

// CompactNullableValues is a no-op: the Decimal wire contract keeps one
// placeholder per null row instead of compacting valid values.
func (c *ColumnDecimal) CompactNullableValues() {}

func (c *ColumnDecimal) ValidCount() int {
	if !c.nullable {
		return len(c.encoded)
	}
	return countTrue(c.valid)
}

// FieldData returns the column in the Decimal wire format.
func (c *ColumnDecimal) FieldData() *schemapb.FieldData {
	fd := &schemapb.FieldData{
		Type:      schemapb.DataType_Decimal,
		FieldName: c.name,
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_BytesData{
					BytesData: &schemapb.BytesArray{Data: c.encoded},
				},
			},
		},
	}
	if c.nullable {
		setFieldDataValidData(fd, c.valid)
	}
	return fd
}
