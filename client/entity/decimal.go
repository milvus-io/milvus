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

package entity

import (
	"strconv"

	"github.com/cockroachdb/errors"
)

const (
	// TypeParamPrecision is the Decimal type param for the total number of
	// significant decimal digits.
	TypeParamPrecision = "precision"
	// TypeParamScale is the Decimal type param for the number of digits after
	// the decimal point.
	TypeParamScale = "scale"

	// DecimalMaxPrecision64 is the largest precision whose unscaled value
	// always fits the canonical 8-byte (int64) wire encoding.
	DecimalMaxPrecision64 = 18
	// DecimalMaxPrecision128 is the largest precision whose unscaled value
	// always fits a 16-byte (int128) encoding.
	DecimalMaxPrecision128 = 38
)

// DecimalSpec is the precision/scale contract of a Decimal(p, s) field.
// A value v is representable iff v * 10^s is an integer u with |u| < 10^p,
// that is, at most p-s integer digits and at most s fractional digits.
type DecimalSpec struct {
	Precision int
	Scale     int
}

// Validate checks 1 <= precision <= 38 and 0 <= scale <= precision.
func (s DecimalSpec) Validate() error {
	if s.Precision < 1 || s.Precision > DecimalMaxPrecision128 {
		return errors.Newf("decimal precision %d out of range [1, %d]", s.Precision, DecimalMaxPrecision128)
	}
	if s.Scale < 0 || s.Scale > s.Precision {
		return errors.Newf("decimal scale %d out of range [0, precision %d]", s.Scale, s.Precision)
	}
	return nil
}

// WireWidth returns the fixed byte width of one encoded value: 8 bytes for
// precision <= 18 (the canonical Decimal64 contract), 16 bytes otherwise.
func (s DecimalSpec) WireWidth() int {
	if s.Precision <= DecimalMaxPrecision64 {
		return 8
	}
	return 16
}

// WithDecimal sets the precision and scale type params of a Decimal field.
func (f *Field) WithDecimal(precision, scale int) *Field {
	if f.TypeParams == nil {
		f.TypeParams = make(map[string]string)
	}
	f.TypeParams[TypeParamPrecision] = strconv.Itoa(precision)
	f.TypeParams[TypeParamScale] = strconv.Itoa(scale)
	return f
}

// GetDecimalSpec parses and validates the precision and scale type params.
func (f *Field) GetDecimalSpec() (DecimalSpec, error) {
	parse := func(key string) (int, error) {
		raw, ok := f.TypeParams[key]
		if !ok {
			return 0, errors.Newf("decimal field %s has no %s type param", f.Name, key)
		}
		v, err := strconv.Atoi(raw)
		if err != nil {
			return 0, errors.Newf("decimal field %s has malformed %s %q", f.Name, key, raw)
		}
		return v, nil
	}
	precision, err := parse(TypeParamPrecision)
	if err != nil {
		return DecimalSpec{}, err
	}
	scale, err := parse(TypeParamScale)
	if err != nil {
		return DecimalSpec{}, err
	}
	spec := DecimalSpec{Precision: precision, Scale: scale}
	if err := spec.Validate(); err != nil {
		return DecimalSpec{}, errors.Wrapf(err, "decimal field %s", f.Name)
	}
	return spec, nil
}
