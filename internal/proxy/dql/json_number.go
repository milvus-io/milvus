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

package dql

import (
	"cmp"
	"strings"

	"github.com/tidwall/gjson"
)

// compareJSONNumbers orders two JSON numbers by exact numeric value.
//
// The parsed float64 decides whenever the two differ. Rounding to float64 never
// reverses an order, but it can collapse distinct numbers (integers beyond 2^53,
// for example), so a float64 tie is settled on the literals. Every kind of number
// takes the same path: comparing only integer pairs exactly would not be
// transitive once a fraction or an exponent ties with two different integers.
func compareJSONNumbers(a, b gjson.Result) int {
	af, bf := a.Float(), b.Float()
	switch {
	case af < bf:
		return -1
	case af > bf:
		return 1
	case a.Raw == b.Raw, a.Raw == "", b.Raw == "":
		// Without a literal there is nothing more precise than the float64.
		return 0
	}
	return parseJSONDecimal(a.Raw).compare(parseJSONDecimal(b.Raw))
}

// jsonDecimal is a JSON number literal in the form
// sign * 0.digits * 10^(exponent+shift), where digits has no leading or trailing
// zeros. Zero, however it is spelled, is the zero value.
//
// JSON does not limit the exponent, so it stays as written: it is neither expanded
// into digits nor squeezed into an integer type. Parsing and comparing are linear in
// the literal length.
type jsonDecimal struct {
	sign     int
	exponent string
	shift    int
	digits   string
}

// parseJSONDecimal expects a valid JSON number, which insert validation guarantees
// for stored documents.
func parseJSONDecimal(literal string) jsonDecimal {
	sign := 1
	if unsigned, negative := strings.CutPrefix(literal, "-"); negative {
		sign, literal = -1, unsigned
	}

	exponent := ""
	if i := strings.IndexAny(literal, "eE"); i >= 0 {
		literal, exponent = literal[:i], literal[i+1:]
	}

	whole, fraction, _ := strings.Cut(literal, ".")
	digits := whole + fraction
	significant := strings.TrimLeft(digits, "0")
	if significant == "" {
		return jsonDecimal{}
	}
	leadingZeros := len(digits) - len(significant)
	return jsonDecimal{
		sign:     sign,
		exponent: exponent,
		shift:    len(whole) - leadingZeros,
		digits:   strings.TrimRight(significant, "0"),
	}
}

func (d jsonDecimal) compare(other jsonDecimal) int {
	if d.sign != other.sign {
		return cmp.Compare(d.sign, other.sign)
	}
	// Both digit strings are fractions starting with a nonzero digit, so the
	// exponent dominates and equal exponents compare lexicographically.
	exponentDiff := subtractExponents(d.exponent, other.exponent) + int64(d.shift-other.shift)
	return d.sign * cmp.Or(
		cmp.Compare(exponentDiff, 0),
		strings.Compare(d.digits, other.digits),
	)
}

// subtractExponents returns a-b for exponents of any length. It stops once the
// difference is decisive: the remaining digits can then only widen it, and it is far
// larger than any shift, which is bounded by the literal length.
func subtractExponents(a, b string) int64 {
	const decisive = int64(1e15)
	var diff int64
	for place := max(len(a), len(b)) - 1; place >= 0; place-- {
		diff = diff*10 + exponentDigit(a, place) - exponentDigit(b, place)
		if diff > decisive || diff < -decisive {
			break
		}
	}
	return diff
}

// exponentDigit returns the digit at the given place, counting from 0 for the ones,
// with the sign of the exponent. Places beyond the exponent are 0.
func exponentDigit(exponent string, place int) int64 {
	i := len(exponent) - 1 - place
	if i < 0 || exponent[i] == '-' || exponent[i] == '+' {
		return 0
	}
	digit := int64(exponent[i] - '0')
	if exponent[0] == '-' {
		return -digit
	}
	return digit
}
