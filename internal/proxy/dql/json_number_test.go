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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

// Checking every pair, not just neighbors, is what catches an order that is exact
// for integers but not transitive once fractions and exponents are mixed in.
func TestCompareJSONValuesNumberTotalOrder(t *testing.T) {
	// Strictly ascending; the literals within one row are numerically equal.
	// Exponents beyond int32 and int64 cover values whose digits order the other way.
	ascending := [][]string{
		{"-1e99999999999999999999"},
		{"-9e99999999999999999998"},
		{"-1e400"},
		{"-18446744073709551616"},
		{"-9223372036854775809"},
		{"-9223372036854775808", "-9223372036854775808.0", "-9.223372036854775808e18"},
		{"-9223372036854775807"},
		{"-1798588800000000001"},
		{"-1798588800000000000.5"},
		{"-1798588800000000000", "-17985888e11"},
		{"-1.5"},
		{"-1"},
		{"-1e-400"},
		{"0", "-0", "0.0", "-0.0e5", "0e999999999999"},
		{"1e-100000000000000000000", "10e-100000000000000000001", "0.1e-99999999999999999999"},
		{"9e-99999999999999999999"},
		{"1e-99999999999999999998"},
		{"9e-2147483650"},
		{"1e-2147483649", "10e-2147483650", "0.1e-2147483648"},
		{"1e-400"},
		{"0.05", "5e-2", "0.5e-1"},
		{"0.1", "0.10", "1e-1", "1e-0001"},
		{"0.10000000000000000001"},
		{"1", "1.0", "10e-1", "0.1e1"},
		{"1.5", "15e-1"},
		{"9"},
		{"10", "1e1", "1E+1"},
		{"9007199254740992", "9007199254740992.0"},
		{"9007199254740992.5"},
		{"9007199254740993", "9007199254740993.0", "9.007199254740993e15"},
		{"9007199254740994"},
		{"1798588800000000000", "1798588800000000000.000", "1.7985888e18"},
		{"1798588800000000000.5"},
		{"1798588800000000001", "1798588800000000001.0", "1.798588800000000001e18"},
		{"9223372036854775807"},
		{"9223372036854775808", "9.223372036854775808e18"},
		{"9223372036854775809"},
		{"18446744073709551614"},
		{"18446744073709551615"},
		{"18446744073709551616"},
		{"1e400", "10e399"},
		{"1e401"},
		{"1e2147483647", "10e2147483646"},
		{"1e2147483648", "0.1e2147483649"},
		{"9e99999999999999999998"},
		{"1e99999999999999999999"},
		{"1e100000000000000000000", "10e99999999999999999999", "0.1e100000000000000000001"},
	}

	type number struct {
		rank  int
		value gjson.Result
	}
	var numbers []number
	for rank, literals := range ascending {
		for _, literal := range literals {
			value := extractJSONValue([]byte(`{"v": `+literal+`}`), "/v")
			require.Equal(t, gjson.Number, value.Type, literal)
			numbers = append(numbers, number{rank: rank, value: value})
		}
	}

	for _, a := range numbers {
		for _, b := range numbers {
			assert.Equal(t, cmp.Compare(a.rank, b.rank), compareJSONValues(a.value, b.value, true),
				"%s vs %s", a.value.Raw, b.value.Raw)
		}
	}
}

func TestCompareJSONNumbersWithoutLiteral(t *testing.T) {
	computed := gjson.Result{Type: gjson.Number, Num: 3}
	assert.Equal(t, 0, compareJSONNumbers(computed, gjson.Parse("3")))
	assert.Equal(t, 0, compareJSONNumbers(gjson.Parse("3"), computed))
	assert.Equal(t, -1, compareJSONNumbers(computed, gjson.Parse("4")))
}
