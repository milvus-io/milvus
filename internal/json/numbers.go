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

package json

import (
	"strconv"
	"strings"
)

// UnmarshalPreserveIntegers decodes a JSON object without rounding signed or
// unsigned 64-bit integer literals through float64. Other numeric literals
// keep the ordinary decoder's double representation and range checks.
func UnmarshalPreserveIntegers(data []byte, dst *map[string]any) error {
	if err := UnmarshalUseNumber(data, dst); err != nil {
		return err
	}
	_, err := preserveIntegerNumbers(*dst)
	return err
}

func preserveIntegerNumbers(value any) (any, error) {
	switch v := value.(type) {
	case Number:
		if !strings.ContainsAny(v.String(), ".eE") {
			if _, err := v.Int64(); err == nil {
				return v, nil
			}
			if _, err := strconv.ParseUint(v.String(), 10, 64); err == nil {
				return v, nil
			}
		}
		return v.Float64()
	case map[string]any:
		for key, child := range v {
			normalized, err := preserveIntegerNumbers(child)
			if err != nil {
				return nil, err
			}
			v[key] = normalized
		}
	case []any:
		for i, child := range v {
			normalized, err := preserveIntegerNumbers(child)
			if err != nil {
				return nil, err
			}
			v[i] = normalized
		}
	}
	return value, nil
}
