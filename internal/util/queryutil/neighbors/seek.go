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

package neighbors

import (
	"regexp"
	"strconv"
	"strings"
)

// SeekKey is one non-null integer or bound string at the anchor.
type SeekKey struct {
	Field     string
	Value     int64
	Desc      bool
	Parameter string // optional template parameter name for VarChar
}

var identifier = regexp.MustCompile("^[a-zA-Z_][a-zA-Z_0-9]*$")

func (k SeekKey) literal() string {
	if k.Parameter != "" {
		return "{" + k.Parameter + "}"
	}
	return strconv.FormatInt(k.Value, 10)
}

func (k SeekKey) valid() bool {
	return identifier.MatchString(k.Field) && (k.Parameter == "" || identifier.MatchString(k.Parameter))
}

// Seek builds a strict lexicographic range for a single group. Reverse every
// direction for predecessors, including the unique primary-key tie breaker.
// The caller supplies a validated scope and appends the primary key last.
func Seek(scope string, group, keys []SeekKey, before bool) (string, string, error) {
	if len(group) == 0 || len(keys) == 0 {
		return "", "", ErrInvalid
	}
	seen := make(map[string]bool)
	terms := make([]string, len(group))
	for i, k := range group {
		if !k.valid() || seen[k.Field] {
			return "", "", ErrInvalid
		}
		seen[k.Field] = true
		terms[i] = k.Field + " == " + k.literal()
	}
	order := make([]string, len(keys))
	var cond string
	for i := len(keys) - 1; i >= 0; i-- {
		key := keys[i]
		if !key.valid() || seen[key.Field] {
			return "", "", ErrInvalid
		}
		seen[key.Field] = true
		op, dir := " > ", ":asc"
		if key.Desc != before {
			op, dir = " < ", ":desc"
		}
		order[i] = key.Field + dir
		val := key.literal()
		term := key.Field + op + val
		if cond != "" {
			term += " or (" + key.Field + " == " + val + " and (" + cond + "))"
		}
		cond = term
	}
	expr := strings.Join(terms, " and ") + " and (" + cond + ")"
	if scope != "" {
		expr = "(" + scope + ") and (" + expr + ")"
	}
	return expr, strings.Join(order, ","), nil
}
