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

package planparserv2

import (
	"strconv"
	"strings"

	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func objectKeyStep(key string) *planpb.PathStep {
	return &planpb.PathStep{Selector: &planpb.PathStep_ObjectKey{ObjectKey: key}}
}

// parseTypedJSONPath scans an already lexed JSONIdentifier suffix. Splitting on
// "][" is incorrect because the delimiter may occur inside a quoted key.
func parseTypedJSONPath(s string) (*planpb.AccessPath, error) {
	path := &planpb.AccessPath{}
	for len(s) != 0 {
		if s[0] != '[' {
			return nil, merr.WrapErrParameterInvalidMsg("invalid JSON path")
		}
		s = s[1:]
		quoteAt := strings.IndexAny(s, "\"'")
		closeAt := strings.IndexByte(s, ']')
		if closeAt < 0 {
			return nil, merr.WrapErrParameterInvalidMsg("unterminated JSON path")
		}
		if quoteAt < 0 || quoteAt > closeAt {
			token := s[:closeAt]
			if !isCanonicalJSONIndex(token) {
				return nil, merr.WrapErrParameterInvalidMsg("JSON array index must be a canonical nonnegative integer")
			}
			index, err := strconv.ParseInt(token, 10, 64)
			if err != nil || index < 0 {
				return nil, merr.WrapErrParameterInvalidMsg("JSON array index is out of range")
			}
			path.Steps = append(path.Steps, &planpb.PathStep{Selector: &planpb.PathStep_ArrayIndex{ArrayIndex: index}})
			s = s[closeAt+1:]
			continue
		}
		prefix, quote := s[:quoteAt], s[quoteAt]
		end := quoteAt + 1
		for end < len(s) {
			if s[end] == '\\' {
				end += 2
				continue
			}
			if s[end] == quote {
				break
			}
			end++
		}
		if end+1 >= len(s) || s[end+1] != ']' {
			return nil, merr.WrapErrParameterInvalidMsg("unterminated JSON object key")
		}
		var key string
		switch prefix {
		case "r", "R":
			key = s[quoteAt+1 : end]
		case "", "u8", "u", "U", "L":
			// Preserve the legacy JSON-identifier key decoding contract. Do
			// not introduce general string unquoting while adding step types.
			key = decodeUnicode(s[quoteAt+1 : end])
		default:
			return nil, merr.WrapErrParameterInvalidMsg("invalid JSON object key prefix")
		}
		if key == "" {
			return nil, merr.WrapErrParameterInvalidMsg("empty JSON object key is not supported")
		}
		path.Steps = append(path.Steps, objectKeyStep(key))
		s = s[end+2:]
	}
	if len(path.Steps) == 0 {
		return nil, merr.WrapErrParameterInvalidMsg("typed JSON path must not be empty")
	}
	return path, nil
}

func isCanonicalJSONIndex(s string) bool {
	if s == "0" {
		return true
	}
	if len(s) == 0 || s[0] < '1' || s[0] > '9' {
		return false
	}
	for i := 1; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}
