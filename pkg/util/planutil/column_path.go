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

// Package planutil contains shared helpers for plan column paths.
package planutil

import (
	"fmt"
	"strconv"
	"strings"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

// HasNestedAccess includes typed paths; an absent path still denotes the whole field.
func HasNestedAccess(c *planpb.ColumnInfo) bool {
	return c.GetAccessPath() != nil || len(c.GetNestedPath()) != 0
}

// CloneColumnInfo preserves all column metadata when constructing another expression.
func CloneColumnInfo(c *planpb.ColumnInfo) *planpb.ColumnInfo {
	if c == nil {
		return nil
	}
	return proto.Clone(c).(*planpb.ColumnInfo)
}

// ColumnPathKey is a length-delimited identity, not a JSON Pointer. In particular,
// legacy tokens, typed object keys and typed array offsets never share a key.
func ColumnPathKey(c *planpb.ColumnInfo) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%d|%t|", c.GetFieldId(), c.GetIsElementLevel())
	if path := c.GetAccessPath(); path != nil {
		b.WriteString("T|")
		for _, step := range path.GetSteps() {
			switch s := step.GetSelector().(type) {
			case *planpb.PathStep_ObjectKey:
				fmt.Fprintf(&b, "K%d:%s|", len(s.ObjectKey), s.ObjectKey)
			case *planpb.PathStep_ArrayIndex:
				fmt.Fprintf(&b, "I%d|", s.ArrayIndex)
			default:
				b.WriteString("U|")
			}
		}
	} else {
		b.WriteString("L|")
		for _, s := range c.GetNestedPath() {
			fmt.Fprintf(&b, "%d:%s|", len(s), s)
		}
	}
	return b.String()
}

// LegacyIndexPath proves only location equivalence. Callers must still check
// index type, casts, precision, null handling and index format capabilities.
// Empty keys are unsafe because the legacy pointer tokenizer drops trailing
// empty tokens. "01" and "+1" rely on JsonValueProjection/JsonBuildMaterializer
// also using simdjson::at_pointer (RFC 6901), not just path_exists/strtol.
func LegacyIndexPath(c *planpb.ColumnInfo) ([]string, bool) {
	if c.GetAccessPath() == nil {
		return c.GetNestedPath(), true
	}
	path := make([]string, 0, len(c.GetAccessPath().GetSteps()))
	for _, step := range c.GetAccessPath().GetSteps() {
		key, ok := step.GetSelector().(*planpb.PathStep_ObjectKey)
		if !ok || key.ObjectKey == "" || isArrayToken(key.ObjectKey) {
			return nil, false
		}
		path = append(path, key.ObjectKey)
	}
	return path, len(path) != 0
}

func isArrayToken(s string) bool {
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

// PathSuffix renders quoted keys and unquoted offsets without erasing their type.
func PathSuffix(c *planpb.ColumnInfo) string {
	var b strings.Builder
	if c.GetAccessPath() == nil {
		for _, key := range c.GetNestedPath() {
			fmt.Fprintf(&b, "[%s]", strconv.Quote(key))
		}
	} else {
		for _, step := range c.GetAccessPath().GetSteps() {
			switch s := step.GetSelector().(type) {
			case *planpb.PathStep_ObjectKey:
				fmt.Fprintf(&b, "[%s]", strconv.Quote(s.ObjectKey))
			case *planpb.PathStep_ArrayIndex:
				fmt.Fprintf(&b, "[%d]", s.ArrayIndex)
			}
		}
	}
	return b.String()
}
