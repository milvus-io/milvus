// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package typeutil

import (
	"strings"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// IsSubscriptFieldExpr reports whether expr has the shape of a subscripted
// field identifier (e.g. payload["a"] or $meta[0]), guarding callers before
// invoking planparserv2.ParseIdentifier which unwraps parenthesized expressions.
func IsSubscriptFieldExpr(expr string) bool {
	if len(expr) < 3 || !strings.HasSuffix(expr, "]") || !strings.Contains(expr, "[") {
		return false
	}
	c := expr[0]
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' || c == '$'
}

// EscapeJSONPointerToken escapes a single JSON Pointer reference token per RFC 6901.
func EscapeJSONPointerToken(token string) string {
	s := strings.ReplaceAll(token, "~", "~0")
	return strings.ReplaceAll(s, "/", "~1")
}

// UnescapeJSONPointerToken unescapes a single JSON Pointer reference token per RFC 6901.
func UnescapeJSONPointerToken(token string) string {
	s := strings.ReplaceAll(token, "~1", "/")
	return strings.ReplaceAll(s, "~0", "~")
}

// EncodeJSONPointer encodes nested path segments into an RFC 6901 JSON Pointer.
// An empty segment slice returns "" because "/" is not a valid root JSON path for simdjson.
func EncodeJSONPointer(segments []string) string {
	if len(segments) == 0 {
		return ""
	}
	var ptr strings.Builder
	for _, seg := range segments {
		ptr.WriteByte('/')
		ptr.WriteString(EscapeJSONPointerToken(seg))
	}
	return ptr.String()
}

func ParseAndVerifyNestedPath(identifier string, schema *schemapb.CollectionSchema, fieldID int64) (string, error) {
	helper, err := typeutil.CreateSchemaHelper(schema)
	if err != nil {
		return "", err
	}

	var identifierExpr *planpb.Expr
	err = planparserv2.ParseIdentifier(helper, identifier, func(expr *planpb.Expr) error {
		identifierExpr = expr
		return nil
	})
	if err != nil {
		return "", err
	}
	if identifierExpr.GetColumnExpr().GetInfo().GetFieldId() != fieldID {
		return "", merr.WrapErrParameterInvalidMsg("fieldID not match with field name")
	}

	return EncodeJSONPointer(identifierExpr.GetColumnExpr().GetInfo().GetNestedPath()), nil
}
