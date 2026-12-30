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
	"bytes"
	"fmt"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
	"github.com/milvus-io/milvus/pkg/v3/util/valueset"
)

// validateValueSetBlob checks a set that a client passed to membership_match.
func validateValueSetBlob(blob []byte) (valueset.Set, error) {
	maxSize := paramtable.Get().ProxyCfg.MaxMembershipFilterSize.GetAsInt()
	if bodySize := len(blob) - valueset.HeaderSize; bodySize > maxSize {
		return valueset.Set{}, merr.WrapErrParameterTooLarge(fmt.Sprintf(
			"membership_match value set body has %d bytes, more than proxy.maxMembershipFilterSize (%d)", bodySize, maxSize))
	}
	set, err := valueset.Parse(blob)
	return set, merr.Wrap(err, "membership_match blob is invalid")
}

// validatedValueSet is validateValueSetBlob for a template value. It remembers the
// last set of each name, so a request that uses one several times checks it once.
func (b *MembershipPreflightBudget) validatedValueSet(name string, blob []byte) (valueset.Set, error) {
	if set, ok := b.valueSets[name]; ok && bytes.Equal(set.Blob(), blob) {
		return set, nil
	}
	set, err := validateValueSetBlob(blob)
	if err != nil {
		return valueset.Set{}, err
	}
	if b.valueSets == nil {
		b.valueSets = make(map[string]valueset.Set)
	}
	b.valueSets[name] = set
	return set, nil
}

// fillValueSet turns expr into a ValueSetExpr. The set comes either from
// membership_match or, for `field in {name}`, from the server
// (ParserVisitorArgs.ValueSets).
func fillValueSet(expr *planpb.Expr, columnInfo *planpb.ColumnInfo, set valueset.Set, ctx *fillExpressionContext) error {
	if set.Type() == 0 {
		return merr.WrapErrServiceInternalMsg("the value set for %s has not been built", ctx.membershipFieldName(columnInfo))
	}
	// JSON paths and array elements have the data type JSON or Array here, which
	// leaves wanted at 0.
	dataType := columnInfo.GetDataType()
	var wanted valueset.ValueType
	switch {
	case typeutil.IsIntegerType(dataType):
		wanted = valueset.Int64
	case dataType == schemapb.DataType_VarChar:
		wanted = valueset.String
	}
	if wanted != 0 && set.Len() == 0 {
		// Some SDKs cannot tell the type of an empty list, so an empty set fits
		// every supported field.
		set = valueset.Empty(wanted)
	}
	if set.Type() != wanted {
		return merr.WrapErrParameterInvalidMsg(
			"field %s of type %s cannot be matched against a set of %s values; "+
				"a set of integers fits INT8 to INT64 fields, a set of strings VARCHAR fields",
			ctx.membershipFieldName(columnInfo), dataType.String(), set.Type())
	}
	expr.Expr = &planpb.Expr_ValueSetExpr{
		ValueSetExpr: &planpb.ValueSetExpr{ColumnInfo: columnInfo, ValueBlob: set.Blob()},
	}
	expr.IsTemplate = false
	return nil
}
