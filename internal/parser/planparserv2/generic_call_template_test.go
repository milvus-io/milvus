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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// A generic call such as starts_with must not accept a {template} argument:
// only membership_match fills template placeholders, so the value would stay
// unbound at execution time.
func TestGenericCallRejectsTemplateArgument(t *testing.T) {
	helper := contextualKeywordSchema(t, "name", schemapb.DataType_VarChar, true)

	_, err := ParseExpr(helper, `starts_with(name, {prefix})`, nil)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "function starts_with does not accept a {template} placeholder argument")

	// A placeholder nested inside an argument expression is rejected too.
	_, err = ParseExpr(helper, `starts_with(name, name == {prefix})`, nil)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)

	// A literal argument is unaffected.
	expr, err := ParseExpr(helper, `starts_with(name, "a")`, nil)
	require.NoError(t, err)
	require.Equal(t, "starts_with", expr.GetCallExpr().GetFunctionName())
}
