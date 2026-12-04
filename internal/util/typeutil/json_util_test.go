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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
)

func TestJSONPointerHelpers(t *testing.T) {
	assert.Equal(t, "a~0b~1c", EscapeJSONPointerToken("a~b/c"))
	assert.Equal(t, "a~b/c", UnescapeJSONPointerToken("a~0b~1c"))
	assert.Equal(t, "~1", UnescapeJSONPointerToken("~01"))
	assert.Equal(t, "", EncodeJSONPointer(nil))
	assert.Equal(t, "/a~0b/c~1d", EncodeJSONPointer([]string{"a~b", "c/d"}))

	schema := &schemapb.CollectionSchema{
		Name: "coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "meta", DataType: schemapb.DataType_JSON},
		},
	}
	rootPath, err := ParseAndVerifyNestedPath("meta", schema, 101)
	require.NoError(t, err)
	assert.Equal(t, "", rootPath)

	subPath, err := ParseAndVerifyNestedPath(`meta["a/b"]["c~d"]`, schema, 101)
	require.NoError(t, err)
	assert.Equal(t, "/a~1b/c~0d", subPath)
}
