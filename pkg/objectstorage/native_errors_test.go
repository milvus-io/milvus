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

package objectstorage

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestIsTransientLoonArrowError(t *testing.T) {
	const (
		aws        = "AWS Error UNKNOWN (HTTP status 400)"
		incomplete = "ExceptionName: IncompleteBody"
		upload     = "ERROR: Internal error(code 3) details: IOError: When uploading part for key " +
			"'<root>/insert_log/<coll>/<part>/<seg>/_data/<file>.parquet' in bucket '<bucket>': " +
			aws + " during UploadPart operation: Unable to parse ExceptionName: IncompleteBody Message: The request body terminated unexpectedly"
		put = "IOError: When uploading object with key 'manifest' in bucket 'milvus': " +
			aws + " during PutObject operation: Unable to parse " + incomplete
	)
	for _, tc := range []struct {
		name    string
		message string
		want    bool
	}{
		{"UploadPart #57103", upload, true},
		{"PutObject end of message", put, true},
		{"tab", put + "\tMessage", true},
		{"CR", put + "\rMessage", true},
		{"LF", put + "\nMessage", true},
		{"colon", put + ":Message", true},
		{"comma", put + ",Message", true},
		{"semicolon", put + ";Message", true},
		{"empty", "", false},
		{"non-IO Arrow status", "Invalid: " + aws + " " + incomplete, false},
		{"non-AWS IO", "IOError: " + incomplete, false},
		{"HTTP 403", "IOError: AWS Error UNKNOWN (HTTP status 403) " + incomplete, false},
		{"known AWS error", "IOError: AWS Error ACCESS_DENIED (HTTP status 400) " + incomplete, false},
		{"malformed XML", "IOError: " + aws + " ExceptionName: MalformedXML", false},
		{"key contains exception", "IOError: When uploading part for key '" + incomplete + " key' in bucket 'b': " + aws + " ExceptionName: MalformedXML", false},
		{"key contains AWS error", "IOError: When uploading part for key '" + aws + " " + incomplete + " key' in bucket 'b': AWS Error UNKNOWN (HTTP status 403)", false},
		{"longer exception", put + "Extra", false},
		{"different field", "IOError: " + aws + " Other" + incomplete, false},
		{"missing exception name", "IOError: " + aws + " Message: IncompleteBody", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, IsTransientLoonArrowError(tc.message))
		})
	}
}
