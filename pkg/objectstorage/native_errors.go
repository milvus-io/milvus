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
	"strings"

	"github.com/cockroachdb/errors"
)

// ErrLoonTransient marks a retryable native storage failure.
var ErrLoonTransient = errors.New("loon FFI transient error")

// ErrLoonPermanent marks a non-retryable native storage failure.
var ErrLoonPermanent = errors.New("loon FFI permanent error")

// IsTransientLoonArrowError is a consumer-side fallback only for LOON_ARROW_ERROR
// (code 3) until milvus-storage classifies S3 IncompleteBody upstream (#57103).
func IsTransientLoonArrowError(errMsg string) bool {
	// ErrorToStatus puts the user-controlled key and bucket before the AWS error.
	start := strings.LastIndex(errMsg, "AWS Error ")
	if start < 0 || !strings.Contains(errMsg[:start], "IOError:") {
		return false
	}
	message, ok := strings.CutPrefix(errMsg[start:], "AWS Error UNKNOWN (HTTP status 400)")
	if !ok {
		return false
	}
	before, after, found := strings.Cut(message, "ExceptionName: IncompleteBody")
	const delimiters = " \t\r\n:,;"
	return found && (before == "" || strings.IndexByte(delimiters, before[len(before)-1]) >= 0) &&
		(after == "" || strings.IndexByte(delimiters, after[0]) >= 0)
}
