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

// Package response writes management HTTP responses.
package response

import (
	"net/http"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/json"
)

// JSON marshals the payload before committing the status so encoding failures
// can still return a JSON error with HTTP 500. Callers may log the returned
// error, but must not write a second response.
func JSON(w http.ResponseWriter, status int, payload any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		status = http.StatusInternalServerError
		body = []byte(`{"msg":"failed to encode response"}`)
	}
	w.Header().Set("Content-Type", "application/json")
	if status >= http.StatusBadRequest {
		// Preserve the protection provided by http.Error on error responses.
		w.Header().Set("X-Content-Type-Options", "nosniff")
	}
	w.WriteHeader(status)
	_, writeErr := w.Write(body)
	return errors.Join(err, writeErr)
}

// Message writes the single-field JSON response used by management actions.
func Message(w http.ResponseWriter, status int, msg string) {
	JSON(w, status, map[string]string{"msg": msg})
}
