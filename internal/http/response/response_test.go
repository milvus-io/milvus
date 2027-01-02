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

package response

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMessage(t *testing.T) {
	const msg = "bad \"node\"\\path\nretry"
	rec := httptest.NewRecorder()
	Message(rec, http.StatusBadRequest, msg)
	require.Equal(t, http.StatusBadRequest, rec.Code)
	require.Equal(t, "application/json", rec.Result().Header.Get("Content-Type"))
	require.Equal(t, "nosniff", rec.Result().Header.Get("X-Content-Type-Options"))
	var body map[string]string
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	require.Equal(t, map[string]string{"msg": msg}, body)
}

func TestJSONMarshalFailure(t *testing.T) {
	rec := httptest.NewRecorder()
	err := JSON(rec, http.StatusOK, make(chan int))
	require.Error(t, err)
	require.Equal(t, http.StatusInternalServerError, rec.Code)
	require.Equal(t, "application/json", rec.Result().Header.Get("Content-Type"))
	require.JSONEq(t, `{"msg":"failed to encode response"}`, rec.Body.String())
}
