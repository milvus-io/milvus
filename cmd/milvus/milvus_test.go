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

package milvus

import (
	"testing"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"

	"github.com/milvus-io/milvus/cmd/roles"
)

func TestMilvus(t *testing.T) {
	RunMilvus([]string{"", "dry-run", "embedded"})
}

func TestRunMilvusWithErrorPropagatesStartupErrorAndEmbeddedIgnoresIt(t *testing.T) {
	runtimeDir := t.TempDir()
	dirMock := mockey.Mock(createRuntimeDir).Return(runtimeDir).Build()
	defer dirMock.UnPatch()

	var runErr error
	rolesMock := mockey.Mock((*roles.MilvusRoles).Run).To(func(_ *roles.MilvusRoles) error {
		return runErr
	}).Build()
	defer rolesMock.UnPatch()

	runErr = errors.New("synthetic startup failure")
	assert.ErrorIs(t, RunMilvusWithError([]string{"milvus", "run", "standalone"}), runErr)
	// Embedded entry point must not exit on startup failure.
	assert.NotPanics(t, func() {
		RunMilvus([]string{"milvus", "run", "embedded"})
	})

	runErr = nil
	assert.NoError(t, RunMilvusWithError([]string{"milvus", "run", "standalone"}))
}
