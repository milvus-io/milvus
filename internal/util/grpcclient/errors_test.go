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

package grpcclient

import (
	"context"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"

	"github.com/milvus-io/milvus/pkg/v2/util/merr"
)

func TestErrConnectSentinel(t *testing.T) {
	assert.NotPanics(t, func() {
		assert.Equal(t, "failed to connect", ErrConnect.Error())
		assert.Equal(t, "failed to connect 127.0.0.1:21123", (errConnect{addr: "127.0.0.1:21123"}).Error())
	})

	wrappedConnect := errors.Wrapf(wrapErrConnect("127.0.0.1:21123", context.DeadlineExceeded), "stack trace")
	assert.True(t, errors.Is(wrappedConnect, ErrConnect))
	assert.Contains(t, wrappedConnect.Error(), "127.0.0.1:21123")

	wrappedNonConnect := errors.Wrapf(merr.SegcoreError(2027, "external field not loaded"), "stack trace")
	assert.False(t, errors.Is(wrappedNonConnect, ErrConnect))
}
