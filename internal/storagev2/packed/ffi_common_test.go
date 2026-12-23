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

package packed

import (
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestClassifyLoonFFIError(t *testing.T) {
	assert.Equal(t, int32(101), loonErrCodeAwsNoSuchUpload)

	t.Run("code 101 aws no such upload matches both transient and structured no-such-upload under std and cockroach errors.Is", func(t *testing.T) {
		err := classifyLoonFFIError(101, "AwsErrorNoSuchUpload")
		require.Error(t, err)
		assert.ErrorIs(t, err, ErrLoonTransient)
		assert.ErrorIs(t, err, ErrLoonNoSuchUpload)
		assert.NotErrorIs(t, err, ErrLoonPermanent)
		assert.True(t, errors.Is(err, ErrLoonTransient))
		assert.True(t, errors.Is(err, ErrLoonNoSuchUpload))
		assert.False(t, errors.Is(err, ErrLoonPermanent))

		wrapped := merr.Wrap(err, "close output writer")
		assert.ErrorIs(t, wrapped, ErrLoonTransient)
		assert.ErrorIs(t, wrapped, ErrLoonNoSuchUpload)
		assert.True(t, errors.Is(wrapped, ErrLoonTransient))
		assert.True(t, errors.Is(wrapped, ErrLoonNoSuchUpload))
	})

	t.Run("code 110 transient service 503 matches transient without no-such-upload", func(t *testing.T) {
		err := classifyLoonFFIError(110, "StorageTransientService: 503")
		require.Error(t, err)
		assert.ErrorIs(t, err, ErrLoonTransient)
		assert.NotErrorIs(t, err, ErrLoonNoSuchUpload)
		assert.NotErrorIs(t, err, ErrLoonPermanent)
		assert.True(t, errors.Is(err, ErrLoonTransient))
		assert.False(t, errors.Is(err, ErrLoonNoSuchUpload))
	})

	t.Run("code 113 async canceled is not retryable under loon_ffi_is_retryable_errcode", func(t *testing.T) {
		err := classifyLoonFFIError(113, "AsyncCanceled")
		require.Error(t, err)
		assert.ErrorIs(t, err, ErrLoonPermanent)
		assert.NotErrorIs(t, err, ErrLoonTransient)
		assert.NotErrorIs(t, err, ErrLoonNoSuchUpload)
	})

	t.Run("code 105 access denied maps to permanent", func(t *testing.T) {
		err := classifyLoonFFIError(105, "AwsErrorAccessDenied")
		require.Error(t, err)
		assert.ErrorIs(t, err, ErrLoonPermanent)
		assert.NotErrorIs(t, err, ErrLoonTransient)
		assert.NotErrorIs(t, err, ErrLoonNoSuchUpload)
	})
}
