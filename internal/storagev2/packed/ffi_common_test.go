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
)

func TestClassifyLoonFFIError(t *testing.T) {
	assert.Equal(t, int32(101), loonErrCodeAwsNoSuchUpload)

	t.Run("aws no such upload carries both transient and structured no-such-upload markers", func(t *testing.T) {
		err := classifyLoonFFIError(loonErrCodeAwsNoSuchUpload, true, "AwsErrorNoSuchUpload")
		require.Error(t, err)
		assert.True(t, errors.Is(err, ErrLoonTransient))
		assert.True(t, errors.Is(err, ErrLoonNoSuchUpload))
		assert.False(t, errors.Is(err, ErrLoonPermanent))
	})

	t.Run("generic transient service 503 does not carry no-such-upload marker", func(t *testing.T) {
		err := classifyLoonFFIError(113, true, "StorageTransientService: 503")
		require.Error(t, err)
		assert.True(t, errors.Is(err, ErrLoonTransient))
		assert.False(t, errors.Is(err, ErrLoonNoSuchUpload))
		assert.False(t, errors.Is(err, ErrLoonPermanent))
	})

	t.Run("non-retryable error maps to permanent", func(t *testing.T) {
		err := classifyLoonFFIError(105, false, "AwsErrorAccessDenied")
		require.Error(t, err)
		assert.True(t, errors.Is(err, ErrLoonPermanent))
		assert.False(t, errors.Is(err, ErrLoonTransient))
		assert.False(t, errors.Is(err, ErrLoonNoSuchUpload))
	})
}
