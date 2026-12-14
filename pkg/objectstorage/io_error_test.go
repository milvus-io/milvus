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
	"net/http"
	"syscall"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/cockroachdb/errors"
	"github.com/minio/minio-go/v7"
	"github.com/stretchr/testify/assert"
	"google.golang.org/api/googleapi"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type fakeTimeoutNetErr struct{}

func (fakeTimeoutNetErr) Error() string   { return "i/o timeout" }
func (fakeTimeoutNetErr) Timeout() bool   { return true }
func (fakeTimeoutNetErr) Temporary() bool { return true }

func TestToMilvusIoError_TransientClassification(t *testing.T) {
	const fileName = "files/insert_log/1/2/3/_stats/bloom_filter.100/10"

	tests := []struct {
		name      string
		input     error
		wantErr   error
		retryable bool
	}{
		{
			name:      "preserves typed retryable ErrIoTooManyRequests",
			input:     merr.WrapErrIoTooManyRequests("aliyun-sts", errors.New("throttled")),
			wantErr:   merr.ErrIoTooManyRequests,
			retryable: true,
		},
		{
			name:      "preserves typed retryable ErrServiceUnavailable",
			input:     merr.WrapErrServiceUnavailableMsg("sts unavailable"),
			wantErr:   merr.ErrServiceUnavailable,
			retryable: true,
		},
		{
			name:      "minio http 429",
			input:     minio.ErrorResponse{StatusCode: http.StatusTooManyRequests, Code: "RequestLimitExceeded"},
			wantErr:   merr.ErrIoTooManyRequests,
			retryable: true,
		},
		{
			name:      "minio http 503",
			input:     minio.ErrorResponse{StatusCode: http.StatusServiceUnavailable, Code: "ServiceUnavailable"},
			wantErr:   merr.ErrServiceUnavailable,
			retryable: true,
		},
		{
			name:      "minio http 500",
			input:     minio.ErrorResponse{StatusCode: http.StatusInternalServerError, Code: "InternalError"},
			wantErr:   merr.ErrServiceUnavailable,
			retryable: true,
		},
		{
			name:      "minio http 408",
			input:     minio.ErrorResponse{StatusCode: http.StatusRequestTimeout, Code: "RequestTimeout"},
			wantErr:   merr.ErrServiceUnavailable,
			retryable: true,
		},
		{
			name:      "minio unknown 400 stays ErrIoFailed",
			input:     minio.ErrorResponse{StatusCode: http.StatusBadRequest, Code: "MalformedXML"},
			wantErr:   merr.ErrIoFailed,
			retryable: false,
		},
		{
			name:      "azure http 429",
			input:     &azcore.ResponseError{StatusCode: http.StatusTooManyRequests, ErrorCode: "TooManyRequests"},
			wantErr:   merr.ErrIoTooManyRequests,
			retryable: true,
		},
		{
			name:      "azure http 503",
			input:     &azcore.ResponseError{StatusCode: http.StatusServiceUnavailable, ErrorCode: "InternalError"},
			wantErr:   merr.ErrServiceUnavailable,
			retryable: true,
		},
		{
			name:      "gcs http 503",
			input:     &googleapi.Error{Code: http.StatusServiceUnavailable},
			wantErr:   merr.ErrServiceUnavailable,
			retryable: true,
		},
		{
			name:      "network timeout",
			input:     fakeTimeoutNetErr{},
			wantErr:   merr.ErrServiceUnavailable,
			retryable: true,
		},
		{
			name:      "connection refused",
			input:     syscall.ECONNREFUSED,
			wantErr:   merr.ErrServiceUnavailable,
			retryable: true,
		},
		{
			name:      "broken pipe",
			input:     syscall.EPIPE,
			wantErr:   merr.ErrServiceUnavailable,
			retryable: true,
		},
		{
			name:      "raw aliyun credentials-go Throttling.User",
			input:     errors.New("failed to get access key id from aliyun credential: refresh RoleArn sts token err: httpStatus: 400, Code: Throttling.User, Message: Request was denied due to user flow control."),
			wantErr:   merr.ErrIoTooManyRequests,
			retryable: true,
		},
		{
			name:      "raw STS RequestLimitExceeded",
			input:     errors.New("RequestLimitExceeded: too many requests"),
			wantErr:   merr.ErrIoTooManyRequests,
			retryable: true,
		},
		{
			name:      "unclassified generic error stays ErrIoFailed",
			input:     errors.New("unexpected corruption"),
			wantErr:   merr.ErrIoFailed,
			retryable: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := ToMilvusIoError(fileName, tc.input)
			assert.ErrorIs(t, got, tc.wantErr)
			assert.Equal(t, tc.retryable, merr.IsRetryableErr(got))
		})
	}
}
