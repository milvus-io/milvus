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

package storage

import (
	"context"
	"testing"

	"github.com/minio/minio-go/v7"
	"github.com/stretchr/testify/assert"

	"github.com/milvus-io/milvus/pkg/v2/util/merr"
	"github.com/milvus-io/milvus/pkg/v2/util/retry"
)

type budgetObjectStorage struct {
	ObjectStorage
	statCalls int
	getCalls  int
}

func (s *budgetObjectStorage) StatObject(ctx context.Context, bucketName, objectName string) (int64, error) {
	s.statCalls++
	return 0, minio.ErrorResponse{Code: "SlowDown", StatusCode: 503}
}

func (s *budgetObjectStorage) GetObject(ctx context.Context, bucketName, objectName string, offset int64, size int64) (FileReader, error) {
	s.getCalls++
	return nil, merr.WrapErrIoTooManyRequests(objectName, minio.ErrorResponse{Code: "SlowDown", StatusCode: 503})
}

// A caller running its own retry loop limits the chunk manager through the
// context, so the two loops share one attempt budget per object.
func TestRemoteChunkManagerRetryBudgetFromContext(t *testing.T) {
	const attempts = 3
	newCM := func() (*RemoteChunkManager, *budgetObjectStorage) {
		client := &budgetObjectStorage{}
		return &RemoteChunkManager{client: client, bucketName: "bucket", readRetryAttempts: attempts}, client
	}

	t.Run("default budget", func(t *testing.T) {
		mcm, client := newCM()
		_, err := mcm.Size(context.Background(), "a/b")
		assert.ErrorIs(t, err, merr.ErrIoTooManyRequests)
		assert.Equal(t, attempts, client.statCalls)

		_, err = mcm.Read(context.Background(), "a/b")
		assert.ErrorIs(t, err, merr.ErrIoTooManyRequests)
		assert.Equal(t, attempts, client.getCalls)
	})

	t.Run("budget of one from context", func(t *testing.T) {
		mcm, client := newCM()
		ctx := retry.WithMaxAttemptsContext(context.Background(), 1)
		_, err := mcm.Size(ctx, "a/b")
		assert.ErrorIs(t, err, merr.ErrIoTooManyRequests)
		assert.Equal(t, 1, client.statCalls)

		_, err = mcm.Read(ctx, "a/b")
		assert.ErrorIs(t, err, merr.ErrIoTooManyRequests)
		assert.Equal(t, 1, client.getCalls)
	})
}
