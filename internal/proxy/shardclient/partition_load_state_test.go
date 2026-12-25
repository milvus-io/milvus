// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package shardclient

import (
	"context"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
)

func TestMarkPartitionNotLoaded(t *testing.T) {
	ctx := context.Background()
	const collID, partID = int64(1), int64(10)
	delegatorErr := errors.Wrap(merr.WrapErrPartitionNotLoaded(partID), "fail to Query on QueryNode 2")

	coordWith := func(status *commonpb.Status, err error) *mocks.MockMixCoordClient {
		mixc := mocks.NewMockMixCoordClient(t)
		mixc.EXPECT().ShowLoadPartitions(mock.Anything, mock.MatchedBy(func(req *querypb.ShowPartitionsRequest) bool {
			return req.GetCollectionID() == collID && len(req.GetPartitionIDs()) == 1 && req.GetPartitionIDs()[0] == partID
		})).Return(&querypb.ShowPartitionsResponse{Status: status}, err).Once()
		return mixc
	}

	t.Run("coord is asked once", func(t *testing.T) {
		// the coordinator client reads the attempt limit from the context
		mixc := mocks.NewMockMixCoordClient(t)
		mixc.EXPECT().ShowLoadPartitions(mock.MatchedBy(func(ctx context.Context) bool {
			attempts, ok := retry.MaxAttemptsFromContext(ctx)
			return ok && attempts == 1
		}), mock.Anything).Return(&querypb.ShowPartitionsResponse{Status: merr.Status(merr.ErrServiceNotReady)}, nil).Once()
		assert.Equal(t, delegatorErr, MarkPartitionNotLoaded(ctx, mixc, collID, []int64{partID}, delegatorErr))
	})

	t.Run("coord says the partition was never loaded", func(t *testing.T) {
		mixc := coordWith(merr.Status(merr.WrapErrAsInputError(merr.WrapErrPartitionNotLoaded(partID))), nil)
		err := MarkPartitionNotLoaded(ctx, mixc, collID, []int64{partID}, delegatorErr)
		assert.ErrorIs(t, err, merr.ErrPartitionNotLoaded)
		assert.Equal(t, merr.Code(merr.ErrPartitionNotLoaded), merr.Code(err))
		assert.Equal(t, merr.InputError, merr.GetErrorType(err))
		// the mark survives the status round trip to the client
		assert.Equal(t, "true", merr.Status(err).GetExtraInfo()[merr.InputErrorFlagKey])
		assert.Contains(t, err.Error(), "fail to Query on QueryNode 2")
	})

	t.Run("coord says the load failed", func(t *testing.T) {
		mixc := coordWith(merr.Status(merr.WrapErrPartitionNotLoaded(partID, "memory limit exceeded")), nil)
		err := MarkPartitionNotLoaded(ctx, mixc, collID, []int64{partID}, delegatorErr)
		assert.Equal(t, delegatorErr, err)
		assert.Equal(t, merr.SystemError, merr.GetErrorType(err))
	})

	t.Run("coord says the partition is loading or loaded", func(t *testing.T) {
		mixc := coordWith(merr.Success(), nil)
		err := MarkPartitionNotLoaded(ctx, mixc, collID, []int64{partID}, delegatorErr)
		assert.Equal(t, delegatorErr, err)
		assert.Equal(t, merr.SystemError, merr.GetErrorType(err))
	})

	t.Run("coord is unreachable or not ready", func(t *testing.T) {
		mixc := coordWith(nil, errors.New("rpc down"))
		assert.Equal(t, delegatorErr, MarkPartitionNotLoaded(ctx, mixc, collID, []int64{partID}, delegatorErr))

		mixc = coordWith(merr.Status(merr.ErrServiceNotReady), nil)
		assert.Equal(t, delegatorErr, MarkPartitionNotLoaded(ctx, mixc, collID, []int64{partID}, delegatorErr))
	})

	t.Run("coord returns another input error", func(t *testing.T) {
		mixc := coordWith(merr.Status(merr.WrapErrAsInputError(merr.WrapErrCollectionNotFound(collID))), nil)
		err := MarkPartitionNotLoaded(ctx, mixc, collID, []int64{partID}, delegatorErr)
		assert.Equal(t, merr.SystemError, merr.GetErrorType(err))
	})

	t.Run("no coord call when there is nothing to decide", func(t *testing.T) {
		// NewMockMixCoordClient fails the test on any unexpected call
		mixc := mocks.NewMockMixCoordClient(t)

		other := merr.WrapErrCollectionNotLoaded(collID)
		assert.Equal(t, other, MarkPartitionNotLoaded(ctx, mixc, collID, []int64{partID}, other))
		assert.NoError(t, MarkPartitionNotLoaded(ctx, mixc, collID, []int64{partID}, nil))
		// a request that names no partition cannot have asked for an unloaded one
		assert.Equal(t, delegatorErr, MarkPartitionNotLoaded(ctx, mixc, collID, nil, delegatorErr))
		marked := merr.WrapErrAsInputError(delegatorErr)
		assert.Equal(t, marked, MarkPartitionNotLoaded(ctx, mixc, collID, []int64{partID}, marked))
		assert.Equal(t, delegatorErr, MarkPartitionNotLoaded(ctx, nil, collID, []int64{partID}, delegatorErr))
	})
}
