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

package dml

import (
	"context"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/util/streamrpc"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// A delegator's 201 is confirmed with QueryCoord before a delete by expression
// returns it to the load balancing policy.
func TestDeletePartitionNotLoadedIsConfirmed(t *testing.T) {
	const collID, partID = int64(1), int64(10)
	for _, tc := range []struct {
		name    string
		coord   *querypb.ShowPartitionsResponse
		errType merr.ErrorType
	}{
		{"never loaded", &querypb.ShowPartitionsResponse{Status: merr.Status(merr.WrapErrAsInputError(merr.WrapErrPartitionNotLoaded(partID)))}, merr.InputError},
		{"loading", &querypb.ShowPartitionsResponse{Status: merr.Success(), PartitionIDs: []int64{partID}, InMemoryPercentages: []int64{30}}, merr.SystemError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			stream := streamrpc.NewInMemoryStreamer[*internalpb.RetrieveResults](ctx, 1)
			require.NoError(t, stream.Send(&internalpb.RetrieveResults{Status: merr.Status(merr.WrapErrPartitionNotLoaded(partID))}))
			mixc := mocks.NewMockMixCoordClient(t)
			mixc.EXPECT().ShowLoadPartitions(mock.Anything, mock.Anything).Return(tc.coord, nil).Once()

			dr := &DeleteRunner{collectionID: collID, partitionIDs: []int64{partID}, mixCoord: mixc}
			err := dr.receiveQueryResult(ctx, ctx, stream, make(chan *DeleteTask, 1))
			require.ErrorIs(t, err, merr.ErrPartitionNotLoaded)
			require.Equal(t, tc.errType, merr.GetErrorType(err))
		})
	}
}
