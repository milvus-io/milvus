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

package dql

import (
	"context"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type coordNode struct {
	namespaceRequeryMockNode
	mixCoord types.MixCoordClient
}

func (n *coordNode) MixCoord() types.MixCoordClient { return n.mixCoord }

// A delegator's 201 is confirmed with QueryCoord before the search or query
// returns it to the load balancing policy.
func TestPartitionNotLoadedIsConfirmed(t *testing.T) {
	const collID, partID, nodeID = int64(1), int64(10), int64(2)
	delegatorStatus := merr.Status(merr.WrapErrPartitionNotLoaded(partID))
	for _, tc := range []struct {
		name    string
		coord   *querypb.ShowPartitionsResponse
		errType merr.ErrorType
	}{
		{"never loaded", &querypb.ShowPartitionsResponse{Status: merr.Status(merr.WrapErrAsInputError(merr.WrapErrPartitionNotLoaded(partID)))}, merr.InputError},
		{"loading", &querypb.ShowPartitionsResponse{Status: merr.Success(), PartitionIDs: []int64{partID}, InMemoryPercentages: []int64{30}}, merr.SystemError},
	} {
		newNode := func(t *testing.T) *coordNode {
			mixc := mocks.NewMockMixCoordClient(t)
			mixc.EXPECT().ShowLoadPartitions(mock.Anything, mock.Anything).Return(tc.coord, nil).Once()
			return &coordNode{mixCoord: mixc}
		}
		t.Run("query/"+tc.name, func(t *testing.T) {
			qn := mocks.NewMockQueryNodeClient(t)
			qn.EXPECT().Query(mock.Anything, mock.Anything).Return(&internalpb.RetrieveResults{Status: delegatorStatus}, nil)
			task := &QueryTask{
				RetrieveRequest: &internalpb.RetrieveRequest{CollectionID: collID, PartitionIDs: []int64{partID}},
				node:            newNode(t),
			}
			err := task.queryShard(context.Background(), nodeID, qn, "ch-0")
			require.ErrorIs(t, err, merr.ErrPartitionNotLoaded)
			require.Equal(t, tc.errType, merr.GetErrorType(err))
		})
		t.Run("search/"+tc.name, func(t *testing.T) {
			qn := mocks.NewMockQueryNodeClient(t)
			qn.EXPECT().Search(mock.Anything, mock.Anything).Return(&internalpb.SearchResults{Status: delegatorStatus}, nil)
			task := &SearchTask{
				SearchRequest: &internalpb.SearchRequest{CollectionID: collID, PartitionIDs: []int64{partID}},
				node:          newNode(t),
			}
			err := task.searchShard(context.Background(), nodeID, qn, "ch-0")
			require.ErrorIs(t, err, merr.ErrPartitionNotLoaded)
			require.Equal(t, tc.errType, merr.GetErrorType(err))
		})
	}
}
