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

package delegator

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"

	"github.com/milvus-io/milvus/internal/querynodev2/cluster"
	"github.com/milvus-io/milvus/internal/util/streamrpc"
	"github.com/milvus-io/milvus/pkg/v2/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v2/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v2/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v2/util/merr"
)

func TestWorkerReadContextPropagatesSingleReplica(t *testing.T) {
	t.Run("forwards incoming single-replica metadata to outgoing context", func(t *testing.T) {
		incoming := metadata.NewIncomingContext(context.Background(), metadata.Pairs("milvus-single-replica", "1"))
		ctx := workerReadContext(incoming)
		md, ok := metadata.FromOutgoingContext(ctx)
		require.True(t, ok)
		assert.Equal(t, []string{"1"}, md.Get("milvus-single-replica"))
	})

	t.Run("does not add metadata when unmarked", func(t *testing.T) {
		ctx := workerReadContext(context.Background())
		_, ok := metadata.FromOutgoingContext(ctx)
		assert.False(t, ok)
	})

	t.Run("explicit false overrides spoofed incoming metadata", func(t *testing.T) {
		spoofed := metadata.NewIncomingContext(context.Background(), metadata.Pairs("milvus-single-replica", "1"))
		ctx := workerReadContext(contextutil.WithSingleReplica(spoofed, false))
		_, ok := metadata.FromOutgoingContext(ctx)
		assert.False(t, ok)
	})
}

func TestDelegatorPropagatesSingleReplicaToRemoteWorkers(t *testing.T) {
	for _, api := range []string{"Search", "Query", "QueryStream"} {
		for _, single := range []bool{true, false} {
			name := api + "/multi"
			if single {
				name = api + "/single"
			}
			t.Run(name, func(t *testing.T) {
				sd, worker1, worker2 := newPartialSearchTestDelegator(t)
				var mu sync.Mutex
				var observed [][]string
				record := func(ctx context.Context) {
					md, _ := metadata.FromOutgoingContext(ctx)
					mu.Lock()
					observed = append(observed, md.Get("milvus-single-replica"))
					mu.Unlock()
				}
				for _, worker := range []*cluster.MockWorker{worker1, worker2} {
					worker.EXPECT().SearchSegments(mock.Anything, mock.Anything).RunAndReturn(
						func(ctx context.Context, _ *querypb.SearchRequest) (*internalpb.SearchResults, error) {
							record(ctx)
							return partialSearchTestResult(), nil
						},
					).Maybe()
					worker.EXPECT().QuerySegments(mock.Anything, mock.Anything).RunAndReturn(
						func(ctx context.Context, _ *querypb.QueryRequest) (*internalpb.RetrieveResults, error) {
							record(ctx)
							return &internalpb.RetrieveResults{Status: merr.Success()}, nil
						},
					).Maybe()
					worker.EXPECT().QueryStreamSegments(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
						func(ctx context.Context, _ *querypb.QueryRequest, _ streamrpc.QueryStreamServer) error {
							record(ctx)
							return nil
						},
					).Maybe()
				}

				ctx := context.Background()
				if single {
					ctx = metadata.NewIncomingContext(ctx, metadata.Pairs("milvus-single-replica", "1"))
				}

				var err error
				switch api {
				case "Search":
					_, err = sd.Search(ctx, partialSearchTestRequest(t, sd, ""))
				case "Query":
					_, err = sd.Query(ctx, &querypb.QueryRequest{
						Req:         &internalpb.RetrieveRequest{CollectionID: sd.collectionID, GuaranteeTimestamp: 1},
						DmlChannels: []string{sd.vchannelName},
					})
				case "QueryStream":
					err = sd.QueryStream(ctx, &querypb.QueryRequest{
						Req:         &internalpb.RetrieveRequest{CollectionID: sd.collectionID, GuaranteeTimestamp: 1},
						DmlChannels: []string{sd.vchannelName},
					}, nil)
				}
				require.NoError(t, err)
				require.NotEmpty(t, observed)
				for _, header := range observed {
					if single {
						assert.Equal(t, []string{"1"}, header)
					} else {
						assert.Empty(t, header)
					}
				}
			})
		}
	}
}
