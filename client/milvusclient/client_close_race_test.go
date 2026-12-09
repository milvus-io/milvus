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

package milvusclient

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/client/v3/internal/merr"
)

type ClientCloseRaceSuite struct {
	MockSuiteBase
}

// TestCloseConcurrentWithRequests reproduces the data race between Close and
// concurrent RPC paths: Close writes c.conn/c.service without holding
// stateMut, while callService/GetService read c.service without holding it.
// Run with -race to observe the unsynchronized accesses.
func (s *ClientCloseRaceSuite) TestCloseConcurrentWithRequests() {
	ctx := context.Background()

	s.mock.EXPECT().ShowCollections(mock.Anything, mock.Anything).
		Return(&milvuspb.ShowCollectionsResponse{
			Status: merr.Success(),
		}, nil).Maybe()

	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, _ = s.client.ListCollections(ctx, NewListCollectionOption())
		}()
		go func() {
			defer wg.Done()
			_ = s.client.Close(ctx)
		}()
	}
	wg.Wait()

	// After all Close calls return, the connection must be torn down.
	s.Nil(s.client.GetService())
}

func TestClientCloseRace(t *testing.T) {
	suite.Run(t, new(ClientCloseRaceSuite))
}
