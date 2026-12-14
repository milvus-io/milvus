//go:build test && dynamic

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

package proxy

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/proxy/reqregistry"
	"github.com/milvus-io/milvus/internal/proxy/scheduler"
	"github.com/milvus-io/milvus/internal/proxy/taskmodel"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

// NewExecuteDQLTestProxy starts the real task scheduler for transport tests.
func NewExecuteDQLTestProxy(t *testing.T, queueCapacity, workers int) *Proxy {
	t.Helper()
	s, err := scheduler.NewTaskScheduler(t.Context(), &executeDQLTestTSO{}, scheduler.WithExecuteDQLQueue(queueCapacity, workers))
	require.NoError(t, err)
	require.NoError(t, s.Start())
	t.Cleanup(s.Close)
	p := &Proxy{sched: s, requests: reqregistry.New()}
	p.setMetaCache(&executeDQLTestCache{})
	p.UpdateStateCode(commonpb.StateCode_Healthy)
	return p
}

// Batch task IDs use the cache allocator; ordinary DQL tasks still use TSO.
type executeDQLTestCache struct {
	Cache
	id atomic.Int64
}

func (c *executeDQLTestCache) AllocID(context.Context) (int64, error) {
	return c.id.Add(1), nil
}

type executeDQLTestTSO struct{ logical atomic.Int64 }

func (a *executeDQLTestTSO) AllocOne(context.Context) (taskmodel.Timestamp, error) {
	return tsoutil.ComposeTSByTimeWithLogical(time.Now(), a.logical.Add(1)), nil
}

// SetExecuteDQLSearchDependenciesForTest supplies metadata and a QueryView client
// to direct Search calls made by the outer batch.
func SetExecuteDQLSearchDependenciesForTest(p *Proxy, cache Cache, client queryclient.ViewQueryClient) queryclient.MetadataProvider {
	p.setMetaCache(&executeDQLTestCache{Cache: cache})
	p.SetViewQueryClient(client)
	return proxyQueryDependencies{p}
}
