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
	"time"

	"github.com/milvus-io/milvus/internal/proxy/accesslog"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
)

// Distributed Proxy constructs the client before Proxy.Init publishes the
// metacache and allocators. Resolve both on demand from the owning component.
type viewReadHost struct {
	node *Proxy
}

func (node *Proxy) ViewQueryClientConfig() queryclient.ViewQueryClientConfig {
	host := viewReadHost{node: node}
	return queryclient.ViewQueryClientConfig{
		MetadataProvider: host, TSOProvider: host, AutoLoader: host,
		Observer: queryclient.ObservabilityHooks{
			OnReadiness: func(ctx context.Context) { getDQLTiming(ctx).Readiness() },
			OnAvailable: func(ctx context.Context) { setDQLPath(ctx, stage.PathReady) },
			OnLoad: func(ctx context.Context) {
				if getDQLTiming(ctx) != nil {
					accesslog.SetColdSearch(ctx, true)
				}
			},
			OnReady: func(ctx context.Context) { getDQLTiming(ctx).Ready() },
			OnRetry: func(ctx context.Context, _ error) { getDQLTiming(ctx).RetryWait() },
		},
	}
}

func (h viewReadHost) ResolveCollection(ctx context.Context, db, name string) (*queryclient.CollectionMetadata, error) {
	if err := merr.CheckHealthy(h.node.GetStateCode()); err != nil {
		return nil, err
	}
	cache := h.node.GetMetaCache()
	id, err := cache.GetCollectionID(ctx, db, name)
	if err != nil {
		return nil, err
	}
	info, err := cache.GetCollectionInfo(ctx, db, name, id)
	if err != nil {
		return nil, err
	}
	parts, err := cache.GetPartitions(ctx, db, name)
	if err != nil {
		return nil, err
	}
	meta := &queryclient.CollectionMetadata{
		DBName: info.DBName, CollectionName: info.Schema.GetName(), CollectionID: info.CollID,
		Schema: info.Schema, PartitionIDs: parts, PartitionKeyIsolation: info.PartitionKeyIsolation,
		VChannels: info.VChannels, Properties: info.Properties, CollectionTTL: time.Duration(info.CollectionTTL),
		ConsistencyLevel: info.ConsistencyLevel, UpdateTimestamp: info.UpdateTimestamp, QueryMode: info.QueryMode,
	}
	if info.Schema.IsPartitionKeyCollection() {
		meta.IndexedPartitionNames, err = cache.GetPartitionsIndex(ctx, db, name)
		if err != nil {
			return nil, err
		}
	}
	return meta, nil
}

func (h viewReadHost) InvalidateCollection(ctx context.Context, db, name string) {
	h.node.GetMetaCache().RemoveCollection(ctx, db, name)
}

func (h viewReadHost) AllocTimestamp(ctx context.Context) (uint64, error) {
	return h.node.TsoAllocator().AllocOne(ctx)
}

func (h viewReadHost) Enabled() bool {
	return paramtable.Get().ProxyCfg.EnableAutoLoad.GetAsBool()
}

func (h viewReadHost) EnsureCollectionReady(ctx context.Context, db, name string) error {
	return h.node.ensureCollectionReady(ctx, db, name)
}
