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

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/proxy/accesslog"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/pkg/v3/extension"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
)

// Metadata invalidations and allocator ownership stay with the Proxy host.
type proxyQueryDependencies struct{ node *Proxy }

func (node *Proxy) QueryViewOptions() []queryclient.StandaloneOption {
	host := proxyQueryDependencies{node}
	return []queryclient.StandaloneOption{queryclient.WithMetadataProvider(host), queryclient.WithTimestampAllocator(host), queryclient.WithAutoLoadPolicy(host), queryclient.WithObserver(host)}
}

func (h proxyQueryDependencies) GetCollectionMeta(ctx context.Context, db, name string, id int64) (*queryclient.CollectionMeta, error) {
	cache := h.node.GetMetaCache()
	if cache == nil {
		return nil, merr.WrapErrServiceNotReadyMsg("meta cache is not initialized")
	}
	info, err := cache.GetCollectionInfo(ctx, db, name, id)
	if err != nil {
		return nil, err
	}
	return &queryclient.CollectionMeta{
		CollectionID:          info.CollID,
		DBID:                  info.DBID,
		DBName:                info.DBName,
		Name:                  info.Schema.GetName(),
		Schema:                info.Schema,
		VChannels:             info.VChannels,
		ConsistencyLevel:      info.ConsistencyLevel,
		PartitionKeyIsolation: info.PartitionKeyIsolation,
		QueryMode:             info.QueryMode,
		UpdateTimestamp:       info.UpdateTimestamp,
		CollectionTTL:         time.Duration(info.CollectionTTL),
		Properties:            info.Properties,
	}, nil
}

func (h proxyQueryDependencies) GetPartitions(ctx context.Context, db, name string) (map[string]int64, error) {
	return h.node.GetMetaCache().GetPartitions(ctx, db, name)
}

func (h proxyQueryDependencies) GetPartitionsIndex(ctx context.Context, db, name string) ([]string, error) {
	return h.node.GetMetaCache().GetPartitionsIndex(ctx, db, name)
}

func (h proxyQueryDependencies) GetPartitionsByID(ctx context.Context, col *queryclient.CollectionMeta) (map[string]int64, []string, error) {
	cache := h.node.GetMetaCache()
	keyed := col.Schema.IsPartitionKeyCollection()
	if byID, ok := cache.(interface {
		GetPartitionInfosByID(context.Context, string, int64, bool) (*partitionInfos, error)
	}); ok {
		parts, err := byID.GetPartitionInfosByID(ctx, normalizeDBName(col.DBName), col.CollectionID, keyed)
		if err != nil {
			return nil, nil, err
		}
		if keyed && parts.IndexedPartitionNames == nil {
			return nil, nil, merr.WrapErrServiceInternal("partitions not in partition key naming pattern")
		}
		return parts.Name2ID, parts.IndexedPartitionNames, nil
	}
	// Older injected caches only support the canonical collection name.
	ids, err := cache.GetPartitions(ctx, col.DBName, col.Name)
	if err != nil || !keyed {
		return ids, nil, err
	}
	index, err := cache.GetPartitionsIndex(ctx, col.DBName, col.Name)
	return ids, index, err
}

func (h proxyQueryDependencies) InvalidateCollection(ctx context.Context, db, name string) {
	h.node.GetMetaCache().RemoveCollection(ctx, db, name)
}

func (h proxyQueryDependencies) AllocOne(ctx context.Context) (uint64, error) {
	return h.node.TsoAllocator().AllocOne(ctx)
}
func (h proxyQueryDependencies) Enabled() bool { return Params.ProxyCfg.EnableAutoLoad.GetAsBool() }
func (h proxyQueryDependencies) EnsureCollectionReady(ctx context.Context, meta *queryclient.CollectionMeta) (string, error) {
	if err := merr.CheckHealthy(h.node.GetStateCode()); err != nil {
		return "", err
	}
	ctx, cancel := context.WithTimeout(ctx, Params.QueryCoordCfg.LoadTimeoutSeconds.GetAsDuration(time.Second))
	defer cancel()
	status, err := h.node.mixCoord.EnsureCollectionReady(ctx, &querypb.EnsureCollectionReadyRequest{CollectionID: meta.CollectionID, ExpectedVchannels: meta.VChannels})
	if ctx.Err() != nil {
		return "", context.Cause(ctx)
	}
	return status.GetExtraInfo()[stage.ReadinessPathKey], merr.CheckRPCCall(status, err)
}

func (proxyQueryDependencies) BeginAttempt(ctx context.Context) (context.Context, func()) {
	return extension.BeginDQLExecution(ctx)
}

func (proxyQueryDependencies) OnConsistencyResolved(ctx context.Context, level commonpb.ConsistencyLevel) {
	accesslog.SetActualConsistencyLevel(ctx, level)
}

func (proxyQueryDependencies) OnPhase(ctx context.Context, event queryclient.PhaseEvent) {
	timing := getDQLTiming(ctx)
	setDQLPath(ctx, event.ReadinessPath)
	if event.ColdSearch {
		accesslog.SetColdSearch(ctx, true)
	}
	switch event.Phase {
	case queryclient.PhaseReadinessStart:
		timing.Readiness()
	case queryclient.PhaseReadinessDone:
		timing.Ready()
	case queryclient.PhaseRetryWait:
		timing.RetryWait()
	}
}
