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

package queryclient

import (
	"context"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/util/schemautil"
	"github.com/milvus-io/milvus/internal/util/searchutil/optimizers"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/queryclient/resolver"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// ViewQueryClient binds schema-independent requests and owns read recovery.
// Client keeps the legacy scanner available while callers migrate.
type ViewQueryClient interface {
	Client
	Search(ctx context.Context, req *SearchRequest) (*frame.SearchResponse, error)
	Query(ctx context.Context, req *QueryRequest) (*frame.QueryResponse, error)
	ExplainSearch(ctx context.Context, req *SearchRequest) (*planparserv2.PlanExplanation, error)
	Statistics(ctx context.Context, req *StatisticsRequest) (int64, error)
	HasAvailableReplicas(ctx context.Context, vchannels []string) (bool, error)
}

type ShardResolver = resolver.ShardResolver

// MetadataProvider publishes immutable snapshots. Invalidation uses the
// original request names, including aliases, so the next lookup resolves anew.
type MetadataProvider interface {
	ResolveCollection(ctx context.Context, dbName, collectionName string) (*CollectionMetadata, error)
	InvalidateCollection(ctx context.Context, dbName, collectionName string)
}

// CollectionMetadata describes one collection identity. Schema contains the
// exact read schema (including version zero) and its matching SchemaHelper.
// IndexedPartitionNames preserves partition-key hash order.
type CollectionMetadata struct {
	DBName                string
	CollectionName        string
	CollectionID          int64
	Schema                *schemautil.SchemaInfo
	PartitionIDs          map[string]int64
	IndexedPartitionNames []string
	PartitionKeyIsolation bool
	VChannels             []string
	Properties            []*commonpb.KeyValuePair
	CollectionTTL         time.Duration
	ConsistencyLevel      commonpb.ConsistencyLevel
	UpdateTimestamp       uint64
	QueryMode             string
}

type TSOProvider interface {
	AllocTimestamp(ctx context.Context) (uint64, error)
}

// AutoLoader owns the host's readiness RPC, health checks and timeout.
type AutoLoader interface {
	Enabled() bool
	EnsureCollectionReady(ctx context.Context, dbName, collectionName string) error
}

// RetryHooks lets a host release its execution slot for the retry loop and
// reacquire it only around compilation, execution and decoding of each read.
type RetryHooks struct {
	WrapRetryLoop dag.RetryWrapper
	WrapAttempt   dag.RetryWrapper
}

// ObservabilityHooks are optional and synchronous. Hosts key request-local
// timing, cold-read and retry counters by the supplied context.
type ObservabilityHooks struct {
	OnReadiness func(context.Context)
	OnLoad      func(context.Context)
	OnReady     func(context.Context)
	OnRetry     func(context.Context, error)
}

const defaultMaxRetries = 3

type ViewQueryClientConfig struct {
	MetadataProvider MetadataProvider
	TSOProvider      TSOProvider
	LoadInfoClient   LoadInfoClient
	AnalyzerClient   frame.AnalyzerClient
	AutoLoader       AutoLoader
	Observer         ObservabilityHooks

	// The host owns the query hook and supplies live replica settings.
	QueryHook        optimizers.QueryHook
	ReplicaSelection func() ReplicaSelectionConfig
	MaxRetries       int // Per-shard attempts, defaults to 3. Independent of whole-read retries.
}

type viewQueryClient struct {
	legacyOnlyClient
	cfg      ViewQueryClientConfig
	executor *dag.Executor
}

// NewViewQueryClient shares a single shard client and replica watch directory
// with Legacy. Close releases the subscriptions. Injected services stay owned
// by the host.
func NewViewQueryClient(cfg ViewQueryClientConfig, planClient QueryPlanClient, queryClient ViewQueryServiceClient, resolver ShardResolver) ViewQueryClient {
	return &viewQueryClient{
		legacyOnlyClient: legacyOnlyClient{legacy: newLegacyClient(cfg, planClient, queryClient, resolver)},
		cfg:              cfg,
		executor:         dag.NewExecutor(dag.ExecConfig{CostMerger: frame.StorageCostMerger}),
	}
}

func (c *viewQueryClient) HasAvailableReplicas(ctx context.Context, vchannels []string) (bool, error) {
	return c.legacy.HasAvailableReplicas(ctx, vchannels)
}

func (c *viewQueryClient) Statistics(ctx context.Context, req *StatisticsRequest) (int64, error) {
	return c.legacy.Statistics(ctx, req.CollectionID, &viewpb.StatisticsRequest{PartitionIds: req.PartitionIDs}, req.BarrierMVCC)
}

// The public read entry points stay explicit until their DAG compilers land.
func (c *viewQueryClient) Search(context.Context, *SearchRequest) (*frame.SearchResponse, error) {
	return nil, merr.WrapErrServiceUnimplemented(status.Error(codes.Unimplemented, "standalone Search"))
}

func (c *viewQueryClient) Query(context.Context, *QueryRequest) (*frame.QueryResponse, error) {
	return nil, merr.WrapErrServiceUnimplemented(status.Error(codes.Unimplemented, "standalone Query"))
}

func (c *viewQueryClient) ExplainSearch(context.Context, *SearchRequest) (*planparserv2.PlanExplanation, error) {
	return nil, merr.WrapErrServiceUnimplemented(status.Error(codes.Unimplemented, "standalone ExplainSearch"))
}
