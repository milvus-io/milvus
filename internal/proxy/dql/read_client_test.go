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

package dql

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/proxy/internal/querytest"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

// Feed the SDK adapters' requests to the real compiler. Capture plans only
// at the scan boundary so these tests don't depend on compiler internals.
type dqlReadHost struct {
	cache      Cache
	timestamp  uint64
	partitions bool
}

func (h dqlReadHost) ResolveCollection(ctx context.Context, db, name string) (*queryclient.CollectionMetadata, error) {
	id, err := h.cache.GetCollectionID(ctx, db, name)
	if err != nil {
		return nil, err
	}
	info, err := h.cache.GetCollectionInfo(ctx, db, name, id)
	if err != nil {
		return nil, err
	}
	m := &queryclient.CollectionMetadata{CollectionID: id, DBName: db, CollectionName: name, Schema: info.Schema, VChannels: info.VChannels, CollectionTTL: time.Duration(info.CollectionTTL), Properties: info.Properties, ConsistencyLevel: info.ConsistencyLevel, UpdateTimestamp: info.UpdateTimestamp, PartitionKeyIsolation: info.PartitionKeyIsolation, QueryMode: info.QueryMode}
	if info.Schema.IsPartitionKeyCollection() {
		m.IndexedPartitionNames, err = h.cache.GetPartitionsIndex(ctx, db, name)
		if err != nil {
			return nil, err
		}
	}
	if h.partitions || info.Schema.IsPartitionKeyCollection() {
		m.PartitionIDs, err = h.cache.GetPartitions(ctx, db, name)
	}
	return m, err
}
func (h dqlReadHost) InvalidateCollection(context.Context, string, string) {}
func (h dqlReadHost) AllocTimestamp(context.Context) (uint64, error) {
	if h.timestamp != 0 {
		return h.timestamp, nil
	}
	return tsoutil.ComposeTSByTime(time.Now()), nil
}

func (h dqlReadHost) config() queryclient.ViewQueryClientConfig {
	return queryclient.ViewQueryClientConfig{MetadataProvider: h, TSOProvider: h}
}

func compileQuery(ctx context.Context, t *testing.T, task *QueryTask) error {
	t.Helper()
	if err := task.PreExecute(ctx); err != nil {
		return err
	}
	h := dqlReadHost{cache: task.GetMetaCache(), timestamp: task.GetBase().GetTimestamp(), partitions: len(task.request.PartitionNames) > 0}
	task.input.Time.BeginTs = h.timestamp
	var compiled *internalpb.RetrieveRequest
	shards := &querytest.Shards{Plan: func(_ context.Context, r *viewpb.GetQueryPlanRequest, _ *viewpb.QueryPlan) error {
		compiled = proto.CloneOf(r.GetLegacyRetrieveRequest())
		return merr.ErrServiceUnimplemented
	}}
	task.viewQueryClient = shards.Client(t, h.config())
	err := task.Execute(ctx)
	shards.Plan = nil
	if compiled != nil && errors.Is(err, merr.ErrServiceUnimplemented) {
		task.RetrieveRequest = compiled
		return nil
	}
	return err
}

func compileSearch(ctx context.Context, t *testing.T, task *SearchTask) error {
	t.Helper()
	return runSearchTest(ctx, t, task, nil, nil)
}

func runSearchTest(ctx context.Context, t *testing.T, task *SearchTask, rows []*internalpb.SearchResults, fields []*schemapb.FieldData) error {
	t.Helper()
	if err := task.PreExecute(ctx); err != nil {
		return err
	}
	h := dqlReadHost{cache: task.GetMetaCache(), timestamp: task.GetBase().GetTimestamp(), partitions: len(task.request.PartitionNames) > 0}
	var compiled *internalpb.SearchRequest
	shards := &querytest.Shards{}
	results := make(map[string]*internalpb.SearchResults, len(rows))
	for i, row := range rows {
		channel := strconv.Itoa(i)
		shards.Channels = append(shards.Channels, channel)
		results[channel] = row
	}
	shards.Plan = func(_ context.Context, req *viewpb.GetQueryPlanRequest, _ *viewpb.QueryPlan) error {
		if len(rows) == 0 || req.GetShardId().GetVchannel() == shards.Channels[0] {
			compiled = proto.CloneOf(req.GetLegacySearchRequest())
		}
		if rows == nil {
			return merr.ErrServiceUnimplemented
		}
		return nil
	}
	if rows != nil {
		querytest.UseBatch(t)
		shards.Search = func(_ context.Context, r *viewpb.SearchOnViewRequest) (*internalpb.SearchResults, error) {
			return proto.CloneOf(results[r.GetShardId().GetVchannel()]), nil
		}
	}
	c := shards.Client(t, h.config())
	task.viewQueryClient = c
	if fields != nil {
		fetch := mockey.Mock(mockey.GetMethod(c, "Query")).To(func(_ context.Context, r *queryclient.QueryRequest) (*frame.QueryResponse, error) {
			if r.Time.Retained == nil || !r.Wire.Raw {
				return nil, merr.ErrServiceInternal
			}
			return &frame.QueryResponse{Result: &milvuspb.QueryResults{FieldsData: fields}}, nil
		}).Build()
		defer fetch.UnPatch()
	}
	err := task.Execute(ctx)
	if compiled != nil {
		task.SearchRequest = compiled
		if rows == nil && errors.Is(err, merr.ErrServiceUnimplemented) {
			return nil
		}
	}
	return err
}

func setReadOption(t *testing.T, item *paramtable.ParamItem, on bool) {
	t.Helper()
	old := item.GetValue()
	require.NoError(t, paramtable.Get().Save(item.Key, strconv.FormatBool(on)))
	t.Cleanup(func() { require.NoError(t, paramtable.Get().Save(item.Key, old)) })
}
