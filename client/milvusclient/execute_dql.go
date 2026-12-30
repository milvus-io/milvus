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
	"fmt"
	"sync"
	"time"

	"google.golang.org/grpc"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/internal/merr"
)

// dqlSchemaFetchConcurrency caps how many schema fetches run concurrently before
// the ExecuteDQL RPC, so a batch spanning many (database, collection) targets
// does not fan out unbounded DescribeCollection calls.
const dqlSchemaFetchConcurrency = 4

// DQLRequest is a single typed, read-only DQL operation in an ExecuteDQL
// batch. The server v1 protocol accepts one SearchRequest per item, so
// *searchOption (SearchOption) is the only supported implementation today.
type DQLRequest interface {
	SearchOption
	// DatabaseName returns a per-request database override. An empty value
	// resolves to the client's current database.
	DatabaseName() string
}

// DQLResult is the per-item outcome of an ExecuteDQL batch. It mirrors the
// server-side per-item status: a failed item sets Err and leaves Result nil
// without failing the whole batch.
type DQLResult struct {
	Result []ResultSet
	Err    error
}

// ExecuteDQLOption configures the batch-level controls of an ExecuteDQL call.
type ExecuteDQLOption interface {
	applyExecuteDQL(*executeDQLOption)
}

type executeDQLOption struct {
	maxConcurrency uint32
	timeoutMs      int64
	timeoutSet     bool
	callOptions    []grpc.CallOption
}

func (opt *executeDQLOption) applyExecuteDQL(target *executeDQLOption) {
	if opt.maxConcurrency != 0 {
		target.maxConcurrency = opt.maxConcurrency
	}
	if opt.timeoutSet {
		target.timeoutMs = opt.timeoutMs
		target.timeoutSet = true
	}
	target.callOptions = append(target.callOptions, opt.callOptions...)
}

// WithExecuteDQLMaxConcurrency limits how many sub-requests the server may
// execute concurrently. 0 uses the server default.
func WithExecuteDQLMaxConcurrency(maxConcurrency uint32) ExecuteDQLOption {
	return &executeDQLOption{maxConcurrency: maxConcurrency}
}

// WithExecuteDQLTimeout sets the server-side execution budget shared by all
// items. A non-positive duration maps to a 0 timeout_ms; omitting the option
// leaves the field unset so the server default applies. A negative duration is
// rejected by ExecuteDQL. The budget is not a client-side deadline, so
// completed items and per-item timeout statuses are still delivered when it
// expires.
func WithExecuteDQLTimeout(timeout time.Duration) ExecuteDQLOption {
	ms := timeout.Milliseconds()
	if timeout > 0 && ms == 0 {
		ms = 1
	}
	if timeout < 0 && ms == 0 {
		ms = -1
	}
	return &executeDQLOption{timeoutMs: ms, timeoutSet: true}
}

// WithExecuteDQLCallOptions attaches gRPC call options to the ExecuteDQL RPC.
func WithExecuteDQLCallOptions(callOptions ...grpc.CallOption) ExecuteDQLOption {
	return &executeDQLOption{callOptions: callOptions}
}

// ExecuteDQL executes an ordered batch of independent read-only DQL requests
// in a single RPC. Each item may target a different collection and database.
// The returned slice has the same length and order as requests: a failed item
// carries its own error while the batch itself succeeds. The batch is never
// resent after the server returns a response.
func (c *Client) ExecuteDQL(ctx context.Context, requests []DQLRequest, opts ...ExecuteDQLOption) (result []DQLResult, err error) {
	startTime := time.Now()
	collectionLabel := ""
	defer func() {
		c.recordOperation("ExecuteDQL", collectionLabel, startTime, executeDQLTelemetryErr(err, result))
	}()

	if len(requests) == 0 {
		return nil, merr.WrapErrParameterInvalidMsg("ExecuteDQL requires at least one DQLRequest")
	}

	batchOpt := &executeDQLOption{}
	for _, opt := range opts {
		if opt != nil {
			opt.applyExecuteDQL(batchOpt)
		}
	}
	if batchOpt.timeoutSet && batchOpt.timeoutMs < 0 {
		return nil, merr.WrapErrParameterInvalidMsg("ExecuteDQL timeout must be non-negative")
	}

	// Build every item before any schema fetch so option mistakes fail fast
	// without RPCs, and collect the distinct (database, collection) targets
	// whose schemas are needed to parse results.
	items := make([]*builtDQLSearch, 0, len(requests))
	targets := make(map[collectionCacheKey]struct{})
	clientDB := c.getCurrentDB()
	for i, request := range requests {
		searchReq, buildErr := request.Request()
		if buildErr != nil {
			return nil, merr.WrapErrParameterInvalidErr(buildErr, fmt.Sprintf("ExecuteDQL item %d", i))
		}
		db := request.DatabaseName()
		if db == "" {
			db = clientDB
		}
		searchReq.DbName = db
		key := newCollectionCacheKey(db, searchReq.GetCollectionName())
		searchReq.GuaranteeTimestamp = c.guaranteeTimestamp(
			key, searchReq.GetConsistencyLevel(), searchReq.GetUseDefaultConsistency())
		items = append(items, &builtDQLSearch{
			search: searchReq,
			db:     db,
		})
		targets[key] = struct{}{}
	}

	// A batch spanning multiple collections uses a "batch" placeholder so the
	// telemetry bucket does not become a per-combination key; single-collection
	// batches keep the per-collection label for filtering.
	collectionNames := make(map[string]struct{}, len(items))
	for _, item := range items {
		collectionNames[item.search.GetCollectionName()] = struct{}{}
	}
	switch len(collectionNames) {
	case 1:
		for name := range collectionNames {
			collectionLabel = name
		}
	default:
		collectionLabel = "batch"
	}

	schemas := make(map[collectionCacheKey]*entity.Collection, len(targets))
	schemaErrs := make(map[collectionCacheKey]error)
	sem := make(chan struct{}, dqlSchemaFetchConcurrency)
	var fetchWG sync.WaitGroup
	var fetchMu sync.Mutex
	for key := range targets {
		fetchWG.Add(1)
		go func(key collectionCacheKey) {
			defer fetchWG.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			collection, getErr := c.getCollectionInDB(ctx, key.db, key.collection)
			fetchMu.Lock()
			defer fetchMu.Unlock()
			if getErr != nil {
				schemaErrs[key] = getErr
				return
			}
			schemas[key] = collection
		}(key)
	}
	fetchWG.Wait()

	request := &milvuspb.ExecuteDQLRequest{
		Requests:       make([]*milvuspb.DQLRequest, 0, len(items)),
		MaxConcurrency: batchOpt.maxConcurrency,
	}
	if batchOpt.timeoutSet {
		request.TimeoutMs = &batchOpt.timeoutMs
	}
	for _, item := range items {
		request.Requests = append(request.Requests, &milvuspb.DQLRequest{
			Request: &milvuspb.DQLRequest_Search{Search: item.search},
		})
	}

	err = c.callService(func(milvusService milvuspb.MilvusServiceClient) error {
		resp, rpcErr := milvusService.ExecuteDQL(ctx, request, batchOpt.callOptions...)
		rpcErr = merr.CheckRPCCall(resp, rpcErr)
		if rpcErr != nil {
			return rpcErr
		}
		result, rpcErr = c.unpackExecuteDQLResponse(resp, items, schemas, schemaErrs)
		return rpcErr
	})
	return result, err
}

type builtDQLSearch struct {
	search *milvuspb.SearchRequest
	db     string
}

func (c *Client) unpackExecuteDQLResponse(
	resp *milvuspb.ExecuteDQLResponse,
	items []*builtDQLSearch,
	schemas map[collectionCacheKey]*entity.Collection,
	schemaErrs map[collectionCacheKey]error,
) ([]DQLResult, error) {
	results := resp.GetResults()
	if len(results) != len(items) {
		return nil, merr.WrapErrServiceInternalMsg(
			"ExecuteDQL response result count mismatch: expected %d, got %d", len(items), len(results))
	}
	out := make([]DQLResult, 0, len(items))
	for i, item := range items {
		dqlResult := results[i]
		if !merr.Ok(dqlResult.GetStatus()) {
			out = append(out, DQLResult{Err: merr.Error(dqlResult.GetStatus())})
			continue
		}
		search := dqlResult.GetSearch()
		if search == nil {
			out = append(out, DQLResult{
				Err: merr.WrapErrServiceInternalMsg("ExecuteDQL item succeeded without a search result payload"),
			})
			continue
		}
		key := newCollectionCacheKey(item.db, item.search.GetCollectionName())
		schema := schemas[key]
		if schema == nil {
			if schemaErr := schemaErrs[key]; schemaErr != nil {
				out = append(out, DQLResult{Err: schemaErr})
				continue
			}
			out = append(out, DQLResult{
				Err: merr.WrapErrServiceInternalMsg("ExecuteDQL item %d has no schema to parse its result", i),
			})
			continue
		}
		parsed, parseErr := c.handleSearchResult(
			schema.Schema, item.search.GetOutputFields(), int(search.GetResults().GetNumQueries()), search)
		if parseErr != nil {
			out = append(out, DQLResult{Err: parseErr})
			continue
		}
		out = append(out, DQLResult{Result: parsed})
	}
	return out, nil
}

// executeDQLTelemetryErr folds per-item failures into a single error so client
// telemetry records a batch as failed when any item failed, even though the
// batch call itself succeeds.
func executeDQLTelemetryErr(batchErr error, results []DQLResult) error {
	if batchErr != nil {
		return batchErr
	}
	failed := 0
	for _, item := range results {
		if item.Err != nil {
			failed++
		}
	}
	if failed == 0 {
		return nil
	}
	return merr.WrapErrServiceInternalMsg("%d of %d ExecuteDQL items failed", failed, len(results))
}
