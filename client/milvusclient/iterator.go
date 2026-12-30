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
	"io"
	"slices"
	"strconv"
	"strings"

	"github.com/cockroachdb/errors"
	"google.golang.org/grpc"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/internal/merr"
)

const (
	// IteratorKey is the const search param key in indicating enabling iterator.
	IteratorKey                = "iterator"
	IteratorSessionTsKey       = "iterator_session_ts"
	IteratorSearchV2Key        = "search_iter_v2"
	IteratorSearchBatchSizeKey = "search_iter_batch_size"
	IteratorSearchLastBoundKey = "search_iter_last_bound"
	IteratorSearchIDKey        = "search_iter_id"
	IteratorSearchCursorKey    = "search_iter_cursor"
	CollectionIDKey            = `collection_id`

	// Unlimited
	Unlimited int64 = -1
)

var ErrServerVersionIncompatible = errors.New("server version incompatible")

// SearchIterator is the interface for search iterator.
type SearchIterator interface {
	// Next returns next batch of iterator
	// when iterator reaches the end, return `io.EOF`.
	Next(ctx context.Context) (ResultSet, error)
}

type searchIteratorV2 struct {
	client *Client
	option *searchOption
	schema *entity.Schema
	limit  int64
	db     string

	// callOptions are applied to every Search RPC issued by the iterator,
	// including the V2 compatibility probe and each page request. They are
	// cloned at construction so later caller-side mutations cannot change the
	// options of the following pages.
	callOptions []grpc.CallOption

	// sessionTs is the snapshot timestamp returned by the server on the
	// first page. It is pinned as the guarantee_timestamp for all subsequent
	// pages so every batch reads from the same data snapshot.
	sessionTs uint64
}

func (it *searchIteratorV2) Next(ctx context.Context) (ResultSet, error) {
	// limit reached, return EOF
	if it.limit == 0 {
		return ResultSet{}, io.EOF
	}

	rs, err := it.next(ctx)
	if err != nil {
		return rs, err
	}

	if it.limit == Unlimited {
		return rs, err
	}

	if int64(rs.Len()) > it.limit {
		rs = rs.Slice(0, int(it.limit))
	}
	it.limit -= int64(rs.Len())
	return rs, nil
}

func (it *searchIteratorV2) next(ctx context.Context) (ResultSet, error) {
	opt := it.option
	req, err := opt.Request()
	if err != nil {
		return ResultSet{}, err
	}
	// pin the request to the database captured at iterator creation, matching
	// the direct Search path, so a concurrent UseDatabase cannot route the
	// pages to another database
	req.DbName = it.db

	// pin the server-provided session timestamp once the first page has
	// established the snapshot, so every subsequent page reads the same MVCC
	// snapshot (matching pymilvus / Java / C++ iterator internals)
	if it.sessionTs > 0 {
		req.GuaranteeTimestamp = it.sessionTs
	}

	var rs ResultSet

	err = it.client.callService(func(milvusService milvuspb.MilvusServiceClient) error {
		resp, err := milvusService.Search(ctx, req, it.callOptions...)
		err = merr.CheckRPCCall(resp, err)
		if err != nil {
			return err
		}

		if sessionTs := resp.GetSessionTs(); sessionTs > 0 {
			it.sessionTs = sessionTs
		}

		iteratorInfo := resp.GetResults().GetSearchIteratorV2Results()
		opt.annRequest.WithSearchParam(IteratorSearchIDKey, iteratorInfo.GetToken())
		opt.annRequest.WithSearchParam(IteratorSearchLastBoundKey, fmt.Sprintf("%v", iteratorInfo.GetLastBound()))
		if cursor := iteratorInfo.GetCursor(); cursor != "" {
			opt.annRequest.WithSearchParam(IteratorSearchCursorKey, cursor)
		} else {
			delete(opt.annRequest.searchParam, IteratorSearchCursorKey)
		}

		resultSets, err := it.client.handleSearchResult(it.schema, req.GetOutputFields(), int(resp.GetResults().GetNumQueries()), resp)
		if err != nil {
			return err
		}
		if len(resultSets) == 0 {
			return merr.WrapErrServiceInternal("search iterator response has no result set")
		}
		rs = resultSets[0]
		if rs.Err != nil {
			return rs.Err
		}

		if rs.IDs == nil || rs.IDs.Len() == 0 {
			return io.EOF
		}

		return nil
	})
	return rs, err
}

func (it *searchIteratorV2) setupCollectionID(ctx context.Context) error {
	opt := it.option

	return it.client.callService(func(milvusService milvuspb.MilvusServiceClient) error {
		resp, err := milvusService.DescribeCollection(ctx, &milvuspb.DescribeCollectionRequest{
			CollectionName: opt.collectionName,
			DbName:         it.db,
		})
		if err := merr.CheckRPCCall(resp, err); err != nil {
			return err
		}

		opt.WithSearchParam(CollectionIDKey, fmt.Sprintf("%d", resp.GetCollectionID()))
		schema := &entity.Schema{}
		it.schema = schema.ReadProto(resp.GetSchema())
		return nil
	})
}

// probeCompatiblity checks if the server support SearchIteratorV2.
// It checks if the search result contains search iterator v2 results info and token.
func (it *searchIteratorV2) probeCompatiblity(ctx context.Context) error {
	opt := it.option.cloneForIterator(1)
	req, err := opt.Request()
	if err != nil {
		return err
	}
	req.DbName = it.db
	return it.client.callService(func(milvusService milvuspb.MilvusServiceClient) error {
		resp, err := milvusService.Search(ctx, req, it.callOptions...)
		err = merr.CheckRPCCall(resp, err)
		if err != nil {
			return err
		}

		// pin the probe's session timestamp so even the first real page reads
		// the same MVCC snapshot the server selected for the probe
		if sessionTs := resp.GetSessionTs(); sessionTs > 0 {
			it.sessionTs = sessionTs
		}

		if resp.GetResults().GetSearchIteratorV2Results() == nil || resp.GetResults().GetSearchIteratorV2Results().GetToken() == "" {
			return ErrServerVersionIncompatible
		}
		return nil
	})
}

// newSearchIteratorV2 creates a new search iterator V2.
//
// It sets up the collection ID and checks if the server supports search iterator V2.
// If the server does not support search iterator V2, it returns an error.
func newSearchIteratorV2(ctx context.Context, client *Client, option SearchIteratorOption, callOptions ...grpc.CallOption) (*searchIteratorV2, error) {
	search := option.SearchOption()
	iter := &searchIteratorV2{
		client:      client,
		option:      search.cloneForIterator(search.annRequest.topK),
		limit:       option.Limit(),
		db:          client.getCurrentDB(),
		callOptions: slices.Clone(callOptions),
	}
	if err := iter.setupCollectionID(ctx); err != nil {
		return nil, err
	}

	if err := iter.probeCompatiblity(ctx); err != nil {
		return nil, err
	}

	return iter, nil
}

type searchIteratorV1 struct {
	client *Client
}

func (s *searchIteratorV1) Next(_ context.Context) (ResultSet, error) {
	return ResultSet{}, errors.New("not implemented")
}

func newSearchIteratorV1(_ *Client) (*searchIteratorV1, error) {
	// search iterator v1 is not supported
	return nil, ErrServerVersionIncompatible
}

// SearchIterator creates a search iterator from a collection.
//
// The supplied call options are applied to every Search request the iterator
// issues, including the compatibility probe performed at creation time. Options
// that collect per-call state are shared by those requests: the metadata
// targets of grpc.Header and grpc.Trailer are overwritten on every request and
// only keep the values of the last one, and grpc.OnFinish is invoked once for
// the probe plus once per fetched page.
//
// If the server supports search iterator V2, it creates a search iterator V2.
//
// Note: the iterator pins the server-returned session timestamp
// (SearchResults.session_ts) as the guarantee_timestamp for all subsequent
// pages, so every batch reads from the same data snapshot - this matches the
// pymilvus/java/cpp/rust SDKs. When the server does not return a session
// timestamp, requests are sent without an explicit guarantee_timestamp.
func (c *Client) SearchIterator(ctx context.Context, option SearchIteratorOption, callOptions ...grpc.CallOption) (SearchIterator, error) {
	if err := option.ValidateParams(); err != nil {
		return nil, err
	}

	iter, err := newSearchIteratorV2(ctx, c, option, callOptions...)
	if err == nil {
		return iter, nil
	}

	if !errors.Is(err, ErrServerVersionIncompatible) {
		return nil, err
	}

	return newSearchIteratorV1(c)
}

// QueryIterator is the interface for query iterator.
type QueryIterator interface {
	// Next returns next batch of iterator
	// when iterator reaches the end, return `io.EOF`.
	Next(ctx context.Context) (ResultSet, error)
}

type queryIterator struct {
	client *Client
	option QueryIteratorOption
	schema *entity.Schema
	db     string

	// callOptions are applied to every Query RPC issued by the iterator,
	// including the initial batch fetched at construction. They are cloned at
	// construction so later caller-side mutations cannot change the options of
	// the following pages.
	callOptions []grpc.CallOption

	// pagination state
	expr         string   // base expression from option
	outputFields []string // override output fields(force include pk field)
	pkField      *entity.Field
	lastPK       any
	batchSize    int
	limit        int64

	// cached results
	cached ResultSet

	// sessionTs is the snapshot timestamp returned by the server on the
	// first page. It is pinned as the guarantee_timestamp for all subsequent
	// pages so every batch reads from the same data snapshot.
	sessionTs uint64
}

// composeIteratorExpr builds the filter expression for pagination.
// It combines the user's original expression with a PK range filter.
func (it *queryIterator) composeIteratorExpr() string {
	if it.lastPK == nil {
		return it.expr
	}

	expr := strings.TrimSpace(it.expr)
	pkName := it.pkField.Name

	switch it.pkField.DataType {
	case entity.FieldTypeInt64:
		pkFilter := fmt.Sprintf("%s > %d", pkName, it.lastPK)
		if len(expr) == 0 {
			return pkFilter
		}
		return fmt.Sprintf("(%s) and %s", expr, pkFilter)
	case entity.FieldTypeVarChar:
		// Quote the primary key as a Go string literal. The server unquotes a
		// string literal with strconv.Unquote (see planparserv2.convertEscapeSingle),
		// so strconv.Quote round-trips any value, including one that contains a
		// double quote, a backslash or a newline. Interpolating the raw value
		// instead produced an invalid filter such as `ID > "a"b"`.
		pkFilter := fmt.Sprintf("%s > %s", pkName, strconv.Quote(fmt.Sprintf("%v", it.lastPK)))
		if len(expr) == 0 {
			return pkFilter
		}
		return fmt.Sprintf(`(%s) and %s`, expr, pkFilter)
	default:
		return it.expr
	}
}

// fetchNextBatch fetches the next batch of data from the server.
func (it *queryIterator) fetchNextBatch(ctx context.Context) (ResultSet, error) {
	req, err := it.option.Request()
	if err != nil {
		return ResultSet{}, err
	}
	// pin the request to the database captured at iterator creation, matching
	// the direct Query path, so a concurrent UseDatabase cannot route the
	// pages to another database
	req.DbName = it.db

	// pin the server-provided session timestamp once the first page has
	// established the snapshot, so every subsequent page reads it
	if it.sessionTs > 0 {
		req.GuaranteeTimestamp = it.sessionTs
	}

	// override expression and limit for pagination
	req.Expr = it.composeIteratorExpr()
	req.OutputFields = it.outputFields
	req.QueryParams = append(req.QueryParams,
		&commonpb.KeyValuePair{Key: spLimit, Value: strconv.Itoa(it.batchSize)},
	)

	var resultSet ResultSet
	err = it.client.callService(func(milvusService milvuspb.MilvusServiceClient) error {
		resp, err := milvusService.Query(ctx, req, it.callOptions...)
		err = merr.CheckRPCCall(resp, err)
		if err != nil {
			return err
		}

		if sessionTs := resp.GetSessionTs(); sessionTs > 0 {
			it.sessionTs = sessionTs
		}

		resultSet, err = it.client.parseQueryResult(it.schema, resp.GetOutputFields(), resp)
		return err
	})

	return resultSet, err
}

// cacheNextBatch returns the next batch and updates the cache.
func (it *queryIterator) cacheNextBatch(rs ResultSet) (ResultSet, error) {
	var result ResultSet
	if rs.ResultCount > it.batchSize {
		result = rs.Slice(0, it.batchSize)
		it.cached = rs.Slice(it.batchSize, rs.ResultCount)
	} else {
		result = rs
		it.cached = ResultSet{}
	}

	if result.ResultCount == 0 {
		return ResultSet{}, io.EOF
	}

	// extract and update the last PK for pagination
	pkColumn := result.GetColumn(it.pkField.Name)
	if pkColumn == nil {
		// try to find PK in Fields
		for _, col := range result.Fields {
			if col.Name() == it.pkField.Name {
				pkColumn = col
				break
			}
		}
	}

	if pkColumn != nil && pkColumn.Len() > 0 {
		pk, err := pkColumn.Get(pkColumn.Len() - 1)
		if err != nil {
			return ResultSet{}, errors.Wrapf(err, "failed to get last pk value")
		}
		it.lastPK = pk
	}

	return result, nil
}

// Next returns the next batch of results.
func (it *queryIterator) Next(ctx context.Context) (ResultSet, error) {
	// limit reached, return EOF
	if it.limit == 0 {
		return ResultSet{}, io.EOF
	}

	// if cache is empty, fetch new data
	if it.cached.ResultCount == 0 {
		rs, err := it.fetchNextBatch(ctx)
		if err != nil {
			return ResultSet{}, err
		}
		it.cached = rs
	}

	// if still no data, return EOF
	if it.cached.ResultCount == 0 {
		return ResultSet{}, io.EOF
	}

	result, err := it.cacheNextBatch(it.cached)
	if err != nil {
		return ResultSet{}, err
	}

	// handle overall limit
	if it.limit != Unlimited {
		if int64(result.ResultCount) > it.limit {
			result = result.Slice(0, int(it.limit))
		}
		it.limit -= int64(result.ResultCount)
	}

	return result, nil
}

// newQueryIterator creates a new query iterator.
func newQueryIterator(ctx context.Context, client *Client, option QueryIteratorOption, callOptions ...grpc.CallOption) (*queryIterator, error) {
	req, err := option.Request()
	if err != nil {
		return nil, err
	}
	db := client.getCurrentDB()

	collection, err := client.getCollectionInDB(ctx, db, req.GetCollectionName())
	if err != nil {
		return nil, err
	}

	pkField := collection.Schema.PKField()
	if pkField == nil {
		return nil, errors.New("primary key field not found in schema")
	}

	// ensure PK field is included in output fields for pagination
	outputFields := req.GetOutputFields()
	hasPK := false
	for _, f := range outputFields {
		if f == pkField.Name {
			hasPK = true
			break
		}
	}
	if !hasPK && len(outputFields) > 0 {
		// The caller may have passed a subslice of a longer field list.
		outputFields = append(slices.Clip(outputFields), pkField.Name)
	}

	iter := &queryIterator{
		client:       client,
		option:       option,
		schema:       collection.Schema,
		db:           db,
		callOptions:  slices.Clone(callOptions),
		expr:         req.GetExpr(),
		outputFields: outputFields,
		pkField:      pkField,
		batchSize:    option.BatchSize(),
		limit:        option.Limit(),
	}

	// init: fetch the first batch to validate parameters
	rs, err := iter.fetchNextBatch(ctx)
	if err != nil {
		return nil, err
	}
	iter.cached = rs

	return iter, nil
}

// QueryIterator creates a query iterator from a collection.
//
// The supplied call options are applied to every Query request the iterator
// issues, including the first batch fetched at creation time. The metadata
// targets of grpc.Header and grpc.Trailer are overwritten on every request and
// only keep the values of the last one, and grpc.OnFinish is invoked once per
// fetched batch.
//
// Note: the iterator pins the server-returned session timestamp
// (QueryResults.session_ts) as the guarantee_timestamp for all subsequent
// pages, so every batch reads from the same data snapshot - this matches the
// pymilvus/java/cpp/rust SDKs. When the server does not return a session
// timestamp, requests are sent without an explicit guarantee_timestamp.
func (c *Client) QueryIterator(ctx context.Context, option QueryIteratorOption, callOptions ...grpc.CallOption) (QueryIterator, error) {
	if err := option.ValidateParams(); err != nil {
		return nil, err
	}

	return newQueryIterator(ctx, c, option, callOptions...)
}
