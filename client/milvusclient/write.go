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
	"math"
	"time"

	"github.com/cockroachdb/errors"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/client/v3/column"
	"github.com/milvus-io/milvus/client/v3/internal/merr"
)

// withIdempotencyKey derives a child context that carries the idempotency key
// to the server via gRPC metadata (the "idempotency-key" header). Client.Insert
// applies it only for a non-empty option-level key: the option then overrides
// any existing outgoing metadata for this call, while callers that set the
// header directly on ctx remain compatible when no option key is provided.
func withIdempotencyKey(ctx context.Context, key string) context.Context {
	md, ok := metadata.FromOutgoingContext(ctx)
	if !ok {
		md = metadata.New(nil)
	} else {
		md = md.Copy()
	}
	if key == "" {
		md.Delete(idempotencyKeyHeader)
	} else {
		md.Set(idempotencyKeyHeader, key)
	}
	return metadata.NewOutgoingContext(ctx, md)
}

type InsertResult struct {
	InsertCount int64
	IDs         column.Column
}

func (c *Client) Insert(ctx context.Context, option InsertOption, callOptions ...grpc.CallOption) (InsertResult, error) {
	startTime := time.Now()
	collectionName := option.CollectionName()
	db := c.getCurrentDB()
	result := InsertResult{}
	// Scope any non-empty option-level idempotency key onto a per-call child
	// context. With no option key, preserve any existing outgoing metadata so
	// callers that set the header directly remain compatible.
	if keyed, ok := option.(interface{ IdempotencyKey() string }); ok {
		if key := keyed.IdempotencyKey(); key != "" {
			ctx = withIdempotencyKey(ctx, key)
		}
	}
	err := c.retryIfSchemaError(ctx, db, collectionName, func(ctx context.Context) (uint64, error) {
		collection, err := c.getCollectionInDB(ctx, db, option.CollectionName())
		if err != nil {
			return math.MaxUint64, err
		}
		req, err := option.InsertRequest(collection)
		if err != nil {
			if errors.Is(err, errWriteConditionUnsupportedForDML) || errors.Is(err, errMixedRowAndColumnOptions) {
				return collection.UpdateTimestamp, err
			}
			// return schema mismatch err to retry with newer schema
			return collection.UpdateTimestamp, merr.WrapErrCollectionSchemaMisMatch(err)
		}
		req.DbName = db

		return collection.UpdateTimestamp, c.callService(func(milvusService milvuspb.MilvusServiceClient) error {
			resp, err := milvusService.Insert(ctx, req, callOptions...)

			err = merr.CheckRPCCall(resp, err)
			if err != nil {
				return err
			}

			c.collCache.UpdateWriteTs(newCollectionCacheKey(db, collectionName), resp.GetTimestamp())
			result.InsertCount = resp.GetInsertCnt()
			// The Insert RPC succeeded, so the rows are committed server-side.
			// Everything below is local post-processing of the response and must
			// not be reported as a call failure: a caller that sees an error will
			// retry an insert that already succeeded and create duplicate rows.
			// result.InsertCount always reflects the server-acknowledged row
			// count; result.IDs and the auto-ID write-back into row-based
			// receivers are best-effort. The client module has no logger, so a
			// nil or short result.IDs (and unfilled receiver fields) is the
			// observable signal when post-processing fails.
			result.IDs, _ = column.IDColumns(collection.Schema, resp.GetIDs(), 0, -1)

			// write back pks if needed
			// pks values shall be written back to struct if receiver field exists
			_ = option.WriteBackPKs(collection.Schema, result.IDs)
			return nil
		})
	})
	c.recordOperation("Insert", collectionName, startTime, err)
	return result, err
}

type DeleteResult struct {
	DeleteCount int64
}

func (c *Client) Delete(ctx context.Context, option DeleteOption, callOptions ...grpc.CallOption) (DeleteResult, error) {
	startTime := time.Now()
	req, err := option.Request()
	collectionName := req.GetCollectionName()
	db := c.getCurrentDB()
	result := DeleteResult{}
	defer func() {
		c.recordOperation("Delete", collectionName, startTime, err)
	}()
	if err != nil {
		return result, err
	}
	req.DbName = db

	err = c.callService(func(milvusService milvuspb.MilvusServiceClient) error {
		resp, err := milvusService.Delete(ctx, req, callOptions...)
		if err = merr.CheckRPCCall(resp, err); err != nil {
			return err
		}
		c.collCache.UpdateWriteTs(newCollectionCacheKey(db, collectionName), resp.GetTimestamp())
		result.DeleteCount = resp.GetDeleteCnt()
		return nil
	})
	return result, err
}

type UpsertResult struct {
	UpsertCount int64
	IDs         column.Column
	// For conditional upserts, SuccIndex[i] is the zero-based input row index
	// for IDs[i]. Skipped rows are omitted. For ordinary upserts it is nil.
	SuccIndex []uint32
}

func (c *Client) Upsert(ctx context.Context, option UpsertOption, callOptions ...grpc.CallOption) (UpsertResult, error) {
	startTime := time.Now()
	collectionName := option.CollectionName()
	db := c.getCurrentDB()
	result := UpsertResult{}
	err := c.retryIfSchemaError(ctx, db, collectionName, func(ctx context.Context) (uint64, error) {
		collection, err := c.getCollectionInDB(ctx, db, collectionName)
		if err != nil {
			return math.MaxUint64, err
		}
		req, err := option.UpsertRequest(collection)
		if err != nil {
			// Caller-side option mistakes that no schema refresh can fix
			// short-circuit with their original ErrParameterInvalid code.
			if errors.Is(err, errIdempotencyKeyUnsupportedForDML) ||
				errors.Is(err, errStructSubFieldReplaceUnsupported) ||
				errors.Is(err, errMixedRowAndColumnOptions) {
				return collection.UpdateTimestamp, err
			}
			// return schema mismatch err to retry with newer schema
			return collection.UpdateTimestamp, merr.WrapErrCollectionSchemaMisMatch(err)
		}
		req.DbName = db
		return collection.UpdateTimestamp, c.callService(func(milvusService milvuspb.MilvusServiceClient) error {
			resp, err := milvusService.Upsert(ctx, req, callOptions...)
			if err = merr.CheckRPCCall(resp, err); err != nil {
				return err
			}
			c.collCache.UpdateWriteTs(newCollectionCacheKey(db, collectionName), resp.GetTimestamp())
			result.UpsertCount = resp.GetUpsertCnt()
			if req.GetWriteCondition() != nil {
				result.SuccIndex = resp.GetSuccIndex()
			}
			// Same as Insert: the Upsert RPC succeeded, so the mutation is
			// committed server-side. Failing the call over local post-processing
			// of the response would make callers retry committed work.
			result.IDs, _ = column.IDColumns(collection.Schema, resp.GetIDs(), 0, -1)
			return nil
		})
	})
	c.recordOperation("Upsert", collectionName, startTime, err)
	return result, err
}
