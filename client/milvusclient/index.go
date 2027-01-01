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
	"time"

	"google.golang.org/grpc"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/index"
	"github.com/milvus-io/milvus/client/v3/internal/merr"
)

const indexNameExtraKey = "index_name"

// CreateIndexTask tracks an asynchronous [Client.CreateIndex] operation.
// Call [CreateIndexTask.Await] to block until the index finishes building.
type CreateIndexTask struct {
	client         *Client
	collectionName string
	fieldName      string
	indexName      string
	interval       time.Duration
}

// IndexName returns the target index name provided by the caller or resolved by
// the server, or "" if unavailable.
func (t *CreateIndexTask) IndexName() string {
	return t.indexName
}

// Await waits until the created index finishes building, fails, or ctx is
// canceled. Against older servers that do not return a resolved index name for
// unnamed requests, it waits on indexes matching the target field.
func (t *CreateIndexTask) Await(ctx context.Context) error {
	timer := time.NewTimer(t.interval)
	defer timer.Stop()
	for {
		select {
		case <-timer.C:
			finished := false
			err := t.client.callService(func(milvusService milvuspb.MilvusServiceClient) error {
				// Index names are unique across a collection; omit FieldName when
				// t.indexName is known so Proxy does not reject a dynamic index whose
				// json_path targets a different key than the requested fieldName.
				fieldName := t.fieldName
				if t.indexName != "" {
					fieldName = ""
				}
				resp, err := milvusService.DescribeIndex(ctx, &milvuspb.DescribeIndexRequest{
					CollectionName: t.collectionName,
					FieldName:      fieldName,
					IndexName:      t.indexName,
				})
				err = merr.CheckRPCCall(resp, err)
				if err != nil {
					return err
				}

				// When t.indexName is populated (explicitly by the caller or from
				// CreateIndex Status.ExtraInfo["index_name"]), wait strictly for
				// that exact index.
				//
				// IMPORTANT: Do NOT add server default index naming rules or
				// build-parameter matching heuristics in the SDK; default naming
				// is owned solely by the server. For older servers that omit
				// Status.ExtraInfo["index_name"] on an unnamed CreateIndex, fall
				// back to the existing behavior of waiting for all matching
				// indexes on t.fieldName.
				matched := 0
				allFinished := true
				for _, info := range resp.GetIndexDescriptions() {
					if (t.indexName == "" && t.fieldName != "" && info.GetFieldName() == t.fieldName) ||
						(t.indexName != "" && t.indexName == info.GetIndexName()) {
						matched++
						switch info.GetState() {
						case commonpb.IndexState_Failed:
							if name := info.GetIndexName(); name != "" {
								return fmt.Errorf("create index %s failed, reason: %s", name, info.GetIndexStateFailReason())
							}
							return fmt.Errorf("create index failed, reason: %s", info.GetIndexStateFailReason())
						case commonpb.IndexState_Finished:
						default:
							allFinished = false
						}
					}
				}
				finished = matched > 0 && allFinished
				return nil
			})
			if err != nil {
				return err
			}
			if finished {
				return nil
			}
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(t.interval)
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// CreateIndex starts building an index on a collection field configured via
// [NewCreateIndexOption]. Call Await on the returned [CreateIndexTask] to wait
// for index creation to complete.
func (c *Client) CreateIndex(ctx context.Context, option CreateIndexOption, callOptions ...grpc.CallOption) (*CreateIndexTask, error) {
	req := option.Request()
	var task *CreateIndexTask

	err := c.callService(func(milvusService milvuspb.MilvusServiceClient) error {
		resp, err := milvusService.CreateIndex(ctx, req, callOptions...)
		if err = merr.CheckRPCCall(resp, err); err != nil {
			return err
		}

		// Use the server-resolved index_name returned in Status.ExtraInfo when
		// the caller omitted index_name. Do NOT derive or hardcode server
		// default index naming rules in the SDK; if an older server does not
		// populate ExtraInfo["index_name"], leave indexName empty so Await
		// falls back to waiting for all matching indexes on fieldName.
		indexName := req.GetIndexName()
		if indexName == "" {
			indexName = resp.GetExtraInfo()[indexNameExtraKey]
		}
		task = &CreateIndexTask{
			client:         c,
			collectionName: req.GetCollectionName(),
			fieldName:      req.GetFieldName(),
			indexName:      indexName,
			interval:       time.Millisecond * 100,
		}

		return nil
	})

	return task, err
}

// ListIndexes returns the names of indexes defined on a collection, optionally
// filtered by field name via [NewListIndexOption].
func (c *Client) ListIndexes(ctx context.Context, opt ListIndexOption, callOptions ...grpc.CallOption) ([]string, error) {
	req := opt.Request()

	var indexes []string

	err := c.callService(func(milvusService milvuspb.MilvusServiceClient) error {
		resp, err := milvusService.DescribeIndex(ctx, req, callOptions...)
		if err = merr.CheckRPCCall(resp, err); err != nil {
			return err
		}
		for _, idxDef := range resp.GetIndexDescriptions() {
			if opt.Matches(idxDef) {
				indexes = append(indexes, idxDef.GetIndexName())
			}
		}
		return nil
	})
	return indexes, err
}

// IndexDescription describes an index's parameters, build state, and row progress.
type IndexDescription struct {
	index.Index
	State            index.IndexState
	PendingIndexRows int64
	TotalRows        int64
	IndexedRows      int64
}

// DescribeIndex returns metadata and build progress for the index specified by
// [NewDescribeIndexOption].
func (c *Client) DescribeIndex(ctx context.Context, opt DescribeIndexOption, callOptions ...grpc.CallOption) (IndexDescription, error) {
	req := opt.Request()
	var idx IndexDescription

	err := c.callService(func(milvusService milvuspb.MilvusServiceClient) error {
		resp, err := milvusService.DescribeIndex(ctx, req, callOptions...)
		if err = merr.CheckRPCCall(resp, err); err != nil {
			return err
		}

		if len(resp.GetIndexDescriptions()) == 0 {
			return merr.WrapErrIndexNotFound(req.GetIndexName())
		}
		for _, idxDef := range resp.GetIndexDescriptions() {
			if idxDef.GetIndexName() == req.GetIndexName() {
				idx = IndexDescription{
					Index:            index.NewGenericIndex(idxDef.GetIndexName(), entity.KvPairsMap(idxDef.GetParams())),
					State:            index.IndexState(idxDef.GetState()),
					PendingIndexRows: idxDef.GetPendingIndexRows(),
					IndexedRows:      idxDef.GetIndexedRows(),
					TotalRows:        idxDef.GetTotalRows(),
				}
			}
		}
		return nil
	})

	return idx, err
}

// DropIndex deletes an index from a collection using [NewDropIndexOption].
func (c *Client) DropIndex(ctx context.Context, opt DropIndexOption, callOptions ...grpc.CallOption) error {
	req := opt.Request()

	return c.callService(func(milvusService milvuspb.MilvusServiceClient) error {
		resp, err := milvusService.DropIndex(ctx, req, callOptions...)
		return merr.CheckRPCCall(resp, err)
	})
}

// AlterIndexProperties updates mutable properties on an existing index.
func (c *Client) AlterIndexProperties(ctx context.Context, opt AlterIndexPropertiesOption, callOptions ...grpc.CallOption) error {
	req := opt.Request()
	return c.callService(func(milvusService milvuspb.MilvusServiceClient) error {
		resp, err := milvusService.AlterIndex(ctx, req, callOptions...)
		return merr.CheckRPCCall(resp, err)
	})
}

// DropIndexProperties removes the specified property keys from an existing index.
func (c *Client) DropIndexProperties(ctx context.Context, opt DropIndexPropertiesOption, callOptions ...grpc.CallOption) error {
	req := opt.Request()
	return c.callService(func(milvusService milvuspb.MilvusServiceClient) error {
		resp, err := milvusService.AlterIndex(ctx, req, callOptions...)
		return merr.CheckRPCCall(resp, err)
	})
}
