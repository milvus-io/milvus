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

package querynodev2

import (
	"context"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/cluster"
	"github.com/milvus-io/milvus/internal/util/queryutil"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/util/streamrpc"
	"github.com/milvus-io/milvus/internal/util/wrappers"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/resource"
)

var _ cluster.Worker = &LocalWorker{}

type LocalWorker struct {
	node *QueryNode
}

func NewLocalWorker(node *QueryNode) *LocalWorker {
	return &LocalWorker{
		node: node,
	}
}

func (w *LocalWorker) LoadSegments(ctx context.Context, req *querypb.LoadSegmentsRequest) error {
	status, err := w.node.LoadSegments(ctx, req)
	return merr.CheckRPCCall(status, err)
}

func (w *LocalWorker) ReleaseSegments(ctx context.Context, req *querypb.ReleaseSegmentsRequest) error {
	status, err := w.node.ReleaseSegments(ctx, req)
	return merr.CheckRPCCall(status, err)
}

func (w *LocalWorker) Delete(ctx context.Context, req *querypb.DeleteRequest) error {
	status, err := w.node.Delete(ctx, req)
	return merr.CheckRPCCall(status, err)
}

func (w *LocalWorker) DeleteBatch(ctx context.Context, req *querypb.DeleteBatchRequest) (*querypb.DeleteBatchResponse, error) {
	return w.node.DeleteBatch(ctx, req)
}

func (w *LocalWorker) SearchSegments(ctx context.Context, req *querypb.SearchRequest) (*internalpb.SearchResults, error) {
	resp, err := w.node.SearchSegments(ctx, req)
	if err != nil {
		return nil, err
	}
	// The gRPC codec (releaseCodec) never runs for in-process calls, so any C
	// memory pinned in MsgPins will never be triggered by Marshal. We must
	// consume it here: unmarshal SlicedBlob → ResultData (so the delegator can
	// use it directly), then release any pinned C memory.
	if blob := resp.GetSlicedBlob(); len(blob) > 0 {
		var resultData schemapb.SearchResultData
		// fastpb: wire-equivalent fast decoder for the local (in-process) search
		// hot path (~2x varchar / ~6x vector vs proto.Unmarshal).
		if unmarshalErr := resource.UnmarshalSearchResultData(blob, &resultData); unmarshalErr != nil {
			resource.MsgPins.Release(resp) // still release to avoid leak
			return nil, merr.WrapErrServiceInternal("unmarshal SearchResultData from SlicedBlob", unmarshalErr.Error())
		}
		resp.ResultData = &resultData
		resp.SlicedBlob = nil
		resource.MsgPins.Release(resp) // no-op if not pinned
	}
	return resp, nil
}

func (w *LocalWorker) SearchSegmentsStream(ctx context.Context, req *querypb.SearchRequest, chunkBytes int32) (searchreducestream.ReduceStream, error) {
	return searchreducestream.OpenWorkerSearchStream(ctx, wrappers.WrapQueryNodeServerAsClient(w.node), req, chunkBytes)
}

func (w *LocalWorker) QuerySegmentsReduceStream(ctx context.Context, req *querypb.QueryRequest, chunkBytes int32) (queryutil.ReduceStream, error) {
	first, stream, err := queryutil.OpenQueryReduceStream(ctx, wrappers.WrapQueryNodeServerAsClient(w.node), req, chunkBytes, true)
	return stream, merr.CheckRPCCall(first, err)
}

func (w *LocalWorker) QueryStreamSegments(ctx context.Context, req *querypb.QueryRequest, srv streamrpc.QueryStreamServer) error {
	return w.node.queryStreamSegments(ctx, req, srv)
}

func (w *LocalWorker) QuerySegments(ctx context.Context, req *querypb.QueryRequest) (*internalpb.RetrieveResults, error) {
	return w.node.QuerySegments(ctx, req)
}

func (w *LocalWorker) GetStatistics(ctx context.Context, req *querypb.GetStatisticsRequest) (*internalpb.GetStatisticsResponse, error) {
	return w.node.GetStatistics(ctx, req)
}

func (w *LocalWorker) UpdateSchema(ctx context.Context, req *querypb.UpdateSchemaRequest) (*commonpb.Status, error) {
	return w.node.UpdateSchema(ctx, req)
}

func (w *LocalWorker) SyncIndexMeta(ctx context.Context, req *querypb.SyncIndexMetaRequest) (*commonpb.Status, error) {
	return w.node.SyncIndexMeta(ctx, req)
}

func (w *LocalWorker) IsHealthy() bool {
	return true
}

func (w *LocalWorker) Stop() {
}
