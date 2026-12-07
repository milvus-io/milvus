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

package viewquery

import (
	"context"
	"io"

	"github.com/cockroachdb/errors"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/util/reduce"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type searchSegmentIteratorOpener interface {
	OpenSearchSegmentIterator(ctx context.Context, req *segcore.SearchRequest, batchSize int64) (*segcore.SearchSegmentIterator, func(), error)
}

func isEligiblePlainANNSegmentIteratorRequest(task qnview.QNSearchSegmentTask) bool {
	if task.Options.GetFilterOnly() {
		return false
	}
	req := task.Request
	if req == nil || req.GetIsAdvanced() || len(req.GetSubReqs()) > 0 {
		return false
	}
	if req.GetNq() != 1 || req.GetTopk() <= 0 || len(req.GetPlaceholderGroup()) == 0 {
		return false
	}
	if req.GetGroupByFieldId() > 0 || len(req.GetGroupByFieldIds()) > 0 {
		return false
	}
	if req.GetIsIterator() || req.GetIsRecallEvaluation() {
		return false
	}
	if len(req.GetSerializedExprPlan()) == 0 {
		return false
	}
	var planNode planpb.PlanNode
	if err := proto.Unmarshal(req.GetSerializedExprPlan(), &planNode); err != nil {
		return false
	}
	if len(planNode.GetScorers()) > 0 || len(planNode.GetQuerynodeFunctionChains()) > 0 {
		return false
	}
	return true
}

// OpenSearchStream opens one native SearchSegmentIterator per selected sealed
// segment and merges them lazily with OrderedReduceStream (deduplicating PKs
// across segments within this shard node). Returns ok=false, err=nil when the
// feature is disabled (batchSize <= 0) or the request/segment is ineligible,
// leaving handle release to the caller's fallback path.
func (e *DirectSegmentTaskExecutor) OpenSearchStream(
	ctx context.Context,
	tasks []qnview.QNSearchSegmentTask,
	chunkBytes int,
) (searchreducestream.ReduceStream, bool, error) {
	batchSize := paramtable.Get().QueryNodeCfg.SearchSegmentIteratorBatchSize.GetAsInt64()
	if batchSize <= 0 || chunkBytes <= 0 || len(tasks) == 0 {
		return nil, false, nil
	}
	if !isEligiblePlainANNSegmentIteratorRequest(tasks[0]) {
		return nil, false, nil
	}

	collection, selected, handles, err := searchExecutionScope(tasks)
	if err != nil {
		return nil, false, err
	}
	if collection == nil {
		return nil, false, nil
	}
	openers := make([]searchSegmentIteratorOpener, len(selected))
	for i, seg := range selected {
		opener, ok := seg.(searchSegmentIteratorOpener)
		if !ok {
			return nil, false, nil
		}
		openers[i] = opener
	}

	req := tasks[0].Request
	qnReq := buildQNSearchRequest(req, handles)
	qnReq.EnableExprCache = tasks[0].Options.GetEnableExprCache()
	searchReq, err := collection.NewSearchRequest(qnReq, req.GetPlaceholderGroup())
	if err != nil {
		return nil, false, err
	}
	// Native Open clones query vector and output plan metadata, so searchReq is
	// released before the first Recv() pull.
	defer searchReq.Delete()

	metricType := searchReq.Plan().GetMetricType()
	topK := searchReq.Plan().GetTopK()
	if topK <= 0 {
		return nil, false, nil
	}

	type openedLeaf struct {
		iter  *segcore.SearchSegmentIterator
		unpin func()
	}
	opened := make([]openedLeaf, len(selected))
	closeOpened := func() {
		for _, leaf := range opened {
			if leaf.iter != nil {
				_ = leaf.iter.Close()
			}
			if leaf.unpin != nil {
				leaf.unpin()
			}
		}
	}

	openOne := func(openCtx context.Context, idx int) error {
		it, unpin, openErr := openers[idx].OpenSearchSegmentIterator(openCtx, searchReq, batchSize)
		if openErr != nil {
			return openErr
		}
		opened[idx] = openedLeaf{iter: it, unpin: unpin}
		return nil
	}

	if len(selected) == 1 {
		err = openOne(ctx, 0)
	} else {
		group, groupCtx := errgroup.WithContext(ctx)
		for i := range selected {
			idx := i
			group.Go(func() error {
				return openOne(groupCtx, idx)
			})
		}
		err = group.Wait()
	}
	if err != nil {
		closeOpened()
		if errors.Is(err, merr.ErrSegcoreUnsupported) {
			return nil, false, nil
		}
		return nil, false, err
	}

	children := make([]searchreducestream.ReduceStream, len(selected))
	reqID := req.GetBase().GetMsgID()
	serverID := e.serverID
	for i := range selected {
		segIdx := i
		leaf := opened[i]
		seg := selected[i]
		handle := handles[i]
		segID := handle.ID()
		vchannel := handle.Segment().VChannel()
		relatedDataSize := segments.GetSegmentRelatedDataSize(seg)

		children[i] = reduce.NewSegmentIterator(
			ctx,
			func(pullCtx context.Context) (*internalpb.SearchResults, error) {
				chunk, nextErr := leaf.iter.Next(pullCtx)
				if nextErr != nil {
					if errors.Is(nextErr, io.EOF) {
						return nil, io.EOF
					}
					return nil, nextErr
				}
				res := &internalpb.SearchResults{
					Status:             merr.Success(),
					Base:               &commonpb.MsgBase{SourceID: serverID},
					ReqID:              reqID,
					MetricType:         metricType,
					NumQueries:         1,
					TopK:               topK,
					ResultData:         chunk.ResultData,
					ScannedRemoteBytes: chunk.ScannedRemoteBytes,
					ScannedTotalBytes:  chunk.ScannedTotalBytes,
					FeatureBits:        segments.ColdReadFeatureBit(chunk.ScannedRemoteBytes),
				}
				if chunk.IsFirstChunk {
					res.SealedSegmentIDsSearched = []int64{segID}
					if segIdx == 0 && vchannel != "" {
						res.ChannelIDsSearched = []string{vchannel}
					}
					res.CostAggregation = &internalpb.CostAggregation{
						TotalRelatedDataSize: relatedDataSize,
					}
				}
				return res, nil
			},
			func() error {
				closeErr := leaf.iter.Close()
				if leaf.unpin != nil {
					leaf.unpin()
				}
				return closeErr
			},
			handle.Release,
		)
	}

	reduceReq := &internalpb.SearchRequest{
		Nq:         1,
		Topk:       topK,
		MetricType: metricType,
	}
	stream, err := searchreducestream.NewShardReduceStream(reduceReq, children, chunkBytes)
	if err != nil {
		closeOpened()
		return nil, false, err
	}
	return stream, true, nil
}
