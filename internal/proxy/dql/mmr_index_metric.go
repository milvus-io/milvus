// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package dql

import (
	"context"
	"sync"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/proxy/taskmodel"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Each rerank request shares one lazy lookup across all fields that lack
// both an explicit similarity and a matching ANN metric.
func newMMRIndexMetricResolver(ctx context.Context, node taskmodel.TaskNode, collectionID int64) func(*schemapb.FieldSchema) (string, error) {
	load := sync.OnceValues(func() (map[int64]string, error) {
		if node == nil {
			return nil, merr.WrapErrServiceUnavailable("mmr: index metadata is unavailable")
		}
		coord := node.MixCoord()
		if coord == nil {
			return nil, merr.WrapErrServiceUnavailable("mmr: index metadata is unavailable")
		}

		// ListIndexes avoids the per-segment statistics of DescribeIndex.
		resp, err := coord.ListIndexes(ctx, &indexpb.ListIndexesRequest{CollectionID: collectionID})
		if err := merr.CheckRPCCall(resp, err); err != nil {
			return nil, err
		}
		metrics := make(map[int64]string, len(resp.GetIndexInfos()))
		for _, index := range resp.GetIndexInfos() {
			id := index.GetFieldID()
			if metric, ok := funcutil.TryGetAttrByKeyFromRepeatedKV(common.MetricTypeKey, index.GetIndexParams()); ok && metrics[id] == "" {
				metrics[id] = metric
			}
		}
		return metrics, nil
	})
	return func(field *schemapb.FieldSchema) (string, error) {
		metrics, err := load()
		if err != nil {
			return "", merr.Wrapf(err, "mmr: lookup index metric for input field %q", field.GetName())
		}
		if metricType := metrics[field.GetFieldID()]; metricType != "" {
			return metricType, nil
		}
		return "", merr.WrapErrParameterMissingMsg(
			"mmr: no index metric for input field %q; set the similarity parameter", field.GetName())
	}
}
