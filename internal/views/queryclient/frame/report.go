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

package frame

import (
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
)

// SearchPageStats describes a completed ANN page without retaining its hits.
type SearchPageStats struct {
	ResultDataSize  int
	RelatedDataSize int64
	AllSearchCount  int64
}

// DiscardedSearchPages describes completed pages from one admission that
// do not contribute returned bytes.
type DiscardedSearchPages struct {
	Optimized   *SearchPageStats
	Primary     *SearchPageStats // Discarded when the ground-truth branch fails.
	GroundTruth *SearchPageStats
}

// ExecutionReport is a read-only snapshot at graph completion. Policy flags
// include earlier attempts of the same read. Cost and features describe the
// selected result. Tracing is opt-in.
type ExecutionReport struct {
	PlanName             string
	LogicalExplain       string
	PhysicalExplain      string
	FallbackTriggered    bool
	FallbackInsufficient bool
	RecallEvaluated      bool
	FeatureBits          uint64
	ScanCost             segcore.StorageCost
	Trace                *dag.ExecutionTrace

	// Only the observer copy carries the compact ANN page. It is nil on
	// failure and for an all-NULL PK lookup. Responses never reference themselves.
	Response  *SearchResponse
	Discarded DiscardedSearchPages
}
