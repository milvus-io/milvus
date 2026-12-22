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

package meta

import (
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/indexparams"
)

// PKLookupPolicy is computed once per collection scan. The zero value keeps
// legacy sort scheduling, including when collection metadata is unavailable.
type PKLookupPolicy struct {
	FieldID int64
	mode    string
}

func NewPKLookupPolicy(collection *CollectionInfo) PKLookupPolicy {
	if collection == nil {
		return PKLookupPolicy{}
	}
	return PKLookupPolicyForSchema(collection.Schema)
}

func hasSchemaClusteringKey(schema *schemapb.CollectionSchema) bool {
	for _, f := range schema.GetFields() {
		if f.GetIsClusteringKey() {
			return true
		}
	}
	return false
}

// PKLookupPolicyForSchema uses the same eligibility for planning, scheduling
// and publication. In particular a namespace requires physical ordering.
// Cluster Index collections always enable STL_SORT PK lookup (even if the global
// policy is set to "sorted") because ClusterShuffle outputs omit physical sorting.
func PKLookupPolicyForSchema(schema *schemapb.CollectionSchema) PKLookupPolicy {
	mode := resolvePKReadyPolicy()
	if mode != pkReadyPolicyEither && mode != pkReadyPolicyPkIndexed {
		if mode == pkReadyPolicySorted && Params.DataCoordCfg.ClusterIndexEnable.GetAsBool() && hasSchemaClusteringKey(schema) {
			if id := indexparams.PKLookupFieldID(schema); id != 0 {
				return PKLookupPolicy{FieldID: id, mode: pkReadyPolicyEither}
			}
		}
		return PKLookupPolicy{mode: mode}
	}
	id := indexparams.PKLookupFieldID(schema)
	if id == 0 {
		return PKLookupPolicy{mode: pkReadyPolicySorted}
	}
	return PKLookupPolicy{FieldID: id, mode: mode}
}

// Builds includes visible L1/L2 segments and staged compaction outputs. A
// pre-upgrade invisible flush must finish its original replacement, since only
// sort compaction can make it visible. Import and legacy clustering
// intermediates retain their own publication protocols.
func (p PKLookupPolicy) Builds(segment *SegmentInfo) bool {
	if p.FieldID == 0 || segment.GetNumOfRows() <= 0 || segment.GetIsImporting() || segment.GetLevel() == datapb.SegmentLevel_L0 {
		return false
	}
	if segment.GetIsSorted() || segment.GetIsSortedByNamespace() {
		return p.mode == pkReadyPolicyPkIndexed
	}
	if !segment.GetIsInvisible() {
		return true
	}
	if !segment.GetCreatedByCompaction() || len(segment.GetCompactionFrom()) == 0 {
		return false
	}
	return segment.GetLevel() != datapb.SegmentLevel_L2 || clusterutil.HasClusterOwnership(segment)
}

// AllowsSort leaves eligibility checks to the sort scheduler. Cluster-owned
// segments preserve input sort order when physical sorting is required and
// abort-rollback on terminal PK lookup failure rather than running SortCompaction.
func (p PKLookupPolicy) AllowsSort(segment *SegmentInfo, catalog SegmentIndexCatalog) bool {
	if clusterutil.HasClusterOwnership(segment) {
		return false
	}
	if !p.Builds(segment) {
		return true
	}
	if p.mode != pkReadyPolicyEither || catalog == nil {
		return false
	}
	_, failed := catalog.GetPKLookupIndexFailure(segment.GetCollectionID(), segment.GetID(), p.FieldID)
	return failed
}

// NeedsFlushSort is evaluated before the final row count is installed.
func NeedsFlushSort(collection *CollectionInfo, level datapb.SegmentLevel) bool {
	return EnableSortCompaction() && level != datapb.SegmentLevel_L0 &&
		(level != datapb.SegmentLevel_L1 || NewPKLookupPolicy(collection).FieldID == 0)
}
