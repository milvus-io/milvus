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

package compaction

import (
	"context"

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

// PKIndexBuilder builds the segment-local PK lookup index artifact for a
// pk_indexed compaction output (design §Compaction). data_sorted segments need
// no builder: the physically PK-ordered column itself is the access path, so no
// artifact is produced and no SegmentIndex row is registered. The abstraction
// exists only for pk_indexed:
//
//   - STL_SORT reuses the in-repo scalar-index build pipeline (the indexbuild
//     scalar channel); the artifact is the in-repo STL_SORT index, no new data
//     structure.
//   - OTHER is a reserved placeholder whose build must provide operators
//     equivalent to data_sorted / pk_indexed.
type PKIndexBuilder interface {
	// Build persists the PK lookup index artifact for the merged output
	// segment and returns its identity, which the receiver registers on the
	// segment (an etcd SegmentIndex row on the default track; a manifest
	// _index/ entry on the manifest track). A nil artifact means no artifact
	// was produced; the caller must leave pk_index_ready unset.
	Build(ctx context.Context, seg *datapb.CompactionSegment) (*PKIndexArtifact, error)
}

// PKIndexArtifact identifies a persisted segment-local PK lookup index artifact.
type PKIndexArtifact struct {
	// IndexType is the implementation that backed the build (STL_SORT/OTHER).
	IndexType datapb.PKIndexType
	// FileKeys are the artifact file identities: index-store-root-relative
	// paths on the etcd track, or manifest-relative paths under _index/ on the
	// manifest track.
	FileKeys []string
}

// NewPKIndexBuilder returns the builder for the given PK lookup index type, or
// nil when the strategy needs no artifact (data_sorted). The STL_SORT build
// wires the in-repo indexbuild scalar channel into compaction; that integration
// lands with the scalar-pipeline phase (design Open question 1). Until then the
// factory has no wired implementation, so compaction marks a pk_indexed output
// but leaves pk_index_ready unset until an artifact exists.
func NewPKIndexBuilder(indexType datapb.PKIndexType) PKIndexBuilder {
	switch indexType {
	case datapb.PKIndexType_STL_SORT, datapb.PKIndexType_OTHER:
		// Contract defined; artifact-build integration is a follow-up.
		return nil
	case datapb.PKIndexType_PK_INDEX_TYPE_UNKNOWN:
		// Reserved zero value: no usable implementation. Callers must treat
		// UNKNOWN as "not pk_indexed", never as a real index — a bug or a
		// legacy segment must not fall back to a fabricated implementation.
		return nil
	default:
		return nil
	}
}
