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

package meta

import (
	"context"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/indexparams"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// ResolveSegmentIndexes combines live task rows with the physical artifacts in
// the selected manifest revision. The caller transfers ownership of the task map.
func (m *Meta) ResolveSegmentIndexes(ctx context.Context, segment *datapb.SegmentInfo, records map[int64]*model.SegmentIndex, definitions map[int64]*indexpb.IndexInfo) (map[int64]*model.SegmentIndex, error) {
	for id, task := range records {
		if definitions[id] == nil || task == nil || task.IsDeleted {
			delete(records, id)
		}
	}
	if !segment.GetManifestHasIndex() || len(definitions) == 0 {
		return records, nil
	}
	if segment.GetManifestPath() == "" {
		return nil, merr.WrapErrDataIntegrityMsg("segment %d has index artifacts without a manifest", segment.GetID())
	}
	entries, err := m.ReadManifestIndexesWithIO(ctx, nil, segment.GetManifestPath(), CreateStorageConfig())
	if err != nil {
		return nil, merr.Wrapf(err, "read index artifacts for segment %d", segment.GetID())
	}
	if records == nil {
		records = make(map[int64]*model.SegmentIndex)
	}
	seen := make(map[int64]struct{}, len(entries))
	for _, entry := range entries {
		id := entry.IndexID
		definition := definitions[id]
		if definition == nil {
			continue
		}
		fieldID := definition.GetFieldID()
		if _, duplicate := seen[id]; duplicate || entry.BuildID <= 0 ||
			(id < 0 && !indexparams.IsPKLookupArtifact(id, entry.FieldID, entry.IndexType)) || (fieldID != 0 && entry.FieldID != fieldID) {
			return nil, merr.WrapErrDataIntegrityMsg("invalid manifest index identity for segment %d index %d", segment.GetID(), id)
		}
		seen[id] = struct{}{}
		if _, valid := ManifestIndexFilePathInfoForSegment(m.ChunkManager.RootPath(), segment, entry); !valid {
			return nil, merr.WrapErrDataIntegrityMsg("invalid manifest index files for segment %d index %d", segment.GetID(), id)
		}
		// A tied catalog record can still supply the source files during migration.
		if task := records[id]; task != nil && task.IndexState == commonpb.IndexState_Finished && task.BuildID >= entry.BuildID {
			continue
		}
		loaded := segmentIndexFromManifest(&SegmentInfo{SegmentInfo: segment}, entry)
		loaded.ArtifactPresent = true
		records[id] = loaded
	}
	return records, nil
}

// MergeSegmentIndexSummaries projects the selected segment inventory without I/O.
// A finished catalog record for the same or a newer build supplies its files.
func MergeSegmentIndexSummaries(segment *datapb.SegmentInfo, records map[int64]*model.SegmentIndex, live func(int64) bool) (map[int64]*model.SegmentIndex, map[int64]int64, error) {
	if records == nil {
		records = make(map[int64]*model.SegmentIndex, len(segment.GetIndexSummaries()))
	}
	artifacts := make(map[int64]int64)
	seen := make(map[int64]struct{}, len(segment.GetIndexSummaries()))
	for _, summary := range segment.GetIndexSummaries() {
		systemPK := summary.GetHasArtifact() && indexparams.IsPKLookupArtifact(summary.GetIndexId(), summary.GetFieldId(), summary.GetIndexType())
		if summary.GetBuildId() <= 0 || (summary.GetIndexId() <= 0 && !systemPK) {
			return nil, nil, merr.Wrapf(merr.ErrDataIntegrity, "invalid index summary for segment %d", segment.GetID())
		}
		id := summary.GetIndexId()
		if live != nil && !live(id) {
			continue
		}
		if _, exists := seen[id]; exists {
			return nil, nil, merr.Wrapf(merr.ErrDataIntegrity, "duplicate index summary for segment %d", segment.GetID())
		}
		seen[id] = struct{}{}
		// A finished record can replace an older manifest artifact or carry
		// the source files of a build whose migration just committed.
		if task := records[id]; task != nil && task.BuildID >= summary.GetBuildId() && task.IndexState == commonpb.IndexState_Finished {
			continue
		}
		records[id] = SegmentIndexFromSummary(segment, summary)
		if summary.GetHasArtifact() {
			artifacts[id] = summary.GetFieldId()
		}
	}
	if len(artifacts) != 0 && (segment.GetManifestPath() == "" || !segment.GetManifestHasIndex()) {
		return nil, nil, merr.Wrapf(merr.ErrDataIntegrity, "segment %d has index artifacts without a manifest", segment.GetID())
	}
	return records, artifacts, nil
}

// SegmentIndexFromSummary carries coordinator decisions without any file keys.
func SegmentIndexFromSummary(segment *datapb.SegmentInfo, summary *datapb.SegmentIndexSummary) *model.SegmentIndex {
	inventory := model.SegmentIndexSummaryFromProto(segment, summary)
	return &model.SegmentIndex{
		SegmentID: segment.GetID(), CollectionID: segment.GetCollectionID(), PartitionID: segment.GetPartitionID(),
		NumRows: inventory.NumRows, IndexID: summary.GetIndexId(), BuildID: summary.GetBuildId(),
		IndexVersion: summary.GetIndexVersion(), IndexState: commonpb.IndexState_Finished,
		IndexSerializedSize: summary.GetSerializedSize(), IndexMemSize: summary.GetMemSize(),
		CurrentIndexVersion: summary.GetVectorEngineVersion(), CurrentScalarIndexVersion: summary.GetScalarEngineVersion(),
		EncryptionState: summary.GetEncryptionState(),
		IndexType:       summary.GetIndexType(), ManifestPublished: true, ArtifactPresent: summary.GetHasArtifact(),
		IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED,
	}
}
