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

package storage

import (
	"context"

	"google.golang.org/protobuf/proto"

	milvusstorage "github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	sharedsnapshot "github.com/milvus-io/milvus/pkg/v3/snapshotio"
	snapshotformat "github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// ValidateSnapshotExportResult checks scalar segment-range completion statistics.
// Results persist in coordinator task records; final paths come from metadata.
func ValidateSnapshotExportResult(req *datapb.SnapshotExportCopyRequest, result *datapb.SnapshotExportCopyResponse) error {
	if req.GetSegmentStart() < 0 || req.GetSegmentEnd() <= req.GetSegmentStart() ||
		result.GetTaskId() != req.GetTaskId() || result.GetState() != datapb.ImportTaskStateV2_Completed ||
		result.GetTotalFiles() < req.GetSegmentEnd()-req.GetSegmentStart() || result.GetCopiedFiles() != result.GetTotalFiles() ||
		result.GetCopiedBytes() < 0 {
		return merr.WrapErrDataIntegrityMsg("incomplete snapshot export shard result")
	}
	return nil
}

// SnapshotExportFinalizationResult contains DataCoord-local publication metadata.
type SnapshotExportFinalizationResult struct {
	MetadataURI string
	TotalFiles  int64
	TotalBytes  int64
}

// FinalizeSnapshotExport prepares staging on Milvus DataCoord after all persisted
// range completions have been acknowledged and every copy worker has exited.
// It reads top-level metadata only, never Avro/native manifests or file lists.
func FinalizeSnapshotExport(
	ctx context.Context,
	req *datapb.SnapshotExportCopyRequest,
	tasks []*datapb.SnapshotExportCopyTask,
	sourceCM milvusstorage.ChunkManager,
	resolved *ResolvedForeignStorage,
) (*SnapshotExportFinalizationResult, error) {
	if sourceCM == nil {
		return nil, merr.WrapErrServiceInternalMsg("source chunk manager cannot be nil")
	}
	if resolved == nil {
		return nil, merr.WrapErrServiceInternalMsg("resolved foreign storage cannot be nil")
	}
	targetURI, err := BuildStorageConfigSnapshotURI(resolved.ForeignStorageConfig, NormalizeSnapshotObjectPath(req.GetTargetUri()))
	if err != nil {
		return nil, err
	}
	sourceBucket := exportSourceBucket(sourceCM, req.GetSourceStorageConfig())
	if sourceBucket == "" && snapshotformat.HasURITransportScheme(req.GetSnapshotMetadataPath()) {
		if uriBucket, _, _, err := snapshotformat.ParseObjectURI(req.GetSnapshotMetadataPath(), false); err == nil {
			sourceBucket = uriBucket
		}
	}
	sourceRoot := sourceCM.RootPath()

	results := make([]sharedsnapshot.RangeCopyResult, 0, len(tasks))
	var next int64
	seen := make(map[int64]bool, len(tasks))
	shardReq := proto.Clone(req).(*datapb.SnapshotExportCopyRequest)
	for _, task := range tasks {
		if task.GetTaskId() <= 0 ||
			seen[task.GetTaskId()] ||
			task.GetNodeId() != 0 ||
			task.GetSegmentStart() != next ||
			task.GetSegmentEnd() <= next {
			return nil, merr.WrapErrDataIntegrityMsg("export shards do not cover snapshot or still have active writers")
		}
		seen[task.GetTaskId()] = true
		shardReq.TaskId = task.GetTaskId()
		shardReq.SegmentStart = task.GetSegmentStart()
		shardReq.SegmentEnd = task.GetSegmentEnd()
		if err := ValidateSnapshotExportResult(shardReq, task.GetResult()); err != nil {
			return nil, err
		}
		r := task.GetResult()
		next = task.GetSegmentEnd()
		results = append(results, sharedsnapshot.RangeCopyResult{
			SourceMetadataURI: req.GetSnapshotMetadataPath(),
			SourceBucket:      sourceBucket,
			SourceRoot:        sourceRoot,
			SnapshotID:        req.GetSnapshotId(),
			CollectionID:      req.GetCollectionId(),
			TargetRoot:        targetURI,
			SegmentStart:      task.GetSegmentStart(),
			SegmentEnd:        task.GetSegmentEnd(),
			CopiedFiles:       r.GetCopiedFiles(),
			CopiedBytes:       r.GetCopiedBytes(),
			TotalFiles:        r.GetTotalFiles(),
			RetiredBuildIDs:   r.GetRetiredBuildIds(),
		})
	}
	prepared, err := sharedsnapshot.PrepareSegmentRanges(ctx, sharedsnapshot.PrepareRangesRequest{
		Source:               milvusstorage.NewObjectStore(sourceCM),
		Target:               exportTargetStore{cm: resolved.ForeignCM, store: resolved.TargetStore},
		SourceBucket:         sourceBucket,
		SourceRoot:           sourceRoot,
		SourceMetadataPath:   req.GetSnapshotMetadataPath(),
		ExpectedSnapshotID:   req.GetSnapshotId(),
		ExpectedCollectionID: req.GetCollectionId(),
		TargetBucket:         resolved.ForeignBucket,
		TargetRoot:           targetURI,
		Ranges:               results,
	})
	if err != nil {
		return nil, err
	}
	return &SnapshotExportFinalizationResult{
		MetadataURI: prepared.MetadataURI,
		TotalFiles:  prepared.TotalFiles,
		TotalBytes:  prepared.TotalBytes,
	}, nil
}
