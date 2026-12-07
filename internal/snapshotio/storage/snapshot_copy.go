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
	"encoding/json"
	"net/url"
	"strings"

	milvusstorage "github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	objectstore "github.com/milvus-io/milvus/pkg/v3/objectstorage/store"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	sharedsnapshot "github.com/milvus-io/milvus/pkg/v3/snapshotio"
	snapshotformat "github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type FileCopy = sharedsnapshot.FileCopy

// SnapshotExportMaxRequestBytes caps serialized SnapshotExportCopyRequest RPC
// payloads across DataCoord and DataNode.
const SnapshotExportMaxRequestBytes = 1024 * 1024

// CopySnapshotExportPlan copies files through targetStore and reports sizes
// only after successful writes.
func CopySnapshotExportPlan(
	ctx context.Context,
	items []FileCopy,
	sourceBucket string,
	targetBucket string,
	targetStore objectstore.ObjectStore,
	permits chan struct{},
	completed func(int64),
) error {
	return sharedsnapshot.CopyObjectFiles(ctx, items, sourceBucket, targetBucket, targetStore, permits, completed)
}

// SanitizeSnapshotExportReason excludes credentials from worker failure reports.
func SanitizeSnapshotExportReason(err error, req *datapb.SnapshotExportCopyRequest) string {
	if err == nil {
		return ""
	}
	secrets := []string{
		req.GetExternalSpec(),
		req.GetSourceStorageConfig().GetAccessKeyID(),
		req.GetSourceStorageConfig().GetSecretAccessKey(),
		req.GetSourceStorageConfig().GetGcpCredentialJSON(),
		req.GetSourceStorageConfig().GetSslCACert(),
	}
	var spec struct {
		Extfs map[string]json.RawMessage `json:"extfs"`
	}
	if json.Unmarshal([]byte(req.GetExternalSpec()), &spec) == nil {
		for _, key := range []string{"access_key_id", "access_key_value", "ssl_ca_cert", "external_id", "credential_json", "source_sas_token"} {
			var v string
			if json.Unmarshal(spec.Extfs[key], &v) == nil {
				secrets = append(secrets, v)
			}
		}
	}
	reason := strings.TrimSpace(err.Error())
	for _, secret := range secrets {
		if secret != "" {
			reason = strings.ReplaceAll(reason, secret, "<redacted>")
			reason = strings.ReplaceAll(reason, url.QueryEscape(secret), "<redacted>")
		}
	}
	return reason
}

// ExecuteSnapshotExport copies one segment range for a Milvus DataNode export
// worker via pkg/v3/snapshotio.CopySegmentRange while routing native manifest
// reads through packed.ReadManifestFiles (preserving server CGO limits,
// stage-aware Talon properties, recorded manifest size, and metrics).
func ExecuteSnapshotExport(
	ctx context.Context,
	req *datapb.SnapshotExportCopyRequest,
	sourceCM milvusstorage.ChunkManager,
	resolved *ResolvedForeignStorage,
	permits chan struct{},
	progress func(int64, int64, int64),
) (*datapb.SnapshotExportCopyResponse, error) {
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
	result, err := sharedsnapshot.CopySegmentRange(ctx, sharedsnapshot.RangeCopyRequest{
		Source:               milvusstorage.NewObjectStore(sourceCM),
		Target:               exportTargetStore{cm: resolved.ForeignCM, store: resolved.TargetStore},
		SourceBucket:         exportSourceBucket(sourceCM, req.GetSourceStorageConfig()),
		SourceRoot:           sourceCM.RootPath(),
		SourceMetadataPath:   req.GetSnapshotMetadataPath(),
		ExpectedSnapshotID:   req.GetSnapshotId(),
		ExpectedCollectionID: req.GetCollectionId(),
		TargetBucket:         resolved.ForeignBucket,
		TargetRoot:           targetURI,
		SegmentStart:         req.GetSegmentStart(),
		SegmentEnd:           req.GetSegmentEnd(),
		Permits:              permits,
		Progress:             progress,
		ReadManifest: func(ctx context.Context, descriptor string) (*snapshotformat.NativeManifestFiles, error) {
			readPath, err := SnapshotManifestReadPath(descriptor, req.GetSourceStorageConfig())
			if err != nil {
				return nil, err
			}
			return packed.ReadManifestFiles(ctx, readPath, req.GetSourceStorageConfig())
		},
		ReadManifestWithStats: func(ctx context.Context, descriptor string) (*snapshotformat.NativeManifestFiles, error) {
			readPath, err := SnapshotManifestReadPath(descriptor, req.GetSourceStorageConfig())
			if err != nil {
				return nil, err
			}
			return packed.ReadManifestFilesWithStats(ctx, readPath, req.GetSourceStorageConfig())
		},
	})
	if err != nil {
		return nil, err
	}
	return &datapb.SnapshotExportCopyResponse{
		TaskId:           req.GetTaskId(),
		State:            datapb.ImportTaskStateV2_Completed,
		Status:           merr.Success(),
		CopiedFiles:      result.CopiedFiles,
		CopiedBytes:      result.CopiedBytes,
		TotalFiles:       result.TotalFiles,
		ResolvedBuildIds: result.ResolvedBuildIDs,
		RetiredBuildIds:  result.RetiredBuildIDs,
	}, nil
}

type exportTargetStore struct {
	cm    milvusstorage.ChunkManager
	store objectstore.ObjectStore
}

func (s exportTargetStore) Read(ctx context.Context, object objectstore.Object) ([]byte, error) {
	if s.cm != nil {
		return milvusstorage.NewObjectStore(s.cm).Read(ctx, object)
	}
	if s.store == nil {
		return nil, merr.WrapErrServiceInternalMsg("target store cannot be nil")
	}
	return s.store.Read(ctx, object)
}

func (s exportTargetStore) Write(ctx context.Context, object objectstore.Object, data []byte) error {
	if s.cm != nil {
		return milvusstorage.NewObjectStore(s.cm).Write(ctx, object, data)
	}
	if s.store == nil {
		return merr.WrapErrServiceInternalMsg("target store cannot be nil")
	}
	return s.store.Write(ctx, object, data)
}

func (s exportTargetStore) Copy(ctx context.Context, req objectstore.CopyRequest) (int64, error) {
	if s.store == nil {
		return 0, merr.WrapErrServiceInternalMsg("target store cannot be nil")
	}
	return s.store.Copy(ctx, req)
}

func exportSourceBucket(cm milvusstorage.ChunkManager, config *indexpb.StorageConfig) string {
	if config != nil {
		return config.GetBucketName()
	}
	if source, ok := cm.(bucketChunkManager); ok {
		return source.BucketName()
	}
	return ""
}
