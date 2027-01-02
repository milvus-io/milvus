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

package datacoord

import (
	"context"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/ddl"
	"github.com/milvus-io/milvus/internal/datacoord/pkindex/uniquejob"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/registry"
)

// RegisterDDLCallbacks registers the ddl callbacks of s.ddl. It builds s.ddl from s first when s.ddl is not set.
func RegisterDDLCallbacks(s *Server) {
	if s.ddl == nil {
		s.ddl = newDDLCallbacks(s)
	}
	ddlCallback := s.ddl
	ddlCallback.RegisterIndexCallbacks()
	registry.RegisterFlushAllV2AckCallback(ddlCallback.FlushAllV2AckCallback)
	ddlCallback.RegisterSnapshotCallbacks()
	ddlCallback.RegisterExternalCollectionCallbacks()
	ddlCallback.RegisterImportCallbacks()
	ddlCallback.RegisterBatchUpdateManifestCallbacks()
}

// newDDLCallbacks builds the DDL callbacks from the current fields of s.
// Later changes to s fields are not seen; rebuild after changing them.
func newDDLCallbacks(s *Server) *ddl.Callbacks {
	return &ddl.Callbacks{Deps: ddl.Deps{
		Meta:                             s.meta,
		RefreshImportDataView:            s.refreshImportDataView,
		ImportMeta:                       s.importMeta,
		IndexMeta:                        s.indexMeta,
		SnapshotMeta:                     s.snapshotMeta,
		SnapshotManager:                  s.snapshotManager,
		ExternalCollectionRefreshManager: s.externalCollectionRefreshManager,
		Broker:                           s.broker,
		NotifyIndexChan:                  s.notifyIndexChan,
		NotifyPKIndexFailed:              s.notifyPKIndexFailed,
		HasActivePKUniqueJob:             s.HasActivePKUniqueJob,
		OnPKIndexBackfillCreated: func(ctx context.Context, collectionID, fieldID, indexID int64, indexName string) error {
			if s.pkUniqueJobController == nil {
				return nil
			}
			return s.pkUniqueJobController.CreateBackfillJob(ctx, collectionID, fieldID, indexID, indexName)
		},
		OnPKIndexBackfillPrepared: func(ctx context.Context, collectionID, fieldID, indexID, jobID int64, acks []uniquejob.VChannelPrepareAck, failCode int32, failReason string) error {
			if s.pkUniqueJobController == nil {
				return nil
			}
			return s.pkUniqueJobController.OnPrepareBackfillAck(ctx, collectionID, fieldID, indexID, jobID, acks, failCode, failReason)
		},
		OnPKIndexBackfillActivated: func(ctx context.Context, collectionID, indexID, jobID int64, state commonpb.IndexState, failCode int32, failReason string, activatedVChannels []string) error {
			if s.pkUniqueJobController == nil {
				return nil
			}
			return s.pkUniqueJobController.OnActivateBackfillAck(ctx, collectionID, indexID, jobID, state, failCode, failReason, activatedVChannels)
		},
		OnPKIndexDropped: func(collectionID int64, indexIDs []int64) {
			if s.pkUniqueJobController != nil {
				s.pkUniqueJobController.OnIndexDropped(collectionID, indexIDs)
			}
		},
		CreateImportJobFromAck:      s.createImportJobFromAck,
		StageImportChange:           s.stageImportChangeFromSource,
		GetImportLoadDemandRecorder: s.getImportLoadDemandRecorder,
	}}
}
