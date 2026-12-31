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

package ddl

import (
	"context"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/metastore/model"
	qvresource "github.com/milvus-io/milvus/internal/views/coord/resource"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
)

func (c *Callbacks) createIndexV2AckCallback(ctx context.Context, result message.BroadcastResultCreateIndexMessageV2) error {
	if skip, err := c.checkRestoreDDL(ctx, result.Message.Header().GetCollectionId(), result.Message.MessageType()); skip || err != nil {
		return err
	}
	fieldIndex := result.Message.MustBody().FieldIndex
	idx := model.UnmarshalIndexModel(fieldIndex)
	collID := idx.CollectionID
	fieldID := idx.FieldID
	indexID := idx.IndexID
	indexName := idx.IndexName

	if index.IsPKIndex(idx) {
		hasDataVChannel := false
		for vc := range result.Results {
			if !funcutil.IsControlChannel(vc) {
				hasDataVChannel = true
				break
			}
		}
		if hasDataVChannel {
			// Legacy rolling-upgrade replay of an empty-collection CreateIndex
			// broadcast on data vchannels: derive state directly from the acks.
			idx.State, idx.FailReason = index.PKIndexStateOf(result.Results)
			if err := c.IndexMeta.CreateIndex(ctx, idx); err != nil {
				return err
			}
			if idx.State == commonpb.IndexState_Failed && c.NotifyPKIndexFailed != nil {
				c.NotifyPKIndexFailed(ctx, collID, indexID)
			}
		} else {
			// Async PKIndex Backfill path (control-channel broadcast):
			// persist State=InProgress idempotently (never clobbering a Finished
			// or Deleted state on callback retry) and trigger the Backfill job
			// with deterministic jobID = indexID on both Primary and Secondary.
			existing := c.IndexMeta.GetIndexesByID(collID, []int64{indexID})
			shouldTriggerBackfill := false
			if len(existing) == 0 {
				idx.State = commonpb.IndexState_InProgress
				idx.FailReason = ""
				if err := c.IndexMeta.CreateIndex(ctx, idx); err != nil {
					return err
				}
				shouldTriggerBackfill = true
			} else if !existing[0].IsDeleted && existing[0].State == commonpb.IndexState_InProgress {
				shouldTriggerBackfill = true
			}
			if shouldTriggerBackfill && c.OnPKIndexBackfillCreated != nil {
				if err := c.OnPKIndexBackfillCreated(ctx, collID, fieldID, indexID, indexName); err != nil {
					return err
				}
			}
		}
	} else {
		if err := c.IndexMeta.CreateIndex(ctx, idx); err != nil {
			return err
		}
	}
	if err := qvresource.PublishIndexes(ctx, collID); err != nil {
		return err
	}
	select {
	case c.NotifyIndexChan <- collID:
	default:
	}
	return nil
}
