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

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/registry"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

func (c *Callbacks) batchUpdateManifestV2AckCallback(ctx context.Context, result message.BroadcastResultBatchUpdateManifestMessageV2) error {
	body := result.Message.MustBody()
	var (
		operators  []meta.UpdateOperator
		versions   []meta.ManifestVersionUpdate
		segmentIDs []UniqueID
		v2Count    int
		v3Count    int
	)
	for _, item := range body.GetItems() {
		segID := item.GetSegmentId()
		cg := item.GetV2ColumnGroups()
		hasV3 := item.GetManifestVersion() > 0
		hasV2 := cg != nil && len(cg.GetColumnGroups()) > 0
		switch {
		case hasV2 && hasV3:
			mlog.Warn(ctx, "batch update manifest item has both V2 and V3 payload; skipping",
				mlog.FieldSegmentID(segID))
			continue
		case hasV2:
			operators = append(operators, meta.UpdateSegmentColumnGroupsOperator(segID, cg.GetColumnGroups()))
			segmentIDs = append(segmentIDs, segID)
			v2Count++
		case hasV3:
			versions = append(versions, meta.ManifestVersionUpdate{SegmentID: segID, Version: item.GetManifestVersion()})
			segmentIDs = append(segmentIDs, segID)
			v3Count++
		default:
			mlog.Warn(ctx, "batch update manifest item has no payload; skipping",
				mlog.FieldSegmentID(segID))
		}
	}
	if len(operators) > 0 || len(versions) > 0 {
		if err := c.Meta.AdoptManifestVersions(ctx, versions, operators...); err != nil {
			mlog.Warn(ctx, "batch update manifest failed", mlog.Err(err))
			var conflict *meta.ManifestAdoptionConflict
			if errors.As(err, &conflict) {
				return registry.RejectAckCallback(err)
			}
			return err
		}
		// The SegmentMeta mutation is committed (manifest versions advanced
		// for V3 items); reconcile the DataView snapshot asynchronously so
		// consumers observe the new manifest versions. V2 column-group
		// updates do not touch the manifest, so only V3 items trigger.
		if v3Count > 0 {
			c.Meta.RecomputeDataView(ctx, result.Message.Header().GetCollectionId())
		}
		meta.NotifySegmentIndexBuild(segmentIDs...)
	}
	mlog.Info(ctx, "batch update manifest handled",
		mlog.Int("itemCount", len(body.GetItems())),
		mlog.Int("v3Count", v3Count),
		mlog.Int("v2Count", v2Count))
	return nil
}
