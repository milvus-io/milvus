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

	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

func (c *Callbacks) batchUpdateManifestV2AckCallback(ctx context.Context, result message.BroadcastResultBatchUpdateManifestMessageV2) error {
	if skip, err := c.checkRestoreDDL(ctx, result.Message.Header().GetCollectionId(), result.Message.MessageType()); skip || err != nil {
		return err
	}
	body := result.Message.MustBody()
	collectionID := result.Message.Header().GetCollectionId()
	var (
		operators  []meta.UpdateOperator
		segmentIDs []UniqueID
		v2Count    int
		v3Count    int
	)
	for _, item := range body.GetItems() {
		segID := item.GetSegmentId()
		// Apply an item only to a segment of the message's collection. The
		// RPC entry rejects other items before broadcasting; this also covers
		// messages broadcast before that check existed.
		if segment := c.Meta.GetSegment(ctx, segID); segment == nil || segment.GetCollectionID() != collectionID {
			mlog.Warn(ctx, "batch update manifest item segment is not in the message collection; skipping",
				mlog.FieldCollectionID(collectionID), mlog.FieldSegmentID(segID))
			continue
		}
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
			// TODO(segment-manifest-commit): a batch broadcast carries up to 512
			// items and this V3 payload is a pure manifest-version bump (no
			// object-storage I/O). We deliberately keep it as an UpdateManifestVersion
			// operator so the whole batch — V2 column groups and V3 version bumps —
			// commits in a single atomic UpdateSegmentsInfo (one AlterSegments).
			//
			// Routing each item through meta.CommitSegmentManifest instead would take
			// the per-segment manifest lock plus the writer lock per item and issue one
			// catalog.Update per item, and a mid-loop failure would return before the
			// accumulated V2 operators are applied — i.e. the batch would no longer be
			// applied as a unit. The tension is that CommitSegmentManifest's per-segment
			// serialization is what protects against concurrent writers
			// (stats/index/GC/compaction) racing the manifest pointer; skipping it here
			// trades that protection for batch atomicity. meta.CommitSegmentManifests now
			// resolves that trade-off — it takes every segment's manifest lock as one
			// atomic operation yet still commits in a single UpdateSegmentsInfo (L0
			// compaction already uses it) — and because this V3 payload is an I/O-free
			// pointer adoption it maps to a ManifestMutationNoop commit. Routing this
			// callback (and the external collection refresh path) through it is the
			// remaining follow-up.
			operators = append(operators, meta.UpdateManifestVersion(segID, item.GetManifestVersion()))
			segmentIDs = append(segmentIDs, segID)
			v3Count++
		default:
			mlog.Warn(ctx, "batch update manifest item has no payload; skipping",
				mlog.FieldSegmentID(segID))
		}
	}
	if len(operators) > 0 {
		if err := c.Meta.UpdateSegmentsInfo(ctx, operators...); err != nil {
			mlog.Warn(ctx, "batch update manifest failed", mlog.Err(err))
			return err
		}
		// The SegmentMeta mutation is committed (manifest versions advanced
		// for V3 items); reconcile the DataView snapshot asynchronously so
		// consumers observe the new manifest versions. V2 column-group
		// updates do not touch the manifest, so only V3 items trigger.
		if v3Count > 0 {
			c.Meta.RecomputeDataView(ctx, collectionID)
		}
		meta.NotifySegmentIndexBuild(segmentIDs...)
	}
	mlog.Info(ctx, "batch update manifest handled",
		mlog.Int("itemCount", len(body.GetItems())),
		mlog.Int("v3Count", v3Count),
		mlog.Int("v2Count", v2Count))
	return nil
}
