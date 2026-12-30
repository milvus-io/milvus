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
	"bytes"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// installReportedStats adopts the absolute statistics of an insert output while
// smoothly stripping any deprecated FieldLogicalSizes reported by older nodes
// during rolling upgrades.
func (m *Meta) installReportedStats(segment *datapb.SegmentInfo, stats *datapb.Statistics) error {
	segment.Stats = copyStatistics(stats)
	// Rolling-upgrade backfill: older DataNodes may ship non-nil Stats that
	// predate LoadResource (pre-8cbb7e0dda9) or Formats (pre-6b0e121e939) while
	// still sending full Binlogs. Derive those missing fields onto the copied
	// Stats before catalog persistence and V3 metacache normalization discard
	// runtime Binlogs.
	if segment.Stats != nil && len(segment.GetBinlogs()) > 0 {
		needLoadResource := len(segment.Stats.GetLoadResource().GetColumnGroups()) == 0
		needFormats := len(segment.Stats.GetFormats()) == 0 && storage.BinlogsHaveAnyFormat(segment.GetBinlogs())
		if needLoadResource || needFormats {
			rebuilt := storage.BuildStatsFromFieldBinlogs(segment.GetBinlogs(), nil, nil, nil)
			if needLoadResource {
				segment.Stats.LoadResource = rebuilt.GetLoadResource()
			}
			if needFormats {
				segment.Stats.Formats = rebuilt.GetFormats()
			}
		}
	}
	ClearFieldLogicalSizes(segment)
	return nil
}

// ClearFieldLogicalSizes clears the deprecated per-field logical size fields
// from segment in place.
func ClearFieldLogicalSizes(segment *datapb.SegmentInfo) {
	if segment == nil {
		return
	}
	if segment.GetStats() != nil {
		segment.Stats.FieldLogicalSizes = nil //nolint:staticcheck // clear deprecated field
	}
	segment.FieldLogicalSizesManifest = "" //nolint:staticcheck // clear deprecated field
}

// moveFieldLogicalSizes advances ManifestPath and clears deprecated logical
// size fields.
func moveFieldLogicalSizes(segment *datapb.SegmentInfo, manifest string) {
	segment.ManifestPath = manifest
	ClearFieldLogicalSizes(segment)
}

// saveBinlogCoverage compares the *reported* checkpoint and manifest with the
// committed pair, not just the resulting SegmentInfo: the incremental operator
// ignores an old checkpoint and would otherwise make a stale report look current.
func saveBinlogCoverage(current *datapb.SegmentInfo, req *datapb.SaveBinlogPathsRequest) (cp *datapb.CheckPoint, sameManifest, stale bool, err error) {
	for _, check := range req.GetCheckPoints() {
		if check.GetSegmentID() != current.GetID() || check.GetPosition() == nil {
			continue
		}
		if cp != nil && !proto.Equal(cp, check) {
			return nil, false, false, merr.WrapErrDataIntegrityMsg("conflicting checkpoints for segment %d", current.GetID())
		}
		cp = check
	}
	if cp != nil && cp.GetPosition().GetTimestamp() < current.GetDmlPosition().GetTimestamp() {
		return cp, false, true, nil
	}
	if manifest := req.GetManifestPath(); manifest != "" && current.GetManifestPath() != "" {
		cmp, err := packed.CompareManifestPath(manifest, current.GetManifestPath())
		if err == nil {
			if cmp < 0 {
				return cp, false, true, nil
			}
			sameManifest = cmp == 0
		}
	}
	if cp != nil {
		position := cp.GetPosition()
		previous := current.GetDmlPosition()
		sameTick := previous != nil && position.GetTimestamp() == previous.GetTimestamp()
		if sameTick && len(position.GetMsgID()) != 0 && len(previous.GetMsgID()) != 0 && !bytes.Equal(position.GetMsgID(), previous.GetMsgID()) {
			return nil, false, false, merr.WrapErrDataIntegrityMsg("conflicting checkpoint positions for segment %d at timestamp %d", current.GetID(), position.GetTimestamp())
		}
		if cp.GetNumOfRows() < 0 || (cp.GetNumOfRows() > 0 && cp.GetNumOfRows() != current.GetNumOfRows() && (cp.GetNumOfRows() < current.GetNumOfRows() || sameManifest || sameTick)) {
			return nil, false, false, merr.WrapErrDataIntegrityMsg("conflicting cumulative row counts for segment %d: committed %d, reported %d", current.GetID(), current.GetNumOfRows(), cp.GetNumOfRows())
		}
	}
	return cp, sameManifest, false, nil
}

// UpdateSaveBinlogStats runs after the row-count, binlog and manifest operators,
// under the same writer lock. Other Statistics fields keep their existing
// wholesale/array-fallback semantics, while deprecated FieldLogicalSizes from
// older nodes are smoothly discarded without failing the request.
func UpdateSaveBinlogStats(req *datapb.SaveBinlogPathsRequest) UpdateOperator {
	return func(pack *UpdateSegmentPack) bool {
		id := req.GetSegmentID()
		segment := pack.Get(id)
		if segment == nil {
			return false
		}
		if segment.GetStorageVersion() != storage.StorageV3 || segment.GetLevel() == datapb.SegmentLevel_L0 {
			return UpdateSegmentStats(id, req.GetStats())(pack)
		}
		current := pack.Peek(id)
		if current.GetState() == commonpb.SegmentState_Flushed && !req.GetDropped() {
			return pack.Fail(errIgnoredSegmentMetaOperation)
		}
		_, _, stale, err := saveBinlogCoverage(current.SegmentInfo, req)
		if err != nil {
			return pack.Fail(err)
		}
		if stale {
			return pack.Fail(errIgnoredSegmentMetaOperation)
		}
		return UpdateSegmentStats(id, req.GetStats())(pack)
	}
}
