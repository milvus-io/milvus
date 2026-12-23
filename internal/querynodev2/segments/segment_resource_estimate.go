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

package segments

import (
	"context"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// prepareFinalEstimateInput supplies manifest sizes only to the final
// estimator. FinalizeLoad consumes this temporary copy without installing it on
// the segment, so native loading and loaded-binlog accounting keep their inputs.
func prepareFinalEstimateInput(ctx context.Context, collection *Collection, info *querypb.SegmentLoadInfo) (*querypb.SegmentLoadInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	schema := collection.Schema()
	if info.GetStorageVersion() != storage.StorageV3 || info.GetLevel() == datapb.SegmentLevel_L0 || typeutil.IsExternalCollection(schema) {
		return info, nil
	}
	// QueryView preparation owns this revision through base finalization. Do
	// not fall back to an independent manifest read or silently cache zero.
	manifest := packed.LoadManifestFromContext(ctx, info.GetManifestPath())
	if manifest == nil {
		return nil, merr.WrapErrServiceInternalMsg("segment %d has no matching load manifest for final resource estimation", info.GetSegmentID())
	}
	textStats, _, err := packed.NewStatsResolverFromLoadInfo(info).WithManifest(manifest).TextAndJSONIndexStats()
	if err != nil {
		return nil, err
	}
	prepared := proto.Clone(info).(*querypb.SegmentLoadInfo)
	// V3 PK loading uses the manifest even if stale explicit stats are present.
	// Its memory_size describes the selected compound file (or all individual
	// files), not Statistics.StatsBinlogSize, which can also include BM25.
	prepared.Statslogs = nil
	if paramtable.Get().CommonCfg.BloomFilterEnabled.GetAsBool() {
		pk, err := typeutil.GetPrimaryFieldSchema(schema)
		if err != nil {
			return nil, err
		}
		paths, size := manifest.BloomFilterMetadata(pk.GetFieldID())
		if len(paths) > 0 && size > 0 {
			// This is the final logical footprint, so lazy and eager filters
			// both count. First-use admission and actual charging stay separate.
			prepared.Statslogs = []*datapb.FieldBinlog{{
				FieldID: pk.GetFieldID(),
				Binlogs: []*datapb.Binlog{{MemorySize: size}},
			}}
		}
	}
	prepared.TextStatsLogs = make(map[int64]*datapb.TextIndexStats)
	for _, field := range typeutil.GetAllFieldSchemas(schema) {
		id := field.GetFieldID()
		// Explicit LoadScope dependencies cannot expand the required fields.
		// Preload hints do not determine whether a text index is retained.
		if collection.schemaOwner != nil && !common.IsSystemField(id) && !collection.loadFields.Contain(id) {
			continue
		}
		// Match SegmentLoadInfo::ComputeDiffTextIndexes for restored struct
		// children whose manifest can still contain an ineligible text index.
		if field.GetDataType() == schemapb.DataType_Array && field.GetElementType() == schemapb.DataType_VarChar &&
			typeutil.IsStructSubField(field.GetName()) && !typeutil.IsTextMatchEnabled(field) {
			continue
		}
		if stats := textStats[id]; stats != nil {
			prepared.TextStatsLogs[id] = &datapb.TextIndexStats{
				FieldID:                   id,
				BuildID:                   stats.GetBuildID(),
				Version:                   stats.GetVersion(),
				MemorySize:                stats.GetMemorySize(),
				LogSize:                   stats.GetLogSize(),
				CurrentScalarIndexVersion: stats.GetCurrentScalarIndexVersion(),
			}
		}
	}
	return prepared, nil
}
