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

	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// CollectPlannedReadUsage counts planned column references on the pinned
// QueryView segments. Measure before evaluating the expression, so
// short-circuiting and empty results leave the usage unchanged.
func CollectPlannedReadUsage(ctx context.Context, selected []Segment, fields []int64) (*internalpb.QueryReadUsage, error) {
	usage := &internalpb.QueryReadUsage{}
	if len(fields) == 0 {
		return usage, nil
	}
	for _, segment := range selected {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		switch segment := segment.(type) {
		case *sealedReadState:
			for _, fieldID := range fields {
				size := segment.fieldSizes.GetFields()[fieldID]
				if size == nil {
					return nil, missingQueryFieldSize(segment, fieldID)
				}
				if err := querymeter.AddColumn(usage, fieldID, size.GetPayloadBytes(), size.GetValidityBits()); err != nil {
					return nil, err
				}
			}
		case *viewQueryGrowingSegment:
			payload, validity := segcore.GrowingFieldLogicalSizes(segment.csegment, fields)
			for _, fieldID := range fields {
				bytes, ok := payload[fieldID]
				if !ok {
					return nil, missingQueryFieldSize(segment, fieldID)
				}
				if err := querymeter.AddColumn(usage, fieldID, bytes, validity[fieldID]); err != nil {
					return nil, err
				}
			}
		default:
			return nil, merr.WrapErrServiceInternalMsg("unsupported QueryView segment %d (%T) for read usage", segment.ID(), segment)
		}
	}
	return usage, nil
}

func sealedQueryFieldSizes(info *querypb.SegmentLoadInfo) *datapb.FieldLogicalSizes {
	if info.GetStorageVersion() != storage.StorageV3 || info.GetLevel() == datapb.SegmentLevel_L0 {
		return nil
	}
	sizes := info.GetStats().GetFieldLogicalSizes()
	if !storage.FieldLogicalSizesCoverManifest(sizes, info.GetNumOfRows(), info.GetFieldLogicalSizesManifest(), info.GetManifestPath()) {
		return nil
	}
	return sizes
}

func missingQueryFieldSize(segment Segment, fieldID int64) error {
	return merr.WrapErrServiceInternalMsg("missing logical size for field %d in segment %d", fieldID, segment.ID())
}
