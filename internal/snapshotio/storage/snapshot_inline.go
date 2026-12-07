// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package storage

import (
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	snapshotio "github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
)

// InlineV3Segments indexes the existing inline metadata for repeated segment lookups.
func (s *SnapshotData) InlineV3Segments() map[int64]*datapb.SnapshotSegmentMeta {
	if s == nil {
		return nil
	}
	return snapshotio.InlineV3Segments(s.StorageManifests)
}

func canInlineV3Segment(segment *datapb.SegmentDescription) bool {
	return snapshotio.CanInlineV3Segment(segment)
}

func inlineV3SegmentMeta(segment *datapb.SegmentDescription, channelIndexes map[string]int32) *datapb.SnapshotSegmentMeta {
	return snapshotio.InlineV3SegmentMeta(segment, channelIndexes)
}
