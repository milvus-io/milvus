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
	"fmt"

	"github.com/milvus-io/milvus/pkg/v3/util"
)

// BuildIndexKey returns the key of a field index record (IndexType).
func BuildIndexKey(collectionID, indexID int64) string {
	return fmt.Sprintf("%s/%d/%d", util.FieldIndexPrefix, collectionID, indexID)
}

// BuildSegmentIndexKey returns the key of a segment index record
// (SegmentIndexType).
func BuildSegmentIndexKey(collectionID, partitionID, segmentID, buildID int64) string {
	return fmt.Sprintf("%s/%d/%d/%d/%d", util.SegmentIndexPrefix, collectionID, partitionID, segmentID, buildID)
}

func buildSnapshotKey(collectionID, snapshotID int64) string {
	return fmt.Sprintf("%s/%d/%d", SnapshotPrefix, collectionID, snapshotID)
}

func buildSnapshotPayloadKey(collectionID, snapshotID int64) string {
	return fmt.Sprintf("%s/%d/%d", SnapshotPayloadPrefix, collectionID, snapshotID)
}
