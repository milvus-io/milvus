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

//go:build test && dynamic

package cmek

import (
	"context"

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/tests/integration/cmek/inspector"
)

func (s *RawDataSuite) InspectRawObjects(ctx context.Context, segments []*datapb.SegmentInfo, collectionID int64) {
	objects, err := inspector.LocateRawDataV2(s.Cluster.RootPath(), segments)
	s.Require().NoError(err)
	s.Require().NotEmpty(objects)
	reader := inspector.ObjectReader{ChunkManager: s.Cluster.ChunkManager}
	for _, object := range objects {
		raw, readErr := reader.Read(ctx, inspector.Object{Path: object.Path})
		s.Require().NoError(readErr, "collection=%d segment=%d field=%d path=%s storage_version=%d",
			object.CollectionID, object.SegmentID, object.FieldID, object.Path, object.StorageVersion)
		_, inspectErr := inspector.InspectEncryptedParquet(raw, s.EZID, collectionID)
		s.Require().NoError(inspectErr,
			"collection=%d segment=%d field=%d path=%s storage_version=%d",
			object.CollectionID, object.SegmentID, object.FieldID, object.Path, object.StorageVersion)
	}
}
