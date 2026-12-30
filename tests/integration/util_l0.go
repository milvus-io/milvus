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

package integration

import (
	"context"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

// RepackTestL0 re-encodes a single-row Int64 test fixture in place. The caller
// must suspend compaction and finish this before exposing the fixture to readers.
func (s *MiniClusterSuite) RepackTestL0(ctx context.Context, segment *datapb.SegmentInfo) {
	s.Require().Empty(segment.GetManifestPath())
	s.Require().Len(segment.GetDeltalogs(), 1)
	s.Require().Len(segment.Deltalogs[0].Binlogs, 1)
	file := segment.Deltalogs[0].Binlogs[0]
	cm := s.Cluster.ChunkManager
	key := metautil.BuildDeltaLogPath(s.Cluster.RootPath(), segment.CollectionID, segment.PartitionID, segment.ID, file.LogID)
	header, err := cm.ReadAt(ctx, key, 0, 4)
	s.Require().NoError(err)
	s.Require().Equal(uint32(storage.MagicNumber), common.Endian.Uint32(header))
	const pk = schemapb.DataType_Int64
	r, err := storage.NewDeltalogReader(ctx, pk, []string{key}, storage.WithDownloader(cm.MultiRead))
	s.Require().NoError(err)
	defer r.Close()
	rec, err := r.Next()
	s.Require().NoError(err)
	s.Require().Equal(1, rec.Len())
	w, err := storage.NewDeltalogWriter(ctx, segment.CollectionID, segment.PartitionID, segment.ID, file.LogID,
		pk, key, storage.WithVersion(storage.StorageV2), storage.WithStorageConfig(packed.CreateStorageConfig()))
	s.Require().NoError(err)
	s.Require().NoError(w.Write(rec))
	s.Require().NoError(w.Close())
	header, err = cm.ReadAt(ctx, key, 0, 4)
	s.Require().NoError(err)
	s.Require().Equal("PAR1", string(header))
}
