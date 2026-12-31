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

package gc

import (
	"os"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/snapshot"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestPackedL0OrphanGC(t *testing.T) {
	paramtable.Init()
	ctx := t.Context()
	root := t.TempDir()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root}
	segment := &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
		CollectionID: 1, PartitionID: 2, ID: 3, Level: datapb.SegmentLevel_L0, State: commonpb.SegmentState_Flushed,
		Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogID: 102}}}},
	}}
	sm := &snapshot.SnapshotMeta{}
	mt := &meta.Meta{MetaStore: metacache.NewMetaStore(nil), Segments: meta.NewSegmentsInfoWithSegments(map[int64]*meta.SegmentInfo{3: segment})}
	mt.CompactionProtection = sm
	defer mockey.Mock((*snapshot.SnapshotMeta).IsSegmentGCBlocked).Return(false).Build().UnPatch()
	pool := conc.NewPool[struct{}](1)
	defer pool.Release()
	gc := &GarbageCollector{Meta: mt, Option: GcOption{Cli: cm, MissingTolerance: time.Hour, RemoveObjectPool: pool, SnapshotMeta: sm}}
	record, _, _, err := storage.BuildDeleteRecord([]storage.PrimaryKey{storage.NewInt64PrimaryKey(42)}, []uint64{100})
	require.NoError(t, err)
	defer record.Release()
	old := time.Now().Add(-2 * time.Hour)
	for _, id := range []int64{101, 102, 103} {
		key := metautil.BuildDeltaLogPath(root, 1, 2, 3, id)
		w, err := storage.NewDeltalogWriter(ctx, 1, 2, 3, id, schemapb.DataType_Int64, key, storage.WithVersion(storage.StorageV2), storage.WithStorageConfig(cfg))
		require.NoError(t, err)
		require.NoError(t, w.Write(record))
		require.NoError(t, w.Close())
		if id != 103 {
			require.NoError(t, os.Chtimes(key, old, old))
		}
	}
	gc.RecycleUnusedBinlogFiles(ctx)
	require.NoFileExists(t, metautil.BuildDeltaLogPath(root, 1, 2, 3, 101), "failed attempt past the grace period")
	require.FileExists(t, metautil.BuildDeltaLogPath(root, 1, 2, 3, 102), "registered retry")
	require.FileExists(t, metautil.BuildDeltaLogPath(root, 1, 2, 3, 103), "an unregistered upload is protected during the grace period")
}
