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

package compactor

import (
	"path"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/datanode/taskcost"
	"github.com/milvus-io/milvus/internal/flushcommon/io"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestL0MixedDeltalogCompaction(t *testing.T) {
	paramtable.Init()
	for _, pk := range []storage.PrimaryKey{storage.NewInt64PrimaryKey(42), storage.NewVarCharPrimaryKey("k42")} {
		for _, order := range []string{"legacy-first", "packed-first", "corrupt-last"} {
			t.Run(pk.Type().String()+"/"+order, func(t *testing.T) {
				compactMixedDeltalogs(t, pk, order)
			})
		}
	}
}

func compactMixedDeltalogs(t *testing.T, pk storage.PrimaryKey, order string) {
	ctx := t.Context()
	root := t.TempDir()
	pt := paramtable.Get()
	defer pt.CommonCfg.StorageType.SwapTempValue(pt.CommonCfg.StorageType.SwapTempValue("local"))
	defer pt.LocalStorageCfg.Path.SwapTempValue(pt.LocalStorageCfg.Path.SwapTempValue(root))
	defer pt.DataNodeCfg.DeltalogFormat.SwapTempValue(pt.DataNodeCfg.DeltalogFormat.SwapTempValue("json"))
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	params := compaction.GenParams()
	cfg := params.StorageConfig
	plan := &datapb.CompactionPlan{
		PlanID: 1, Type: datapb.CompactionType_Level0DeleteCompaction,
		ReadBasisBytes: 64 << 20, PreAllocatedLogIDs: &datapb.IDRange{Begin: 200, End: 220},
		Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
			{FieldID: 100, DataType: pk.Type(), IsPrimaryKey: true},
		}},
	}
	// Use the same PK with distinct timestamps so dropping a file, taking
	// only the maximum or replaying a prefix all change the expected output.
	timestamps := []uint64{100, 120, 140}
	for i, format := range []string{"json", "parquet", "packed"} {
		segmentID := int64(10 + i)
		file := metautil.BuildDeltaLogPath(root, 1, 2, segmentID, 101)
		version := storage.StorageV1
		if format == "packed" {
			version = storage.StorageV2
		} else {
			pt.DataNodeCfg.DeltalogFormat.SwapTempValue(format)
		}
		w, err := storage.NewDeltalogWriter(ctx, 1, 2, segmentID, 101, pk.Type(), file,
			storage.WithVersion(version), storage.WithStorageConfig(cfg), storage.WithUploader(cm.MultiWrite))
		require.NoError(t, err)
		rec, _, _, err := storage.BuildDeleteRecord([]storage.PrimaryKey{pk}, timestamps[i:i+1])
		require.NoError(t, err)
		require.NoError(t, w.Write(rec))
		rec.Release()
		require.NoError(t, w.Close())
		if order == "corrupt-last" && format == "packed" {
			b, err := cm.Read(ctx, file)
			require.NoError(t, err)
			require.NoError(t, cm.Write(ctx, file, b[:len(b)-4]))
		}
		plan.SegmentBinlogs = append(plan.SegmentBinlogs, &datapb.CompactionSegmentBinlogs{
			CollectionID: 1, PartitionID: 2, SegmentID: segmentID, Level: datapb.SegmentLevel_L0,
			Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogID: 101, EntriesNum: 1}}}},
		})
	}
	if order == "packed-first" {
		slices.Reverse(plan.SegmentBinlogs)
		slices.Reverse(timestamps)
	}
	pt.DataNodeCfg.DeltalogFormat.SwapTempValue("json")
	var data storage.FieldData
	if pk.Type() == schemapb.DataType_Int64 {
		data = &storage.Int64FieldData{Data: []int64{42}}
	} else {
		data = &storage.StringFieldData{Data: []string{"k42"}}
	}
	sw := &storage.StatsWriter{}
	require.NoError(t, sw.GenerateByData(100, pk.Type(), data))
	base := path.Join(root, "insert_log/1/2/30")
	for i, v := range []int64{storage.StorageV1, storage.StorageV2, storage.StorageV3} {
		target := &datapb.CompactionSegmentBinlogs{
			CollectionID: 1, PartitionID: 2, SegmentID: 28 + int64(i), Level: datapb.SegmentLevel_L1, StorageVersion: v,
		}
		if v == storage.StorageV3 {
			bf := path.Join(base, "_stats/bloom_filter.100/102")
			require.NoError(t, cm.Write(ctx, bf, sw.GetBuffer()))
			manifest, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(base, packed.ManifestEarliest), cfg,
				&packed.ManifestUpdates{Stats: []packed.StatEntry{{Key: "bloom_filter.100", Files: []string{bf}}}})
			require.NoError(t, err)
			target.Manifest = manifest
		} else {
			bf := metautil.BuildStatsLogPath(root, 1, 2, target.SegmentID, 100, 102)
			require.NoError(t, cm.Write(ctx, bf, sw.GetBuffer()))
			target.Field2StatslogPaths = []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 102}}}}
		}
		plan.SegmentBinlogs = append(plan.SegmentBinlogs, target)
	}
	// Let the first input open actual output writers before the final
	// file fails. Staged plans defer opening them until after the scan.
	if order == "corrupt-last" {
		threshold := &pt.CommonCfg.WriterMemorySizeInMB
		defer threshold.SwapTempValue(threshold.SwapTempValue("1"))
		require.False(t, taskcost.NewBudget(plan.ReadBasisBytes).Writers(3, false).Stage)
	}
	task := NewLevelZeroCompactionTask(ctx, io.NewBinlogIO(cm), cm, plan, params)
	result, err := task.Compact()
	if order == "corrupt-last" {
		require.Error(t, err)
		require.Nil(t, result)
		for id := int64(200); id < 203; id++ {
			require.NoFileExists(t, metautil.BuildDeltaLogPathV3(base, id))
			for _, segment := range []int64{28, 29} {
				require.NoFileExists(t, metautil.BuildDeltaLogPath(root, 1, 2, segment, id))
			}
		}
		return
	}
	require.NoError(t, err)
	require.Len(t, result.Segments, 3)
	for _, segment := range result.Segments {
		require.Len(t, segment.Deltalogs, 1)
		require.Len(t, segment.Deltalogs[0].Binlogs, 1)
		log := segment.Deltalogs[0].Binlogs[0]
		require.EqualValues(t, 3, log.EntriesNum)
		require.EqualValues(t, 100, log.TimestampFrom)
		require.EqualValues(t, 140, log.TimestampTo)
		header, err := cm.ReadAt(ctx, log.LogPath, 0, 4)
		require.NoError(t, err)
		v := storage.StorageV1
		if segment.GetSegmentID() == 30 {
			require.Equal(t, metautil.BuildDeltaLogPathV3(base, log.LogID), log.LogPath)
			require.Equal(t, "PAR1", string(header))
			v = storage.StorageV2
		} else {
			require.Equal(t, uint32(storage.MagicNumber), common.Endian.Uint32(header))
		}
		reader, err := storage.NewDeltalogReader(ctx, pk.Type(), []string{log.LogPath},
			storage.WithVersion(v), storage.WithStorageConfig(cfg), storage.WithDownloader(cm.MultiRead))
		require.NoError(t, err)
		got := &storage.DeleteData{}
		err = storage.VisitDeltalog(ctx, reader, pk.Type(), func(batch *storage.DeleteBatch) error {
			batch.AppendBatchTo(got)
			return nil
		})
		require.NoError(t, reader.Close())
		require.NoError(t, err)
		require.Equal(t, timestamps, got.Tss)
		require.Equal(t, []storage.PrimaryKey{pk, pk, pk}, got.Pks)
	}
}
