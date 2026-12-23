package compactor

import (
	"context"
	"fmt"
	"io"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/compaction"
	binlogio "github.com/milvus-io/milvus/internal/flushcommon/io"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/materializedview"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type backfillFixture struct {
	plan   *datapb.CompactionPlan
	params compaction.Params
	files  binlogio.BinlogIO
}

func newBackfillFixture(t *testing.T, version int64, pkType schemapb.DataType) *backfillFixture {
	t.Helper()
	paramtable.Init()
	root := t.TempDir()
	initcore.CleanArrowFileSystem()
	require.NoError(t, initcore.InitLocalArrowFileSystem(root))
	t.Cleanup(initcore.CleanArrowFileSystem)
	params := compaction.GenParams()
	params.StorageConfig = &indexpb.StorageConfig{StorageType: "local", RootPath: root}
	params.StorageVersion = version
	params.UseLoonFFI = version == storage.StorageV3
	params.StorageFormat = "parquet"
	if params.UseLoonFFI {
		params.StorageFormat = "vortex"
	}

	info := materializedview.NewTestDefinition(11, 22, 111, 222)
	info.Meta.CreateTimetick = 12
	info.Meta.Shards = []*etcdpb.MaterializedViewShard{
		{PhysicalChannel: "p", CreateTimetick: 10},
		{PhysicalChannel: "q", Offset: 1, CreateTimetick: 100},
	}
	info.Meta.SourceBinding.SourceFieldIds = map[string]int64{"id": 100, "score": 101, "vec": 102, "note": 103}
	info.QueryDefinition.Filter = "score >= 5"
	info.QueryDefinition.OutputFields = []string{"vec", "id", "note"}
	id := info.Schema.Fields[0]
	id.DataType = pkType
	if pkType == schemapb.DataType_VarChar {
		id.TypeParams = []*commonpb.KeyValuePair{{Key: "max_length", Value: "128"}}
	}
	vector := &schemapb.FieldSchema{FieldID: 102, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "2"}}}
	note := &schemapb.FieldSchema{FieldID: 103, Name: "note", DataType: schemapb.DataType_VarChar, Nullable: true, TypeParams: []*commonpb.KeyValuePair{{Key: "max_length", Value: "128"}}}
	source := typeutil.AppendSystemFields(&schemapb.CollectionSchema{Name: "source", Fields: []*schemapb.FieldSchema{
		id, {FieldID: 101, Name: "renamed_score", DataType: schemapb.DataType_Int64, Nullable: true}, vector, note,
	}})
	source.Fields[0].Name = "renamed_id"
	id.FieldID, vector.FieldID, note.FieldID = 110, 112, 113
	info.Schema.Fields = []*schemapb.FieldSchema{vector, id, note}
	info.Schema = typeutil.AppendSystemFields(info.Schema)
	plan := &datapb.CompactionPlan{
		PlanID: 700, Type: datapb.CompactionType_MaterializedViewBackfillCompaction, Schema: source,
		Channel: "q_22v1", TotalRows: 10, BeginLogID: 9000,
		PreAllocatedLogIDs:       &datapb.IDRange{Begin: 9000, End: 9100},
		PreAllocatedSegmentIDs:   &datapb.IDRange{Begin: 800, End: 801},
		MaterializedViewBackfill: &datapb.MaterializedViewBackfillPlan{MaterializedView: info, TransformStartAfterTimetick: 30},
		SegmentBinlogs: []*datapb.CompactionSegmentBinlogs{
			{SegmentID: 501, Level: datapb.SegmentLevel_L1, PartitionID: 111, StorageVersion: version},
			{SegmentID: 502, Level: datapb.SegmentLevel_L0, PartitionID: 111, StorageVersion: storage.StorageV2},
			{SegmentID: 503, Level: datapb.SegmentLevel_L0, PartitionID: common.AllPartitionsID, StorageVersion: storage.StorageV2},
		},
	}
	for _, s := range plan.SegmentBinlogs {
		s.InsertChannel, s.CollectionID = "q_11v1", 11
	}
	return &backfillFixture{plan: plan, params: params, files: binlogio.NewBinlogIO(storage.NewLocalChunkManager(objectstorage.RootPath(root)))}
}

func (f *backfillFixture) key(id int64) storage.PrimaryKey {
	if f.plan.Schema.Fields[0].DataType == schemapb.DataType_VarChar {
		return storage.NewVarCharPrimaryKey(fmt.Sprintf("key-%d", id))
	}
	return storage.NewInt64PrimaryKey(id)
}

func (f *backfillFixture) addDelta(t *testing.T, s *datapb.CompactionSegmentBinlogs, logID int64, ids []int64, times []uint64) {
	t.Helper()
	cfg := f.params.StorageConfig
	version := storage.StorageV1
	path := metautil.BuildDeltaLogPath(cfg.RootPath, s.CollectionID, s.PartitionID, s.SegmentID, logID)
	if s.Manifest != "" {
		version = storage.StorageV2
		base, _, err := packed.UnmarshalManifestPath(s.Manifest)
		require.NoError(t, err)
		path = metautil.BuildDeltaLogPathV3(base, logID)
	}
	keys := make([]storage.PrimaryKey, len(ids))
	for i, id := range ids {
		keys[i] = f.key(id)
	}
	record, _, _, err := storage.BuildDeleteRecord(keys, times)
	require.NoError(t, err)
	defer record.Release()
	writer, err := storage.NewDeltalogWriter(context.Background(), s.CollectionID, s.PartitionID, s.SegmentID, logID, keys[0].Type(), path,
		storage.WithVersion(version), storage.WithStorageConfig(cfg), storage.WithUploader(f.files.Upload))
	require.NoError(t, err)
	require.NoError(t, writer.Write(record))
	require.NoError(t, writer.Close())
	if s.Manifest != "" {
		s.Manifest, err = packed.AddDeltaLogsToManifest(s.Manifest, cfg, []packed.DeltaLogEntry{{Path: path, NumEntries: int64(len(ids))}})
		require.NoError(t, err)
		return
	}
	s.Deltalogs = append(s.Deltalogs, &datapb.FieldBinlog{Binlogs: []*datapb.Binlog{{LogID: logID, EntriesNum: int64(len(ids))}}})
}

func (f *backfillFixture) writeSource(t *testing.T) {
	t.Helper()
	base := f.plan.SegmentBinlogs[0]
	data, err := storage.NewInsertData(f.plan.Schema)
	require.NoError(t, err)
	for i, id := range []int64{10, 20, 30, 30, 40, 50, 60, 70, 80, 90} {
		row := map[int64]any{
			0: int64(1000 + i), 1: []int64{10, 14, 40, 50, 16, 22, 100, 101, 35, 50}[i],
			100: f.key(id).GetValue(), 101: int64(9), 102: []float32{float32(i), float32(id)}, 103: fmt.Sprint(id),
		}
		switch id {
		case 50:
			row[103] = nil
		case 80:
			row[101] = int64(1)
		case 90:
			row[101] = nil
		}
		require.NoError(t, data.Append(row))
	}
	reader, err := storage.NewInsertDataRecordReader(data, f.plan.Schema)
	require.NoError(t, err)
	defer reader.Close()
	record, err := reader.Next()
	require.NoError(t, err)
	opts := []storage.RwOption{
		storage.WithVersion(base.StorageVersion), storage.WithUseLoonFFI(f.params.UseLoonFFI),
		storage.WithStorageConfig(f.params.StorageConfig), storage.WithUploader(f.files.Upload), storage.WithWriterFormat(f.params.StorageFormat),
	}
	if fields := compaction.GetTEXTFieldIDsFromSchema(f.plan.Schema); len(fields) > 0 {
		lob := compaction.NewLOBCompactionContext()
		lob.ForceRewriteAllAcrossPartitionBases(fields)
		partition := storage.SegmentPartitionBasePath(f.params.StorageConfig.RootPath, base.CollectionID, base.PartitionID)
		opts = append(opts, storage.WithTextColumnConfigs(lob.GetTextColumnConfigs(partition, 1, 1<<20, 1<<20)))
	}
	writer, err := storage.NewBinlogRecordWriter(context.Background(), base.CollectionID, base.PartitionID, base.SegmentID,
		f.plan.Schema, allocator.NewLocalAllocator(1000, 2000), 1<<20, f.plan.TotalRows, opts...)
	require.NoError(t, err)
	require.NoError(t, writer.Write(record))
	require.NoError(t, writer.Close())
	logs, _, _, manifest, _ := writer.GetLogs()
	base.Manifest = manifest
	if manifest == "" {
		base.FieldBinlogs = storage.SortFieldBinlogs(logs)
		require.NoError(t, binlog.CompressFieldBinlogs(base.FieldBinlogs))
	}
	// Attached deletes below C still apply. A newer revision deletes key 20.
	f.addDelta(t, base, 2001, []int64{10, 20}, []uint64{20, 105})
	if base.Manifest != "" {
		basePath, _, err := packed.UnmarshalManifestPath(base.Manifest)
		require.NoError(t, err)
		base.Manifest, err = packed.AddDeltaLogsToManifest(base.Manifest, f.params.StorageConfig, []packed.DeltaLogEntry{
			{Path: metautil.BuildDeltaLogPathV3(basePath, 2005), NumEntries: 0},
		})
		require.NoError(t, err)
		f.addDelta(t, proto.CloneOf(base), 2004, []int64{20}, []uint64{80})
	}
	// Ignore both endpoints and keep the equal-tick replacement of key 30.
	f.addDelta(t, f.plan.SegmentBinlogs[1], 2002, []int64{20, 30, 30, 50}, []uint64{30, 50, 120, 100})
	f.addDelta(t, f.plan.SegmentBinlogs[2], 2003, []int64{40}, []uint64{32})
}

func (f *backfillFixture) compact(t *testing.T) *datapb.CompactionPlanResult {
	t.Helper()
	before := proto.CloneOf(f.plan)
	task := NewMaterializedViewBackfillTask(context.Background(), f.files, f.plan, f.params)
	defer task.Complete()
	require.EqualValues(t, 22, task.GetCollection())
	require.Equal(t, f.plan.Type, task.GetCompactionType())
	result, err := task.Compact()
	require.NoError(t, err)
	require.True(t, proto.Equal(before, f.plan))
	require.Equal(t, datapb.CompactionTaskState_completed, result.State)
	require.Equal(t, f.plan.PlanID, result.PlanID)
	require.Equal(t, f.plan.Channel, result.Channel)
	require.EqualValues(t, 222, result.PartitionId)
	return result
}

func (f *backfillFixture) readTarget(t *testing.T, result *datapb.CompactionPlanResult) []map[int64]any {
	t.Helper()
	require.Len(t, result.Segments, 1)
	s := result.Segments[0]
	require.Equal(t, f.plan.PreAllocatedSegmentIDs.Begin, s.SegmentID)
	require.Equal(t, result.Channel, s.Channel)
	require.Equal(t, f.params.StorageVersion, s.StorageVersion)
	require.Empty(t, s.Deltalogs)
	require.Positive(t, s.Stats.GetStatsBinlogSize())
	require.Positive(t, s.Stats.GetInsertBinlogCount())
	if s.StorageVersion == storage.StorageV3 {
		base, version, err := packed.UnmarshalManifestPath(s.Manifest)
		require.NoError(t, err)
		require.Equal(t, storage.SegmentManifestBasePath(f.params.StorageConfig.RootPath, 22, 222, s.SegmentID), base)
		require.Positive(t, version)
		stats, err := packed.GetManifestStats(s.Manifest, f.params.StorageConfig)
		require.NoError(t, err)
		require.NotEmpty(t, stats)
		require.Contains(t, s.Stats.GetFormats(), "vortex")
	} else {
		require.Empty(t, s.Manifest)
		require.Len(t, s.Field2StatslogPaths, 1)
		log := s.Field2StatslogPaths[0].Binlogs[0]
		require.FileExists(t, metautil.BuildStatsLogPath(f.params.StorageConfig.RootPath, 22, 222, s.SegmentID, 110, log.LogID))
	}
	target := f.plan.MaterializedViewBackfill.MaterializedView.Schema
	reader, _, err := newCompactionSegmentRecordReader(context.Background(), &datapb.CompactionSegmentBinlogs{
		CollectionID: 22, PartitionID: result.PartitionId, SegmentID: s.SegmentID,
		StorageVersion: s.StorageVersion, FieldBinlogs: s.InsertLogs, Manifest: s.Manifest,
	}, target, f.params.StorageConfig, storage.WithVersion(s.StorageVersion), storage.WithStorageConfig(f.params.StorageConfig),
		storage.WithDownloader(f.files.Download), storage.WithCollectionID(22), storage.WithResolveTextLob())
	require.NoError(t, err)
	defer reader.Close()
	var rows []map[int64]any
	for {
		rec, err := reader.Next()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		data, err := storage.RecordToInsertData(rec, target, nil)
		require.NoError(t, err)
		for i := 0; i < rec.Len(); i++ {
			rows = append(rows, data.GetRow(i))
		}
	}
	require.EqualValues(t, s.NumOfRows, len(rows))
	return rows
}

func TestMaterializedViewBackfillStorage(t *testing.T) {
	for _, tc := range []struct {
		name           string
		source, target int64
		pk             schemapb.DataType
	}{
		{"vortex", storage.StorageV3, storage.StorageV3, schemapb.DataType_Int64},
		{"packed", storage.StorageV2, storage.StorageV2, schemapb.DataType_VarChar},
		{"legacy", storage.StorageV1, storage.StorageV2, schemapb.DataType_Int64},
		{"vortex to packed", storage.StorageV3, storage.StorageV2, schemapb.DataType_VarChar},
		{"packed to vortex", storage.StorageV2, storage.StorageV3, schemapb.DataType_Int64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newBackfillFixture(t, tc.source, tc.pk)
			f.writeSource(t)
			f.params.StorageVersion = tc.target
			f.params.UseLoonFFI = tc.target == storage.StorageV3
			f.params.StorageFormat = "parquet"
			if f.params.UseLoonFFI {
				f.params.StorageFormat = "vortex"
			}
			rows := f.readTarget(t, f.compact(t))
			require.Equal(t, []map[int64]any{
				{0: int64(1001), 1: int64(14), 110: f.key(20).GetValue(), 112: []float32{1, 20}, 113: "20"},
				{0: int64(1003), 1: int64(50), 110: f.key(30).GetValue(), 112: []float32{3, 30}, 113: "30"},
				{0: int64(1005), 1: int64(22), 110: f.key(50).GetValue(), 112: []float32{5, 50}, 113: nil},
			}, rows)
			f.plan.PreAllocatedSegmentIDs = &datapb.IDRange{Begin: 801, End: 802}
			f.plan.MaterializedViewBackfill.MaterializedView.QueryDefinition.Filter = "score > 1000"
			require.Empty(t, f.compact(t).Segments)
			require.NoDirExists(t, storage.SegmentManifestBasePath(f.params.StorageConfig.RootPath, 22, 222, 801))
		})
	}
}

func TestMaterializedViewBackfillImport(t *testing.T) {
	f := newBackfillFixture(t, storage.StorageV1, schemapb.DataType_Int64)
	f.writeSource(t)
	f.params.StorageVersion = storage.StorageV2
	base := f.plan.SegmentBinlogs[0]
	base.StorageVersion = storagecommon.StorageV1LegacyAlias
	base.CommitTimestamp = 45
	f.plan.SegmentBinlogs[2].CommitTimestamp = 46
	// Legacy plans can carry expanded paths and a definition without system columns.
	require.NoError(t, binlog.DecompressCompactionBinlogsWithRootPath(f.params.StorageConfig.RootPath, f.plan.SegmentBinlogs))
	info := f.plan.MaterializedViewBackfill.MaterializedView
	full := info.Schema
	info.Schema = &schemapb.CollectionSchema{Name: full.Name, Fields: full.Fields[:3]}
	result := f.compact(t)
	info.Schema = full
	rows := f.readTarget(t, result)
	var ids []int64
	for _, row := range rows {
		ids = append(ids, row[0].(int64))
		require.EqualValues(t, 45, row[1])
	}
	// The base import supersedes the attached delete at 20. The all-partition
	// L0 committed at 46 hides key 40 even though the file stores 32.
	require.Equal(t, []int64{1000, 1001, 1005, 1006, 1007}, ids)
}

func TestMaterializedViewBackfillRejectsInvalidInput(t *testing.T) {
	f := newBackfillFixture(t, storage.StorageV2, schemapb.DataType_Int64)
	f.writeSource(t)
	for name, invalidate := range map[string]func(*datapb.CompactionPlan){
		"no binding":     func(p *datapb.CompactionPlan) { p.MaterializedViewBackfill = nil },
		"unknown cursor": func(p *datapb.CompactionPlan) { p.MaterializedViewBackfill.TransformStartAfterTimetick = 0 },
		"wrong target":   func(p *datapb.CompactionPlan) { p.Channel = "q_11v1" },
		"source as target": func(p *datapb.CompactionPlan) {
			p.MaterializedViewBackfill.MaterializedView.Meta.MaterializedViewId = 11
		},
		"recycled segment":  func(p *datapb.CompactionPlan) { p.PreAllocatedSegmentIDs.Begin = 501 },
		"no log allocation": func(p *datapb.CompactionPlan) { p.PreAllocatedLogIDs = nil },
		"unknown partition": func(p *datapb.CompactionPlan) {
			p.SegmentBinlogs[0].PartitionID = 112
			p.SegmentBinlogs = p.SegmentBinlogs[:1]
		},
		"L0 from another collection": func(p *datapb.CompactionPlan) { p.SegmentBinlogs[1].CollectionID++ },
		"L0 from another shard":      func(p *datapb.CompactionPlan) { p.SegmentBinlogs[1].InsertChannel = "p_11v0" },
		"L0 from another partition":  func(p *datapb.CompactionPlan) { p.SegmentBinlogs[1].PartitionID++ },
		"second base":                func(p *datapb.CompactionPlan) { p.SegmentBinlogs[1].Level = datapb.SegmentLevel_L1 },
		"missing base":               func(p *datapb.CompactionPlan) { p.SegmentBinlogs = p.SegmentBinlogs[1:] },
		"missing L0 files":           func(p *datapb.CompactionPlan) { p.SegmentBinlogs[1].Deltalogs = nil },
		"missing base files":         func(p *datapb.CompactionPlan) { p.SegmentBinlogs[0].FieldBinlogs = nil },
		"missing column group":       func(p *datapb.CompactionPlan) { p.SegmentBinlogs[0].FieldBinlogs[0].Binlogs = nil },
		"missing delta ID":           func(p *datapb.CompactionPlan) { p.SegmentBinlogs[0].Deltalogs[0].Binlogs[0].LogID = 0 },
		"foreign delta": func(p *datapb.CompactionPlan) {
			p.SegmentBinlogs[0].Deltalogs[0].Binlogs[0].LogPath = "delta_log/11/112/501/2001"
		},
		"invalid path": func(p *datapb.CompactionPlan) { p.SegmentBinlogs[0].Deltalogs[0].Binlogs[0].LogPath = "bad" },
		"truncated L0": func(p *datapb.CompactionPlan) { p.SegmentBinlogs[1].Deltalogs[0].Binlogs[0].EntriesNum++ },
		"truncated base": func(p *datapb.CompactionPlan) {
			p.TotalRows++
			p.MaterializedViewBackfill.MaterializedView.QueryDefinition.Filter = "score > 1000"
		},
		"unknown storage":  func(p *datapb.CompactionPlan) { p.SegmentBinlogs[0].StorageVersion = 99 },
		"missing revision": func(p *datapb.CompactionPlan) { p.SegmentBinlogs[0].StorageVersion = storage.StorageV3 },
		"latest revision": func(p *datapb.CompactionPlan) {
			p.SegmentBinlogs[0].StorageVersion = storage.StorageV3
			p.SegmentBinlogs[0].Manifest = packed.MarshalManifestPath("insert_log/11/111/501", packed.ManifestLatest)
		},
		"foreign revision": func(p *datapb.CompactionPlan) {
			p.SegmentBinlogs[0].StorageVersion = storage.StorageV3
			p.SegmentBinlogs[0].Manifest = packed.MarshalManifestPath("insert_log/11/111/504", 2)
		},
		"invalid source encryption zone": func(p *datapb.CompactionPlan) {
			p.Schema.Properties = []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "bad"}}
		},
	} {
		t.Run(name, func(t *testing.T) {
			plan := proto.CloneOf(f.plan)
			invalidate(plan)
			task := NewMaterializedViewBackfillTask(context.Background(), f.files, plan, f.params)
			defer task.Complete()
			result, err := task.Compact()
			require.Error(t, err)
			require.Nil(t, result)
		})
	}
}

func TestMaterializedViewBackfillCancellation(t *testing.T) {
	f := newBackfillFixture(t, storage.StorageV2, schemapb.DataType_Int64)
	task := NewMaterializedViewBackfillTask(context.Background(), f.files, f.plan, f.params)
	require.Positive(t, getTaskSlotUsage(task))
	stopped := make(chan struct{})
	go func() {
		task.Stop()
		close(stopped)
	}()
	<-task.ctx.Done()
	projector, err := task.bind()
	require.NoError(t, err)
	require.ErrorIs(t, task.loadDeletes(projector), context.Canceled)
	result, err := task.Compact()
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, result)
	select {
	case <-stopped:
		t.Fatal("Stop returned before the worker drained")
	default:
	}
	task.Complete()
	<-stopped
}

func TestMaterializedViewBackfillText(t *testing.T) {
	f := newBackfillFixture(t, storage.StorageV3, schemapb.DataType_Int64)
	f.params.TextInlineThreshold = 1
	for _, field := range []*schemapb.FieldSchema{f.plan.Schema.Fields[3], f.plan.MaterializedViewBackfill.MaterializedView.Schema.Fields[2]} {
		field.DataType, field.TypeParams = schemapb.DataType_Text, nil
	}
	f.writeSource(t)
	incompatible := f.params
	incompatible.StorageVersion = storage.StorageV2
	task := NewMaterializedViewBackfillTask(context.Background(), f.files, f.plan, incompatible)
	defer task.Complete()
	_, err := task.Compact()
	require.ErrorContains(t, err, "TEXT output requires manifest storage")
	result := f.compact(t)
	lobs, err := packed.GetManifestLobFiles(result.Segments[0].Manifest, f.params.StorageConfig)
	require.NoError(t, err)
	require.NotEmpty(t, lobs)
	require.EqualValues(t, 113, lobs[0].FieldID)
	// Prove target readers no longer depend on the source partition's LOBs.
	require.NoError(t, os.RemoveAll(storage.SegmentPartitionBasePath(f.params.StorageConfig.RootPath, 11, 111)))
	rows := f.readTarget(t, result)
	require.Equal(t, "20", rows[0][113])
	require.Nil(t, rows[2][113])
}

func TestMaterializedViewBackfillUnreadableFiles(t *testing.T) {
	for _, tc := range []struct {
		name    string
		version int64
		remove  func(*backfillFixture) string
	}{
		{"attached delta", storage.StorageV3, func(f *backfillFixture) string {
			return metautil.BuildDeltaLogPathV3(storage.SegmentManifestBasePath(f.params.StorageConfig.RootPath, 11, 111, 501), 2001)
		}},
		{"insert", storage.StorageV2, func(f *backfillFixture) string {
			group := f.plan.SegmentBinlogs[0].FieldBinlogs[0]
			return metautil.BuildInsertLogPath(f.params.StorageConfig.RootPath, 11, 111, 501, group.FieldID, group.Binlogs[0].LogID)
		}},
		{"all partition delta", storage.StorageV2, func(f *backfillFixture) string {
			return metautil.BuildDeltaLogPath(f.params.StorageConfig.RootPath, 11, common.AllPartitionsID, 503, 2003)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newBackfillFixture(t, tc.version, schemapb.DataType_Int64)
			f.writeSource(t)
			require.NoError(t, os.Remove(tc.remove(f)))
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			task := NewMaterializedViewBackfillTask(ctx, f.files, f.plan, f.params)
			defer task.Complete()
			result, err := task.Compact()
			require.Error(t, err)
			require.Nil(t, result)
		})
	}
}

func TestMaterializedViewBackfillOutputOwnership(t *testing.T) {
	f := newBackfillFixture(t, storage.StorageV2, schemapb.DataType_Int64)
	task := NewMaterializedViewBackfillTask(context.Background(), f.files, f.plan, f.params)
	defer task.Complete()
	out := &datapb.CompactionSegment{
		Channel: f.plan.Channel, StorageVersion: storage.StorageV2, SegmentID: 501,
		InsertLogs: []*datapb.FieldBinlog{{FieldID: 110, Binlogs: []*datapb.Binlog{{}}}},
	}
	require.Error(t, task.finishSegment(out, 222))
	out.SegmentID = 800
	for _, path := range []string{
		"invalid",
		metautil.BuildInsertLogPath(f.params.StorageConfig.RootPath, 11, 111, 501, 110, 9000),
		metautil.BuildInsertLogPath(f.params.StorageConfig.RootPath, 22, 222, 800, 110, 9100),
	} {
		out.InsertLogs[0].Binlogs[0].LogPath = path
		require.Error(t, task.finishSegment(out, 222))
	}
	out.InsertLogs[0].Binlogs = nil
	require.Error(t, task.finishSegment(out, 222))
	out.Manifest = packed.MarshalManifestPath(storage.SegmentManifestBasePath(f.params.StorageConfig.RootPath, 11, 111, 501), 1)
	require.Error(t, task.finishSegment(out, 222))
	out.StorageVersion = storage.StorageV3
	require.Error(t, task.finishSegment(out, 222))
}

func TestMaterializedViewBackfillReadFailures(t *testing.T) {
	f := newBackfillFixture(t, storage.StorageV2, schemapb.DataType_Int64)
	task := NewMaterializedViewBackfillTask(context.Background(), f.files, f.plan, f.params)
	defer task.Complete()
	projector, err := task.bind()
	require.NoError(t, err)
	// Missing files can look like an empty stream even with no recorded count.
	for _, n := range []int64{0, 1} {
		reader, err := storage.NewInsertDataRecordReader(&storage.InsertData{}, f.plan.Schema)
		require.NoError(t, err)
		err = readBackfillRecords(t.Context(), reader, n, func(storage.Record) error { return nil })
		require.ErrorContains(t, err, "backfill read 0 rows")
	}
	for _, key := range []storage.PrimaryKey{storage.NewVarCharPrimaryKey("wrong type"), f.key(1)} {
		ts := uint64(5)
		if key.Type() == schemapb.DataType_Int64 {
			ts = 0
		}
		rec, _, _, err := storage.BuildDeleteRecord([]storage.PrimaryKey{key}, []uint64{ts})
		require.NoError(t, err)
		require.Error(t, applyBackfillDeletes(projector, rec, 0, 0))
		rec.Release()
	}
	f.writeSource(t)
	f.addDelta(t, f.plan.SegmentBinlogs[1], 2010, []int64{30}, []uint64{0})
	result, err := task.Compact()
	require.ErrorContains(t, err, "invalid backfill delete timestamp")
	require.Nil(t, result)
}

func TestMaterializedViewBackfillLogExhaustion(t *testing.T) {
	f := newBackfillFixture(t, storage.StorageV2, schemapb.DataType_Int64)
	f.writeSource(t)
	f.plan.PreAllocatedLogIDs.End = f.plan.PreAllocatedLogIDs.Begin + 1
	task := NewMaterializedViewBackfillTask(t.Context(), f.files, f.plan, f.params)
	defer task.Complete()
	result, err := task.Compact()
	require.True(t, allocator.IsIDExhausted(err))
	require.Nil(t, result)
}
