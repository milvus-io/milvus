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
	"context"
	"io"
	"maps"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/bytedance/mockey"
	"github.com/samber/lo"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/internal/util/indexcgowrapper"
	"github.com/milvus-io/milvus/internal/util/routing"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func hashSplitTaskInfo() *datapb.HashSplitRouting {
	return &datapb.HashSplitRouting{
		TaskId:          1,
		SourceVchannel:  "source",
		NewShardModulus: 2,
		Targets: []*datapb.ShardResidues{
			{Vchannel: "left", Residues: []uint32{0}},
			{Vchannel: "right", Residues: []uint32{1}},
		},
	}
}

func TestHashSplitRejectsIneligiblePlans(t *testing.T) {
	valid := &datapb.CompactionPlan{
		Channel: "source", SplitRouting: hashSplitTaskInfo(), PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 20, End: 22},
		SegmentBinlogs: []*datapb.CompactionSegmentBinlogs{
			{CollectionID: CollectionID, PartitionID: 7, Level: datapb.SegmentLevel_L1, InsertChannel: "source", SegmentID: 1},
			{CollectionID: CollectionID, PartitionID: 7, Level: datapb.SegmentLevel_L2, InsertChannel: "source", SegmentID: 2},
		},
	}
	valid.SegmentBinlogs = append(valid.SegmentBinlogs, &datapb.CompactionSegmentBinlogs{CollectionID: CollectionID, PartitionID: 7, InsertChannel: "source", SegmentID: 3, Level: datapb.SegmentLevel_Legacy})
	_, err := compileHashSplitPlan(valid)
	require.NoError(t, err)
	for name, invalidate := range map[string]func(*datapb.CompactionPlan){
		"missing task":         func(p *datapb.CompactionPlan) { p.SplitRouting = nil },
		"foreign plan channel": func(p *datapb.CompactionPlan) { p.Channel = "other" },
		"foreign collection":   func(p *datapb.CompactionPlan) { p.SegmentBinlogs[1].CollectionID++ },
		"foreign partition":    func(p *datapb.CompactionPlan) { p.SegmentBinlogs[1].PartitionID++ },
		"foreign source":       func(p *datapb.CompactionPlan) { p.SegmentBinlogs[1].InsertChannel = "left" },
		"pure input":           func(p *datapb.CompactionPlan) { p.SegmentBinlogs[1].SplitTargetVchannel = "right" },
		"l0 input":             func(p *datapb.CompactionPlan) { p.SegmentBinlogs[1].Level = datapb.SegmentLevel_L0 },
		"no inputs":            func(p *datapb.CompactionPlan) { p.SegmentBinlogs = nil },
		"no targets":           func(p *datapb.CompactionPlan) { p.SplitRouting.Targets = nil },
		"duplicate target":     func(p *datapb.CompactionPlan) { p.SplitRouting.Targets[1].Vchannel = "left" },
		"target equals source": func(p *datapb.CompactionPlan) { p.SplitRouting.Targets[1].Vchannel = "source" },
		"two targets one ID":   func(p *datapb.CompactionPlan) { p.PreAllocatedSegmentIDs.End-- },
		"overlap":              func(p *datapb.CompactionPlan) { p.SplitRouting.Targets[1].Residues[0] = 0 },
		"empty residues":       func(p *datapb.CompactionPlan) { p.SplitRouting.Targets[1].Residues = nil },
	} {
		t.Run(name, func(t *testing.T) {
			p := proto.Clone(valid).(*datapb.CompactionPlan)
			invalidate(p)
			_, err := compileHashSplitPlan(p)
			require.Error(t, err)
		})
	}
}

func TestHashSplitMultiInputSourceDeletesAndOutputSize(t *testing.T) {
	s := newMixCompactionStorageV1SuiteForDirectTest(t)
	plan := s.task.plan
	s.task.compactionParams.StorageVersion = storage.StorageV1
	plan.Type = datapb.CompactionType_HashSplitCompaction
	plan.Channel, plan.SplitRouting = "source", hashSplitTaskInfo()
	plan.MaxSegmentRows = 7
	plan.SegmentBinlogs = nil

	// Use actual serialized input and output binlogs; only object storage is in memory.
	var objectsMu sync.RWMutex
	objects := map[string][]byte{}
	alloc := allocator.NewLocalAllocator(1000000, 2000000)
	ctx := context.Background()
	s.mockBinlogIO.EXPECT().Download(mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, keys []string) ([][]byte, error) {
			objectsMu.RLock()
			defer objectsMu.RUnlock()
			return downloadValuesForPathsForTest(objects, keys)
		})
	s.mockBinlogIO.EXPECT().Upload(mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, blobs map[string][]byte) error {
			objectsMu.Lock()
			defer objectsMu.Unlock()
			maps.Copy(objects, blobs)
			return nil
		})

	originalTs := tsoutil.ComposeTSByTime(getMilvusBirthday())
	commit := tsoutil.ComposeTSByTime(getMilvusBirthday().Add(time.Hour))
	want := map[int64]uint64{}
	for _, first := range []int64{200, 400, 600} {
		const rows = 8
		s.initMultiRowsSegBuffer(first, rows, 1)
		blobs, fields, err := s.segWriter.Serialize(alloc)
		require.NoError(t, err)
		maps.Copy(objects, blobs)
		input := &datapb.CompactionSegmentBinlogs{
			CollectionID: CollectionID, PartitionID: PartitionID,
			SegmentID: first, FieldBinlogs: lo.Values(fields), Level: datapb.SegmentLevel_L1,
			InsertChannel: "source", IsSorted: true,
		}
		if first == 400 {
			input.CommitTimestamp = commit
		}
		for i := first; i < first+rows; i++ {
			want[i] = max(originalTs, input.CommitTimestamp)
		}
		if first == 600 {
			delta, err := getInt64DeltaBlobs(first, []int64{first}, []uint64{commit})
			require.NoError(t, err)
			objects["source-delete"] = delta.Value
			input.Deltalogs = []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: "source-delete"}}}}
			delete(want, first)
		}
		plan.SegmentBinlogs = append(plan.SegmentBinlogs, input)
	}
	result, err := s.task.Compact()
	require.NoError(t, err)
	require.Equal(t, "source", result.GetChannel())
	require.Equal(t, plan.Type, result.GetType())

	var counts [2]int
	ids := map[int64]bool{}
	for _, out := range result.GetSegments() {
		require.False(t, ids[out.GetSegmentID()])
		ids[out.GetSegmentID()] = true
		require.Equal(t, "source", out.GetChannel())
		require.Contains(t, []string{plan.SplitRouting.Targets[0].GetVchannel(), plan.SplitRouting.Targets[1].GetVchannel()}, out.GetSplitTargetVchannel())
		require.True(t, out.GetIsSorted(), "all-sorted multi-input hashSplit must preserve IsSorted via K-way merge sort")
		require.Positive(t, out.GetNumOfRows())
		require.LessOrEqual(t, out.GetNumOfRows(), plan.GetMaxSegmentRows())
		input := &datapb.CompactionSegmentBinlogs{
			CollectionID: CollectionID, PartitionID: PartitionID,
			SegmentID: out.GetSegmentID(), FieldBinlogs: out.GetInsertLogs(), StorageVersion: out.GetStorageVersion(), Manifest: out.GetManifest(),
		}
		reader, _, err := newCompactionSegmentRecordReader(ctx, input, plan.Schema, s.task.compactionParams.StorageConfig,
			storage.WithCollectionID(CollectionID), storage.WithVersion(input.GetStorageVersion()),
			storage.WithStorageConfig(s.task.compactionParams.StorageConfig), storage.WithDownloader(s.mockBinlogIO.Download))
		require.NoError(t, err)
		defer reader.Close()
		var prevPK int64
		hasPrev := false
		for {
			rec, err := reader.Next()
			if err == io.EOF {
				break
			}
			require.NoError(t, err)
			pks := rec.Column(Int64Field).(*array.Int64)
			timestamps := rec.Column(common.TimeStampField).(*array.Int64)
			for row := range rec.Len() {
				pk := pks.Value(row)
				if hasPrev {
					require.Greater(t, pk, prevPK, "merge-sorted output PKs must be strictly ascending")
				}
				prevPK, hasPrev = pk, true
				hash, err := typeutil.Hash32Int64(pk)
				require.NoError(t, err)
				target := hash % 2
				require.Equal(t, plan.SplitRouting.Targets[target].GetVchannel(), out.GetSplitTargetVchannel())
				require.Contains(t, want, pk)
				require.Equal(t, want[pk], uint64(timestamps.Value(row)))
				delete(want, pk)
				counts[target]++
			}
		}
	}
	require.Empty(t, want)
	// Each target's seven-row cap applies across all three inputs. Writer rotation
	// must not flush a partially filled segment just because an input reaches EOF.
	require.Len(t, result.GetSegments(), (counts[0]+6)/7+(counts[1]+6)/7)

	// When any input segment is unsorted, hashSplit falls back to sequential streaming (IsSorted=false).
	plan.SegmentBinlogs[1].IsSorted = false
	unsortedRes, err := s.task.Compact()
	require.NoError(t, err)
	for _, out := range unsortedRes.GetSegments() {
		require.False(t, out.GetIsSorted())
	}
}

func TestHashSplitMergeSortVarCharPKAndTTL(t *testing.T) {
	s := newMixCompactionStorageV1SuiteForDirectTest(t)
	plan := s.task.plan
	s.task.compactionParams.StorageVersion = storage.StorageV1
	plan.Type = datapb.CompactionType_HashSplitCompaction
	plan.Channel, plan.SplitRouting = "source", hashSplitTaskInfo()
	plan.MaxSegmentRows = 50
	plan.SegmentBinlogs = nil

	const vcPKField = int64(190)
	const ttlField = int64(191)
	vcSchema := &schemapb.CollectionSchema{
		Name: "vc_ttl_split",
		Fields: []*schemapb.FieldSchema{
			{FieldID: common.RowIDField, Name: common.RowIDFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: common.TimeStampField, Name: common.TimeStampFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: vcPKField, Name: "pk", DataType: schemapb.DataType_VarChar, IsPrimaryKey: true, TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "64"}}},
			{FieldID: ttlField, Name: "ttl", DataType: schemapb.DataType_Timestamptz, Nullable: true},
		},
		Properties: []*commonpb.KeyValuePair{{Key: common.CollectionTTLFieldKey, Value: "ttl"}},
	}
	plan.Schema = vcSchema
	s.task.sortByFieldIDs = nil

	var objectsMu sync.RWMutex
	objects := map[string][]byte{}
	alloc := allocator.NewLocalAllocator(3000000, 4000000)
	s.mockBinlogIO.EXPECT().Download(mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, keys []string) ([][]byte, error) {
			objectsMu.RLock()
			defer objectsMu.RUnlock()
			return downloadValuesForPathsForTest(objects, keys)
		})
	s.mockBinlogIO.EXPECT().Upload(mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, blobs map[string][]byte) error {
			objectsMu.Lock()
			defer objectsMu.Unlock()
			maps.Copy(objects, blobs)
			return nil
		})

	nowPhysical := time.Now()
	s.task.currentTime = nowPhysical
	expiredTs := nowPhysical.Add(-time.Hour).UnixMicro()
	aliveTs := nowPhysical.Add(time.Hour).UnixMicro()
	rowTs := int64(tsoutil.ComposeTSByTime(getMilvusBirthday()))

	for idx, keys := range [][]string{{"k01", "k03", "k05"}, {"k02", "k04", "k06"}} {
		segID := int64(900 + idx)
		sw, err := storage.NewBinlogRecordWriter(context.Background(), CollectionID, PartitionID, segID, vcSchema, alloc, 64<<20, 100,
			storage.WithVersion(storage.StorageV1),
			storage.WithUploader(func(_ context.Context, kvs map[string][]byte) error {
				maps.Copy(objects, kvs)
				return nil
			}),
		)
		require.NoError(t, err)
		vw := storage.NewBinlogValueWriter(sw, 100)
		for rowIdx, k := range keys {
			exp := aliveTs
			if k == "k04" {
				exp = expiredTs
			}
			val := map[int64]any{
				common.RowIDField:     int64(idx*10 + rowIdx),
				common.TimeStampField: rowTs,
				vcPKField:             k,
				ttlField:              exp,
			}
			require.NoError(t, vw.WriteValue(&storage.Value{
				PK:        storage.NewVarCharPrimaryKey(k),
				Timestamp: rowTs,
				Value:     val,
			}))
		}
		require.NoError(t, vw.Close())
		fBinlogs, statsLog, _, _, _ := sw.GetLogs()
		plan.SegmentBinlogs = append(plan.SegmentBinlogs, &datapb.CompactionSegmentBinlogs{
			CollectionID: CollectionID, PartitionID: PartitionID,
			SegmentID: segID, FieldBinlogs: storage.SortFieldBinlogs(fBinlogs),
			Field2StatslogPaths: []*datapb.FieldBinlog{statsLog},
			Level:               datapb.SegmentLevel_L1, InsertChannel: "source", IsSorted: true,
		})
	}

	res, err := s.task.Compact()
	require.NoError(t, err)
	totalRows := int64(0)
	for _, out := range res.GetSegments() {
		require.True(t, out.GetIsSorted())
		totalRows += out.GetNumOfRows()
	}
	require.EqualValues(t, 5, totalRows, "expired row k04 must be filtered during merge-sorted hashSplit")

	// MergeSort writer failure propagates cleanly out of hashSplit.
	h01 := typeutil.HashString2Uint32("k01")
	plan.SplitRouting = &datapb.HashSplitRouting{
		TaskId:          19,
		SourceVchannel:  "source",
		NewShardModulus: 4,
		Targets: []*datapb.ShardResidues{
			{Vchannel: "left", Residues: []uint32{(h01 + 1) % 4}},
			{Vchannel: "right", Residues: []uint32{(h01 + 2) % 4}},
		},
	}
	_, err = s.task.hashSplit(t.Context(), nil)
	require.ErrorContains(t, err, "outside both split targets")

	// Reader preparation failure in parallel errgroup propagates cleanly.
	plan.SplitRouting = hashSplitTaskInfo()
	plan.SegmentBinlogs[0].Deltalogs = []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: "missing-deltalog"}}}}
	_, err = s.task.hashSplit(t.Context(), nil)
	require.Error(t, err)
}

func TestHashSplitVarCharUsesProxyHashAndRefusesForeignRows(t *testing.T) {
	pk := &schemapb.FieldSchema{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_VarChar}
	schema := &schemapb.CollectionSchema{Name: "source", Fields: []*schemapb.FieldSchema{pk}}
	keys := []string{"", "a", "a", "雪", strings.Repeat("x", 100) + "A", strings.Repeat("x", 100) + "B"}
	makeRecord := func(keys []string) storage.Record {
		b := array.NewStringBuilder(memory.DefaultAllocator)
		defer b.Release()
		b.AppendValues(keys, nil)
		col := b.NewArray()
		defer col.Release()
		rec := array.NewRecord(arrow.NewSchema([]arrow.Field{{Name: "pk", Type: arrow.BinaryTypes.String}}, nil), []arrow.Array{col}, int64(len(keys)))
		return storage.NewSimpleArrowRecord(rec, map[int64]int{100: 0})
	}
	names := []string{"left", "right"}
	proxyOwners, err := typeutil.HashPK2Channels(&schemapb.IDs{IdField: &schemapb.IDs_StrId{
		StrId: &schemapb.StringArray{Data: keys},
	}}, names)
	require.NoError(t, err)
	var want, got [2][]string
	for i, ordinal := range proxyOwners {
		want[ordinal] = append(want[ordinal], keys[i])
	}
	var sinks [2]func(storage.Record) error
	for i := range sinks {
		sinks[i] = func(rec storage.Record) error {
			col := rec.Column(100).(*array.String)
			for j := range rec.Len() {
				got[i] = append(got[i], strings.Clone(col.Value(j)))
			}
			return nil
		}
	}
	all, err := routing.CompileSplitTargets(2, []uint32{0}, []uint32{1})
	require.NoError(t, err)
	for _, values := range [][]string{keys, {}, {"same", "same"}} {
		rec := makeRecord(values)
		require.NoError(t, splitHashRecord(rec, pk, schema, all, sinks))
		rec.Release()
		if len(values) == len(keys) {
			require.Equal(t, want, got)
		}
	}
	rec := makeRecord([]string{"a"})
	defer rec.Release()
	hash := typeutil.HashString2Uint32("a")
	partial, err := routing.CompileSplitTargets(4, []uint32{(hash + 1) % 4}, []uint32{(hash + 2) % 4})
	require.NoError(t, err)
	require.ErrorContains(t, splitHashRecord(rec, pk, schema, partial, sinks), "outside both split targets")
	fail := func(storage.Record) error { return merr.WrapErrIoFailedReason("upload failed") }
	for _, batch := range []storage.Record{rec, makeRecord(keys)} {
		require.ErrorIs(t, splitHashRecord(batch, pk, schema, all, [2]func(storage.Record) error{fail, fail}), merr.ErrIoFailed)
		if batch != rec {
			batch.Release()
		}
	}
}

// These independent vectors were computed by Milvus's native
// rescores/Murmur3.c (x86_32, little-endian int64, seed 0, positive mask)
// and zlib's crc32 over the first 100 UTF-8 bytes of each string.
func TestHashSplitNativePKHashVectors(t *testing.T) {
	for pk, want := range map[int64]uint32{
		0: 1669671676, 1: 1392991556, -1: 1651860712, 42: 1871679806,
		-123456789: 1466770636, math.MinInt64: 1366273829, math.MaxInt64: 40977599,
	} {
		got, err := typeutil.Hash32Int64(pk)
		require.NoError(t, err)
		require.Equal(t, want, got, "PK %d", pk)
	}
	for pk, want := range map[string]uint32{
		"": 0, "a": 3904355907, "雪": 4257491738,
		strings.Repeat("x", 100) + "A": 1577999759, strings.Repeat("x", 100) + "B": 1577999759,
	} {
		require.Equal(t, want, typeutil.HashString2Uint32(pk), "PK %q", pk)
	}
}

func TestHashSplitWorkerRejectsInvalidInputBeforeIO(t *testing.T) {
	suite := newMixCompactionStorageV1SuiteForDirectTest(t)
	plan := suite.task.plan
	plan.Channel = "source"
	plan.SplitRouting = hashSplitTaskInfo()
	plan.SegmentBinlogs = []*datapb.CompactionSegmentBinlogs{{CollectionID: CollectionID, PartitionID: PartitionID, InsertChannel: "source", Level: datapb.SegmentLevel_L0}}
	_, err := suite.task.hashSplit(t.Context(), nil)
	require.ErrorContains(t, err, "ineligible")
	plan.SegmentBinlogs[0].Level = datapb.SegmentLevel_L1
	plan.PreAllocatedSegmentIDs = &datapb.IDRange{Begin: 10, End: 12}
	plan.Schema = &schemapb.CollectionSchema{}
	_, err = suite.task.hashSplit(t.Context(), nil)
	require.ErrorContains(t, err, "primary field")
	plan.Schema.Fields = []*schemapb.FieldSchema{{Name: "pk", FieldID: 100, IsPrimaryKey: true, DataType: schemapb.DataType_Float}}
	_, err = suite.task.hashSplit(t.Context(), nil)
	require.ErrorContains(t, err, "unsupported")
}

// TestHashSplitMergeSortCMEKAndTextLOBPropagation verifies multi-input
// K-way merge-sort hashSplit on a StorageV3 collection with CMEK and a TEXT LOB
// column decodes source LOBs through NewFFISegmentReader and writes rewritten
// LOBs through NewFFISegmentWriter with the collection's CMEK StoragePluginContext.
func TestHashSplitMergeSortCMEKAndTextLOBPropagation(t *testing.T) {
	suite := newMixCompactionStorageV1SuiteForDirectTest(t)
	plan := suite.task.plan
	suite.task.compactionParams.StorageVersion = storage.StorageV3
	suite.task.compactionParams.StorageConfig = &indexpb.StorageConfig{
		RootPath:    "/tmp/cmek-text-split",
		BucketName:  "test-bucket",
		StorageType: "local",
	}
	const cmekCollectionID = int64(777)
	plan.Type = datapb.CompactionType_HashSplitCompaction
	plan.Channel = "source"
	plan.SplitRouting = hashSplitTaskInfo()
	plan.MaxSize = 64 << 20
	plan.MaxSegmentRows = 50
	plan.TotalRows = 6
	suite.task.collectionID = 0 // Verify Compact() -> preCompact() sets collectionID from plan
	suite.task.maxRows = 0
	plan.PreAllocatedSegmentIDs = &datapb.IDRange{Begin: 500, End: 520}
	plan.PreAllocatedLogIDs = &datapb.IDRange{Begin: 600, End: 700}

	const pkFieldID = int64(100)
	const textFieldID = int64(101)
	schema := &schemapb.CollectionSchema{
		Name: "cmek_text_split",
		Fields: []*schemapb.FieldSchema{
			{FieldID: common.RowIDField, Name: common.RowIDFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: common.TimeStampField, Name: common.TimeStampFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: pkFieldID, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: textFieldID, Name: "body", DataType: schemapb.DataType_Text},
		},
		Properties: []*commonpb.KeyValuePair{
			{Key: common.EncryptionEzIDKey, Value: "42"},
		},
	}
	plan.Schema = schema
	suite.task.sortByFieldIDs = nil

	wantPluginCtx := &indexcgopb.StoragePluginContext{
		CollectionId:     cmekCollectionID,
		EncryptionZoneId: 42,
		EncryptionKey:    "cmek-test-key",
	}
	var pluginCallCollections []int64
	var pluginMu sync.Mutex
	pluginPatch := mockey.Mock(hookutil.GetCollectionPluginContext).To(
		func(collProps []*commonpb.KeyValuePair, collectionID int64) (*indexcgopb.StoragePluginContext, error) {
			pluginMu.Lock()
			pluginCallCollections = append(pluginCallCollections, collectionID)
			pluginMu.Unlock()
			require.Equal(t, cmekCollectionID, collectionID)
			require.Equal(t, schema.GetProperties(), collProps)
			return wantPluginCtx, nil
		},
	).Build()
	defer pluginPatch.UnPatch()

	presentFields := map[int64]struct{}{
		common.RowIDField:     {},
		common.TimeStampField: {},
		pkFieldID:             {},
		textFieldID:           {},
	}
	manifestFieldsPatch := mockey.Mock(packed.GetManifestFieldIDs).Return(presentFields, nil).Build()
	defer manifestFieldsPatch.UnPatch()

	deltaPatch := mockey.Mock(compaction.ComposeDeleteFromDeltalogs).Return(map[any]typeutil.Timestamp{}, nil).Build()
	defer deltaPatch.UnPatch()

	m0 := packed.MarshalManifestPath("/tmp/cmek-text-split/insert_log/777/2/1001", 1)
	m1 := packed.MarshalManifestPath("/tmp/cmek-text-split/insert_log/777/2/1002", 1)
	plan.SegmentBinlogs = []*datapb.CompactionSegmentBinlogs{
		{
			CollectionID: cmekCollectionID, PartitionID: PartitionID, SegmentID: 1001,
			InsertChannel: "source", Level: datapb.SegmentLevel_L1,
			StorageVersion: storage.StorageV3, Manifest: m0, IsSorted: true,
		},
		{
			CollectionID: cmekCollectionID, PartitionID: PartitionID, SegmentID: 1002,
			InsertChannel: "source", Level: datapb.SegmentLevel_L1,
			StorageVersion: storage.StorageV3, Manifest: m1, IsSorted: true,
		},
	}

	buildRecord := func(arrowSchema *arrow.Schema, pks []int64, bodies []string) arrow.Record {
		rowIDs := array.NewInt64Builder(memory.DefaultAllocator)
		defer rowIDs.Release()
		tsB := array.NewInt64Builder(memory.DefaultAllocator)
		defer tsB.Release()
		pkB := array.NewInt64Builder(memory.DefaultAllocator)
		defer pkB.Release()
		txtB := array.NewStringBuilder(memory.DefaultAllocator)
		defer txtB.Release()
		rowTs := int64(tsoutil.ComposeTSByTime(getMilvusBirthday()))
		for i, pk := range pks {
			rowIDs.Append(pk)
			tsB.Append(rowTs)
			pkB.Append(pk)
			txtB.Append(bodies[i])
		}
		cols := []arrow.Array{rowIDs.NewArray(), tsB.NewArray(), pkB.NewArray(), txtB.NewArray()}
		defer func() {
			for _, c := range cols {
				c.Release()
			}
		}()
		return array.NewRecord(arrowSchema, cols, int64(len(pks)))
	}

	var mu sync.Mutex
	readerData := map[*packed.FFISegmentReader]arrow.Record{}
	var readerPlugins []*indexcgopb.StoragePluginContext
	var readerTextCfgs [][]packed.TextColumnConfig
	newReaderPatch := mockey.Mock(packed.NewFFISegmentReader).To(func(
		manifest string,
		arrowSchema *arrow.Schema,
		_ []string,
		_ int64,
		_ *indexpb.StorageConfig,
		textColumns []packed.TextColumnConfig,
		pluginCtx *indexcgopb.StoragePluginContext,
	) (*packed.FFISegmentReader, error) {
		mu.Lock()
		defer mu.Unlock()
		readerPlugins = append(readerPlugins, pluginCtx)
		readerTextCfgs = append(readerTextCfgs, textColumns)
		r := &packed.FFISegmentReader{}
		if manifest == m0 {
			readerData[r] = buildRecord(arrowSchema, []int64{1, 3, 5}, []string{"t1", "t3", "t5"})
		} else {
			readerData[r] = buildRecord(arrowSchema, []int64{2, 4, 6}, []string{"t2", "t4", "t6"})
		}
		return r, nil
	}).Build()
	defer newReaderPatch.UnPatch()

	readNextPatch := mockey.Mock((*packed.FFISegmentReader).ReadNext).To(func(r *packed.FFISegmentReader) (arrow.Record, error) {
		mu.Lock()
		defer mu.Unlock()
		rec, ok := readerData[r]
		if !ok || rec == nil {
			return nil, io.EOF
		}
		delete(readerData, r)
		return rec, nil
	}).Build()
	defer readNextPatch.UnPatch()

	closeReaderPatch := mockey.Mock((*packed.FFISegmentReader).Close).Return(nil).Build()
	defer closeReaderPatch.UnPatch()

	var writerPlugins []*indexcgopb.StoragePluginContext
	var writerTextCfgs [][]packed.TextColumnConfig
	writtenByWriter := map[*packed.FFISegmentWriter][]int64{}
	newWriterPatch := mockey.Mock(packed.NewFFISegmentWriter).To(func(
		_ *arrow.Schema,
		cfg *packed.SegmentWriterConfig,
		_ *indexpb.StorageConfig,
		pluginCtx *indexcgopb.StoragePluginContext,
	) (*packed.FFISegmentWriter, error) {
		mu.Lock()
		defer mu.Unlock()
		writerPlugins = append(writerPlugins, pluginCtx)
		writerTextCfgs = append(writerTextCfgs, cfg.TextColumns)
		return &packed.FFISegmentWriter{}, nil
	}).Build()
	defer newWriterPatch.UnPatch()

	writePatch := mockey.Mock((*packed.FFISegmentWriter).Write).To(func(w *packed.FFISegmentWriter, rec arrow.Record) error {
		mu.Lock()
		defer mu.Unlock()
		pkCol := rec.Column(2).(*array.Int64)
		for i := range int(rec.NumRows()) {
			writtenByWriter[w] = append(writtenByWriter[w], pkCol.Value(i))
		}
		return nil
	}).Build()
	defer writePatch.UnPatch()

	closeWriterPatch := mockey.Mock((*packed.FFISegmentWriter).Close).Return(&packed.SegmentOutput{}, nil).Build()
	defer closeWriterPatch.UnPatch()

	suite.mockBinlogIO.EXPECT().Upload(mock.Anything, mock.Anything).Return(nil).Maybe()

	planResult, err := suite.task.Compact()
	require.NoError(t, err)
	outputs := planResult.GetSegments()
	require.Len(t, outputs, 2)
	for _, out := range outputs {
		require.True(t, out.GetIsSorted(), "merge-sorted CMEK TEXT LOB hashSplit must preserve IsSorted")
	}
	require.NotEmpty(t, pluginCallCollections)
	for _, cid := range pluginCallCollections {
		require.Equal(t, cmekCollectionID, cid)
	}

	require.Len(t, readerPlugins, 2)
	for i := range 2 {
		require.True(t, proto.Equal(wantPluginCtx, readerPlugins[i]), "reader %d must receive CMEK StoragePluginContext", i)
		require.Len(t, readerTextCfgs[i], 1)
		require.Equal(t, textFieldID, readerTextCfgs[i][0].FieldID)
	}
	require.Len(t, writerPlugins, 2)
	for i := range 2 {
		require.True(t, proto.Equal(wantPluginCtx, writerPlugins[i]), "writer %d must receive CMEK StoragePluginContext", i)
		require.Len(t, writerTextCfgs[i], 1)
		require.Equal(t, textFieldID, writerTextCfgs[i][0].FieldID)
	}
	var allPKs []int64
	for _, pks := range writtenByWriter {
		require.NotEmpty(t, pks)
		for i := 1; i < len(pks); i++ {
			require.Greater(t, pks[i], pks[i-1], "merge-sorted PKs written to target must be strictly ascending")
		}
		allPKs = append(allPKs, pks...)
	}
	require.ElementsMatch(t, []int64{1, 2, 3, 4, 5, 6}, allPKs)
}

func TestSplitHashRecordEdgeCases(t *testing.T) {
	pkField := &schemapb.FieldSchema{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{pkField}}
	routes, err := routing.CompileSplitTargets(2, []uint32{0}, []uint32{1})
	require.NoError(t, err)

	// hashSplitRecordWriter adapter defaults.
	w := hashSplitRecordWriter{write: func(storage.Record) error { return nil }}
	require.Zero(t, w.GetWrittenUncompressed())
	require.NoError(t, w.Close())

	noopSinks := [2]func(storage.Record) error{
		func(storage.Record) error { return nil },
		func(storage.Record) error { return nil },
	}

	// 1. Empty Int64 record returns nil without calling either sink.
	called := 0
	countSinks := [2]func(storage.Record) error{
		func(storage.Record) error { called++; return nil },
		func(storage.Record) error { called++; return nil },
	}
	intBuilder := array.NewInt64Builder(memory.DefaultAllocator)
	defer intBuilder.Release()
	emptyArr := intBuilder.NewArray()
	defer emptyArr.Release()
	emptyRec := storage.NewSimpleArrowRecord(
		array.NewRecord(arrow.NewSchema([]arrow.Field{{Name: "pk", Type: arrow.PrimitiveTypes.Int64}}, nil), []arrow.Array{emptyArr}, 0),
		map[storage.FieldID]int{100: 0},
	)
	require.NoError(t, splitHashRecord(emptyRec, pkField, schema, routes, countSinks))
	require.Zero(t, called)

	// 2. Unexpected primary key Arrow column type returns internal error.
	f64Builder := array.NewFloat64Builder(memory.DefaultAllocator)
	defer f64Builder.Release()
	f64Builder.Append(1.5)
	f64Arr := f64Builder.NewArray()
	defer f64Arr.Release()
	badTypeRec := storage.NewSimpleArrowRecord(
		array.NewRecord(arrow.NewSchema([]arrow.Field{{Name: "pk", Type: arrow.PrimitiveTypes.Float64}}, nil), []arrow.Array{f64Arr}, 1),
		map[storage.FieldID]int{100: 0},
	)
	err = splitHashRecord(badTypeRec, pkField, schema, routes, noopSinks)
	require.ErrorIs(t, err, merr.ErrServiceInternal)

	// 3. Hash residue outside both split targets (modulus 4 with targets {0} and {2}) is rejected.
	partialRoutes, err := routing.CompileSplitTargets(4, []uint32{0}, []uint32{2})
	require.NoError(t, err)
	for pk := int64(1); pk < 100; pk++ {
		h, herr := typeutil.Hash32Int64(pk)
		require.NoError(t, herr)
		if h%4 == 1 || h%4 == 3 {
			intBuilder.Append(pk)
			break
		}
	}
	outArr := intBuilder.NewArray()
	defer outArr.Release()
	outRec := storage.NewSimpleArrowRecord(
		array.NewRecord(arrow.NewSchema([]arrow.Field{{Name: "pk", Type: arrow.PrimitiveTypes.Int64}}, nil), []arrow.Array{outArr}, int64(outArr.Len())),
		map[storage.FieldID]int{100: 0},
	)
	err = splitHashRecord(outRec, pkField, schema, partialRoutes, noopSinks)
	require.ErrorIs(t, err, merr.ErrServiceInternal)

	// 4. Multi-target batch propagates sink write error.
	var pks [2]int64
	var got [2]bool
	for pk := int64(1); !got[0] || !got[1]; pk++ {
		h, herr := typeutil.Hash32Int64(pk)
		require.NoError(t, herr)
		idx := h % 2
		if !got[idx] {
			pks[idx], got[idx] = pk, true
		}
	}
	intBuilder.AppendValues([]int64{pks[0], pks[1]}, nil)
	mixedArr := intBuilder.NewArray()
	defer mixedArr.Release()
	mixedRec := storage.NewSimpleArrowRecord(
		array.NewRecord(arrow.NewSchema([]arrow.Field{{Name: "pk", Type: arrow.PrimitiveTypes.Int64}}, nil), []arrow.Array{mixedArr}, 2),
		map[storage.FieldID]int{100: 0},
	)
	sinkErr := merr.WrapErrServiceInternalMsg("sink write failed")
	failSecondSinks := [2]func(storage.Record) error{
		func(storage.Record) error { return nil },
		func(storage.Record) error { return sinkErr },
	}
	err = splitHashRecord(mixedRec, pkField, schema, routes, failSecondSinks)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}

func TestHashSplitInlineTextIndexDistinctBuildIDs(t *testing.T) {
	for _, useMergeSort := range []bool{true, false} {
		t.Run("useMergeSort="+strings.ToLower(lo.Ternary(useMergeSort, "true", "false")), func(t *testing.T) {
			s := newMixCompactionStorageV1SuiteForDirectTest(t)
			plan := s.task.plan
			s.task.compactionParams.StorageVersion = storage.StorageV1
			s.task.compactionParams.UseMergeSort = useMergeSort
			s.task.compactionParams.MaxSegmentMergeSort = 4
			plan.Type = datapb.CompactionType_HashSplitCompaction
			plan.Channel, plan.SplitRouting = "source", hashSplitTaskInfo()
			plan.MaxSegmentRows = 50
			plan.PreAllocatedSegmentIDs = &datapb.IDRange{Begin: 30000, End: 30010}
			plan.PreAllocatedLogIDs = &datapb.IDRange{Begin: 40000, End: 40200}
			plan.SegmentBinlogs = nil

			field := typeutil.GetFieldByID(plan.Schema, VarCharField)
			require.NotNil(t, field)
			field.TypeParams = append(field.TypeParams, &commonpb.KeyValuePair{Key: common.EnableMatchKey, Value: "true"})

			var objectsMu sync.RWMutex
			objects := map[string][]byte{}
			alloc := allocator.NewLocalAllocator(2100000, 2200000)
			s.mockBinlogIO.EXPECT().Download(mock.Anything, mock.Anything).RunAndReturn(
				func(_ context.Context, keys []string) ([][]byte, error) {
					objectsMu.RLock()
					defer objectsMu.RUnlock()
					return downloadValuesForPathsForTest(objects, keys)
				})
			s.mockBinlogIO.EXPECT().Upload(mock.Anything, mock.Anything).RunAndReturn(
				func(_ context.Context, blobs map[string][]byte) error {
					objectsMu.Lock()
					defer objectsMu.Unlock()
					maps.Copy(objects, blobs)
					return nil
				})

			inputStarts := []int64{100, 200}
			if !useMergeSort {
				inputStarts = []int64{100}
			}
			for _, first := range inputStarts {
				s.initMultiRowsSegBuffer(first, 8, 1)
				blobs, fields, err := s.segWriter.Serialize(alloc)
				require.NoError(t, err)
				maps.Copy(objects, blobs)
				plan.SegmentBinlogs = append(plan.SegmentBinlogs, &datapb.CompactionSegmentBinlogs{
					CollectionID:  CollectionID,
					PartitionID:   PartitionID,
					SegmentID:     first,
					FieldBinlogs:  lo.Values(fields),
					Level:         datapb.SegmentLevel_L1,
					InsertChannel: "source",
					IsSorted:      true,
				})
			}

			buildPatch := mockey.Mock(indexcgowrapper.CreateIndex).Return(fakeTextIndex{}, nil).Build()
			defer buildPatch.UnPatch()

			result, err := s.task.Compact()
			require.NoError(t, err)
			require.Len(t, result.GetSegments(), 2)
			require.EqualValues(t, 2, buildPatch.Times())

			logIDs := plan.GetPreAllocatedLogIDs()
			usedLogIDs := make(map[int64]struct{})
			claim := func(id int64) {
				require.True(t, id >= logIDs.GetBegin() && id < logIDs.GetEnd(), "ID %d outside pre-allocated range", id)
				require.NotContains(t, usedLogIDs, id, "duplicate log/build ID %d across shared logIDAlloc", id)
				usedLogIDs[id] = struct{}{}
			}
			for _, seg := range result.GetSegments() {
				require.True(t, seg.GetIsSorted())
				require.Contains(t, seg.GetTextStatsLogs(), int64(VarCharField))
				claim(seg.GetTextStatsLogs()[VarCharField].GetBuildID())
				require.NotEmpty(t, seg.GetTextStatsLogs()[VarCharField].GetFiles())
			}
		})
	}
}

func TestHashSplitTwoSegmentIDBudgetExhaustionGrowth(t *testing.T) {
	s := newMixCompactionStorageV1SuiteForDirectTest(t)
	plan := s.task.plan
	s.task.compactionParams.StorageVersion = storage.StorageV1
	plan.Type = datapb.CompactionType_HashSplitCompaction
	plan.Channel, plan.SplitRouting = "source", hashSplitTaskInfo()
	plan.MaxSegmentRows = 1 // force rotation attempt after 1st row on each target
	plan.PreAllocatedSegmentIDs = &datapb.IDRange{Begin: 20, End: 22}
	plan.SegmentBinlogs = nil

	var objectsMu sync.RWMutex
	objects := map[string][]byte{}
	alloc := allocator.NewLocalAllocator(2300000, 2400000)
	s.mockBinlogIO.EXPECT().Download(mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, keys []string) ([][]byte, error) {
			objectsMu.RLock()
			defer objectsMu.RUnlock()
			return downloadValuesForPathsForTest(objects, keys)
		})
	s.mockBinlogIO.EXPECT().Upload(mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, blobs map[string][]byte) error {
			objectsMu.Lock()
			defer objectsMu.Unlock()
			maps.Copy(objects, blobs)
			return nil
		})

	s.initMultiRowsSegBuffer(500, 12, 1)
	blobs, fields, err := s.segWriter.Serialize(alloc)
	require.NoError(t, err)
	maps.Copy(objects, blobs)
	plan.SegmentBinlogs = []*datapb.CompactionSegmentBinlogs{{
		CollectionID:  CollectionID,
		PartitionID:   PartitionID,
		SegmentID:     500,
		FieldBinlogs:  lo.Values(fields),
		Level:         datapb.SegmentLevel_L1,
		InsertChannel: "source",
		IsSorted:      true,
	}}

	result, err := s.task.Compact()
	require.NoError(t, err)
	require.Len(t, result.GetSegments(), 2)
	gotIDs := []int64{result.GetSegments()[0].GetSegmentID(), result.GetSegments()[1].GetSegmentID()}
	require.Equal(t, []int64{20, 21}, gotIDs)
	require.EqualValues(t, 12, result.GetSegments()[0].GetNumOfRows()+result.GetSegments()[1].GetNumOfRows())
}
