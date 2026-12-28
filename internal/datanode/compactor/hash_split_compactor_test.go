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
	"github.com/samber/lo"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/routing"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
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
		require.False(t, out.GetIsSorted())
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
	_, err := suite.task.hashSplit(t.Context())
	require.ErrorContains(t, err, "ineligible")
	plan.SegmentBinlogs[0].Level = datapb.SegmentLevel_L1
	plan.PreAllocatedSegmentIDs = &datapb.IDRange{Begin: 10, End: 12}
	plan.Schema = &schemapb.CollectionSchema{}
	_, err = suite.task.hashSplit(t.Context())
	require.ErrorContains(t, err, "primary field")
	plan.Schema.Fields = []*schemapb.FieldSchema{{Name: "pk", FieldID: 100, IsPrimaryKey: true, DataType: schemapb.DataType_Float}}
	_, err = suite.task.hashSplit(t.Context())
	require.ErrorContains(t, err, "unsupported")
}
