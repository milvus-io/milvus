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
	"fmt"
	"io"
	"os"
	"path"
	"strings"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/bytedance/mockey"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/compaction"
	binlogio "github.com/milvus-io/milvus/internal/flushcommon/io"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func newMixLOBTask(fix *bumpFixture, sorted bool) *mixCompactionTask {
	plan, params := fix.task.plan, fix.task.compactionParams
	plan.Type, params.UseMergeSort, params.MaxSegmentMergeSort = datapb.CompactionType_MixCompaction, sorted, 16
	fix.segment.IsSorted = sorted
	cm := fix.task.chunkManager
	return NewMixCompactionTask(context.Background(), binlogio.NewBinlogIO(cm), cm, plan, params, []int64{bumpFxPKField})
}

// Read the output through the native TEXT decoder, including row offsets in
// shared files. The fixture uses consecutive integer primary keys.
func checkMixLOBValues(t *testing.T, fix *bumpFixture, out *datapb.CompactionSegment, first int, fields ...int64) {
	t.Helper()
	base := storage.SegmentPartitionBasePath(fix.cfg.GetRootPath(), CollectionID, PartitionID)
	var configs []packed.TextColumnConfig
	for _, id := range fields {
		configs = append(configs, packed.TextColumnConfig{FieldID: id, LobBasePath: path.Join(base, "lobs", fmt.Sprint(id))})
	}
	reader, err := storage.NewTextDecodedManifestRecordReader(context.Background(), out.GetManifest(), fix.targetSchema, configs,
		storage.WithVersion(storage.StorageV3), storage.WithStorageConfig(fix.cfg))
	require.NoError(t, err)
	defer reader.Close()
	n := 0
	for {
		record, err := reader.Next()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		for i := range record.Len() {
			pk := first + n
			require.EqualValues(t, pk, record.Column(bumpFxPKField).(*array.Int64).Value(i))
			for _, id := range fields {
				col := record.Column(id).(*array.String)
				want := fix.rows[pk].values[id]
				require.Equal(t, want == nil, col.IsNull(i))
				if want != nil {
					require.Equal(t, want, col.Value(i))
				}
			}
			n++
		}
	}
	require.EqualValues(t, out.GetNumOfRows(), n)
}

func TestReusedLOBs(t *testing.T) {
	const fieldID = int64(105)
	id := uuid.MustParse("12345678-1234-5678-9abc-def012345678")
	file := packed.LobFileInfo{
		FieldID: fieldID, Path: "lobs/105/" + id.String() + ".vx",
		TotalRows: 4, ValidRows: 4, FileSizeBytes: 4096,
	}
	lob := compaction.NewLOBCompactionContext()
	lob.AddSegmentLobFiles(1, []packed.LobFileInfo{file})
	lob.ComputeStrategies([]int64{fieldID}, compaction.DefaultLOBHoleRatioThreshold)

	count := func(refs reusedLOBs, col arrow.Array) error {
		defer col.Release()
		return refs.count(&materializerTestRecord{columns: map[storage.FieldID]arrow.Array{fieldID: col}, len: col.Len()})
	}
	ref := [24]byte{1}
	copy(ref[4:20], id[:])
	t.Run("per output across batches", func(t *testing.T) {
		refs := newReusedLOBs(lob)
		require.NoError(t, count(refs, newBinaryArray(t, [][]byte{{0, 'x'}, ref[:]})))
		require.NoError(t, count(refs, newNullableStringArray(t, []string{""}, []bool{false})))
		next := ref
		next[20] = 1 // Same file, next row offset.
		require.NoError(t, count(refs, newBinaryArray(t, [][]byte{next[:]})))
		first, err := refs.takeFiles()
		require.NoError(t, err)
		want := file
		want.ValidRows = 2
		require.Equal(t, []packed.LobFileInfo{want}, first)

		next[20] = 2
		require.NoError(t, count(refs, newBinaryArray(t, [][]byte{next[:]})))
		second, err := refs.takeFiles()
		require.NoError(t, err)
		want.ValidRows = 1
		require.Equal(t, []packed.LobFileInfo{want}, second)
		require.Equal(t, file, lob.AllLobFiles[1][0])

		files, err := refs.takeFiles()
		require.NoError(t, err)
		require.Empty(t, files)
	})

	t.Run("files ordered by field then path", func(t *testing.T) {
		refs := make(reusedLOBs)
		var want []packed.LobFileInfo
		for _, fieldID := range []int64{99, 105} {
			field := reusedLOBField{files: make(map[string]packed.LobFileInfo), counts: make(map[uuid.UUID]int64)}
			for _, n := range []byte{1, 2, 3, 4} {
				id := uuid.UUID{n}
				name := id.String() + ".vx"
				file := packed.LobFileInfo{FieldID: fieldID, Path: fmt.Sprintf("lobs/%d/%s", fieldID, name), ValidRows: 1}
				field.files[name] = file
				want = append(want, file)
			}
			for _, n := range []byte{3, 1, 4, 2} {
				field.counts[uuid.UUID{n}] = 1
			}
			refs[fieldID] = field
		}
		files, err := refs.takeFiles()
		require.NoError(t, err)
		require.Equal(t, want, files)
	})

	badTag := ref
	badTag[0] = 2
	for name, value := range map[string][]byte{"empty": {}, "truncated": ref[:23], "unknown tag": badTag[:]} {
		t.Run(name, func(t *testing.T) {
			err := count(newReusedLOBs(lob), newBinaryArray(t, [][]byte{value}))
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
		})
	}
	t.Run("non-null UTF8", func(t *testing.T) {
		err := count(newReusedLOBs(lob), newStringArray(t, []string{"text"}))
		require.ErrorIs(t, err, merr.ErrServiceInternal)
	})
}

// 3.0 rotates between writes when the byte target is reached. Feed the real
// writer deterministic batches so the split does not depend on Arrow capacity.
func compactInBatches(task *mixCompactionTask, rows int) (*datapb.CompactionPlanResult, error) {
	task.plan.MaxSize = 1
	task.plan.ReadBasisBytes = 64 << 20
	var write func(*MultiSegmentWriter, storage.Record) error
	batches := mockey.Mock((*MultiSegmentWriter).Write).To(func(w *MultiSegmentWriter, r storage.Record) error {
		for start := 0; start < r.Len(); start += rows {
			batch, err := storage.SliceRecord(r, int64(start), int64(min(start+rows, r.Len())))
			if err != nil {
				return err
			}
			err = write(w, batch)
			batch.Release()
			if err != nil {
				return err
			}
		}
		return nil
	}).Origin(&write).Build()
	defer batches.UnPatch()
	return task.Compact()
}

func TestMixCompactionReusedLOBReferences(t *testing.T) {
	const body = int64(105)
	for _, tc := range []struct {
		name   string
		sorted bool
		want   []int64
	}{
		{"mergeSplit", false, []int64{80}},
		{"mergeSort", true, []int64{80}},
		{"mergeSplit underestimated", false, []int64{60, 20}},
		{"mergeSort underestimated", true, []int64{60, 20}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setupBumpUTEnv(t)
			key := paramtable.Get().DataNodeCfg.TextInlineThreshold.Key
			paramtable.Get().Save(key, "100")
			defer paramtable.Get().Reset(key)
			deletes := make(map[any]uint64)
			for i := range 20 {
				deletes[int64(i)] = bumpFxTS(i) + 1
			}
			fix := buildBumpFixture(t, withoutSourceText(), withRows(100), withDeletedPKs(deletes),
				withSourceFields(&schemapb.FieldSchema{FieldID: body, Name: "body", DataType: schemapb.DataType_Text}),
				withTextLOBSource(body), withFillValue(func(i int, _ uint64, v map[int64]any) {
					v[body] = "inline"
					if i >= 20 {
						v[body] = fmt.Sprintf("%d-%s", i, strings.Repeat("x", 256))
					}
				}))
			source := mustManifestLobFiles(t, fix, fix.sourceManifest)
			require.Len(t, source, 1)
			require.EqualValues(t, 80, source[0].ValidRows)
			// V3 can omit per-field binlogs, leaving the byte estimate at zero.
			fix.segment.FieldBinlogs = nil
			task := newMixLOBTask(fix, tc.sorted)
			dir := path.Dir(source[0].Path)
			require.NoError(t, os.Rename(dir, dir+".unavailable"))
			var result *datapb.CompactionPlanResult
			var err error
			if len(tc.want) > 1 {
				result, err = compactInBatches(task, 60)
			} else {
				result, err = task.Compact()
			}
			require.NoError(t, os.Rename(dir+".unavailable", dir))
			require.NoError(t, err)
			require.Equal(t, compaction.LOBStrategyReuseAll, task.lobContext.GetStrategy(body))
			require.Len(t, result.GetSegments(), len(tc.want))
			require.Zero(t, task.estimatedOutputSegmentCount)
			var counts []int64
			first := 20
			for i, out := range result.GetSegments() {
				require.Equal(t, tc.sorted, out.GetIsSorted())
				require.Equal(t, tc.want[i], out.GetNumOfRows())
				files := mustManifestLobFiles(t, fix, out.GetManifest())
				require.Len(t, files, 1)
				counts = append(counts, files[0].ValidRows)
				files[0].ValidRows = source[0].ValidRows
				require.Equal(t, source, files)
				checkMixLOBValues(t, fix, out, first, body)
				first += int(out.GetNumOfRows())
			}
			t.Logf("estimate=%d output rows=%v valid_rows=%v decoded=%d", task.estimatedOutputSegmentCount, tc.want, counts, first-20)
			require.Equal(t, tc.want, counts)
		})
	}
}

// One Mix splits two fields with different reference densities. Recombining
// the outputs then exercises both the shared-file and mixed-strategy cases.
func TestMixCompactionLOBFieldStrategies(t *testing.T) {
	setupBumpUTEnv(t)
	const a, b = int64(105), int64(106)
	key := paramtable.Get().DataNodeCfg.TextInlineThreshold.Key
	paramtable.Get().Save(key, "100")
	defer paramtable.Get().Reset(key)
	fix := buildBumpFixture(t, withoutSourceText(), withRows(8),
		withDeletedPKs(map[any]uint64{int64(0): bumpFxTS(0) + 1, int64(1): bumpFxTS(1) + 1}),
		withSourceFields(&schemapb.FieldSchema{FieldID: a, Name: "a", DataType: schemapb.DataType_Text, Nullable: true},
			&schemapb.FieldSchema{FieldID: b, Name: "b", DataType: schemapb.DataType_Text}),
		withTextLOBSource(a, b), withFillValue(func(i int, _ uint64, v map[int64]any) {
			v[b] = fmt.Sprintf("b%d%s", i, strings.Repeat("x", 256))
			switch {
			case i < 4:
				v[a] = fmt.Sprintf("a%d%s", i, strings.Repeat("y", 256))
			case i%2 == 0:
				v[a] = "inline"
			default:
				v[a] = nil
			}
		}))
	source := make(map[int64]packed.LobFileInfo)
	for _, file := range mustManifestLobFiles(t, fix, fix.sourceManifest) {
		source[file.FieldID] = file
	}
	require.EqualValues(t, 4, source[a].ValidRows)
	require.EqualValues(t, 8, source[b].ValidRows)
	split := newMixLOBTask(fix, true)
	result, err := compactInBatches(split, 2)
	require.NoError(t, err)
	require.Len(t, result.GetSegments(), 3)

	var inputs []*datapb.CompactionSegmentBinlogs
	for i, out := range result.GetSegments() {
		files := mustManifestLobFiles(t, fix, out.GetManifest())
		want := []packed.LobFileInfo{source[b]}
		if i == 0 {
			want = append(want, source[a])
		}
		for j := range want {
			want[j].ValidRows = 2
		}
		require.ElementsMatch(t, want, files)
		checkMixLOBValues(t, fix, out, 2+2*i, a, b)
		inputs = append(inputs, &datapb.CompactionSegmentBinlogs{
			CollectionID: CollectionID, PartitionID: PartitionID, SegmentID: out.GetSegmentID(),
			StorageVersion: storage.StorageV3, Manifest: out.GetManifest(), IsSorted: true,
		})
	}

	// A has 2/4 references left (rewrite). B has 6/8 (reuse), split
	// across three manifests that must contribute one physical file.
	merge := newMixLOBTask(fix, true)
	merge.plan.SegmentBinlogs = inputs
	merge.plan.TotalRows, merge.plan.MaxSize = 6, 64<<20
	merge.plan.PreAllocatedSegmentIDs.Begin += 10
	dir := path.Dir(source[b].Path)
	require.NoError(t, os.Rename(dir, dir+".unavailable"))
	result, err = merge.Compact()
	require.NoError(t, os.Rename(dir+".unavailable", dir))
	require.NoError(t, err)
	require.Equal(t, compaction.LOBStrategyRewriteAll, merge.lobContext.GetStrategy(a))
	require.Equal(t, compaction.LOBStrategyReuseAll, merge.lobContext.GetStrategy(b))
	require.Len(t, result.GetSegments(), 1)
	out := result.GetSegments()[0]
	require.EqualValues(t, 6, out.GetNumOfRows())
	files := mustManifestLobFiles(t, fix, out.GetManifest())
	require.Len(t, files, 2)
	require.ElementsMatch(t, []int64{a, b}, []int64{files[0].FieldID, files[1].FieldID})
	wantB := source[b]
	wantB.ValidRows = 6
	require.Contains(t, files, wantB)
	for _, file := range files {
		if file.FieldID == a {
			require.NotEqual(t, source[a].Path, file.Path)
			require.EqualValues(t, 2, file.ValidRows)
		}
	}
	checkMixLOBValues(t, fix, out, 2, a, b)
}

func TestMixCompactionInlineOnlyText(t *testing.T) {
	for _, sorted := range []bool{false, true} {
		t.Run(fmt.Sprintf("sorted=%t", sorted), func(t *testing.T) {
			setupBumpUTEnv(t)
			const body = int64(105)
			values := []any{"", nil, "inline"}
			fix := buildBumpFixture(t, withoutSourceText(), withRows(len(values)), withTextLOBSource(body),
				withSourceFields(&schemapb.FieldSchema{FieldID: body, Name: "body", DataType: schemapb.DataType_Text, Nullable: true}),
				withFillValue(func(i int, _ uint64, v map[int64]any) { v[body] = values[i] }))
			require.Empty(t, mustManifestLobFiles(t, fix, fix.sourceManifest))

			task := newMixLOBTask(fix, sorted)
			result, err := task.Compact()
			require.NoError(t, err)
			require.Equal(t, compaction.LOBStrategyReuseAll, task.lobContext.GetStrategy(body))
			require.Len(t, result.GetSegments(), 1)
			out := result.GetSegments()[0]
			require.EqualValues(t, len(values), out.GetNumOfRows())
			require.Empty(t, mustManifestLobFiles(t, fix, out.GetManifest()))
			checkMixLOBValues(t, fix, out, 0, body)
		})
	}
}

func TestMixCompactionNoSurvivingLOBs(t *testing.T) {
	for _, empty := range []bool{false, true} {
		t.Run(fmt.Sprintf("empty=%t", empty), func(t *testing.T) {
			setupBumpUTEnv(t)
			const body = int64(105)
			deletes := map[any]uint64{int64(0): bumpFxTS(0) + 1}
			if empty {
				deletes[int64(1)] = bumpFxTS(1) + 1
			}
			fix := buildBumpFixture(t, withoutSourceText(), withRows(2), withDeletedPKs(deletes),
				withSourceFields(&schemapb.FieldSchema{FieldID: body, Name: "body", DataType: schemapb.DataType_Text}),
				withTextLOBSource(body), withFillValue(func(i int, _ uint64, v map[int64]any) {
					v[body] = "inline"
					if i == 0 {
						v[body] = bumpFxLobText(i)
					}
				}))
			require.Len(t, mustManifestLobFiles(t, fix, fix.sourceManifest), 1)
			result, err := newMixLOBTask(fix, false).Compact()
			require.NoError(t, err)
			require.Len(t, result.GetSegments(), 1)
			out := result.GetSegments()[0]
			if empty {
				require.Zero(t, out.GetNumOfRows())
				require.Empty(t, out.GetManifest())
				return
			}
			require.EqualValues(t, 1, out.GetNumOfRows())
			require.Empty(t, mustManifestLobFiles(t, fix, out.GetManifest()))
			checkMixLOBValues(t, fix, out, 1, body)
		})
	}
}

func TestMixCompactionLOBFailures(t *testing.T) {
	for _, step := range []string{"write", "write after successful batch", "missing file metadata", "commit"} {
		t.Run(step, func(t *testing.T) {
			setupBumpUTEnv(t)
			const body = int64(105)
			fix := buildBumpFixture(t, withoutSourceText(), withRows(2), withTextLOBSource(body),
				withSourceFields(&schemapb.FieldSchema{FieldID: body, Name: "body", DataType: schemapb.DataType_Text}),
				withFillValue(func(i int, _ uint64, v map[int64]any) { v[body] = bumpFxLobText(i) }))
			commit := mockey.Mock(compaction.WriteLobFilesToManifest).Return("", merr.ErrIoTooManyRequests).Build()
			defer commit.UnPatch()
			task := newMixLOBTask(fix, step != "write")
			var want error = merr.ErrIoTooManyRequests
			var abortLog *mlog.TestSink
			switch step {
			case "write":
				abortLog = mlog.CaptureGlobalLogs(t, &mlog.Config{Level: "warn"})
				write := mockey.Mock((*storage.PackedManifestRecordWriter).Write).Return(merr.ErrIoTooManyRequests).Build()
				defer write.UnPatch()
				var abort func(*MultiSegmentWriter) error
				abortWriter := mockey.Mock((*MultiSegmentWriter).Abort).To(func(w *MultiSegmentWriter) error {
					require.NoError(t, abort(w))
					return io.ErrClosedPipe
				}).Origin(&abort).Build()
				defer abortWriter.UnPatch()
			case "write after successful batch":
				// Flush each sorted row separately into the same output. Let
				// the first write through so the writer has a live LOB to discard.
				task.plan.ReadBasisBytes = 1
				var first *storage.PackedManifestRecordWriter
				failNext := func(w *storage.PackedManifestRecordWriter, _ storage.Record) bool {
					if first == nil {
						first = w
						return false
					}
					require.Same(t, first, w)
					return true
				}
				write := mockey.Mock((*storage.PackedManifestRecordWriter).Write).When(failNext).Return(merr.ErrIoTooManyRequests).Build()
				defer write.UnPatch()
			case "missing file metadata":
				collect := mockey.Mock(compaction.CollectLobFilesFromManifests).Return(map[int64][]packed.LobFileInfo{}, nil).Build()
				defer collect.UnPatch()
				want = merr.ErrDataIntegrity
			}
			result, err := task.Compact()
			require.ErrorIs(t, err, want)
			require.Equal(t, merr.Code(want), merr.Code(err))
			require.Equal(t, merr.IsRetryableErr(want), merr.IsRetryableErr(err))
			require.Nil(t, result)
			if abortLog != nil {
				require.Contains(t, abortLog.String(), io.ErrClosedPipe.Error())
			}
			if step == "commit" {
				require.EqualValues(t, 1, commit.Times())
			} else {
				require.Zero(t, commit.Times())
			}
		})
	}
}
