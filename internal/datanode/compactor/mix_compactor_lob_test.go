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

	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/compaction"
	binlogio "github.com/milvus-io/milvus/internal/flushcommon/io"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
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

func TestMixCompactionReusedLOBReferences(t *testing.T) {
	const body = int64(105)
	for _, tc := range []struct {
		name                string
		sorted              bool
		plannedRows, rowCap int64
		want                []int64
	}{
		{"mergeSplit", false, 100, 0, []int64{80}},
		{"mergeSort", true, 100, 0, []int64{80}},
		{"mergeSplit underestimated", false, 60, 60, []int64{60, 20}},
		{"mergeSort underestimated", true, 60, 60, []int64{60, 20}},
		{"mergeSplit planned", false, 100, 60, []int64{60, 20}},
		{"mergeSort planned", true, 100, 60, []int64{60, 20}},
		{"mergeSort overestimated after deletes", true, 100, 90, []int64{80}},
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
			source, err := packed.GetManifestLobFiles(fix.sourceManifest, fix.cfg)
			require.NoError(t, err)
			require.Len(t, source, 1)
			require.EqualValues(t, 80, source[0].ValidRows)
			// No byte estimate. A stale row count can also underestimate
			// the split, including when it occurs within a single batch.
			fix.segment.FieldBinlogs, fix.segment.FieldLogicalSizes = nil, nil
			task := newMixLOBTask(fix, tc.sorted)
			task.plan.TotalRows, task.plan.MaxSegmentRows = tc.plannedRows, tc.rowCap
			dir := path.Dir(source[0].Path)
			require.NoError(t, os.Rename(dir, dir+".unavailable"))
			result, err := task.Compact()
			require.NoError(t, os.Rename(dir+".unavailable", dir))
			require.NoError(t, err)
			require.Equal(t, compaction.LOBStrategyReuseAll, task.lobContext.GetStrategy(body))
			require.Len(t, result.GetSegments(), len(tc.want))
			var counts []int64
			first := 20
			for i, out := range result.GetSegments() {
				require.Equal(t, tc.sorted, out.GetIsSorted())
				require.Equal(t, tc.want[i], out.GetNumOfRows())
				files, err := packed.GetManifestLobFiles(out.GetManifest(), fix.cfg)
				require.NoError(t, err)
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
	files, err := packed.GetManifestLobFiles(fix.sourceManifest, fix.cfg)
	require.NoError(t, err)
	source := make(map[int64]packed.LobFileInfo)
	for _, file := range files {
		source[file.FieldID] = file
	}
	require.EqualValues(t, 4, source[a].ValidRows)
	require.EqualValues(t, 8, source[b].ValidRows)
	split := newMixLOBTask(fix, true)
	split.plan.MaxSegmentRows = 2
	result, err := split.Compact()
	require.NoError(t, err)
	require.Len(t, result.GetSegments(), 3)

	var inputs []*datapb.CompactionSegmentBinlogs
	for i, out := range result.GetSegments() {
		files, err := packed.GetManifestLobFiles(out.GetManifest(), fix.cfg)
		require.NoError(t, err)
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
	merge.plan.TotalRows, merge.plan.MaxSegmentRows = 6, 0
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
	files, err = packed.GetManifestLobFiles(out.GetManifest(), fix.cfg)
	require.NoError(t, err)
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
			files, err := packed.GetManifestLobFiles(fix.sourceManifest, fix.cfg)
			require.NoError(t, err)
			require.Len(t, files, 1)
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
			files, err = packed.GetManifestLobFiles(out.GetManifest(), fix.cfg)
			require.NoError(t, err)
			require.Empty(t, files)
			checkMixLOBValues(t, fix, out, 1, body)
		})
	}
}

func TestMixCompactionLOBFailures(t *testing.T) {
	for _, step := range []string{"write", "missing file metadata", "commit"} {
		t.Run(step, func(t *testing.T) {
			setupBumpUTEnv(t)
			const body = int64(105)
			fix := buildBumpFixture(t, withoutSourceText(), withRows(1), withTextLOBSource(body),
				withSourceFields(&schemapb.FieldSchema{FieldID: body, Name: "body", DataType: schemapb.DataType_Text}),
				withFillValue(func(i int, _ uint64, v map[int64]any) { v[body] = bumpFxLobText(i) }))
			commit := mockey.Mock(compaction.WriteLobFilesToManifest).Return("", merr.ErrIoTooManyRequests).Build()
			defer commit.UnPatch()
			var want error = merr.ErrIoTooManyRequests
			switch step {
			case "write":
				write := mockey.Mock((*storage.PackedManifestRecordWriter).Write).Return(merr.ErrIoTooManyRequests).Build()
				defer write.UnPatch()
			case "missing file metadata":
				collect := mockey.Mock(compaction.CollectLobFilesFromManifests).Return(map[int64][]packed.LobFileInfo{}, nil).Build()
				defer collect.UnPatch()
				want = merr.ErrDataIntegrity
			}
			result, err := newMixLOBTask(fix, step != "write").Compact()
			require.ErrorIs(t, err, want)
			require.Nil(t, result)
			if step == "commit" {
				require.EqualValues(t, 1, commit.Times())
			} else {
				require.Zero(t, commit.Times())
			}
		})
	}
}
