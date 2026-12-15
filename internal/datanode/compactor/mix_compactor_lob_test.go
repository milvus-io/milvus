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
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/compaction"
	binlogio "github.com/milvus-io/milvus/internal/flushcommon/io"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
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
