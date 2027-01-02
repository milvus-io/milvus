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

package external

import (
	"maps"
	"os"
	"path"
	"strings"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestRefreshFileProperties(t *testing.T) {
	const format = externalspec.FormatDeltaLakeTable
	fp := "v1:" + strings.Repeat("a", 64)
	fresh := map[string]string{"fingerprint": fp, "metadata": `{"snapshot_version":0}`, "file_size": "123"}
	old := maps.Clone(fresh)
	old["metadata"] = `{"snapshot_version":9}`
	files := []packed.Fragment{{FilePath: "a", EndRow: 4, RowCount: 4, Properties: fresh}, {FilePath: "b", EndRow: 4, RowCount: 4, Properties: fresh}}
	p, err := planRefresh(format, files)
	require.NoError(t, err)
	a := packed.ColumnGroupFileEntry{Path: "a", EndIndex: 4, Properties: old}
	b := packed.ColumnGroupFileEntry{Path: "b", EndIndex: 4, Properties: fresh}
	g := packed.ColumnGroupEntry{Format: format, Columns: []string{"x"}, Files: []packed.ColumnGroupFileEntry{a, b}}
	projected := g
	projected.Columns = []string{"y"}
	groups := []packed.ColumnGroupEntry{g, projected}
	m := p.match(groups, 8)
	require.Equal(t, []int{0, 1}, m)
	changed := p.propertyUpdates(groups, m)
	require.Len(t, changed, 2)
	require.Equal(t, fresh, changed[0].Files[0].Properties)
	require.Equal(t, b, changed[0].Files[1])
	require.NotEqual(t, fresh, g.Files[0].Properties)
	noChange := p.propertyUpdates(changed, m)
	require.Empty(t, noChange)
	changed[0].Files[0].Properties["extra"] = "test"
	require.NotContains(t, fresh, "extra")
	m = p.match(changed, 8)
	updated := p.propertyUpdates(changed, m)
	require.Equal(t, []int{0, 1}, m)
	require.Len(t, updated, 1)
	require.Equal(t, fresh, updated[0].Files[0].Properties)
	require.Contains(t, changed[0].Files[0].Properties, "extra")
	projected.Files = []packed.ColumnGroupFileEntry{b, a}
	m = p.match([]packed.ColumnGroupEntry{g, projected}, 8)
	require.Empty(t, m, "all projections must use the same ordered occurrences")
	for _, bad := range []string{"", "v1:bad", "v2:" + strings.Repeat("a", 64), "v1:" + strings.Repeat("b", 64)} {
		x := a
		x.Properties = map[string]string{"fingerprint": bad}
		g.Files = []packed.ColumnGroupFileEntry{x, b}
		m = p.match([]packed.ColumnGroupEntry{g}, 8)
		require.Empty(t, m)
	}
	for _, entries := range [][]packed.ColumnGroupFileEntry{{a, a}, {a, {Path: "b", StartIndex: 1, EndIndex: 4, Properties: fresh}}} {
		g.Files = entries
		m = p.match([]packed.ColumnGroupEntry{g}, 8)
		require.Empty(t, m)
	}
	require.Empty(t, p.consume([]int{0}, false))
	g.Files = []packed.ColumnGroupFileEntry{a, b}
	m = p.match([]packed.ColumnGroupEntry{g}, 8)
	require.Empty(t, m)
	files[0].Properties = maps.Clone(fresh)
	delete(files[0].Properties, "fingerprint")
	p, err = planRefresh(format, files)
	require.NoError(t, err)
	m = p.match([]packed.ColumnGroupEntry{g}, 8)
	require.Empty(t, m, "missing proof in the fresh plan requires a rebuild")
	files[0].EndRow = files[0].StartRow
	_, err = planRefresh(format, files)
	require.Error(t, err)
}

func TestRefreshFragmentKeyBoundaries(t *testing.T) {
	// Without a delimited path, both keys would be data:0:4:0:4:<fingerprint>.
	fp := "v1:" + strings.Repeat("a", 64)
	const format = externalspec.FormatLanceTable
	fresh := packed.Fragment{FilePath: "data:0:4", EndRow: 4, RowCount: 4, Properties: map[string]string{"fingerprint": fp}}
	plan, err := planRefresh(format, []packed.Fragment{fresh})
	require.NoError(t, err)
	old := packed.ColumnGroupFileEntry{Path: "data", EndIndex: 4, Properties: map[string]string{"fingerprint": "0:4:" + fp}}
	require.Empty(t, plan.match([]packed.ColumnGroupEntry{{Format: format, Files: []packed.ColumnGroupFileEntry{old}}}, 4))
}

func TestRefreshPreservesManifestOrder(t *testing.T) {
	for _, format := range []string{externalspec.FormatLanceTable, externalspec.FormatDeltaLakeTable} {
		t.Run(format, func(t *testing.T) {
			fp := "v1:" + strings.Repeat("a", 64)
			a := packed.Fragment{FilePath: "a", EndRow: 2, RowCount: 2, Properties: map[string]string{"fingerprint": fp, "file_size": "20"}}
			b := packed.Fragment{FilePath: "b", EndRow: 3, RowCount: 3, Properties: map[string]string{"fingerprint": fp, "file_size": "30"}}
			p, err := planRefresh(format, []packed.Fragment{a, b})
			require.NoError(t, err)
			files := []packed.ColumnGroupFileEntry{
				{Path: "b", EndIndex: 3, Properties: map[string]string{"fingerprint": fp}},
				{Path: "a", EndIndex: 2, Properties: map[string]string{"fingerprint": fp}},
			}
			groups := []packed.ColumnGroupEntry{{Format: format, Columns: []string{"x"}, Files: files}, {Format: format, Columns: []string{"y"}, Files: files}}
			matched := p.match(groups, 5)
			require.Equal(t, []int{1, 0}, matched)
			require.Equal(t, []packed.Fragment{b, a}, p.consume(matched, true))
			updates := p.propertyUpdates(groups, matched)
			require.Len(t, updates, 2)
			for _, group := range updates {
				require.Equal(t, b.Properties, group.Files[0].Properties)
				require.Equal(t, a.Properties, group.Files[1].Properties)
			}
		})
	}
}

func TestRefreshLanceSlices(t *testing.T) {
	const format = externalspec.FormatLanceTable
	props := map[string]string{"fingerprint": "v1:" + strings.Repeat("b", 64), "dataset_version": "2"}
	files := packed.SplitFileToFragments("table", 7, 4, props, packed.NewFragmentIDGenerator(0))
	p, err := planRefresh(format, files)
	require.NoError(t, err)
	g := packed.ColumnGroupEntry{Format: format, Files: []packed.ColumnGroupFileEntry{{Path: "table", StartIndex: 4, EndIndex: 7, Properties: props}}}
	m := p.match([]packed.ColumnGroupEntry{g}, 3)
	require.Equal(t, []int{1}, m)
	require.Equal(t, files[1:], p.consume(m, true))
	require.Empty(t, p.match([]packed.ColumnGroupEntry{g}, 3))
	g.Files[0].StartIndex = 3
	m = p.match([]packed.ColumnGroupEntry{g}, 4)
	require.Empty(t, m)
}

func TestRefreshPublishedManifest(t *testing.T) {
	paramtable.Init()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}
	old := packed.Fragment{FilePath: "s3://bucket/table/data.parquet", EndRow: 10, RowCount: 10, Properties: map[string]string{"fingerprint": "v1:" + strings.Repeat("d", 64), "file_size": "100", "metadata": `{"version":1,"table_uri":"s3://bucket/table/","snapshot_version":5}`}}
	const format = externalspec.FormatDeltaLakeTable
	initial, err := packed.CreateManifestForSegment(path.Join(cfg.RootPath, "segment"), []string{"100"}, format, []packed.Fragment{old}, cfg)
	require.NoError(t, err)
	base, err := packed.CommitManifestUpdates(initial, cfg, &packed.ManifestUpdates{Stats: []packed.StatEntry{{Key: "binding", Metadata: map[string]string{"id": "field"}}}, Indexes: []packed.ManifestIndexInfo{{ColumnName: "100", IndexName: "idx", IndexType: "FLAT", Path: "artifact", FieldID: 100, IndexID: 1, BuildID: 2}}})
	require.NoError(t, err)
	file, err := packed.ManifestFilePath(base)
	require.NoError(t, err)
	before, err := os.ReadFile(file)
	require.NoError(t, err)
	seg := &datapb.SegmentInfo{ID: 7, NumOfRows: 10, ManifestPath: base, Binlogs: []*datapb.FieldBinlog{{FieldID: 100}}}
	task := NewRefreshExternalCollectionTask(t.Context(), &datapb.RefreshExternalCollectionTaskRequest{CurrentSegments: []*datapb.SegmentInfo{seg}, StorageConfig: cfg})
	task.parsedSpec = &externalspec.ExternalSpec{Format: format}
	current, err := task.buildCurrentSegmentFragments(t.Context())
	require.NoError(t, err)
	require.Nil(t, current, "table matching reads column groups directly")
	_, err = task.organizeSegments(t.Context(), nil, []packed.Fragment{old})
	require.NoError(t, err)
	require.Equal(t, []int64{7}, task.GetKeptSegmentIDs())
	next := old
	next.Properties = maps.Clone(old.Properties)
	next.Properties["metadata"] = strings.Replace(old.Properties["metadata"], ":5}", ":0}", 1)
	result, err := task.organizeSegments(t.Context(), nil, []packed.Fragment{next})
	require.NoError(t, err)
	require.Len(t, result, 1)
	require.Empty(t, task.GetKeptSegmentIDs())
	require.Len(t, task.GetUpdatedSegments(), 1)
	require.Equal(t, seg.ID, result[0].ID)
	require.Equal(t, base, seg.ManifestPath)
	require.NotEqual(t, base, result[0].ManifestPath)
	after, err := os.ReadFile(file)
	require.NoError(t, err)
	require.Equal(t, before, after)
	for rev, expected := range map[string]packed.Fragment{base: old, result[0].ManifestPath: next} {
		groups, err := packed.ReadManifestColumnGroups(rev, cfg)
		require.NoError(t, err)
		require.Equal(t, expected.Properties, groups[0].Files[0].Properties)
		indexes, err := packed.GetManifestIndexInfos(rev, cfg)
		require.NoError(t, err)
		require.EqualValues(t, 2, indexes[0].BuildID)
	}
}

func TestRefreshSchemaAndProperties(t *testing.T) {
	paramtable.Init()
	sample := mockey.Mock(packed.SampleExternalFieldSizes).Return(map[string]int64{"id": 8, "score": 8}, nil).Build()
	defer sample.UnPatch()
	for _, format := range []string{externalspec.FormatDeltaLakeTable, externalspec.FormatLanceTable} {
		t.Run(format, func(t *testing.T) {
			cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}
			old := packed.Fragment{FilePath: "s3://bucket/table/data.parquet", EndRow: 10, RowCount: 10, Properties: map[string]string{"fingerprint": "v1:" + strings.Repeat("a", 64), "metadata": "old"}}
			base, err := packed.CreateManifestForSegment(path.Join(cfg.RootPath, "segment"), []string{"id"}, format, []packed.Fragment{old}, cfg)
			require.NoError(t, err)
			seg := &datapb.SegmentInfo{ID: 7, NumOfRows: 10, ManifestPath: base, SchemaVersion: 1}
			schema := &schemapb.CollectionSchema{Version: 2, Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "id", ExternalField: "id", DataType: schemapb.DataType_Int64}}}
			task := NewRefreshExternalCollectionTask(t.Context(), &datapb.RefreshExternalCollectionTaskRequest{CurrentSegments: []*datapb.SegmentInfo{seg}, StorageConfig: cfg, Schema: schema, ExternalSpec: `{"format":"` + format + `"}`})
			task.parsedSpec = &externalspec.ExternalSpec{Format: format}
			_, err = task.organizeSegments(t.Context(), nil, []packed.Fragment{old})
			require.NoError(t, err)
			require.Equal(t, []int64{7}, task.GetKeptSegmentIDs())

			schema.Fields = append(schema.Fields, &schemapb.FieldSchema{FieldID: 101, Name: "score", ExternalField: "score", DataType: schemapb.DataType_Int64})
			next := old
			next.Properties = maps.Clone(old.Properties)
			next.Properties["metadata"] = "new"
			result, err := task.organizeSegments(t.Context(), nil, []packed.Fragment{next})
			require.NoError(t, err)
			require.Len(t, result, 1)
			require.Equal(t, seg.ID, result[0].ID)
			require.Equal(t, schema.Version, result[0].SchemaVersion)
			_, before, err := packed.UnmarshalManifestPath(base)
			require.NoError(t, err)
			_, after, err := packed.UnmarshalManifestPath(result[0].ManifestPath)
			require.NoError(t, err)
			require.Equal(t, before+1, after)
			groups, err := packed.ReadManifestColumnGroups(result[0].ManifestPath, cfg)
			require.NoError(t, err)
			require.Len(t, groups, 2)
			require.ElementsMatch(t, []string{"id", "score"}, []string{groups[0].Columns[0], groups[1].Columns[0]})
			for _, g := range groups {
				require.Equal(t, next.Properties, g.Files[0].Properties)
			}
		})
	}
}

func TestRefreshSegmentReuse(t *testing.T) {
	paramtable.Init()
	// The files are synthetic. Exercise real balancing, manifest writes and
	// read-back, replacing only the sample that would open the source table.
	sample := mockey.Mock(packed.SampleExternalFieldSizes).Return(map[string]int64{"id": 8}, nil).Build()
	defer sample.UnPatch()
	for _, format := range []string{externalspec.FormatLanceTable, externalspec.FormatDeltaLakeTable} {
		t.Run(format, func(t *testing.T) {
			fragment := func(name, version string) packed.Fragment {
				props := map[string]string{"fingerprint": "v1:" + strings.Repeat(name, 64)}
				if format == externalspec.FormatLanceTable {
					props["dataset_version"] = version
				} else {
					props["metadata"] = `{"version":1,"table_uri":"s3://bucket/table/","snapshot_version":` + version + `}`
				}
				return packed.Fragment{FilePath: "s3://bucket/table/" + name, EndRow: 4, RowCount: 4, Properties: props}
			}
			a, b, c, d, e := fragment("a", "1"), fragment("b", "1"), fragment("c", "1"), fragment("d", "1"), fragment("e", "1")
			changed := fragment("c", "2")
			changed.Properties["fingerprint"] = "v1:" + strings.Repeat("0", 64)
			legacy := fragment("a", "1")
			delete(legacy.Properties, "fingerprint")
			for _, tc := range []struct {
				name        string
				before      [][]packed.Fragment
				after       []packed.Fragment
				retainFirst bool
			}{
				{"mixed", [][]packed.Fragment{{a, b}, {c, d}, {e}}, []packed.Fragment{fragment("b", "2"), changed, fragment("d", "2"), fragment("a", "2"), fragment("f", "2")}, true},
				{"one changed fingerprint", [][]packed.Fragment{{c, d}}, []packed.Fragment{changed, fragment("d", "2")}, false},
				{"legacy rebuild once", [][]packed.Fragment{{legacy}}, []packed.Fragment{a}, false},
				{"snapshot only", [][]packed.Fragment{{a, b}}, []packed.Fragment{fragment("a", "2"), fragment("b", "2")}, true},
			} {
				t.Run(tc.name, func(t *testing.T) {
					cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}
					var current []*datapb.SegmentInfo
					for i, files := range tc.before {
						base, err := packed.CreateManifestForSegment(t.TempDir(), []string{"id"}, format, files, cfg)
						require.NoError(t, err)
						if i == 0 && tc.retainFirst {
							base, err = packed.CommitManifestUpdates(base, cfg, &packed.ManifestUpdates{
								Indexes: []packed.ManifestIndexInfo{{
									ColumnName: "id", IndexName: "idx", IndexType: "INVERTED",
									Path: "artifact", FieldID: 100, IndexID: 1, BuildID: 42,
								}},
							})
							require.NoError(t, err)
						}
						current = append(current, &datapb.SegmentInfo{
							ID: int64(i + 1), NumOfRows: int64(len(files)) * 4,
							ManifestPath: base, Binlogs: []*datapb.FieldBinlog{{FieldID: 100}},
						})
					}
					refresh := func(segments []*datapb.SegmentInfo, firstID int64) (*RefreshExternalCollectionTask, []*datapb.SegmentInfo) {
						t.Helper()
						req := &datapb.RefreshExternalCollectionTaskRequest{
							CurrentSegments: segments, StorageConfig: cfg, TargetRowsPerSegment: 8,
							Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{
								FieldID: 100, Name: "id", ExternalField: "id", DataType: schemapb.DataType_Int64,
							}}},
						}
						task := NewRefreshExternalCollectionTask(t.Context(), req)
						task.parsedSpec = &externalspec.ExternalSpec{Format: format}
						task.columns = []string{"id"}
						task.preallocatedIDRange = &datapb.IDRange{Begin: firstID, End: firstID + 100}
						task.nextAllocID = firstID
						result, err := task.organizeSegments(t.Context(), nil, tc.after)
						require.NoError(t, err)
						return task, result
					}
					task, result := refresh(current, 100)
					require.Empty(t, task.GetKeptSegmentIDs())
					var got, want []packed.ColumnGroupFileEntry
					for _, f := range tc.after {
						want = append(want, packed.ColumnGroupFileEntry{Path: f.FilePath, StartIndex: f.StartRow, EndIndex: f.EndRow, Properties: f.Properties})
					}
					versions := make(map[int64]string)
					for _, seg := range result {
						require.NotContains(t, versions, seg.ID)
						versions[seg.ID] = seg.ManifestPath
						if seg.ID == 1 && tc.retainFirst {
							require.NotEqual(t, current[0].ManifestPath, seg.ManifestPath)
							indexes, err := packed.GetManifestIndexInfos(seg.ManifestPath, cfg)
							require.NoError(t, err)
							require.Len(t, indexes, 1)
							require.EqualValues(t, 42, indexes[0].BuildID)
						} else {
							require.GreaterOrEqual(t, seg.ID, int64(100))
						}
						groups, err := packed.ReadManifestColumnGroups(seg.ManifestPath, cfg)
						require.NoError(t, err)
						require.Len(t, groups, 1)
						require.EqualValues(t, len(groups[0].Files)*4, seg.NumOfRows)
						got = append(got, groups[0].Files...)
					}
					_, retained := versions[1]
					require.Equal(t, tc.retainFirst, retained)
					require.ElementsMatch(t, want, got)

					// Even the legacy replacement must now be a no-op on replay.
					again, repeated := refresh(result, 200)
					require.Empty(t, again.GetUpdatedSegments())
					require.Len(t, again.GetKeptSegmentIDs(), len(result))
					for _, seg := range repeated {
						require.Equal(t, versions[seg.ID], seg.ManifestPath)
						delete(versions, seg.ID)
					}
					require.Empty(t, versions)
				})
			}
		})
	}
}

func TestRefreshIcebergPositionDeletes(t *testing.T) {
	paramtable.Init()
	sample := mockey.Mock(packed.SampleExternalFieldSizes).Return(map[string]int64{"id": 8}, nil).Build()
	defer sample.UnPatch()

	const format = externalspec.FormatIcebergTable
	deletes := func(name string) map[string]string {
		return map[string]string{"metadata": `[{"file_type":"position","path":"s3://storage.example/bucket/` + name + `.parquet"}]`}
	}
	// A delete can shift the rows in [0, 4) even if only the last split changes length.
	split := func(rows int64, props map[string]string) []packed.Fragment {
		return packed.SplitFileToFragments("s3://storage.example/bucket/data.parquet", rows, 4, props, packed.NewFragmentIDGenerator(0))
	}
	neighbor := packed.Fragment{FilePath: "s3://storage.example/bucket/other.parquet", EndRow: 4, RowCount: 4}
	for _, tc := range []struct {
		name          string
		before, after []packed.Fragment
		reuse         bool
	}{
		{"add", split(7, nil), split(6, deletes("a")), false},
		{"remove", split(6, deletes("a")), split(7, nil), false},
		{"replace at equal count", split(6, deletes("a")), split(6, deletes("b")), false},
		{"equivalent descriptor reencoded", split(6, deletes("a")), split(6, map[string]string{"metadata": " " + deletes("a")["metadata"]}), false},
		{"absent to empty", split(7, nil), split(7, map[string]string{"metadata": ""}), false},
		{"unchanged", split(6, deletes("a")), split(6, deletes("a")), true},
		{"both absent", split(7, nil), split(7, nil), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}
			req := &datapb.RefreshExternalCollectionTaskRequest{
				StorageConfig: cfg, TargetRowsPerSegment: 4,
				Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{
					FieldID: 100, Name: "id", ExternalField: "id", DataType: schemapb.DataType_Int64,
				}}},
			}
			for i, f := range append(tc.before, neighbor) {
				base, err := packed.CreateManifestForSegment(t.TempDir(), []string{"id"}, format, []packed.Fragment{f}, cfg)
				require.NoError(t, err)
				req.CurrentSegments = append(req.CurrentSegments, &datapb.SegmentInfo{
					ID: int64(i + 1), NumOfRows: f.RowCount, ManifestPath: base,
					Binlogs: []*datapb.FieldBinlog{{FieldID: 100}},
				})
			}
			task := NewRefreshExternalCollectionTask(t.Context(), req)
			task.parsedSpec = &externalspec.ExternalSpec{Format: format}
			task.columns = []string{"id"}
			task.preallocatedIDRange = &datapb.IDRange{Begin: 100, End: 200}
			task.nextAllocID = 100
			old, err := task.buildCurrentSegmentFragments(t.Context())
			require.NoError(t, err)
			_, err = task.organizeSegments(t.Context(), old, append(tc.after, neighbor))
			require.NoError(t, err)
			if tc.reuse {
				require.ElementsMatch(t, []int64{1, 2, 3}, task.GetKeptSegmentIDs())
				require.Empty(t, task.GetUpdatedSegments())
				return
			}
			require.Equal(t, []int64{3}, task.GetKeptSegmentIDs())
			var got, want []packed.ColumnGroupFileEntry
			for _, f := range tc.after {
				want = append(want, packed.ColumnGroupFileEntry{Path: f.FilePath, StartIndex: f.StartRow, EndIndex: f.EndRow, Properties: f.Properties})
			}
			for _, seg := range task.GetUpdatedSegments() {
				require.GreaterOrEqual(t, seg.ID, int64(100))
				groups, err := packed.ReadManifestColumnGroups(seg.ManifestPath, cfg)
				require.NoError(t, err)
				require.Len(t, groups, 1)
				got = append(got, groups[0].Files...)
			}
			require.ElementsMatch(t, want, got)
		})
	}
}
