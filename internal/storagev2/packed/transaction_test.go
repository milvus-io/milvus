// Copyright 2023 Zilliz
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package packed

import (
	"context"
	"fmt"
	"path"
	"path/filepath"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestExternalFilePropertiesRoundTrip(t *testing.T) {
	paramtable.Init()
	for _, tc := range []struct {
		format     string
		properties map[string]string
	}{
		{"parquet", map[string]string{"extra": "preserved"}},
		{"lance-table", map[string]string{"dataset_version": "10", "extra": "preserved"}},
		{"iceberg-table", map[string]string{"metadata": `[{"path":"delete.parquet","file_type":"position"}]`, "extra": "preserved"}},
	} {
		t.Run(tc.format, func(t *testing.T) {
			dir := t.TempDir()
			config := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
			exploreBase := filepath.Join(dir, "explore")
			filePath := filepath.Join(dir, "source.parquet")
			exploreManifest, err := CommitManifestUpdates(MarshalManifestPath(exploreBase, ManifestEarliest), config, &ManifestUpdates{
				ColumnGroups: []ColumnGroupEntry{{
					Columns: []string{"id"}, Format: tc.format,
					Files: []ColumnGroupFileEntry{{Path: filePath, StartIndex: 0, EndIndex: 4, Properties: tc.properties}},
				}},
			})
			require.NoError(t, err)
			_, version, err := UnmarshalManifestPath(exploreManifest)
			require.NoError(t, err)
			explorePath := filepath.Join(exploreBase, "_metadata", fmt.Sprintf("manifest-%d.avro", version))

			fileInfos, err := ReadFileInfosFromManifestPath(explorePath, config)
			require.NoError(t, err)
			require.Len(t, fileInfos, 1)
			assert.Equal(t, tc.properties, fileInfos[0].Properties)

			fragments, err := FetchFragmentsFromExternalSourceWithRange(context.Background(), tc.format,
				[]string{"id"}, "", config, 0, 1, explorePath, ExternalFetchOptions{RowLimit: 2})
			require.NoError(t, err)
			require.Len(t, fragments, 2)
			for i, fragment := range fragments {
				assert.Equal(t, tc.properties, fragment.Properties)
				assert.Equal(t, int64(i*2), fragment.StartRow)
				assert.Equal(t, int64(i*2+2), fragment.EndRow)
			}

			manifestPath, err := CreateManifestForSegment(filepath.Join(dir, "segment"), []string{"id"}, tc.format, fragments, config)
			require.NoError(t, err)
			readBack, err := ReadFragmentsFromManifest(manifestPath, config, []string{"id"})
			require.NoError(t, err)
			assert.Equal(t, fragments, readBack)

			manifestPath, err = AppendSegmentManifestColumns(context.Background(), manifestPath, tc.format, []string{"extra_column"}, readBack, config)
			require.NoError(t, err)
			readBack, err = ReadFragmentsFromManifest(manifestPath, config, []string{"extra_column"})
			require.NoError(t, err)
			assert.Equal(t, fragments, readBack)
		})
	}
}

func TestDeltaLogsFromManifestMalformedFFIMetadata(t *testing.T) {
	logs, err := deltaLogsFromManifest("test-manifest", nil)
	require.NoError(t, err)
	require.Nil(t, logs)
	empty, valid := "", "root/delta"
	for _, tc := range []struct {
		name    string
		paths   []*string
		entries []uint32
		wantErr bool
	}{
		{"missing_paths", nil, []uint32{1}, true},
		{"missing_counts", []*string{&valid}, nil, true},
		{"nil_path_with_rows", []*string{nil}, []uint32{1}, true},
		{"nil_empty_marker", []*string{nil}, []uint32{0}, false},
		{"empty_marker", []*string{&empty}, []uint32{0}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs, err := testManifestDeltaLogs(tc.paths, tc.entries, 1)
			if tc.wantErr {
				require.ErrorIs(t, err, merr.ErrDataIntegrity)
			} else {
				require.NoError(t, err)
			}
			require.Nil(t, logs)
		})
	}
}

func TestManifestReadDependencyErrors(t *testing.T) {
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}
	manifest := MarshalManifestPath(filepath.Join(cfg.RootPath, "missing"), 1)
	_, err := readColumnGroupsFromManifest(manifest, cfg)
	require.Error(t, err)
	_, err = GetDeltaLogsFromManifestWithExtfs(manifest, cfg, ExternalSpecContext{})
	require.Error(t, err)
	properties := mockey.Mock(MakePropertiesFromStorageConfig).Return(nil, merr.ErrServiceNotReady).Build()
	defer properties.UnPatch()
	_, err = readColumnGroupsFromManifest(manifest, cfg)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	_, err = GetDeltaLogsFromManifestWithExtfs(manifest, cfg, ExternalSpecContext{})
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
}

func TestManifestDeltaDependencyFailures(t *testing.T) {
	paramtable.Init()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}
	base := filepath.Join(cfg.RootPath, "segment")
	manifest := createBaseManifest(t, base, cfg)
	manifest, err := AddDeltaLogsToManifest(manifest, cfg, []DeltaLogEntry{{Path: filepath.Join(base, "_delta/1"), NumEntries: 1}})
	require.NoError(t, err)
	for _, stage := range []string{"inject", "decode", "resolve", "empty_resolved_path"} {
		t.Run(stage, func(t *testing.T) {
			cause := merr.ErrServiceNotReady
			if stage == "decode" {
				decode := mockey.Mock(deltaLogsFromManifest).Return(nil, cause).Build()
				defer decode.UnPatch()
				_, err := readColumnGroupsFromManifest(manifest, cfg)
				require.ErrorIs(t, err, cause)
				return
			}
			var injectErr error
			if stage == "inject" {
				injectErr = cause
			}
			inject := mockey.Mock(injectExternalSpecProperties).Return(injectErr).Build()
			defer inject.UnPatch()
			var resolveErr error
			if stage == "resolve" {
				resolveErr = cause
			}
			resolve := mockey.Mock(externalFilesystemFilePath).Return("", resolveErr).Build()
			defer resolve.UnPatch()
			logs, err := GetDeltaLogsFromManifestWithExtfs(manifest, cfg, ExternalSpecContext{Source: "file://source"})
			require.Nil(t, logs)
			if stage == "empty_resolved_path" {
				require.ErrorIs(t, err, merr.ErrDataIntegrity)
			} else {
				require.ErrorIs(t, err, cause)
			}
		})
	}
}

func TestReadColumnGroupsInvalidSourceRowCount(t *testing.T) {
	paramtable.Init()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}
	base := filepath.Join(cfg.RootPath, "segment")
	manifest, err := CommitManifestUpdates(MarshalManifestPath(base, ManifestEarliest), cfg, &ManifestUpdates{
		ColumnGroups: []ColumnGroupEntry{{Columns: []string{"100"}, Format: "parquet", Files: []ColumnGroupFileEntry{{
			Path: filepath.Join(base, "data.parquet"), EndIndex: 1,
			Properties: map[string]string{milvusTableSourceManifestPathProperty: "source", milvusTableSourceRowCountProperty: "invalid"},
		}}}},
	})
	require.NoError(t, err)
	_, err = readColumnGroupsFromManifest(manifest, cfg)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.ErrorContains(t, err, "source row count")
}

func TestDeltaLogEntry(t *testing.T) {
	entry := DeltaLogEntry{
		Path:       "/data/delta_log/123/456/789/1",
		NumEntries: 100,
	}

	assert.Equal(t, "/data/delta_log/123/456/789/1", entry.Path)
	assert.Equal(t, int64(100), entry.NumEntries)
}

// createBaseManifest creates a base manifest via FFIPackedWriter for delta log tests.
// basePath should follow production pattern: filepath.Join(rootPath, "insert_log/collID/partID/segID")
func createBaseManifest(t *testing.T, basePath string, storageConfig *indexpb.StorageConfig) string {
	schema := arrow.NewSchema([]arrow.Field{
		{
			Name:     "pk",
			Type:     arrow.PrimitiveTypes.Int64,
			Nullable: false,
			Metadata: arrow.NewMetadata([]string{ArrowFieldIdMetadataKey}, []string{"100"}),
		},
		{
			Name:     "ts",
			Type:     arrow.PrimitiveTypes.Int64,
			Nullable: false,
			Metadata: arrow.NewMetadata([]string{ArrowFieldIdMetadataKey}, []string{"101"}),
		},
	}, nil)

	columnGroups := []storagecommon.ColumnGroup{
		{Columns: []int{0, 1}, GroupID: storagecommon.DefaultShortColumnGroupID},
	}

	pw, err := NewFFIPackedWriter(basePath, schema, columnGroups, storageConfig, nil)
	require.NoError(t, err)

	b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer b.Release()
	b.Field(0).(*array.Int64Builder).Append(1)
	b.Field(1).(*array.Int64Builder).Append(1000)
	rec := b.NewRecord()
	defer rec.Release()

	err = pw.WriteRecordBatch(rec)
	require.NoError(t, err)

	out, err := pw.Close()
	require.NoError(t, err)
	defer out.Destroy()

	manifestPath, err := CommitManifestUpdates(MarshalManifestPath(basePath, ManifestEarliest), storageConfig,
		&ManifestUpdates{NewFiles: out})
	require.NoError(t, err)
	return manifestPath
}

func TestStatsRoundtrip(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	pt.Save(pt.CommonCfg.StorageType.Key, "local")
	dir := t.TempDir()
	pt.Save(pt.LocalStorageCfg.Path.Key, dir)
	t.Cleanup(func() {
		pt.Reset(pt.CommonCfg.StorageType.Key)
		pt.Reset(pt.LocalStorageCfg.Path.Key)
	})

	storageConfig := &indexpb.StorageConfig{
		RootPath:    dir,
		StorageType: "local",
	}

	t.Run("no stats", func(t *testing.T) {
		bp := filepath.Join(dir, "insert_log/1/2/3_no_stats")
		manifestPath := createBaseManifest(t, bp, storageConfig)

		stats, err := GetManifestStats(manifestPath, storageConfig)
		require.NoError(t, err)
		assert.Empty(t, stats)
	})

	t.Run("single bloom filter stat", func(t *testing.T) {
		bp := filepath.Join(dir, "insert_log/1/2/3_bf")
		manifestPath := createBaseManifest(t, bp, storageConfig)

		statPath := filepath.Join(bp, "_stats/bloom_filter.100/1")
		newManifest, err := AddStatsToManifest(manifestPath, storageConfig, []StatEntry{
			{
				Key:      "bloom_filter.100",
				Files:    []string{statPath},
				Metadata: map[string]string{"memory_size": "4096"},
			},
		})
		require.NoError(t, err)

		stats, err := GetManifestStats(newManifest, storageConfig)
		require.NoError(t, err)
		require.Contains(t, stats, "bloom_filter.100")

		stat := stats["bloom_filter.100"]
		require.Equal(t, 1, len(stat.Paths))
		assert.Equal(t, statPath, stat.Paths[0])
		assert.Equal(t, "4096", stat.Metadata["memory_size"])
	})

	t.Run("multiple stats with metadata", func(t *testing.T) {
		bp := filepath.Join(dir, "insert_log/1/2/3_multi_stats")
		manifestPath := createBaseManifest(t, bp, storageConfig)

		entries := []StatEntry{
			{
				Key:      "bloom_filter.100",
				Files:    []string{filepath.Join(bp, "_stats/bloom_filter.100/1")},
				Metadata: map[string]string{"memory_size": "2048"},
			},
			{
				Key:   "bm25.200",
				Files: []string{filepath.Join(bp, "_stats/bm25.200/1")},
			},
			{
				Key:   "text_index.300",
				Files: []string{filepath.Join(bp, "_stats/text_index.300/f1"), filepath.Join(bp, "_stats/text_index.300/f2")},
				Metadata: map[string]string{
					"version":  "5",
					"build_id": "42",
				},
			},
		}
		newManifest, err := AddStatsToManifest(manifestPath, storageConfig, entries)
		require.NoError(t, err)

		stats, err := GetManifestStats(newManifest, storageConfig)
		require.NoError(t, err)
		assert.Equal(t, 3, len(stats))

		// bloom filter
		bf := stats["bloom_filter.100"]
		require.Equal(t, 1, len(bf.Paths))
		assert.Equal(t, filepath.Join(bp, "_stats/bloom_filter.100/1"), bf.Paths[0])
		assert.Equal(t, "2048", bf.Metadata["memory_size"])

		// bm25
		bm := stats["bm25.200"]
		require.Equal(t, 1, len(bm.Paths))
		assert.Equal(t, filepath.Join(bp, "_stats/bm25.200/1"), bm.Paths[0])

		// text index with multiple files
		ti := stats["text_index.300"]
		require.Equal(t, 2, len(ti.Paths))
		assert.Equal(t, filepath.Join(bp, "_stats/text_index.300/f1"), ti.Paths[0])
		assert.Equal(t, filepath.Join(bp, "_stats/text_index.300/f2"), ti.Paths[1])
		assert.Equal(t, "5", ti.Metadata["version"])
		assert.Equal(t, "42", ti.Metadata["build_id"])
	})

	t.Run("empty stats input returns original manifest", func(t *testing.T) {
		bp := filepath.Join(dir, "insert_log/1/2/3_empty_stats")
		manifestPath := createBaseManifest(t, bp, storageConfig)

		sameManifest, err := AddStatsToManifest(manifestPath, storageConfig, []StatEntry{})
		require.NoError(t, err)
		assert.Equal(t, manifestPath, sameManifest)
	})
}

// TestStatsUpdateReplacesEntry verifies that calling AddStatsToManifest
// with the same key in separate transactions replaces (not appends) files.
// This is the underlying behavior that caused the multi-batch import bug:
// each batch overwrote the previous batch's bloom filter entry.
func TestStatsUpdateReplacesEntry(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	pt.Save(pt.CommonCfg.StorageType.Key, "local")
	dir := t.TempDir()
	pt.Save(pt.LocalStorageCfg.Path.Key, dir)
	t.Cleanup(func() {
		pt.Reset(pt.CommonCfg.StorageType.Key)
		pt.Reset(pt.LocalStorageCfg.Path.Key)
	})

	storageConfig := &indexpb.StorageConfig{
		RootPath:    dir,
		StorageType: "local",
	}

	bp := filepath.Join(dir, "insert_log/1/2/3_replace_test")
	manifestPath := createBaseManifest(t, bp, storageConfig)

	// Transaction 1: write bloom_filter.100 with file1
	file1 := filepath.Join(bp, "_stats/bloom_filter.100/1001")
	m1, err := AddStatsToManifest(manifestPath, storageConfig, []StatEntry{
		{
			Key:      "bloom_filter.100",
			Files:    []string{file1},
			Metadata: map[string]string{"memory_size": "100"},
		},
	})
	require.NoError(t, err)

	// Transaction 2: write bloom_filter.100 with file2 only (simulating naive per-batch write)
	file2 := filepath.Join(bp, "_stats/bloom_filter.100/1002")
	m2, err := AddStatsToManifest(m1, storageConfig, []StatEntry{
		{
			Key:      "bloom_filter.100",
			Files:    []string{file2},
			Metadata: map[string]string{"memory_size": "200"},
		},
	})
	require.NoError(t, err)

	// Verify: only file2 survives (update_stat replaces the entry)
	stats, err := GetManifestStats(m2, storageConfig)
	require.NoError(t, err)
	bf := stats["bloom_filter.100"]
	assert.Equal(t, 1, len(bf.Paths), "update_stat should replace, leaving only the last write's file")
	assert.Equal(t, file2, bf.Paths[0])
	assert.Equal(t, "200", bf.Metadata["memory_size"])
}

// TestStatsAccumulationAcrossTransactions verifies the fix: when files
// from the previous manifest are merged before update, all files survive.
func TestStatsAccumulationAcrossTransactions(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	pt.Save(pt.CommonCfg.StorageType.Key, "local")
	dir := t.TempDir()
	pt.Save(pt.LocalStorageCfg.Path.Key, dir)
	t.Cleanup(func() {
		pt.Reset(pt.CommonCfg.StorageType.Key)
		pt.Reset(pt.LocalStorageCfg.Path.Key)
	})

	storageConfig := &indexpb.StorageConfig{
		RootPath:    dir,
		StorageType: "local",
	}

	bp := filepath.Join(dir, "insert_log/1/2/3_accum_test")
	manifestPath := createBaseManifest(t, bp, storageConfig)

	// Simulate 3 import batches with the accumulation fix:
	// Before each update, read existing files and merge.
	currentManifest := manifestPath
	allBloomFiles := []string{}
	allBM25Files := []string{}

	for batch := 0; batch < 3; batch++ {
		bfFile := filepath.Join(bp, fmt.Sprintf("_stats/bloom_filter.100/%d", 1001+batch))
		bm25File := filepath.Join(bp, fmt.Sprintf("_stats/bm25.200/%d", 2001+batch))

		// Read existing stats from current manifest
		existingStats, err := GetManifestStats(currentManifest, storageConfig)
		require.NoError(t, err)

		// Merge existing bloom filter files
		bfFiles := []string{}
		if existing, ok := existingStats["bloom_filter.100"]; ok {
			bfFiles = append(bfFiles, existing.Paths...)
		}
		bfFiles = append(bfFiles, bfFile)
		allBloomFiles = append(allBloomFiles, bfFile)

		// Merge existing BM25 files
		bmFiles := []string{}
		if existing, ok := existingStats["bm25.200"]; ok {
			bmFiles = append(bmFiles, existing.Paths...)
		}
		bmFiles = append(bmFiles, bm25File)
		allBM25Files = append(allBM25Files, bm25File)

		newManifest, err := AddStatsToManifest(currentManifest, storageConfig, []StatEntry{
			{
				Key:      "bloom_filter.100",
				Files:    bfFiles,
				Metadata: map[string]string{"memory_size": fmt.Sprintf("%d", (batch+1)*100)},
			},
			{
				Key:   "bm25.200",
				Files: bmFiles,
			},
		})
		require.NoError(t, err)
		currentManifest = newManifest
	}

	// Verify: all 3 bloom filter files and 3 BM25 files survive
	stats, err := GetManifestStats(currentManifest, storageConfig)
	require.NoError(t, err)

	bf := stats["bloom_filter.100"]
	require.Equal(t, 3, len(bf.Paths), "bloom filter should have files from all 3 batches")
	assert.Equal(t, allBloomFiles, bf.Paths)
	assert.Equal(t, "300", bf.Metadata["memory_size"])

	bm := stats["bm25.200"]
	require.Equal(t, 3, len(bm.Paths), "bm25 stats should have files from all 3 batches")
	assert.Equal(t, allBM25Files, bm.Paths)
}

func TestGetDeltaLogPathsFromManifest(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	pt.Save(pt.CommonCfg.StorageType.Key, "local")
	dir := t.TempDir()
	pt.Save(pt.LocalStorageCfg.Path.Key, dir)
	t.Cleanup(func() {
		pt.Reset(pt.CommonCfg.StorageType.Key)
		pt.Reset(pt.LocalStorageCfg.Path.Key)
	})

	storageConfig := &indexpb.StorageConfig{
		RootPath:    dir,
		StorageType: "local",
	}

	// Use basePath that includes rootPath, matching production pattern:
	// basePath = path.Join(storageConfig.GetRootPath(), "insert_log", collID, partID, segID)
	basePath := filepath.Join(dir, "insert_log/1/2/3")

	t.Run("invalid manifest path", func(t *testing.T) {
		paths, err := GetDeltaLogPathsFromManifest("invalid-manifest-path", storageConfig)
		assert.Error(t, err)
		assert.Nil(t, paths)
	})

	t.Run("no delta logs", func(t *testing.T) {
		manifestPath := createBaseManifest(t, basePath, storageConfig)
		paths, err := GetDeltaLogPathsFromManifest(manifestPath, storageConfig)
		assert.NoError(t, err)
		assert.Nil(t, paths)
	})

	t.Run("single delta log", func(t *testing.T) {
		bp := filepath.Join(dir, "insert_log/1/2/3_single")
		manifestPath := createBaseManifest(t, bp, storageConfig)

		// deltaPath follows production pattern: path.Join(rootPath, "delta_log", collID, partID, segID, logID)
		deltaFullPath := filepath.Join(dir, "delta_log/1/2/3/101")
		newManifest, err := AddDeltaLogsToManifest(manifestPath, storageConfig, []DeltaLogEntry{
			{Path: deltaFullPath, NumEntries: 5},
		})
		require.NoError(t, err)

		paths, err := GetDeltaLogPathsFromManifest(newManifest, storageConfig)
		assert.NoError(t, err)
		require.Equal(t, 1, len(paths))
		// Verify the returned path resolves to the correct delta log location
		assert.Contains(t, paths[0], "delta_log/1/2/3/101")
	})

	t.Run("multiple delta logs", func(t *testing.T) {
		bp := filepath.Join(dir, "insert_log/1/2/3_multi")
		manifestPath := createBaseManifest(t, bp, storageConfig)

		deltaLogs := []DeltaLogEntry{
			{Path: filepath.Join(dir, "delta_log/1/2/3/201"), NumEntries: 5},
			{Path: filepath.Join(dir, "delta_log/1/2/3/202"), NumEntries: 3},
		}
		newManifest, err := AddDeltaLogsToManifest(manifestPath, storageConfig, deltaLogs)
		require.NoError(t, err)

		paths, err := GetDeltaLogPathsFromManifest(newManifest, storageConfig)
		assert.NoError(t, err)
		require.Equal(t, 2, len(paths))
		assert.Contains(t, paths[0], "delta_log/1/2/3/201")
		assert.Contains(t, paths[1], "delta_log/1/2/3/202")
	})

	t.Run("v3 delta log under basePath/_delta/", func(t *testing.T) {
		bp := filepath.Join(dir, "insert_log/1/2/3_v3delta")
		manifestPath := createBaseManifest(t, bp, storageConfig)

		// V3 deltaPath: basePath/_delta/{logID}
		deltaFullPath := filepath.Join(bp, "_delta/501")
		newManifest, err := AddDeltaLogsToManifest(manifestPath, storageConfig, []DeltaLogEntry{
			{Path: deltaFullPath, NumEntries: 8},
		})
		require.NoError(t, err)

		paths, err := GetDeltaLogPathsFromManifest(newManifest, storageConfig)
		assert.NoError(t, err)
		require.Equal(t, 1, len(paths))
		assert.Contains(t, paths[0], "_delta/501")
	})

	t.Run("zero-entry delta log marker is not a readable path", func(t *testing.T) {
		bp := filepath.Join(dir, "insert_log/1/2/3_zero_delta")
		manifestPath := createBaseManifest(t, bp, storageConfig)

		deltaFullPath := filepath.Join(bp, "_delta/601")
		newManifest, err := AddDeltaLogsToManifest(manifestPath, storageConfig, []DeltaLogEntry{
			{Path: deltaFullPath, NumEntries: 0},
		})
		require.NoError(t, err)

		paths, err := GetDeltaLogPathsFromManifest(newManifest, storageConfig)
		assert.NoError(t, err)
		assert.Nil(t, paths)
	})

	t.Run("empty deltaLogs input returns original manifest", func(t *testing.T) {
		manifestPath := createBaseManifest(t, basePath+"_empty", storageConfig)
		sameManifest, err := AddDeltaLogsToManifest(manifestPath, storageConfig, []DeltaLogEntry{})
		require.NoError(t, err)
		assert.Equal(t, manifestPath, sameManifest)
	})
}

func TestValidateDeltaLogMetadata(t *testing.T) {
	manifestPath := MarshalManifestPath("backup/insert_log/1/2/3", 7)

	t.Run("zero-entry marker may omit path", func(t *testing.T) {
		assert.NoError(t, validateDeltaLogMetadata(manifestPath, "", 0))
	})

	t.Run("negative entries are corrupt", func(t *testing.T) {
		err := validateDeltaLogMetadata(manifestPath, "delta/1", -1)
		assert.ErrorIs(t, err, merr.ErrDataIntegrity)
		assert.ErrorContains(t, err, "negative entries_num")
	})

	t.Run("positive entries require path", func(t *testing.T) {
		err := validateDeltaLogMetadata(manifestPath, "  ", 1)
		assert.ErrorIs(t, err, merr.ErrDataIntegrity)
		assert.ErrorContains(t, err, "but no path")
	})

	t.Run("positive entries with path are readable", func(t *testing.T) {
		assert.NoError(t, validateDeltaLogMetadata(manifestPath, "delta/1", 1))
	})
}

func TestCreateMilvusTableManifestFromSegmentManifests_ImportsSourceDeltalogs(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	pt.Save(pt.CommonCfg.StorageType.Key, "local")
	dir := t.TempDir()
	pt.Save(pt.LocalStorageCfg.Path.Key, dir)
	t.Cleanup(func() {
		pt.Reset(pt.CommonCfg.StorageType.Key)
		pt.Reset(pt.LocalStorageCfg.Path.Key)
	})

	storageConfig := &indexpb.StorageConfig{
		RootPath:    dir,
		StorageType: "local",
	}

	sourceBasePath := filepath.Join(dir, "insert_log/1/2/source")
	sourceManifest := createBaseManifest(t, sourceBasePath, storageConfig)
	sourceDeltaPath := filepath.Join(sourceBasePath, "_delta/701")
	sourceManifest, err := AddDeltaLogsToManifest(sourceManifest, storageConfig, []DeltaLogEntry{
		{Path: sourceDeltaPath, NumEntries: 7, FileSize: 84, MemorySize: 112},
	})
	require.NoError(t, err)

	targetBasePath := filepath.Join(dir, "insert_log/1/2/target")
	targetManifest, err := CreateMilvusTableManifestFromSegmentManifests(
		targetBasePath,
		[]string{"pk", "ts"},
		[]Fragment{{FilePath: sourceManifest, StartRow: 0, EndRow: 1, RowCount: 1}},
		storageConfig,
		ExternalSpecContext{},
	)
	require.NoError(t, err)

	paths, err := GetDeltaLogPathsFromManifest(targetManifest, storageConfig)
	require.NoError(t, err)
	require.Len(t, paths, 1)
	assert.Equal(t, sourceDeltaPath, paths[0])
	logs, err := GetDeltaLogsFromManifestWithExtfs(targetManifest, storageConfig, ExternalSpecContext{})
	require.NoError(t, err)
	assert.EqualValues(t, 84, logs[0].Binlogs[0].GetLogSize())
	assert.EqualValues(t, 112, logs[0].Binlogs[0].GetMemorySize())
}

func TestGetDeltaLogsFromManifestWithExtfsResolvesRelativeSourceDeltalogs(t *testing.T) {
	cfg := manifestTestStorageConfig(t)
	sourceBasePath := path.Join(cfg.GetRootPath(), "source/segment/10")
	sourceManifest := createBaseManifest(t, sourceBasePath, cfg)
	sourceDeltaPath := path.Join(sourceBasePath, "_delta/9001")

	sourceManifest, err := AddDeltaLogsToManifest(sourceManifest, cfg, []DeltaLogEntry{
		{Path: sourceDeltaPath, NumEntries: 7},
	})
	require.NoError(t, err)

	deltalogs, err := GetDeltaLogsFromManifestWithExtfs(sourceManifest, cfg, ExternalSpecContext{
		CollectionID: 42,
		Source:       "s3://source-bucket/snapshots/100/metadata/200.json",
		Spec:         `{"format":"milvus-table","extfs":{"cloud_provider":"aws","region":"us-west-2","access_key_id":"ak","access_key_value":"sk"}}`,
	})
	require.NoError(t, err)
	require.Len(t, deltalogs, 1)
	require.Len(t, deltalogs[0].GetBinlogs(), 1)
	assert.Equal(t, sourceDeltaPath, deltalogs[0].GetBinlogs()[0].GetLogPath())
	assert.Equal(t, int64(7), deltalogs[0].GetBinlogs()[0].GetEntriesNum())
}

func TestCreateMilvusTableManifestFromSegmentManifests_VirtualPKSkipsSourceDeltalogs(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	pt.Save(pt.CommonCfg.StorageType.Key, "local")
	dir := t.TempDir()
	pt.Save(pt.LocalStorageCfg.Path.Key, dir)
	t.Cleanup(func() {
		pt.Reset(pt.CommonCfg.StorageType.Key)
		pt.Reset(pt.LocalStorageCfg.Path.Key)
	})

	storageConfig := &indexpb.StorageConfig{
		RootPath:    dir,
		StorageType: "local",
	}

	sourceBasePath := filepath.Join(dir, "insert_log/1/2/source")
	sourceManifest := createBaseManifest(t, sourceBasePath, storageConfig)
	sourceDeltaPath := filepath.Join(sourceBasePath, "_delta/701")
	sourceManifest, err := AddDeltaLogsToManifest(sourceManifest, storageConfig, []DeltaLogEntry{
		{Path: sourceDeltaPath, NumEntries: 7},
	})
	require.NoError(t, err)

	targetBasePath := filepath.Join(dir, "insert_log/1/2/target")
	targetManifest, err := CreateMilvusTableManifestFromSegmentManifests(
		targetBasePath,
		[]string{"pk", "ts"},
		[]Fragment{{FilePath: sourceManifest, StartRow: 0, EndRow: 1, RowCount: 1}},
		storageConfig,
		ExternalSpecContext{MilvusTablePKMode: MilvusTablePrimaryKeyModeVirtual},
	)
	require.NoError(t, err)

	paths, err := GetDeltaLogPathsFromManifest(targetManifest, storageConfig)
	require.NoError(t, err)
	assert.Empty(t, paths)
}

func TestCreateMilvusTableManifestFromSegmentManifests_PreservesSourceFragmentIdentity(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	pt.Save(pt.CommonCfg.StorageType.Key, "local")
	dir := t.TempDir()
	pt.Save(pt.LocalStorageCfg.Path.Key, dir)
	t.Cleanup(func() {
		pt.Reset(pt.CommonCfg.StorageType.Key)
		pt.Reset(pt.LocalStorageCfg.Path.Key)
	})

	storageConfig := &indexpb.StorageConfig{
		RootPath:    dir,
		StorageType: "local",
	}

	sourceBasePath := filepath.Join(dir, "insert_log/1/2/source")
	sourceManifest := createBaseManifest(t, sourceBasePath, storageConfig)
	sourceRowCount := int64(7)
	sourceFragment := Fragment{
		FilePath: sourceManifest,
		StartRow: 0,
		EndRow:   sourceRowCount,
		RowCount: sourceRowCount,
	}
	targetBasePath := filepath.Join(dir, "insert_log/1/2/target")
	targetManifest, err := CreateMilvusTableManifestFromSegmentManifests(
		targetBasePath,
		[]string{"pk", "ts"},
		[]Fragment{sourceFragment},
		storageConfig,
		ExternalSpecContext{MilvusTablePKMode: MilvusTablePrimaryKeyModeVirtual},
	)
	require.NoError(t, err)

	fragments, err := ReadFragmentsFromManifest(targetManifest, storageConfig, []string{"pk"})
	require.NoError(t, err)
	require.Len(t, fragments, 1)
	assert.Equal(t, sourceManifest, fragments[0].FilePath)
	assert.Equal(t, int64(0), fragments[0].StartRow)
	assert.Equal(t, sourceRowCount, fragments[0].EndRow)
	assert.Equal(t, sourceRowCount, fragments[0].RowCount)
	assert.Empty(t, fragments[0].Properties)
	assert.Equal(t, FragmentIdentity(sourceFragment, externalspec.FormatMilvusTable), FragmentIdentity(fragments[0], externalspec.FormatMilvusTable))
}

func TestCreateMilvusTableManifestFromSegmentManifests_RejectsMissingSourceRowCount(t *testing.T) {
	_, err := CreateMilvusTableManifestFromSegmentManifests(
		"target",
		[]string{"pk"},
		[]Fragment{{FilePath: "source-manifest"}},
		&indexpb.StorageConfig{},
		ExternalSpecContext{},
	)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "non-positive row count")
}

func TestCreateMilvusTableManifestFromSegmentManifests_RejectsMultipleSourceFragments(t *testing.T) {
	_, err := CreateMilvusTableManifestFromSegmentManifests(
		"target",
		[]string{"pk"},
		[]Fragment{
			{FilePath: "source-manifest-1", RowCount: 1},
			{FilePath: "source-manifest-2", RowCount: 1},
		},
		&indexpb.StorageConfig{},
		ExternalSpecContext{},
	)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "exactly one source fragment")
}

func TestReadFragmentsFromManifest_MilvusTableCarriesManifestDeltalogs(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	pt.Save(pt.CommonCfg.StorageType.Key, "local")
	dir := t.TempDir()
	pt.Save(pt.LocalStorageCfg.Path.Key, dir)
	t.Cleanup(func() {
		pt.Reset(pt.CommonCfg.StorageType.Key)
		pt.Reset(pt.LocalStorageCfg.Path.Key)
	})

	storageConfig := &indexpb.StorageConfig{
		RootPath:    dir,
		StorageType: "local",
	}

	sourceBasePath := filepath.Join(dir, "insert_log/1/2/source")
	sourceManifest := createBaseManifest(t, sourceBasePath, storageConfig)
	sourceDeltaPath := filepath.Join(sourceBasePath, "_delta/701")
	sourceManifest, err := AddDeltaLogsToManifest(sourceManifest, storageConfig, []DeltaLogEntry{
		{Path: sourceDeltaPath, NumEntries: 7},
	})
	require.NoError(t, err)

	targetBasePath := filepath.Join(dir, "insert_log/1/2/target")
	targetManifest, err := CreateMilvusTableManifestFromSegmentManifests(
		targetBasePath,
		[]string{"pk", "ts"},
		[]Fragment{{FilePath: sourceManifest, StartRow: 0, EndRow: 1, RowCount: 1}},
		storageConfig,
		ExternalSpecContext{},
	)
	require.NoError(t, err)

	fragments, err := ReadFragmentsFromManifest(targetManifest, storageConfig, []string{"pk"})
	require.NoError(t, err)
	require.Len(t, fragments, 1)
	require.Len(t, fragments[0].Deltalogs, 1)
	require.Len(t, fragments[0].Deltalogs[0].GetBinlogs(), 1)
	assert.Equal(t, sourceDeltaPath, fragments[0].Deltalogs[0].GetBinlogs()[0].GetLogPath())
	assert.Equal(t, int64(7), fragments[0].Deltalogs[0].GetBinlogs()[0].GetEntriesNum())
}

func TestReadFragmentsFromManifest_MilvusTableCarriesZeroEntryDeltalogMarker(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	pt.Save(pt.CommonCfg.StorageType.Key, "local")
	dir := t.TempDir()
	pt.Save(pt.LocalStorageCfg.Path.Key, dir)
	t.Cleanup(func() {
		pt.Reset(pt.CommonCfg.StorageType.Key)
		pt.Reset(pt.LocalStorageCfg.Path.Key)
	})

	storageConfig := &indexpb.StorageConfig{
		RootPath:    dir,
		StorageType: "local",
	}
	sourceManifest := createBaseManifest(t, filepath.Join(dir, "insert_log/1/2/source"), storageConfig)
	targetBasePath := filepath.Join(dir, "insert_log/1/2/target")
	targetManifest, err := CreateMilvusTableManifestFromSegmentManifests(
		targetBasePath,
		[]string{"pk", "ts"},
		[]Fragment{{FilePath: sourceManifest, StartRow: 0, EndRow: 1, RowCount: 1}},
		storageConfig,
		ExternalSpecContext{MilvusTablePKMode: MilvusTablePrimaryKeyModeVirtual},
	)
	require.NoError(t, err)
	targetDeltaPath := filepath.Join(targetBasePath, "_delta/702")
	targetManifest, err = AddDeltaLogsToManifest(targetManifest, storageConfig, []DeltaLogEntry{
		{Path: targetDeltaPath, NumEntries: 0},
	})
	require.NoError(t, err)

	fragments, err := ReadFragmentsFromManifest(targetManifest, storageConfig, []string{"pk"})
	require.NoError(t, err)
	require.Len(t, fragments, 1)
	require.Len(t, fragments[0].Deltalogs, 1)
	require.Len(t, fragments[0].Deltalogs[0].GetBinlogs(), 1)
	assert.Equal(t, targetDeltaPath, fragments[0].Deltalogs[0].GetBinlogs()[0].GetLogPath())
	assert.Equal(t, int64(0), fragments[0].Deltalogs[0].GetBinlogs()[0].GetEntriesNum())
}

func TestCreateMilvusTableManifestFromSegmentManifests_ImportsSourceBloomFilterStats(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	pt.Save(pt.CommonCfg.StorageType.Key, "local")
	dir := t.TempDir()
	pt.Save(pt.LocalStorageCfg.Path.Key, dir)
	t.Cleanup(func() {
		pt.Reset(pt.CommonCfg.StorageType.Key)
		pt.Reset(pt.LocalStorageCfg.Path.Key)
	})

	storageConfig := &indexpb.StorageConfig{
		RootPath:    dir,
		StorageType: "local",
	}

	sourceBasePath := filepath.Join(dir, "insert_log/1/2/source")
	sourceManifest := createBaseManifest(t, sourceBasePath, storageConfig)
	sourceBFPath := filepath.Join(sourceBasePath, "_stats/bloom_filter.100/1001")
	sourceManifest, err := AddStatsToManifest(sourceManifest, storageConfig, []StatEntry{
		{
			Key:        "bloom_filter.100",
			Files:      []string{sourceBFPath},
			FileSize:   2048,
			MemorySize: 4096,
			Metadata:   map[string]string{"memory_size": "4096"},
		},
	})
	require.NoError(t, err)

	targetBasePath := filepath.Join(dir, "insert_log/1/2/target")
	targetManifest, err := CreateMilvusTableManifestFromSegmentManifests(
		targetBasePath,
		[]string{"pk", "ts"},
		[]Fragment{{FilePath: sourceManifest, StartRow: 0, EndRow: 1, RowCount: 1}},
		storageConfig,
		ExternalSpecContext{},
	)
	require.NoError(t, err)

	stats, err := GetManifestStats(targetManifest, storageConfig)
	require.NoError(t, err)
	assert.EqualValues(t, 2048, stats["bloom_filter.100"].FileSize)
	assert.EqualValues(t, 4096, stats["bloom_filter.100"].MemorySize)
	resolver := NewStatsResolver(targetManifest, storageConfig)
	paths, err := resolver.BloomFilterPaths(t.Context(), 100)
	require.NoError(t, err)
	require.Equal(t, []string{sourceBFPath}, paths)

	memorySize, err := resolver.BloomFilterMemorySize(t.Context(), 100)
	require.NoError(t, err)
	assert.EqualValues(t, 4096, memorySize)
}

func TestCreateMilvusTableManifestFromSegmentManifests_VirtualPKSkipsSourceBloomFilterStats(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	pt.Save(pt.CommonCfg.StorageType.Key, "local")
	dir := t.TempDir()
	pt.Save(pt.LocalStorageCfg.Path.Key, dir)
	t.Cleanup(func() {
		pt.Reset(pt.CommonCfg.StorageType.Key)
		pt.Reset(pt.LocalStorageCfg.Path.Key)
	})

	storageConfig := &indexpb.StorageConfig{
		RootPath:    dir,
		StorageType: "local",
	}

	sourceBasePath := filepath.Join(dir, "insert_log/1/2/source")
	sourceManifest := createBaseManifest(t, sourceBasePath, storageConfig)
	sourceBFPath := filepath.Join(sourceBasePath, "_stats/bloom_filter.100/1001")
	sourceManifest, err := AddStatsToManifest(sourceManifest, storageConfig, []StatEntry{
		{
			Key:      "bloom_filter.100",
			Files:    []string{sourceBFPath},
			Metadata: map[string]string{"memory_size": "4096"},
		},
	})
	require.NoError(t, err)

	targetBasePath := filepath.Join(dir, "insert_log/1/2/target")
	targetManifest, err := CreateMilvusTableManifestFromSegmentManifests(
		targetBasePath,
		[]string{"pk", "ts"},
		[]Fragment{{FilePath: sourceManifest, StartRow: 0, EndRow: 1, RowCount: 1}},
		storageConfig,
		ExternalSpecContext{MilvusTablePKMode: MilvusTablePrimaryKeyModeVirtual},
	)
	require.NoError(t, err)

	resolver := NewStatsResolver(targetManifest, storageConfig)
	paths, err := resolver.BloomFilterPaths(t.Context(), 100)
	require.NoError(t, err)
	assert.Empty(t, paths)

	memorySize, err := resolver.BloomFilterMemorySize(t.Context(), 100)
	require.NoError(t, err)
	assert.EqualValues(t, 0, memorySize)
}
