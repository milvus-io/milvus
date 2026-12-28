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

//go:build dynamic

package packed

import (
	"context"
	"fmt"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/apache/arrow/go/v17/parquet"
	"github.com/apache/arrow/go/v17/parquet/pqarrow"
	"github.com/bytedance/mockey"
	"github.com/iskorotkov/avro/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	snapshotio "github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestExploreFiles_EmptyColumns(t *testing.T) {
	tmpDir := t.TempDir()
	config := &indexpb.StorageConfig{
		StorageType: "local",
		BucketName:  tmpDir,
		RootPath:    tmpDir,
	}

	// Empty columns should still work
	files, _, err := ExploreFilesReturnManifestPath([]string{}, "parquet", "/tmp", "/nonexistent", config, ExternalSpecContext{})

	// Expect error due to nonexistent directory
	assert.Error(t, err)
	assert.Nil(t, files)
}

func TestExploreFiles_InvalidDirectory(t *testing.T) {
	tmpDir := t.TempDir()
	config := &indexpb.StorageConfig{
		StorageType: "local",
		BucketName:  tmpDir,
		RootPath:    tmpDir,
	}

	files, _, err := ExploreFilesReturnManifestPath(
		[]string{"col1", "col2"},
		"parquet",
		"/nonexistent/base",
		"/nonexistent/explore",
		config,
		ExternalSpecContext{},
	)

	assert.Error(t, err)
	// A nonexistent directory is LOON_FILE_NOT_FOUND (code 12): the FFI
	// err_code now survives into the classification, so this is a permanent
	// failure -- retrying a 404 cannot succeed -- not a transient one.
	assert.ErrorIs(t, err, ErrLoonPermanent)
	assert.NotErrorIs(t, err, ErrLoonTransient)
	assert.Nil(t, files)
}

func TestGetFileInfo_NonexistentFile(t *testing.T) {
	tmpDir := t.TempDir()
	config := &indexpb.StorageConfig{
		StorageType: "local",
		BucketName:  tmpDir,
		RootPath:    tmpDir,
	}

	info, err := GetFileInfo("parquet", "/nonexistent/file.parquet", config, ExternalSpecContext{})

	assert.Error(t, err)
	assert.Nil(t, info)
}

func TestGetFileInfo_InvalidFormat(t *testing.T) {
	tmpDir := t.TempDir()
	config := &indexpb.StorageConfig{
		StorageType: "local",
		BucketName:  tmpDir,
		RootPath:    tmpDir,
	}

	// Create a temp file
	tmpFile := filepath.Join(tmpDir, "test.txt")
	err := os.WriteFile(tmpFile, []byte("not a parquet file"), 0o600)
	require.NoError(t, err)

	info, err := GetFileInfo("parquet", tmpFile, config, ExternalSpecContext{})

	// Should fail because it's not a valid parquet file
	assert.Error(t, err)
	assert.Nil(t, info)
}

func TestCreateManifestForSegment_EmptyFragments(t *testing.T) {
	tmpDir := t.TempDir()
	config := &indexpb.StorageConfig{
		StorageType: "local",
		BucketName:  tmpDir,
		RootPath:    tmpDir,
	}

	manifestPath, err := CreateManifestForSegment(
		"/test",
		[]string{"col1"},
		"parquet",
		[]Fragment{},
		config,
	)

	assert.Error(t, err)
	assert.Empty(t, manifestPath)
	assert.Contains(t, err.Error(), "fragments cannot be empty")
}

func TestCreateManifestForSegment_InvalidBasePath(t *testing.T) {
	tmpDir := t.TempDir()
	config := &indexpb.StorageConfig{
		StorageType: "local",
		BucketName:  tmpDir,
		RootPath:    tmpDir,
	}

	fragments := []Fragment{
		{
			FragmentID: 0,
			FilePath:   "/data/file.parquet",
			StartRow:   0,
			EndRow:     1000,
			RowCount:   1000,
		},
	}

	// NOTE: C FFI does not validate base path at creation time (paths are virtual in object storage),
	// so this may succeed. We only verify no panic occurs.
	_, _ = CreateManifestForSegment(
		"/test/path",
		[]string{"col1"},
		"parquet",
		fragments,
		config,
	)
}

func TestManifestColumnGroupsToFragments_DeduplicatesByPathRange(t *testing.T) {
	groups := []manifestColumnGroup{
		{
			Columns: []string{"id", "vector"},
			Fragments: []Fragment{
				{FilePath: "a.parquet", StartRow: 0, EndRow: 10, RowCount: 10},
			},
		},
		{
			Columns: []string{"score"},
			Fragments: []Fragment{
				{FilePath: "a.parquet", StartRow: 0, EndRow: 10, RowCount: 10},
			},
		},
	}

	fragments := manifestColumnGroupsToFragments(groups)
	assert.Len(t, fragments, 1)
	assert.Equal(t, "a.parquet", fragments[0].FilePath)
	assert.Equal(t, int64(0), fragments[0].StartRow)
	assert.Equal(t, int64(10), fragments[0].EndRow)
}

func TestManifestColumnGroupsToFragments_KeepsDifferentPaimonSnapshots(t *testing.T) {
	groups := []manifestColumnGroup{
		{
			Columns: []string{"id"},
			Fragments: []Fragment{{
				FilePath: "same.parquet", StartRow: 0, EndRow: 7, RowCount: 7,
				Properties: map[string]string{"metadata": `{"version":1,"read_path":"data-split","snapshot_id":1}`},
			}},
		},
		{
			Columns: []string{"vector"},
			Fragments: []Fragment{{
				FilePath: "same.parquet", StartRow: 0, EndRow: 7, RowCount: 7,
				Properties: map[string]string{"metadata": `{"version":1,"read_path":"data-split","snapshot_id":2}`},
			}},
		},
	}

	fragments := manifestColumnGroupsToFragments(groups)
	require.Len(t, fragments, 2)
	assert.NotEqual(t, FragmentIdentity(fragments[0]), FragmentIdentity(fragments[1]))
}

func TestFragmentIdentityIgnoresNonPaimonProperties(t *testing.T) {
	first := Fragment{FilePath: "data.parquet", StartRow: 0, EndRow: 10}
	second := first
	second.Properties = map[string]string{"metadata": `[{"path":"delete.parquet"}]`, "file_size": "100"}
	assert.Equal(t, FragmentIdentity(first), FragmentIdentity(second))
}

func TestPaimonDirectFileIdentityIsStableAcrossSnapshots(t *testing.T) {
	base := Fragment{
		FilePath: "s3://bucket/table/bucket-0/data-1.parquet",
		StartRow: 0,
		EndRow:   10,
		RowCount: 10,
	}

	// The same physical file re-planned under a newer snapshot keeps its
	// identity: this is what lets refresh keep segments for unchanged
	// append-only files.
	snapshotOne := base
	snapshotOne.Properties = map[string]string{
		"metadata": `{"version":1,"read_path":"direct-file","bucket":1,"snapshot_id":1,"record_count":10}`,
	}
	snapshotTwo := base
	snapshotTwo.Properties = map[string]string{
		"metadata": `{"version":1,"read_path":"direct-file","bucket":1,"snapshot_id":2,"record_count":10}`,
	}
	assert.Equal(t, FragmentIdentity(snapshotOne), FragmentIdentity(snapshotTwo))

	// Future fields are conservatively part of the read identity. Only the
	// snapshot id is intentionally ignored for direct files.
	futureSemantics := base
	futureSemantics.Properties = map[string]string{
		"metadata": `{"version":1,"read_path":"direct-file","bucket":1,"snapshot_id":2,"record_count":10,` +
			`"reader_semantics":"v2"}`,
	}
	assert.NotEqual(t, FragmentIdentity(snapshotTwo), FragmentIdentity(futureSemantics))

	// Community ColumnGroupFile properties outside the Paimon descriptor also
	// remain part of the identity.
	withFileSize := snapshotTwo
	withFileSize.Properties = maps.Clone(snapshotTwo.Properties)
	withFileSize.Properties["file_size"] = "123"
	assert.NotEqual(t, FragmentIdentity(snapshotTwo), FragmentIdentity(withFileSize))

	// Any deletion-vector change is a physical state change and must break
	// the identity: a new deletion vector...
	withDeletion := base
	withDeletion.Properties = map[string]string{
		"metadata": `{"version":1,"read_path":"direct-file","bucket":1,"snapshot_id":2,"record_count":8,` +
			`"deletion_file":{"path":"s3://bucket/table/index/dv-1","offset":1,"length":24,"cardinality":2}}`,
	}
	assert.NotEqual(t, FragmentIdentity(snapshotOne), FragmentIdentity(withDeletion))

	// ...or a rewritten deletion vector (same cardinality, different region).
	movedDeletion := base
	movedDeletion.Properties = map[string]string{
		"metadata": `{"version":1,"read_path":"direct-file","bucket":1,"snapshot_id":3,"record_count":8,` +
			`"deletion_file":{"path":"s3://bucket/table/index/dv-2","offset":40,"length":24,"cardinality":2}}`,
	}
	assert.NotEqual(t, FragmentIdentity(withDeletion), FragmentIdentity(movedDeletion))

	// A different row range or file path is a different fragment.
	otherRange := snapshotOne
	otherRange.StartRow, otherRange.EndRow = 10, 20
	assert.NotEqual(t, FragmentIdentity(snapshotOne), FragmentIdentity(otherRange))

	// Data-split descriptors bind their pinned snapshot by design, so their
	// identity must keep changing with the snapshot.
	dataSplitOne := base
	dataSplitOne.Properties = map[string]string{
		"metadata": `{"version":1,"read_path":"data-split","snapshot_id":1,"record_count":10,"payload":"AAA"}`,
	}
	dataSplitTwo := base
	dataSplitTwo.Properties = map[string]string{
		"metadata": `{"version":1,"read_path":"data-split","snapshot_id":2,"record_count":10,"payload":"BBB"}`,
	}
	assert.NotEqual(t, FragmentIdentity(dataSplitOne), FragmentIdentity(dataSplitTwo))

	// Non-Paimon metadata (no read_path field) keeps the path/range identity.
	iceberg := base
	iceberg.Properties = map[string]string{"metadata": `{"manifest":"v2"}`}
	assert.NotEqual(t, FragmentIdentity(iceberg), FragmentIdentity(snapshotOne))

	// Direct-file fragments with identical physical state dedup to one.
	duplicated := manifestColumnGroupsToFragments([]manifestColumnGroup{
		{Columns: []string{"id"}, Fragments: []Fragment{snapshotOne}},
		{Columns: []string{"vector"}, Fragments: []Fragment{snapshotTwo}},
	})
	assert.Len(t, duplicated, 1)
}

func TestPaimonRoutingMetaValidatesDescriptorVersionAndBucket(t *testing.T) {
	readPath, bucket, err := PaimonRoutingMeta(map[string]string{
		"metadata": `{"version":1,"read_path":"data-split","bucket":7}`,
	})
	require.NoError(t, err)
	assert.Equal(t, PaimonDataSplitReadPath, readPath)
	assert.Equal(t, int32(7), bucket)

	readPath, bucket, err = PaimonRoutingMeta(map[string]string{
		"metadata": `{"version":1,"read_path":"direct-file"}`,
	})
	require.NoError(t, err)
	assert.Equal(t, "direct-file", readPath)
	assert.Zero(t, bucket)

	_, _, err = PaimonRoutingMeta(map[string]string{
		"metadata": `{"version":2,"read_path":"data-split","bucket":7}`,
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unsupported Paimon metadata version")

	_, _, err = PaimonRoutingMeta(map[string]string{
		"metadata": `{"version":1,"read_path":"data-split"}`,
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "has no bucket")
}

func TestColumnsToAppend_SkipsExistingSameFragments(t *testing.T) {
	existing := []manifestColumnGroup{
		{
			Columns: []string{"id"},
			Fragments: []Fragment{
				{FilePath: "a.parquet", StartRow: 0, EndRow: 10, RowCount: 10},
			},
		},
	}
	requested := []string{"id", "score"}
	fragments := []Fragment{{FilePath: "a.parquet", StartRow: 0, EndRow: 10, RowCount: 10}}

	columns, err := columnsToAppend(existing, requested, fragments)
	assert.NoError(t, err)
	assert.Equal(t, []string{"score"}, columns)
}

func TestColumnsToAppendRejectsExistingDifferentFragments(t *testing.T) {
	existing := []manifestColumnGroup{
		{
			Columns: []string{"id"},
			Fragments: []Fragment{
				{FilePath: "a.parquet", StartRow: 0, EndRow: 5, RowCount: 5},
			},
		},
	}
	requested := []string{"id"}
	fragments := []Fragment{{FilePath: "a.parquet", StartRow: 0, EndRow: 10, RowCount: 10}}

	_, err := columnsToAppend(existing, requested, fragments)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "already exists with different fragments")
}

func TestColumnsToAppendRejectsDuplicateExistingColumnWithDifferentFragments(t *testing.T) {
	existing := []manifestColumnGroup{
		{
			Columns: []string{"id"},
			Fragments: []Fragment{
				{FilePath: "a.parquet", StartRow: 0, EndRow: 10, RowCount: 10},
			},
		},
		{
			Columns: []string{"id"},
			Fragments: []Fragment{
				{FilePath: "a.parquet", StartRow: 10, EndRow: 20, RowCount: 10},
			},
		},
	}
	requested := []string{"id"}
	fragments := []Fragment{{FilePath: "a.parquet", StartRow: 0, EndRow: 10, RowCount: 10}}

	_, err := columnsToAppend(existing, requested, fragments)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "column id already exists with different fragments")
}

func TestColumnsToAppend_DeduplicatesDuplicateRequestedMissingColumns(t *testing.T) {
	requested := []string{"score", "id", "score", "id"}
	fragments := []Fragment{{FilePath: "a.parquet", StartRow: 0, EndRow: 10, RowCount: 10}}

	columns, err := columnsToAppend(nil, requested, fragments)
	assert.NoError(t, err)
	assert.Equal(t, []string{"score", "id"}, columns)
}

func TestAppendSegmentManifestColumnsPreservesExistingColumnGroup(t *testing.T) {
	config := manifestTestStorageConfig(t)
	base := filepath.Join(config.RootPath, "segment")
	fragments := []Fragment{{FilePath: filepath.Join(config.RootPath, "a.parquet"), EndRow: 10, RowCount: 10}}
	initial, err := CreateManifestForSegment(base, []string{"id"}, "parquet", fragments, config)
	require.NoError(t, err)

	next, err := AppendSegmentManifestColumns(t.Context(), initial, "parquet", []string{"score"}, fragments, config)
	require.NoError(t, err)
	require.Equal(t, MarshalManifestPath(base, 2), next)
	groups, err := readColumnGroupsFromManifest(next, config)
	require.NoError(t, err)
	require.Len(t, groups, 2)
	require.Equal(t, []string{"id"}, groups[0].Columns)
	require.Equal(t, []string{"score"}, groups[1].Columns)
	require.Equal(t, groups[0].Fragments, groups[1].Fragments)
}

func TestAppendSegmentManifestColumnsValidationPaths(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := AppendSegmentManifestColumns(ctx, "manifest", "parquet", []string{"score"}, []Fragment{
		{FilePath: "a.parquet", StartRow: 0, EndRow: 10, RowCount: 10},
	}, &indexpb.StorageConfig{StorageType: "local"})
	assert.ErrorIs(t, err, context.Canceled)

	oldManifestPath := MarshalManifestPath("segment", 3)
	got, err := AppendSegmentManifestColumns(context.Background(), oldManifestPath, "parquet", nil, []Fragment{
		{FilePath: "a.parquet", StartRow: 0, EndRow: 10, RowCount: 10},
	}, &indexpb.StorageConfig{StorageType: "local"})
	assert.NoError(t, err)
	assert.Equal(t, oldManifestPath, got)

	_, err = AppendSegmentManifestColumns(context.Background(), oldManifestPath, "parquet", []string{"score"}, nil,
		&indexpb.StorageConfig{StorageType: "local"})
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "fragments cannot be empty")
}

func TestAppendSegmentManifestColumnsReadAndNoopPaths(t *testing.T) {
	config := &indexpb.StorageConfig{StorageType: "local"}
	oldManifestPath := MarshalManifestPath("segment", 3)
	fragments := []Fragment{{FilePath: "a.parquet", StartRow: 0, EndRow: 10, RowCount: 10}}

	mockReadErr := mockey.Mock(readColumnGroupsFromManifest).Return(nil, fmt.Errorf("read failed")).Build()
	_, err := AppendSegmentManifestColumns(context.Background(), oldManifestPath, "parquet", []string{"score"}, fragments, config)
	mockReadErr.UnPatch()
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "failed to read manifest column groups")

	existing := []manifestColumnGroup{{
		Columns:   []string{"score"},
		Fragments: fragments,
	}}
	mockReadNoop := mockey.Mock(readColumnGroupsFromManifest).Return(existing, nil).Build()
	got, err := AppendSegmentManifestColumns(context.Background(), oldManifestPath, "parquet", []string{"score"}, fragments, config)
	mockReadNoop.UnPatch()
	assert.NoError(t, err)
	assert.Equal(t, oldManifestPath, got)

	mockReadParse := mockey.Mock(readColumnGroupsFromManifest).Return(nil, nil).Build()
	_, err = AppendSegmentManifestColumns(context.Background(), "not-json", "parquet", []string{"score"}, fragments, config)
	mockReadParse.UnPatch()
	assert.ErrorIs(t, err, merr.ErrDataIntegrity)
	assert.Contains(t, err.Error(), "parse base manifest path")
}

func TestFileInfo_Struct(t *testing.T) {
	info := FileInfo{
		FilePath: "/data/test.parquet",
		NumRows:  1000000,
	}

	assert.Equal(t, "/data/test.parquet", info.FilePath)
	assert.Equal(t, int64(1000000), info.NumRows)
}

func TestFragment_Struct(t *testing.T) {
	fragment := Fragment{
		FragmentID: 1,
		FilePath:   "/data/large.parquet",
		StartRow:   1000000,
		EndRow:     2000000,
		RowCount:   1000000,
	}

	assert.Equal(t, int64(1), fragment.FragmentID)
	assert.Equal(t, "/data/large.parquet", fragment.FilePath)
	assert.Equal(t, int64(1000000), fragment.StartRow)
	assert.Equal(t, int64(2000000), fragment.EndRow)
	assert.Equal(t, int64(1000000), fragment.RowCount)
}

func TestFragment_RowCountConsistency(t *testing.T) {
	// Test that RowCount should equal EndRow - StartRow
	testCases := []struct {
		startRow int64
		endRow   int64
	}{
		{0, 1000},
		{1000, 2000},
		{0, 1000000},
		{5000000, 10000000},
	}

	for _, tc := range testCases {
		fragment := Fragment{
			FragmentID: 0,
			FilePath:   "/data/test.parquet",
			StartRow:   tc.startRow,
			EndRow:     tc.endRow,
			RowCount:   tc.endRow - tc.startRow,
		}

		assert.Equal(t, fragment.EndRow-fragment.StartRow, fragment.RowCount)
	}
}

func TestNewFragmentIDGenerator(t *testing.T) {
	gen := NewFragmentIDGenerator(0)
	assert.Equal(t, int64(0), gen())
	assert.Equal(t, int64(1), gen())
	assert.Equal(t, int64(2), gen())

	gen2 := NewFragmentIDGenerator(100)
	assert.Equal(t, int64(100), gen2())
	assert.Equal(t, int64(101), gen2())
}

func TestSplitFileToFragments_SmallFile(t *testing.T) {
	gen := NewFragmentIDGenerator(0)
	fragments := SplitFileToFragments("/data/small.parquet", 500, 1000, nil, gen)

	assert.Len(t, fragments, 1)
	assert.Equal(t, int64(0), fragments[0].FragmentID)
	assert.Equal(t, "/data/small.parquet", fragments[0].FilePath)
	assert.Equal(t, int64(0), fragments[0].StartRow)
	assert.Equal(t, int64(500), fragments[0].EndRow)
	assert.Equal(t, int64(500), fragments[0].RowCount)
}

func TestSplitFileToFragments_ExactLimit(t *testing.T) {
	gen := NewFragmentIDGenerator(0)
	fragments := SplitFileToFragments("/data/exact.parquet", 1000, 1000, nil, gen)

	assert.Len(t, fragments, 1)
	assert.Equal(t, int64(0), fragments[0].StartRow)
	assert.Equal(t, int64(1000), fragments[0].EndRow)
}

func TestSplitFileToFragments_LargeFile(t *testing.T) {
	gen := NewFragmentIDGenerator(0)
	fragments := SplitFileToFragments("/data/large.parquet", 2500, 1000, nil, gen)

	assert.Len(t, fragments, 3)
	// Fragment 0: [0, 1000)
	assert.Equal(t, int64(0), fragments[0].FragmentID)
	assert.Equal(t, int64(0), fragments[0].StartRow)
	assert.Equal(t, int64(1000), fragments[0].EndRow)
	assert.Equal(t, int64(1000), fragments[0].RowCount)
	// Fragment 1: [1000, 2000)
	assert.Equal(t, int64(1), fragments[1].FragmentID)
	assert.Equal(t, int64(1000), fragments[1].StartRow)
	assert.Equal(t, int64(2000), fragments[1].EndRow)
	// Fragment 2: [2000, 2500) — partial last fragment
	assert.Equal(t, int64(2), fragments[2].FragmentID)
	assert.Equal(t, int64(2000), fragments[2].StartRow)
	assert.Equal(t, int64(2500), fragments[2].EndRow)
	assert.Equal(t, int64(500), fragments[2].RowCount)
}

func TestSplitFileToFragments_Properties(t *testing.T) {
	properties := map[string]string{"dataset_version": "10", "extra": "preserved"}
	for _, tc := range []struct {
		rows      int64
		fragments int
	}{{0, 1}, {500, 1}, {1000, 1}, {2500, 3}} {
		fragments := SplitFileToFragments("/data/file.parquet", tc.rows, 1000, properties, NewFragmentIDGenerator(0))
		require.Len(t, fragments, tc.fragments)
		for _, fragment := range fragments {
			assert.Equal(t, properties, fragment.Properties)
		}
	}
}

func TestSplitFileToFragments_FragmentIDContinuity(t *testing.T) {
	gen := NewFragmentIDGenerator(10)
	fragments := SplitFileToFragments("/data/f.parquet", 3000, 1000, nil, gen)

	assert.Len(t, fragments, 3)
	assert.Equal(t, int64(10), fragments[0].FragmentID)
	assert.Equal(t, int64(11), fragments[1].FragmentID)
	assert.Equal(t, int64(12), fragments[2].FragmentID)
}

func TestGetColumnNamesFromSchema_Nil(t *testing.T) {
	assert.Nil(t, GetColumnNamesFromSchema(nil))
}

func TestGetColumnNamesFromSchema_NoExternalField(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{Name: "id"},
			{Name: "vector"},
		},
	}
	columns := GetColumnNamesFromSchema(schema)
	assert.Equal(t, []string{"id", "vector"}, columns)
}

func TestGetColumnNamesFromSchema_WithExternalField(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{Name: "id", ExternalField: "external_id"},
			{Name: "vector"},
			{Name: "text", ExternalField: "raw_text"},
		},
	}
	columns := GetColumnNamesFromSchema(schema)
	assert.Equal(t, []string{"external_id", "vector", "raw_text"}, columns)
}

func TestGetColumnNamesFromSchema_MilvusTableUsesSourceFieldIDs(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		ExternalSource: "s3://bucket/snapshots/100/metadata/200.json",
		ExternalSpec:   `{"format":"milvus-table"}`,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 0, Name: "__virtual_pk__"},
			{FieldID: 100, Name: "target_pk", ExternalField: "pk"},
			{FieldID: 101, Name: "target_vector", ExternalField: "vector"},
		},
	}
	columns := GetColumnNamesFromSchema(schema)
	assert.Equal(t, []string{"100", "101"}, columns)
}

func TestGetColumnNamesFromSchema_MilvusTableSourceSchemaUsesFieldIDs(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		ExternalSource: "s3://bucket/snapshots/100/metadata/200.json",
		ExternalSpec:   `{"format":"milvus-table"}`,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk"},
			{FieldID: 101, Name: "vector"},
		},
	}
	columns := GetColumnNamesFromSchema(schema)
	assert.Equal(t, []string{"100", "101"}, columns)
}

func TestGetColumnNamesFromSchema_MilvusTableRealPKIncludesTimestamp(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		ExternalSource: "s3://bucket/snapshots/100/metadata/200.json",
		ExternalSpec:   `{"format":"milvus-table"}`,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", IsPrimaryKey: true},
			{FieldID: 101, Name: "vector"},
			{FieldID: common.TimeStampField, Name: common.TimeStampFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: common.RowIDField, Name: common.RowIDFieldName, DataType: schemapb.DataType_Int64},
		},
	}

	columns := GetColumnNamesFromSchema(schema)
	assert.Equal(t, []string{"100", "101", "1"}, columns)
}

func TestGetColumnNamesFromSchema_EmptyFields(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{},
	}
	columns := GetColumnNamesFromSchema(schema)
	assert.Nil(t, columns)
}

func TestGetColumnNamesFromSchema_ExternalSkipsFunctionOutputAndSystemFields(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		ExternalSource: "s3://bucket/path",
		Fields: []*schemapb.FieldSchema{
			{Name: "id", ExternalField: "external_id"},
			{Name: "virtual_pk"},
			{Name: "sparse", IsFunctionOutput: true},
		},
	}
	columns := GetColumnNamesFromSchema(schema)
	assert.Equal(t, []string{"external_id"}, columns)
}

func TestGetColumnNamesFromSchema_MilvusTableSkipsFunctionOutput(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		ExternalSource: "s3://bucket/snapshots/100/metadata/200.json",
		ExternalSpec:   `{"format":"milvus-table"}`,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "text", ExternalField: "text"},
			{FieldID: 101, Name: "vec", ExternalField: "vec"},
			{FieldID: 102, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true},
		},
		Functions: []*schemapb.FunctionSchema{
			{
				Name:             "bm25",
				InputFieldNames:  []string{"text"},
				OutputFieldNames: []string{"sparse"},
			},
		},
	}

	columns := GetColumnNamesFromSchema(schema)
	assert.Equal(t, []string{"100", "101"}, columns)
}

func TestHasExternalPrimaryKey(t *testing.T) {
	assert.False(t, HasExternalPrimaryKey(nil))

	assert.True(t, HasExternalPrimaryKey(&schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{Name: "id", IsPrimaryKey: true, ExternalField: "source_id"},
		},
	}))

	assert.False(t, HasExternalPrimaryKey(&schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{Name: "__virtual_pk__", IsPrimaryKey: true},
			{Name: "id", ExternalField: "source_id"},
		},
	}))

	assert.False(t, HasExternalPrimaryKey(&schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{Name: "id", ExternalField: "source_id"},
		},
	}))
}

func TestBuildCurrentSegmentFragments_NoManifest(t *testing.T) {
	segments := []*datapb.SegmentInfo{
		{ID: 1, NumOfRows: 1000},
		{ID: 2, NumOfRows: 2000},
	}
	result, err := BuildCurrentSegmentFragments(segments, nil, nil)
	assert.NoError(t, err)
	assert.Len(t, result, 2)

	// Check virtual fragment for segment 1
	assert.Len(t, result[1], 1)
	assert.Equal(t, int64(1), result[1][0].FragmentID)
	assert.Equal(t, "", result[1][0].FilePath)
	assert.Equal(t, int64(0), result[1][0].StartRow)
	assert.Equal(t, int64(1000), result[1][0].EndRow)
	assert.Equal(t, int64(1000), result[1][0].RowCount)

	// Check virtual fragment for segment 2
	assert.Len(t, result[2], 1)
	assert.Equal(t, int64(2000), result[2][0].RowCount)
}

func TestBuildCurrentSegmentFragments_EmptySegments(t *testing.T) {
	result, err := BuildCurrentSegmentFragments(nil, nil, nil)
	assert.NoError(t, err)
	assert.Empty(t, result)
}

func TestBuildCurrentSegmentFragments_ManifestPathWithNilConfig(t *testing.T) {
	// When storageConfig is nil, manifest path should be skipped (use virtual fragment)
	segments := []*datapb.SegmentInfo{
		{ID: 1, NumOfRows: 500, ManifestPath: "some/path"},
	}
	result, err := BuildCurrentSegmentFragments(segments, nil, nil)
	assert.NoError(t, err)
	assert.Len(t, result[1], 1)
	assert.Equal(t, int64(500), result[1][0].RowCount)
}

func TestBuildCurrentSegmentFragments_PassesColumns(t *testing.T) {
	storageConfig := &indexpb.StorageConfig{RootPath: "files", StorageType: "local"}
	segments := []*datapb.SegmentInfo{
		{ID: 1, NumOfRows: 500, ManifestPath: MarshalManifestPath("files/insert_log/1/2/3", 1)},
	}
	expected := []Fragment{{FragmentID: 7, FilePath: "/data/file.parquet", RowCount: 500}}

	called := false
	mockRead := mockey.Mock(ReadFragmentsFromManifest).
		To(func(manifestPath string, storageConfig *indexpb.StorageConfig, columns []string) ([]Fragment, error) {
			assert.Equal(t, []string{"text_col"}, append([]string(nil), columns...))
			called = true
			return expected, nil
		}).Build()
	defer mockRead.UnPatch()

	result, err := BuildCurrentSegmentFragments(segments, storageConfig, []string{"text_col"})
	require.NoError(t, err)
	assert.Equal(t, expected, result[1])
	assert.True(t, called)
}

func TestBuildCurrentSegmentFragments_ManifestErrorsAndEmptyResult(t *testing.T) {
	storageConfig := &indexpb.StorageConfig{RootPath: "files", StorageType: "local"}
	segments := []*datapb.SegmentInfo{
		{ID: 1, NumOfRows: 500, ManifestPath: MarshalManifestPath("files/insert_log/1/2/3", 1)},
	}

	mockRead := mockey.Mock(ReadFragmentsFromManifest).Return(nil, fmt.Errorf("read failed")).Build()
	_, err := BuildCurrentSegmentFragments(segments, storageConfig, []string{"text_col"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to read manifest for segment 1")
	mockRead.UnPatch()

	mockRead = mockey.Mock(ReadFragmentsFromManifest).Return(nil, nil).Build()
	defer mockRead.UnPatch()
	result, err := BuildCurrentSegmentFragments(segments, storageConfig, []string{"missing_col"})
	require.NoError(t, err)
	require.Len(t, result[1], 1)
	assert.Equal(t, int64(1), result[1][0].FragmentID)
	assert.Equal(t, int64(500), result[1][0].RowCount)
}

func TestBuildCurrentSegmentFragmentsConcurrently_BoundsManifestReads(t *testing.T) {
	storageConfig := &indexpb.StorageConfig{RootPath: "files", StorageType: "local"}
	segments := make([]*datapb.SegmentInfo, 5)
	for i := range segments {
		segments[i] = &datapb.SegmentInfo{
			ID:           int64(i + 1),
			ManifestPath: fmt.Sprintf("manifest-%d", i+1),
		}
	}

	var active int32
	var maxActive int32
	mockRead := mockey.Mock(ReadFragmentsFromManifest).
		To(func(manifestPath string, _ *indexpb.StorageConfig, _ []string) ([]Fragment, error) {
			current := atomic.AddInt32(&active, 1)
			for {
				observed := atomic.LoadInt32(&maxActive)
				if current <= observed || atomic.CompareAndSwapInt32(&maxActive, observed, current) {
					break
				}
			}
			time.Sleep(20 * time.Millisecond)
			atomic.AddInt32(&active, -1)
			return []Fragment{{FilePath: manifestPath, RowCount: 1}}, nil
		}).Build()
	defer mockRead.UnPatch()

	result, err := BuildCurrentSegmentFragmentsConcurrently(
		context.Background(),
		segments,
		storageConfig,
		nil,
		2,
	)
	require.NoError(t, err)
	require.Len(t, result, len(segments))
	assert.Equal(t, int32(2), atomic.LoadInt32(&maxActive))
	for i := range segments {
		require.Equal(t, fmt.Sprintf("manifest-%d", i+1), result[int64(i+1)][0].FilePath)
	}
}

func TestBuildCurrentSegmentFragmentsConcurrently_CanceledBeforeRead(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	var called int32
	mockRead := mockey.Mock(ReadFragmentsFromManifest).
		To(func(string, *indexpb.StorageConfig, []string) ([]Fragment, error) {
			atomic.AddInt32(&called, 1)
			return nil, nil
		}).Build()
	defer mockRead.UnPatch()

	_, err := BuildCurrentSegmentFragmentsConcurrently(
		ctx,
		[]*datapb.SegmentInfo{{ID: 1, ManifestPath: "manifest-1"}},
		&indexpb.StorageConfig{},
		nil,
		2,
	)
	require.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, int32(0), atomic.LoadInt32(&called))
}

func TestReadFragmentsFromManifest_FiltersColumns(t *testing.T) {
	tmpDir := t.TempDir()
	config := &indexpb.StorageConfig{StorageType: "local", BucketName: tmpDir, RootPath: tmpDir}
	fragments := []Fragment{
		{FragmentID: 0, FilePath: filepath.Join(tmpDir, "data-1.parquet"), StartRow: 0, EndRow: 10, RowCount: 10},
		{FragmentID: 1, FilePath: filepath.Join(tmpDir, "data-2.parquet"), StartRow: 10, EndRow: 20, RowCount: 10},
	}

	manifestPath, err := CreateManifestForSegment(
		filepath.Join(tmpDir, "segment"),
		[]string{"text_col", "101"},
		"parquet",
		fragments,
		config,
	)
	require.NoError(t, err)

	got, err := ReadFragmentsFromManifest(manifestPath, config, []string{"text_col"})
	require.NoError(t, err)
	require.Len(t, got, 2)
	assert.Equal(t, fragments[0].FilePath, got[0].FilePath)
	assert.Equal(t, int64(0), got[0].StartRow)
	assert.Equal(t, int64(10), got[0].EndRow)
	assert.Equal(t, int64(10), got[0].RowCount)
	assert.Equal(t, fragments[1].FilePath, got[1].FilePath)

	got, err = ReadFragmentsFromManifest(manifestPath, config, []string{"missing_col"})
	require.NoError(t, err)
	assert.Empty(t, got)

	has, err := ManifestHasColumns(manifestPath, config, []string{"text_col", "101"})
	require.NoError(t, err)
	assert.True(t, has)

	has, err = ManifestHasColumns(manifestPath, config, []string{"text_col", "missing_col"})
	require.NoError(t, err)
	assert.False(t, has)

	has, err = ManifestHasColumns(manifestPath, config, nil)
	require.NoError(t, err)
	assert.True(t, has)

	_, err = ReadFragmentsFromManifest("bad manifest", config, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to parse manifest path")
}

func TestManifestMissingColumns(t *testing.T) {
	readErr := merr.WrapErrServiceUnavailableMsg("manifest read unavailable")
	for _, tc := range []struct {
		name    string
		columns []string
		groups  []manifestColumnGroup
		err     error
		want    []string
	}{
		{name: "empty request"},
		{name: "empty manifest", columns: []string{"101", "text"}, want: []string{"101", "text"}},
		{
			name: "columns across groups", columns: []string{"101", "text"},
			groups: []manifestColumnGroup{{Columns: []string{"text"}}, {Columns: []string{"101"}}},
		},
		{
			name: "missing order and deduplication", columns: []string{"b", "101", "a", "b"},
			groups: []manifestColumnGroup{{Columns: []string{"101", "unrequested"}}}, want: []string{"b", "a"},
		},
		{name: "read error", columns: []string{"101"}, err: readErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			read := mockey.Mock(readColumnGroupsFromManifest).Return(tc.groups, tc.err).Build()
			defer read.UnPatch()
			missing, err := ManifestMissingColumns("pinned-manifest", nil, tc.columns)
			require.ErrorIs(t, err, tc.err)
			require.Equal(t, tc.want, missing)
			reads := 1
			if len(tc.columns) == 0 {
				reads = 0
			}
			require.Equal(t, reads, read.Times())
			has, err := ManifestHasColumns("pinned-manifest", nil, tc.columns)
			require.ErrorIs(t, err, tc.err)
			require.Equal(t, tc.err == nil && len(tc.want) == 0, has)
		})
	}
}

func TestExternalManifestPreservesOpaqueFileProperties(t *testing.T) {
	tmpDir := t.TempDir()
	config := &indexpb.StorageConfig{StorageType: "local", BucketName: tmpDir, RootPath: tmpDir}
	properties := map[string]string{
		"metadata":    `{"snapshot_id":2,"split_descriptor":"opaque"}`,
		"file_size":   "0",
		"footer_size": "17",
	}
	fragments := []Fragment{{
		FragmentID: 0,
		FilePath:   filepath.Join(tmpDir, "logical-split"),
		StartRow:   0,
		EndRow:     7,
		RowCount:   7,
		Properties: properties,
	}}

	manifestPath, err := CreateManifestForSegment(
		filepath.Join(tmpDir, "segment-properties"),
		[]string{"pk", "vector"},
		"paimon-table",
		fragments,
		config,
	)
	require.NoError(t, err)

	got, err := ReadFragmentsFromManifest(manifestPath, config, []string{"pk"})
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, properties, got[0].Properties)

	basePath, version, err := UnmarshalManifestPath(manifestPath)
	require.NoError(t, err)
	fileInfos, err := ReadFileInfosFromManifestPath(
		fmt.Sprintf("%s/_metadata/manifest-%d.avro", basePath, version),
		config,
	)
	require.NoError(t, err)
	require.Len(t, fileInfos, 1)
	assert.Equal(t, properties, fileInfos[0].Properties)
}

func TestNoRawDataExploreManifestPreservesPersistedKeys(t *testing.T) {
	root := t.TempDir()
	config := &indexpb.StorageConfig{StorageType: "local", BucketName: root, RootPath: root}
	keys := []string{"raw #? %20 雪.parquet", "raw #?   雪.parquet", "path//./../part.parquet"}
	fragments := make([]Fragment, len(keys))
	for i, key := range keys {
		fragments[i] = Fragment{
			FragmentID: int64(i), FilePath: "s3://endpoint:9000/bucket/" + key,
			StartRow: 0, EndRow: 7, RowCount: 7,
		}
	}
	manifest, err := CreateManifestForSegment(filepath.Join(root, "segment"), []string{"vector"}, "parquet", fragments, config)
	require.NoError(t, err)
	base, version, err := UnmarshalManifestPath(manifest)
	require.NoError(t, err)
	files, err := ReadFileInfosFromManifestPath(fmt.Sprintf("%s/_metadata/manifest-%d.avro", base, version), config, true)
	require.NoError(t, err)
	require.Len(t, files, len(keys))
	for i := range keys {
		assert.Equal(t, fragments[i].FilePath, files[i].FilePath)
		assert.Equal(t, int64(7), files[i].NumRows)
	}
	normalized, skipped, err := normalizeExploreFileInfos(files, "parquet", true)
	require.NoError(t, err)
	require.Zero(t, skipped)
	var decoded []string
	for _, file := range normalized {
		uri, err := url.Parse(file.FilePath)
		require.NoError(t, err)
		assert.Equal(t, "s3", uri.Scheme)
		assert.Equal(t, "endpoint:9000", uri.Host)
		assert.Empty(t, uri.RawQuery)
		assert.Empty(t, uri.Fragment)
		decoded = append(decoded, uri.Path)
	}
	assert.ElementsMatch(t, []string{"/bucket/" + keys[0], "/bucket/" + keys[1], "/bucket/" + keys[2]}, decoded)

	// Stray non-parquet entries (e.g. bucket root marker with empty key) must be
	// filtered out before physical URI validation so they do not fail refresh.
	withStray := append([]FileInfo{
		{FilePath: "s3://endpoint:9000/bucket/", NumRows: -1},
		{FilePath: "s3://endpoint:9000/bucket/_SUCCESS", NumRows: -1},
	}, files...)
	filtered, skipped, err := normalizeExploreFileInfos(withStray, "parquet", true)
	require.NoError(t, err)
	assert.Equal(t, 2, skipped)
	assert.Len(t, filtered, len(keys))
}

func TestNoRawDataExploreManifestInvalidBytes(t *testing.T) {
	root := t.TempDir()
	config := &indexpb.StorageConfig{StorageType: "local", BucketName: root, RootPath: root}
	for _, tc := range []struct {
		name string
		data []byte
	}{
		{name: "empty"},
		{name: "truncated", data: []byte{'O', 'b', 'j', 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(root, tc.name)
			require.NoError(t, os.WriteFile(path, tc.data, 0o600))
			files, err := ReadFileInfosFromManifestPath(path, config, true)
			require.Error(t, err)
			assert.Empty(t, files)
		})
	}
	files, err := ReadFileInfosFromManifestPath(filepath.Join(root, "missing"), config, true)
	require.Error(t, err)
	assert.Empty(t, files)
}

func TestFetchFragmentsNoRawDataZeroRowSliceAndMaxLength(t *testing.T) {
	ctx := context.Background()
	cfg := &indexpb.StorageConfig{StorageType: "local"}

	t.Run("all_zero_row_parquet_slice_returns_empty_without_error", func(t *testing.T) {
		mRead := mockey.Mock(ReadFileInfosFromManifestPath).Return([]FileInfo{
			{FilePath: "s3://endpoint:9000/bucket/empty-0.parquet", NumRows: -1},
			{FilePath: "s3://endpoint:9000/bucket/empty-1.parquet", NumRows: -1},
		}, nil).Build()
		defer mRead.UnPatch()
		mInfo := mockey.Mock(GetFileInfo).Return(&FileInfo{NumRows: 0}, nil).Build()
		defer mInfo.UnPatch()

		fragments, err := FetchFragmentsFromExternalSourceWithRange(
			ctx, "parquet", []string{"vec"}, "s3://bucket/data", cfg, 0, 2, "/tmp/explore",
			ExternalFetchOptions{NoRawDataMode: true},
		)
		require.NoError(t, err)
		assert.Empty(t, fragments)
	})

	t.Run("overlong_source_location_rejected_before_index_build", func(t *testing.T) {
		overlong := "s3://endpoint:9000/bucket/" + strings.Repeat("a", common.SourceLocationMaxLength) + ".parquet"
		mRead := mockey.Mock(ReadFileInfosFromManifestPath).Return([]FileInfo{
			{FilePath: overlong, NumRows: -1},
		}, nil).Build()
		defer mRead.UnPatch()
		mInfo := mockey.Mock(GetFileInfo).Return(&FileInfo{NumRows: 10}, nil).Build()
		defer mInfo.UnPatch()

		fragments, err := FetchFragmentsFromExternalSourceWithRange(
			ctx, "parquet", []string{"vec"}, "s3://bucket/data", cfg, 0, 1, "/tmp/explore",
			ExternalFetchOptions{NoRawDataMode: true},
		)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "field limit")
		assert.Empty(t, fragments)
	})
}

func TestMarshalUnmarshalManifestPath(t *testing.T) {
	original := "/base/path/to/manifest"
	version := int64(42)

	marshaled := MarshalManifestPath(original, version)
	assert.NotEmpty(t, marshaled)

	basePath, ver, err := UnmarshalManifestPath(marshaled)
	assert.NoError(t, err)
	assert.Equal(t, original, basePath)
	assert.Equal(t, version, ver)
}

func TestUnmarshalManifestPath_InvalidJSON(t *testing.T) {
	_, _, err := UnmarshalManifestPath("not valid json")
	assert.Error(t, err)
}

func TestUnmarshalManifestPath_EmptyString(t *testing.T) {
	_, _, err := UnmarshalManifestPath("")
	assert.Error(t, err)
}

func TestMarshalManifestPath_EmptyBasePath(t *testing.T) {
	marshaled := MarshalManifestPath("", 0)
	basePath, ver, err := UnmarshalManifestPath(marshaled)
	assert.NoError(t, err)
	assert.Equal(t, "", basePath)
	assert.Equal(t, int64(0), ver)
}

func TestManifestPathKey(t *testing.T) {
	canonical := MarshalManifestPath("files/insert_log/1/2/3", 7)
	// Older milvus-table builds wrote nlohmann's sorted keys, and a newer
	// writer may add optional fields; neither changes the revision.
	reordered := `{"base_path":"files/insert_log/1/2/3","ver":7}`
	extended := `{"ver":7,"base_path":"files/insert_log/1/2/3","size":1024}`

	assert.Equal(t, canonical, ManifestPathKey(canonical))
	assert.Equal(t, canonical, ManifestPathKey(reordered))
	assert.Equal(t, canonical, ManifestPathKey(extended))
	assert.Equal(t, canonical, ManifestPathKey(" \n\t"+reordered))
	assert.True(t, SameManifestPath(reordered, extended))

	assert.False(t, SameManifestPath(canonical, MarshalManifestPath("files/insert_log/1/2/3", 8)))
	assert.False(t, SameManifestPath(canonical, MarshalManifestPath("files/insert_log/1/2/4", 7)))

	// Values that are not manifest paths, such as external table files, are
	// their own key.
	for _, raw := range []string{"", "s3://bucket/data/part-0.parquet", "{not json", `{"ver":1}`} {
		assert.Equal(t, raw, ManifestPathKey(raw))
	}
	assert.False(t, SameManifestPath("s3://bucket/a.parquet", "s3://bucket/b.parquet"))
}

func TestManifestPathRecordsSize(t *testing.T) {
	base := "files/insert_log/1/2/3"

	// Without a size, a path is spelled exactly as before sizes were recorded.
	assert.Equal(t, `{"ver":3,"base_path":"files/insert_log/1/2/3"}`, MarshalManifestPath(base, 3))

	sized := CommittedManifestPath(base, 3, 1024, "remote")
	assert.Equal(t, `{"ver":3,"base_path":"files/insert_log/1/2/3","size":1024}`, sized)
	parsed, err := ParseManifestPath(sized)
	require.NoError(t, err)
	assert.Equal(t, ManifestJSON{ManifestVersion: 3, BasePath: base, Size: 1024}, parsed)

	// Local storage and unknown sizes record nothing.
	for _, got := range []string{
		CommittedManifestPath(base, 3, 1024, "local"),
		CommittedManifestPath(base, 3, 0, "remote"),
		CommittedManifestPath(base, 3, -1, "remote"),
	} {
		assert.Equal(t, MarshalManifestPath(base, 3), got)
	}
}

func TestCreateSegmentManifestWithBasePath_CanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := CreateSegmentManifestWithBasePath(ctx, "/base", "parquet", []string{"col1"}, nil, nil)
	assert.ErrorIs(t, err, context.Canceled)
}

// The cgo bridge (loon_properties_inject_external_spec) and Tier-1/2 endpoint
// derivation logic are covered by the C++ gtest suite in test_external_take.cpp.
// Go-side coverage is exercised indirectly through callers that invoke
// injectExternalSpecProperties (GetFileInfo, ExploreFilesReturnManifestPath,
// SampleExternalFieldSizes).

func TestExtfsPrefixForCollection(t *testing.T) {
	assert.Equal(t, "extfs.42.", ExtfsPrefixForCollection(42))
	assert.Equal(t, "extfs.0.", ExtfsPrefixForCollection(0))
}

// NOTE: the Go-side BuildExtfsOverrides / NormalizeExternalSource /
// effectiveSpecAddress helpers were collapsed into the C++ InjectExternalSpecProperties
// pipeline. Tier-1/2 endpoint derivation and AWS-form rewriting are covered by
// the C++ gtest suite in test_external_take.cpp. Go callers exercise the cgo
// bridge indirectly through the public FFI wrappers.

func TestFilterFileInfosByFormat(t *testing.T) {
	files := []FileInfo{
		{FilePath: "data/file1.parquet", NumRows: 100},
		{FilePath: "data/file2.parquet", NumRows: 200},
		{FilePath: "data/_SUCCESS", NumRows: 0},
		{FilePath: "data/metadata.json", NumRows: 0},
		{FilePath: "data/file3.csv", NumRows: 50},
		{FilePath: "data/FILE4.PARQUET", NumRows: 300},
	}

	// Parquet: keep .parquet only (case-insensitive)
	filtered, skipped := filterFileInfosByFormat(files, "parquet")
	assert.Equal(t, 3, len(filtered))
	assert.Equal(t, 3, skipped)
	assert.Equal(t, "data/file1.parquet", filtered[0].FilePath)
	assert.Equal(t, "data/FILE4.PARQUET", filtered[2].FilePath)

	// Vortex: keep .vortex only
	vortexFiles := []FileInfo{
		{FilePath: "a.vortex"},
		{FilePath: "b.parquet"},
		{FilePath: "c.vortex"},
	}
	filtered, skipped = filterFileInfosByFormat(vortexFiles, "vortex")
	assert.Equal(t, 2, len(filtered))
	assert.Equal(t, 1, skipped)

	// Lance-table: keep all (directory-based, no extension filtering)
	filtered, skipped = filterFileInfosByFormat(files, "lance-table")
	assert.Equal(t, len(files), len(filtered))
	assert.Equal(t, 0, skipped)

	// Unknown format: keep all
	filtered, skipped = filterFileInfosByFormat(files, "unknown")
	assert.Equal(t, len(files), len(filtered))
	assert.Equal(t, 0, skipped)

	// Empty list
	filtered, skipped = filterFileInfosByFormat(nil, "parquet")
	assert.Equal(t, 0, len(filtered))
	assert.Equal(t, 0, skipped)
}

// Regression for index-drift bug: DataCoord and DataNode both call
// NormalizeFileInfos on the same raw manifest and MUST produce the
// identical indexed view, regardless of input ordering. Without sort,
// arrow's GetFileInfo can return files in different orders on each
// process and the [fileIndexBegin, fileIndexEnd) slice picks different
// files on the two sides, leading to silent data loss or "Invalid
// parquet magic" failures on Spark `_SUCCESS`/`.crc` strays.
func TestNormalizeFileInfos_StableSortAndFilter(t *testing.T) {
	rawA := []FileInfo{
		{FilePath: "data/_SUCCESS"},
		{FilePath: "data/part-2.parquet"},
		{FilePath: "data/.crc"},
		{FilePath: "data/part-1.parquet"},
		{FilePath: "data/README.md"},
	}
	// Reordered "DataNode side" view (arrow GetFileInfo gives no order).
	rawB := []FileInfo{
		{FilePath: "data/part-1.parquet"},
		{FilePath: "data/README.md"},
		{FilePath: "data/_SUCCESS"},
		{FilePath: "data/part-2.parquet"},
		{FilePath: "data/.crc"},
	}

	gotA, skippedA := NormalizeFileInfos(rawA, "parquet")
	gotB, skippedB := NormalizeFileInfos(rawB, "parquet")

	assert.Equal(t, 2, len(gotA))
	assert.Equal(t, 3, skippedA)
	assert.Equal(t, gotA, gotB, "two views of same manifest must produce identical indexed slice")
	assert.Equal(t, "data/part-1.parquet", gotA[0].FilePath)
	assert.Equal(t, "data/part-2.parquet", gotA[1].FilePath)
	assert.Equal(t, skippedA, skippedB)
}

func TestMakePropertiesFromStorageConfig_Talon(t *testing.T) {
	for _, tc := range []struct {
		name             string
		mode             string
		mask             uint32
		stage            uint32
		wantMode         string
		wantOpenOnly     string
		enableExternal   bool
		wantExternalMode string
	}{
		{name: "external_disabled", mode: "2", wantMode: "2", wantExternalMode: "0"},
		{name: "legacy_stages", mode: "2", wantMode: "2", enableExternal: true, wantExternalMode: "2"},
		{name: "external_small_reads", mode: "2", mask: ^uint32(0), wantMode: "2", enableExternal: true, wantExternalMode: "2"},
		{name: "external_all_reads", mode: "1", mask: ^uint32(0), wantMode: "1", enableExternal: true, wantExternalMode: "1"},
		{name: "talon_disabled", mode: "0", wantMode: "0", enableExternal: true, wantExternalMode: "0"},
		{name: "load_open_disabled", mode: "0", mask: 1, wantMode: "0", enableExternal: true, wantExternalMode: "0"},
		{name: "load_open_only", mode: "1", mask: 1, wantMode: "0", enableExternal: true, wantExternalMode: "0"},
		{name: "load_open_small_reads", mode: "2", mask: 1, wantMode: "0", enableExternal: true, wantExternalMode: "0"},
		{name: "unknown_stage", mode: "1", mask: 4, wantMode: "0", enableExternal: true, wantExternalMode: "0"},
		{name: "load_open_and_unknown_stage", mode: "2", mask: 5, wantMode: "0", enableExternal: true, wantExternalMode: "0"},
		{name: "manifest_unscoped", mode: "1", mask: 2, wantMode: "0", enableExternal: true, wantExternalMode: "0"},
		{name: "manifest", mode: "1", mask: 2, stage: 2, wantMode: "1", enableExternal: true, wantExternalMode: "1"},
		{name: "manifest_small_reads", mode: "2", mask: 3, stage: 2, wantMode: "2", enableExternal: true, wantExternalMode: "2"},
		{name: "manifest_disabled", mode: "0", mask: 2, stage: 2, wantMode: "0", enableExternal: true, wantExternalMode: "0"},
		{name: "manifest_not_enabled", mode: "1", mask: 1, stage: 2, wantMode: "0", enableExternal: true, wantExternalMode: "0"},
		{name: "manifest_external_disabled", mode: "1", mask: 2, stage: 2, wantMode: "1", wantExternalMode: "0"},
		{name: "load_open_scoped", mode: "1", mask: 3, stage: 1, wantMode: "1", wantOpenOnly: "true", enableExternal: true, wantExternalMode: "1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			params := &paramtable.ComponentParam{}
			params.Init(paramtable.NewBaseTable(paramtable.SkipRemote(true), paramtable.SkipEnv(true), paramtable.Files(nil)))
			defer mockey.Mock(paramtable.Get).Return(params).Build().UnPatch()
			for key, value := range map[string]string{
				"mode":               tc.mode,
				"smallReadThreshold": "65536",
				"coordinator":        "127.0.0.1:7000",
				"blockSize":          "8388608",
				"maxIdlePerAddr":     "32",
			} {
				require.NoError(t, params.Save("common.storage.talon."+key, value))
			}
			if tc.enableExternal {
				require.NoError(t, params.Save("common.storage.talon.enableForExternalTable", "true"))
			}

			for _, storageType := range []string{"remote", "local"} {
				t.Run(storageType, func(t *testing.T) {
					require.NoError(t, params.Save(params.CommonCfg.StorageType.Key, storageType))
					require.NoError(t, params.Save(params.CommonCfg.StorageTalonMode.Key, tc.mode))
					require.NoError(t, params.Save(params.CommonCfg.StorageTalonEnabledStages.Key, "all"))
					config := CreateStorageConfig()
					config.TalonEnabledStages = tc.mask
					config.TalonNamespace = "request-namespace"
					config.AccessKeyID = "request-access-key"
					config.SecretAccessKey = "request-secret-key"
					original := proto.Clone(config)
					// Request policy must survive a worker with different local settings.
					require.NoError(t, params.Save(params.CommonCfg.StorageTalonMode.Key, "0"))
					localStages := "load_open"
					if tc.mask == 1 {
						localStages = "all"
					}
					require.NoError(t, params.Save(params.CommonCfg.StorageTalonEnabledStages.Key, localStages))
					cConfig := GetCStorageConfig(config)
					assert.Equal(t, config.GetTalonMode(), uint32(cConfig.talon_mode))
					assert.Equal(t, tc.mask, uint32(cConfig.talon_enabled_stages))
					assert.Equal(t, config.GetTalonEnableForExternalTable(), bool(cConfig.talon_enable_for_external_table))
					DeleteCStorageConfig(cConfig)
					readerConfig, release := newCStorageConfig(config)
					assert.Equal(t, config.GetTalonMode(), uint32(readerConfig.talon_mode))
					assert.Equal(t, tc.mask, uint32(readerConfig.talon_enabled_stages))
					release()
					props, err := MakePropertiesFromStorageConfig(config, nil, tc.stage)
					require.NoError(t, err)
					defer FreeProperties(props)
					wantOpenOnly := tc.wantOpenOnly
					if wantOpenOnly == "" {
						wantOpenOnly = "false"
					}
					assert.Equal(t, wantOpenOnly, loonPropertyString(props, "fs.talon.open_only"))
					assert.Equal(t, "request-namespace", loonPropertyString(props, "fs.talon.namespace"))
					assert.Equal(t, "request-access-key", loonPropertyString(props, "fs.access_key_id"))
					assert.Equal(t, "request-secret-key", loonPropertyString(props, "fs.access_key_value"))
					assert.True(t, proto.Equal(original, config), "conversions must preserve the request")
					if storageType == "local" {
						assert.Equal(t, "0", loonPropertyString(props, "fs.talon.mode"))
					} else {
						for key, want := range map[string]string{
							"mode":                 tc.wantMode,
							"small_read_threshold": "65536",
							"coordinator":          "127.0.0.1:7000",
							"block_size":           "8388608",
							"max_idle_per_addr":    "32",
						} {
							assert.Equal(t, want, loonPropertyString(props, "fs.talon."+key), key)
						}
					}
					require.NoError(t, injectExternalSpecProperties(props, 42, "s3://bucket/data/", `{"format":"parquet"}`))
					assert.Equal(t, tc.wantExternalMode, loonPropertyString(props, "extfs.42.talon.mode"))
					assert.Equal(t, "127.0.0.1:7000", loonPropertyString(props, "extfs.42.talon.coordinator"))
					assert.Equal(t, "request-namespace", loonPropertyString(props, "extfs.42.talon.namespace"))
					require.ErrorIs(t, injectExternalSpecProperties(props, 42, "s3://bucket/data/", `{"format":"parquet","extfs":{"storage_type":"local"}}`), ErrLoonPermanent)
				})
			}
		})
	}
}

func TestMakePropertiesFromStorageConfig_TalonThresholdDefault(t *testing.T) {
	for _, tc := range []struct {
		name     string
		override string
		want     uint32
	}{
		{name: "default", want: 524288},
		{name: "configured", override: "1048576", want: 1048576},
	} {
		t.Run(tc.name, func(t *testing.T) {
			params := &paramtable.ComponentParam{}
			params.Init(paramtable.NewBaseTable(paramtable.SkipRemote(true), paramtable.SkipEnv(true), paramtable.Files(nil)))
			defer mockey.Mock(paramtable.Get).Return(params).Build().UnPatch()
			require.NoError(t, params.Save(params.CommonCfg.StorageTalonMode.Key, "2"))
			require.NoError(t, params.Save(params.CommonCfg.StorageTalonCoordinator.Key, "talon:7000"))
			require.NoError(t, params.Save(params.CommonCfg.StorageTalonEnableForExternalTable.Key, "true"))
			if tc.override != "" {
				require.NoError(t, params.Save(params.CommonCfg.StorageTalonSmallReadThreshold.Key, tc.override))
			}
			config := CreateStorageConfig()
			assert.Equal(t, tc.want, config.GetTalonSmallReadThreshold())
			cConfig := GetCStorageConfig(config)
			assert.Equal(t, tc.want, uint32(cConfig.talon_small_read_threshold))
			DeleteCStorageConfig(cConfig)
			props, err := MakePropertiesFromStorageConfig(config, nil)
			require.NoError(t, err)
			defer FreeProperties(props)
			assert.Equal(t, fmt.Sprint(tc.want), loonPropertyString(props, "fs.talon.small_read_threshold"))
			require.NoError(t, injectExternalSpecProperties(props, 42, "s3://bucket/data/", ""))
			assert.Equal(t, fmt.Sprint(tc.want), loonPropertyString(props, "extfs.42.talon.small_read_threshold"))
		})
	}
}

func TestMakePropertiesFromStorageConfig_ExtraKVsOverride(t *testing.T) {
	// Test that extraKVs can add per-collection extfs properties
	config := &indexpb.StorageConfig{
		StorageType: "minio",
		BucketName:  "original-bucket",
		Address:     "localhost:9000",
		RootPath:    "/data",
	}
	prefix := ExtfsPrefixForCollection(42)
	extra := map[string]string{
		prefix + "bucket_name": "external-bucket",
		prefix + "address":     "http://s3.amazonaws.com",
	}
	props, err := MakePropertiesFromStorageConfig(config, extra)
	assert.NoError(t, err)
	assert.NotNil(t, props)
	defer FreeProperties(props)
}

func TestMakePropertiesFromStorageConfig_UsesConfiguredStorageFormat(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	require.NoError(t, params.Save(params.DataNodeCfg.StorageFormat.Key, "parquet"))
	t.Cleanup(func() {
		_ = params.Reset(params.DataNodeCfg.StorageFormat.Key)
	})

	config := &indexpb.StorageConfig{
		StorageType: "local",
		BucketName:  t.TempDir(),
		RootPath:    t.TempDir(),
	}

	props, err := MakePropertiesFromStorageConfig(config, nil)
	require.NoError(t, err)
	defer FreeProperties(props)
	assert.Equal(t, "parquet", loonPropertyString(props, PropertyWriterFormat))
}

func TestMakePropertiesFromStorageConfig_ExtraKVsOverrideStorageFormat(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	require.NoError(t, params.Save(params.DataNodeCfg.StorageFormat.Key, "vortex"))
	t.Cleanup(func() {
		_ = params.Reset(params.DataNodeCfg.StorageFormat.Key)
	})

	config := &indexpb.StorageConfig{
		StorageType: "local",
		BucketName:  t.TempDir(),
		RootPath:    t.TempDir(),
	}

	props, err := MakePropertiesFromStorageConfig(config, map[string]string{
		PropertyWriterFormat: "parquet",
	})
	require.NoError(t, err)
	defer FreeProperties(props)
	assert.Equal(t, "parquet", loonPropertyString(props, PropertyWriterFormat))
}

func TestExternalFileReaders_DeclarePathForm(t *testing.T) {
	config := &indexpb.StorageConfig{StorageType: "local"}
	extfs := ExternalSpecContext{
		CollectionID: 42,
		Source:       "s3://minio/metadata/v1.json",
		Spec:         `{"format":"milvus-table","extfs":{"endpoint_url":"http://minio"}}`,
	}
	filePath := "s3://minio/minio/files/insert_log/1"
	for _, tc := range []struct {
		name string
		read func(*indexpb.StorageConfig, string, ExternalSpecContext) ([]byte, error)
		form externalPathForm
	}{
		{name: "source", read: readExternalSourceFile, form: externalPathSource},
		{name: "resolved", read: ReadFileWithExternalSpec, form: externalPathResolved},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, readErr := range []error{nil, fmt.Errorf("backend read failed")} {
				calls := 0
				data := []byte("file contents")
				patch := mockey.Mock(readFileWithExternalSpec).
					To(func(sc *indexpb.StorageConfig, path string, context ExternalSpecContext, form externalPathForm) ([]byte, error) {
						calls++
						assert.Same(t, config, sc)
						assert.Equal(t, filePath, path)
						assert.Equal(t, extfs, context)
						assert.Equal(t, tc.form, form)
						return data, readErr
					}).Build()
				got, err := tc.read(config, filePath, extfs)
				patch.UnPatch()
				assert.Equal(t, 1, calls)
				assert.Equal(t, data, got)
				assert.Equal(t, readErr, err)
			}
		})
	}
}

func TestMilvusTableSourceIngestion_EqualHostAndBucket(t *testing.T) {
	tmpDir := t.TempDir()
	config := &indexpb.StorageConfig{StorageType: "local", BucketName: tmpDir, RootPath: tmpDir}
	extfs := ExternalSpecContext{
		CollectionID: 42,
		// The object key itself starts with the bucket name.
		Source: "s3://minio/minio/metadata/v1.json",
		Spec:   `{"format":"milvus-table","extfs":{"endpoint_url":"http://minio","region":"us-east-1","access_key_id":"ak","access_key_value":"sk"}}`,
	}
	metadata := &datapb.SnapshotMetadata{
		FormatVersion: snapshotio.SnapshotFormatVersion,
		ManifestList:  []string{"s3://minio/minio/metadata/10.avro"},
		Storagev2ManifestList: []*datapb.StorageV2SegmentManifest{{
			SegmentId: 10,
			Manifest:  MarshalManifestPath("s3://minio/minio/files/insert_log/10", 2),
		}},
	}
	metadataBytes, err := protojson.MarshalOptions{UseProtoNames: true}.Marshal(metadata)
	require.NoError(t, err)
	segmentBytes, err := snapshotio.MarshalSegmentManifest(&datapb.SegmentDescription{
		SegmentId: 10, SegmentLevel: datapb.SegmentLevel_L1, NumOfRows: 100,
	})
	require.NoError(t, err)
	props, err := MakePropertiesFromStorageConfig(config, nil)
	require.NoError(t, err)
	defer FreeProperties(props)
	require.NoError(t, injectExternalSpecProperties(props, extfs.CollectionID, extfs.Source, extfs.Spec))

	var forms []externalPathForm
	var keys []string
	patch := mockey.Mock(readFileWithExternalSpec).
		To(func(sc *indexpb.StorageConfig, path string, context ExternalSpecContext, form externalPathForm) ([]byte, error) {
			assert.Same(t, config, sc)
			assert.Equal(t, extfs, context)
			lookupPath, key, err := normalizeExternalPathForFilesystemForm(path, props, context, form)
			require.NoError(t, err)
			assert.Equal(t, "s3://minio/minio/"+key, lookupPath)
			forms = append(forms, form)
			keys = append(keys, key)
			switch key {
			case "minio/metadata/v1.json":
				return metadataBytes, nil
			case "minio/metadata/10.avro":
				return segmentBytes, nil
			default:
				t.Fatalf("unexpected object key: %s", key)
				return nil, nil
			}
		}).Build()
	defer patch.UnPatch()

	infos, manifestPath, err := ExploreFilesReturnManifestPath(nil, "milvus-table", tmpDir, extfs.Source, config, extfs)
	require.NoError(t, err)
	assert.NotEmpty(t, manifestPath)
	require.Len(t, infos, 1)
	assert.Equal(t, MarshalManifestPath("s3://minio/minio/minio/files/insert_log/10", 2), infos[0].FilePath)
	assert.Equal(t, int64(100), infos[0].NumRows)

	gotMetadata, err := ReadMilvusTableSnapshotMetadata(extfs.Source, extfs.Spec, config, extfs)
	require.NoError(t, err)
	assert.Equal(t, metadata.GetManifestList(), gotMetadata.GetManifestList())
	assert.Equal(t, []externalPathForm{externalPathSource, externalPathResolved, externalPathSource}, forms)
	assert.Equal(t, []string{"minio/metadata/v1.json", "minio/metadata/10.avro", "minio/metadata/v1.json"}, keys)
}

func TestMilvusTableSourceIngestion_RewrittenV5Snapshot(t *testing.T) {
	for _, move := range []string{"unchanged", "sibling", "nested"} {
		t.Run(move, func(t *testing.T) {
			root := t.TempDir()
			bundle := filepath.Join(root, "exported")
			metadataPath := filepath.Join(bundle, "snapshots/100/metadata/1.json")
			metadata := &datapb.SnapshotMetadata{
				FormatVersion: 5, Layout: datapb.SnapshotLayout_SnapshotLayoutSelfContained,
				SnapshotInfo:          &datapb.SnapshotInfo{Id: 1, CollectionId: 100, S3Location: metadataPath},
				ManifestList:          []string{filepath.Join(bundle, "snapshots/100/manifests/1/10.avro"), filepath.Join(bundle, "snapshots/100/manifests/1/11.avro")},
				Storagev2ManifestList: []*datapb.StorageV2SegmentManifest{{SegmentId: 10, Manifest: MarshalManifestPath(filepath.Join(bundle, "files/insert_log/10"), 2)}},
			}
			schema, err := snapshotio.ManifestSchemaByVersion(5)
			require.NoError(t, err)
			segments := []*datapb.SegmentDescription{
				{SegmentId: 10, NumOfRows: 100, StorageVersion: 3, SegmentLevel: datapb.SegmentLevel_L1},
				{SegmentId: 11, SegmentLevel: datapb.SegmentLevel_L0, Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: filepath.Join(bundle, "files/delta_log/11/1"), LogID: 1}}}}},
			}
			files := make(map[string][]byte)
			for _, segment := range segments {
				data, err := avro.Marshal(schema, snapshotio.SegmentToManifestEntry(segment))
				require.NoError(t, err)
				files[fmt.Sprintf("snapshots/100/manifests/1/%d.avro", segment.GetSegmentId())] = data
			}
			data, err := protojson.Marshal(metadata)
			require.NoError(t, err)
			files["snapshots/100/metadata/1.json"] = data
			files["files/delta_log/11/1"] = []byte("delta")
			for key, data := range files {
				file := filepath.Join(bundle, key)
				require.NoError(t, os.MkdirAll(filepath.Dir(file), 0o755))
				require.NoError(t, os.WriteFile(file, data, 0o600))
			}
			moved := bundle
			if move != "unchanged" {
				moved = filepath.Join(root, "moved")
				require.NoError(t, os.Rename(bundle, moved))
				if move == "nested" {
					require.NoError(t, os.MkdirAll(bundle, 0o755))
					nested := filepath.Join(bundle, "nested")
					require.NoError(t, os.Rename(moved, nested))
					moved = nested
				}
				for key := range files {
					_, err := os.Stat(filepath.Join(bundle, key))
					require.True(t, os.IsNotExist(err), "old object must be unavailable: %s", key)
				}
			}
			metadataPath = filepath.Join(moved, "snapshots/100/metadata/1.json")
			config := &indexpb.StorageConfig{StorageType: "local", BucketName: root, RootPath: root}
			infos, _, err := ExploreFilesReturnManifestPath(nil, "milvus-table", root, metadataPath, config, ExternalSpecContext{Spec: `{"format":"milvus-table"}`})
			require.NoError(t, err)
			require.Len(t, infos, 1)
			require.Equal(t, MarshalManifestPath(filepath.Join(moved, "files/insert_log/10"), 2), infos[0].FilePath)
			require.EqualValues(t, 100, infos[0].NumRows)
			require.Equal(t, filepath.Join(moved, "files/delta_log/11/1"), infos[0].Deltalogs[0].GetBinlogs()[0].GetLogPath())
			for key, original := range files {
				data, err := os.ReadFile(filepath.Join(moved, key))
				require.NoError(t, err)
				require.Equal(t, original, data, "relocation must not rewrite the bundle")
			}
		})
	}
}

func TestMilvusTableSourceIngestion_RelocatedRemoteV6Snapshot(t *testing.T) {
	root := t.TempDir()
	config := &indexpb.StorageConfig{StorageType: "local", BucketName: root, RootPath: root}
	extfs := ExternalSpecContext{
		CollectionID: 42,
		Source:       "s3://new-bucket/new/snapshots/100/metadata/1.json",
		Spec:         `{"format":"milvus-table","extfs":{"endpoint_url":"http://minio","region":"us-east-1","access_key_id":"ak","access_key_value":"sk"}}`,
	}
	metadataBytes, err := protojson.Marshal(&datapb.SnapshotMetadata{
		FormatVersion: snapshotio.SnapshotFormatVersion, Layout: datapb.SnapshotLayout_SnapshotLayoutSelfContained,
		SnapshotInfo:          &datapb.SnapshotInfo{S3Location: "s3://old-bucket/old/snapshots/100/metadata/1.json"},
		ManifestList:          []string{"s3://old-bucket/old/snapshots/100/manifests/1/10.avro", "old/snapshots/100/manifests/1/11.avro"},
		Storagev2ManifestList: []*datapb.StorageV2SegmentManifest{{SegmentId: 10, Manifest: MarshalManifestPath("s3://old-bucket/old/files/insert_log/10", 2)}},
	})
	require.NoError(t, err)
	segmentBytes, err := snapshotio.MarshalSegmentManifest(&datapb.SegmentDescription{SegmentId: 10, SegmentLevel: datapb.SegmentLevel_L1, NumOfRows: 100})
	require.NoError(t, err)
	deltaBytes, err := snapshotio.MarshalSegmentManifest(&datapb.SegmentDescription{
		SegmentId: 11, SegmentLevel: datapb.SegmentLevel_L0,
		Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: "s3://old-bucket/old/files/delta_log/11/1"}}}},
	})
	require.NoError(t, err)
	props, err := MakePropertiesFromStorageConfig(config, nil)
	require.NoError(t, err)
	defer FreeProperties(props)
	require.NoError(t, injectExternalSpecProperties(props, extfs.CollectionID, extfs.Source, extfs.Spec))
	var keys []string
	defer mockey.Mock(readFileWithExternalSpec).To(func(_ *indexpb.StorageConfig, path string, context ExternalSpecContext, form externalPathForm) ([]byte, error) {
		lookupPath, key, err := normalizeExternalPathForFilesystemForm(path, props, context, form)
		require.NoError(t, err)
		assert.Equal(t, "s3://minio/new-bucket/"+key, lookupPath)
		keys = append(keys, key)
		switch key {
		case "new/snapshots/100/metadata/1.json":
			return metadataBytes, nil
		case "new/snapshots/100/manifests/1/10.avro":
			return segmentBytes, nil
		case "new/snapshots/100/manifests/1/11.avro":
			return deltaBytes, nil
		default:
			return nil, merr.WrapErrIoKeyNotFound(key)
		}
	}).Build().UnPatch()
	infos, _, err := ExploreFilesReturnManifestPath(nil, "milvus-table", root, extfs.Source, config, extfs)
	require.NoError(t, err)
	require.Len(t, infos, 1)
	assert.Equal(t, MarshalManifestPath("s3://minio/new-bucket/new/files/insert_log/10", 2), infos[0].FilePath)
	assert.Equal(t, "s3://minio/new-bucket/new/files/delta_log/11/1", infos[0].Deltalogs[0].GetBinlogs()[0].GetLogPath())
	assert.Equal(t, []string{"new/snapshots/100/metadata/1.json", "new/snapshots/100/manifests/1/10.avro", "new/snapshots/100/manifests/1/11.avro"}, keys)
}

func TestMilvusTableSourceIngestion_EndpointURLBucketInHostSnapshot(t *testing.T) {
	for _, tc := range []struct {
		name           string
		source         string
		s3Location     string
		manifestList   []string
		storageBase    string
		deltaLog       string
		wantSchemeHost string
		wantPrefix     string
	}{
		{
			name:           "minio_endpoint_url_unchanged",
			source:         "minio://bucket/bundle/snapshots/100/metadata/1.json",
			s3Location:     "minio://host:9000/bucket/bundle/snapshots/100/metadata/1.json",
			manifestList:   []string{"bundle/snapshots/100/manifests/1/10.avro", "bundle/snapshots/100/manifests/1/11.avro"},
			storageBase:    "bundle/files/insert_log/10",
			deltaLog:       "bundle/files/delta_log/11/1",
			wantSchemeHost: "minio://host:9000/bucket/",
			wantPrefix:     "bundle/",
		},
		{
			name:           "minio_endpoint_url_relocated",
			source:         "minio://new-bucket/moved/snapshots/100/metadata/1.json",
			s3Location:     "minio://old-host:9000/old-bucket/bundle/snapshots/100/metadata/1.json",
			manifestList:   []string{"minio://old-host:9000/old-bucket/bundle/snapshots/100/manifests/1/10.avro", "bundle/snapshots/100/manifests/1/11.avro"},
			storageBase:    "bundle/files/insert_log/10",
			deltaLog:       "bundle/files/delta_log/11/1",
			wantSchemeHost: "minio://host:9000/new-bucket/",
			wantPrefix:     "moved/",
		},
		{
			name:           "minio_endpoint_url_bucket_root",
			source:         "minio://bucket/snapshots/100/metadata/1.json",
			s3Location:     "minio://host:9000/bucket/snapshots/100/metadata/1.json",
			manifestList:   []string{"snapshots/100/manifests/1/10.avro", "snapshots/100/manifests/1/11.avro"},
			storageBase:    "files/insert_log/10",
			deltaLog:       "files/delta_log/11/1",
			wantSchemeHost: "minio://host:9000/bucket/",
			wantPrefix:     "",
		},
		{
			name:           "s3a_endpoint_url_unchanged",
			source:         "s3a://bucket/bundle/snapshots/100/metadata/1.json",
			s3Location:     "s3://bucket/bundle/snapshots/100/metadata/1.json",
			manifestList:   []string{"bundle/snapshots/100/manifests/1/10.avro", "bundle/snapshots/100/manifests/1/11.avro"},
			storageBase:    "bundle/files/insert_log/10",
			deltaLog:       "bundle/files/delta_log/11/1",
			wantSchemeHost: "s3a://host:9000/bucket/",
			wantPrefix:     "bundle/",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			config := &indexpb.StorageConfig{StorageType: "local", BucketName: root, RootPath: root}
			extfs := ExternalSpecContext{
				CollectionID: 42,
				Source:       tc.source,
				Spec:         `{"format":"milvus-table","extfs":{"endpoint_url":"http://host:9000","region":"us-east-1","access_key_id":"ak","access_key_value":"sk"}}`,
			}
			metadataBytes, err := protojson.Marshal(&datapb.SnapshotMetadata{
				FormatVersion:         snapshotio.SnapshotFormatVersion,
				Layout:                datapb.SnapshotLayout_SnapshotLayoutSelfContained,
				SnapshotInfo:          &datapb.SnapshotInfo{S3Location: tc.s3Location},
				ManifestList:          tc.manifestList,
				Storagev2ManifestList: []*datapb.StorageV2SegmentManifest{{SegmentId: 10, Manifest: MarshalManifestPath(tc.storageBase, 2)}},
			})
			require.NoError(t, err)
			segmentBytes, err := snapshotio.MarshalSegmentManifest(&datapb.SegmentDescription{SegmentId: 10, SegmentLevel: datapb.SegmentLevel_L1, NumOfRows: 100})
			require.NoError(t, err)
			deltaBytes, err := snapshotio.MarshalSegmentManifest(&datapb.SegmentDescription{
				SegmentId: 11, SegmentLevel: datapb.SegmentLevel_L0,
				Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: tc.deltaLog}}}},
			})
			require.NoError(t, err)
			props, err := MakePropertiesFromStorageConfig(config, nil)
			require.NoError(t, err)
			defer FreeProperties(props)
			require.NoError(t, injectExternalSpecProperties(props, extfs.CollectionID, extfs.Source, extfs.Spec))
			var keys []string
			defer mockey.Mock(readFileWithExternalSpec).To(func(_ *indexpb.StorageConfig, filePath string, ctx ExternalSpecContext, form externalPathForm) ([]byte, error) {
				lookupPath, key, normErr := normalizeExternalPathForFilesystemForm(filePath, props, ctx, form)
				require.NoError(t, normErr)
				assert.Equal(t, tc.wantSchemeHost+key, lookupPath)
				keys = append(keys, key)
				switch key {
				case tc.wantPrefix + "snapshots/100/metadata/1.json":
					return metadataBytes, nil
				case tc.wantPrefix + "snapshots/100/manifests/1/10.avro":
					return segmentBytes, nil
				case tc.wantPrefix + "snapshots/100/manifests/1/11.avro":
					return deltaBytes, nil
				default:
					return nil, merr.WrapErrIoKeyNotFound(key)
				}
			}).Build().UnPatch()
			infos, _, err := ExploreFilesReturnManifestPath(nil, "milvus-table", root, extfs.Source, config, extfs)
			require.NoError(t, err)
			require.Len(t, infos, 1)
			assert.Equal(t, MarshalManifestPath(tc.wantSchemeHost+tc.wantPrefix+"files/insert_log/10", 2), infos[0].FilePath)
			assert.Equal(t, tc.wantSchemeHost+tc.wantPrefix+"files/delta_log/11/1", infos[0].Deltalogs[0].GetBinlogs()[0].GetLogPath())
			assert.Equal(t, []string{
				tc.wantPrefix + "snapshots/100/metadata/1.json",
				tc.wantPrefix + "snapshots/100/manifests/1/10.avro",
				tc.wantPrefix + "snapshots/100/manifests/1/11.avro",
			}, keys)
		})
	}
}

func TestMilvusTableSourceIngestion_RejectsInvalidBundleReferences(t *testing.T) {
	for _, invalid := range []string{"metadata_anchor", "avro", "native_manifest", "l0_delta"} {
		t.Run(invalid, func(t *testing.T) {
			root := t.TempDir()
			actual := filepath.Join(root, "new/snapshots/100/metadata/1.json")
			if invalid == "metadata_anchor" {
				actual = filepath.Join(root, "metadata.json")
			}
			metadata := &datapb.SnapshotMetadata{
				FormatVersion: 5, Layout: datapb.SnapshotLayout_SnapshotLayoutSelfContained,
				SnapshotInfo:          &datapb.SnapshotInfo{S3Location: filepath.Join(root, "old/snapshots/100/metadata/1.json")},
				ManifestList:          []string{filepath.Join(root, "old/snapshots/100/manifests/1/10.avro")},
				Storagev2ManifestList: []*datapb.StorageV2SegmentManifest{{SegmentId: 10, Manifest: MarshalManifestPath(filepath.Join(root, "old/files/insert_log/10"), 2)}},
			}
			segment := &datapb.SegmentDescription{SegmentId: 10, SegmentLevel: datapb.SegmentLevel_L1, NumOfRows: 100}
			switch invalid {
			case "avro":
				metadata.ManifestList[0] = filepath.Join(root, "outside/10.avro")
			case "native_manifest":
				metadata.Storagev2ManifestList[0].Manifest = MarshalManifestPath(filepath.Join(root, "outside/insert_log/10"), 2)
			case "l0_delta":
				segment.SegmentLevel = datapb.SegmentLevel_L0
				segment.Deltalogs = []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: filepath.Join(root, "outside/delta_log/10/1")}}}}
			}
			metadataBytes, err := protojson.Marshal(metadata)
			require.NoError(t, err)
			segmentBytes, err := snapshotio.MarshalSegmentManifest(segment)
			require.NoError(t, err)
			defer mockey.Mock(readFileWithExternalSpec).To(func(_ *indexpb.StorageConfig, path string, _ ExternalSpecContext, _ externalPathForm) ([]byte, error) {
				switch path {
				case actual:
					return metadataBytes, nil
				case filepath.Join(root, "new/snapshots/100/manifests/1/10.avro"):
					return segmentBytes, nil
				default:
					t.Fatalf("invalid reference must be rejected before reading: %s", path)
					return nil, nil
				}
			}).Build().UnPatch()
			_, manifest, err := ExploreFilesReturnManifestPath(nil, "milvus-table", root, actual,
				&indexpb.StorageConfig{StorageType: "local", BucketName: root, RootPath: root}, ExternalSpecContext{Spec: `{"format":"milvus-table"}`})
			require.Error(t, err)
			assert.Equal(t, merr.Code(merr.ErrDataIntegrity), merr.Code(err))
			assert.Empty(t, manifest, "invalid references must not publish an explore result")
		})
	}
}

func TestMilvusTableSnapshotRootRebaser(t *testing.T) {
	for _, tc := range []struct {
		name, location, actual, src, want string
		layout                            datapb.SnapshotLayout
		wantErr                           bool
	}{
		{name: "self_contained_uri", layout: datapb.SnapshotLayout_SnapshotLayoutSelfContained, location: "s3://old-bucket/old/snapshots/100/metadata/1.json", actual: "s3://new-bucket/new/snapshots/100/metadata/1.json", src: "s3://old-bucket/old/files/data", want: "new/files/data"},
		{name: "same_key_new_bucket", layout: datapb.SnapshotLayout_SnapshotLayoutSelfContained, location: "s3://old-bucket/old/snapshots/100/metadata/1.json", actual: "s3://new-bucket/old/snapshots/100/metadata/1.json", src: "s3://old-bucket/old/files/data", want: "old/files/data"},
		{name: "bucket_root", layout: datapb.SnapshotLayout_SnapshotLayoutSelfContained, location: "s3://old-bucket/snapshots/100/metadata/1.json", actual: "s3://new-bucket/new/snapshots/100/metadata/1.json", src: "files/data", want: "new/files/data"},
		{name: "bucket_root_same_bucket_uri", layout: datapb.SnapshotLayout_SnapshotLayoutSelfContained, location: "s3://old-bucket/snapshots/100/metadata/1.json", actual: "s3://new-bucket/new/snapshots/100/metadata/1.json", src: "s3://old-bucket/files/data", want: "new/files/data"},
		{name: "prefix_to_bucket_root", layout: datapb.SnapshotLayout_SnapshotLayoutSelfContained, location: "s3://old-bucket/old/snapshots/100/metadata/1.json", actual: "s3://new-bucket/snapshots/100/metadata/1.json", src: "old/files/data", want: "files/data"},
		{name: "bucket_root_leading_slash", layout: datapb.SnapshotLayout_SnapshotLayoutSelfContained, location: "s3://old-bucket/snapshots/100/metadata/1.json", actual: "s3://new-bucket/snapshots/100/metadata/1.json", src: "/etc/hosts", wantErr: true},
		{name: "prefix_to_bucket_root_double_slash", layout: datapb.SnapshotLayout_SnapshotLayoutSelfContained, location: "s3://old-bucket/old/snapshots/100/metadata/1.json", actual: "s3://new-bucket/snapshots/100/metadata/1.json", src: "old//etc/hosts", wantErr: true},
		{name: "exact_old_root_rejected", layout: datapb.SnapshotLayout_SnapshotLayoutSelfContained, location: "s3://old-bucket/old/snapshots/100/metadata/1.json", actual: "s3://new-bucket/snapshots/100/metadata/1.json", src: "old", wantErr: true},
		{name: "trailing_slash_old_root_rejected", layout: datapb.SnapshotLayout_SnapshotLayoutSelfContained, location: "s3://old-bucket/old/snapshots/100/metadata/1.json", actual: "s3://new-bucket/snapshots/100/metadata/1.json", src: "old/", wantErr: true},
		{name: "exact_old_root_uri_rejected", layout: datapb.SnapshotLayout_SnapshotLayoutSelfContained, location: "s3://old-bucket/old/snapshots/100/metadata/1.json", actual: "s3://new-bucket/snapshots/100/metadata/1.json", src: "s3://old-bucket/old", wantErr: true},
		{name: "bucket_root_other_bucket_uri", layout: datapb.SnapshotLayout_SnapshotLayoutSelfContained, location: "s3://old-bucket/snapshots/100/metadata/1.json", actual: "s3://new-bucket/new/snapshots/100/metadata/1.json", src: "s3://other-bucket/files/data", wantErr: true},
		{name: "prefix_other_bucket_uri", layout: datapb.SnapshotLayout_SnapshotLayoutSelfContained, location: "s3://old-bucket/old/snapshots/100/metadata/1.json", actual: "s3://new-bucket/new/snapshots/100/metadata/1.json", src: "s3://other-bucket/old/files/data", wantErr: true},
		{name: "other_endpoint_uri", layout: datapb.SnapshotLayout_SnapshotLayoutSelfContained, location: "https://s3.us-east-1.amazonaws.com/old-bucket/old/snapshots/100/metadata/1.json", actual: "https://s3.us-east-1.amazonaws.com/new-bucket/new/snapshots/100/metadata/1.json", src: "https://s3.us-west-2.amazonaws.com/old-bucket/old/files/data", wantErr: true},
		{name: "bare_location_rejects_remote_uri", layout: datapb.SnapshotLayout_SnapshotLayoutSelfContained, location: "old/snapshots/100/metadata/1.json", actual: "new/snapshots/100/metadata/1.json", src: "s3://other-bucket/old/files/data", wantErr: true},
		{name: "missing_old_anchor", layout: datapb.SnapshotLayout_SnapshotLayoutSelfContained, actual: "new/snapshots/100/metadata/1.json", src: "new/files/data", want: "new/files/data"},
		{name: "missing_old_anchor_same_bucket_uri", layout: datapb.SnapshotLayout_SnapshotLayoutSelfContained, actual: "s3://new-bucket/new/snapshots/100/metadata/1.json", src: "s3://new-bucket/new/files/data", want: "new/files/data"},
		{name: "missing_old_anchor_other_bucket_uri", layout: datapb.SnapshotLayout_SnapshotLayoutSelfContained, actual: "s3://new-bucket/new/snapshots/100/metadata/1.json", src: "s3://other-bucket/new/files/data", wantErr: true},
		{name: "canonical_scheme_alias", layout: datapb.SnapshotLayout_SnapshotLayoutSelfContained, location: "gcs://old-bucket/old/snapshots/100/metadata/1.json", actual: "gs://new-bucket/new/snapshots/100/metadata/1.json", src: "gs://old-bucket/old/files/data", want: "new/files/data"},
		{name: "empty_optional_path", layout: datapb.SnapshotLayout_SnapshotLayoutSelfContained, location: "old/snapshots/100/metadata/1.json", actual: "new/snapshots/100/metadata/1.json"},
		{name: "outside_bundle", layout: datapb.SnapshotLayout_SnapshotLayoutSelfContained, location: "old/snapshots/100/metadata/1.json", actual: "new/snapshots/100/metadata/1.json", src: "older/files/data", wantErr: true},
		{name: "malformed_object_path", layout: datapb.SnapshotLayout_SnapshotLayoutSelfContained, location: "old/snapshots/100/metadata/1.json", actual: "new/snapshots/100/metadata/1.json", src: "old/../data", wantErr: true},
		{name: "malformed_actual_path", layout: datapb.SnapshotLayout_SnapshotLayoutSelfContained, actual: "s3://%zz/key", wantErr: true},
		{name: "missing_actual_anchor", layout: datapb.SnapshotLayout_SnapshotLayoutSelfContained, actual: "new/metadata.json", wantErr: true},
		{name: "malformed_old_path", layout: datapb.SnapshotLayout_SnapshotLayoutSelfContained, location: "s3://%zz/key", actual: "new/snapshots/100/metadata/1.json", wantErr: true},
		{name: "referenced_unchanged", layout: datapb.SnapshotLayout_SnapshotLayoutReferenced, location: "old/snapshots/100/metadata/1.json", actual: "new/snapshots/100/metadata/1.json", src: "s3://old-bucket/old/files/data", want: "s3://old-bucket/old/files/data"},
		{name: "legacy_unchanged", src: "old/files/data", want: "old/files/data"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data, err := protojson.Marshal(&datapb.SnapshotMetadata{FormatVersion: 5, Layout: tc.layout, SnapshotInfo: &datapb.SnapshotInfo{S3Location: tc.location}})
			require.NoError(t, err)
			rebaser, err := newMilvusTableSnapshotRootRebaser(data, tc.actual)
			var got string
			if err == nil {
				got, err = rebaser.rebasePath(tc.src)
			}
			if tc.wantErr {
				require.Error(t, err)
				assert.Equal(t, merr.Code(merr.ErrDataIntegrity), merr.Code(err))
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
	_, err := newMilvusTableSnapshotRootRebaser([]byte("{"), "new/snapshots/100/metadata/1.json")
	require.Error(t, err)
}

func TestNormalizeExternalSourcePath_InputBoundaries(t *testing.T) {
	config := &indexpb.StorageConfig{StorageType: "local"}
	for _, tc := range []struct {
		name, path, address, spec, want string
		wantErr                         bool
	}{
		{name: "malformed_uri", path: "s3://%zz/key", address: "http://minio", wantErr: true},
		{name: "malformed_address", path: "s3://minio/key", address: "http://%zz", wantErr: true},
		{name: "empty_address_host", path: "s3://minio/key", address: "http://", want: "s3://minio/key"},
		{name: "invalid_persisted_spec", path: "s3://minio/key", address: "http://minio", spec: "{", wantErr: true},
		{name: "bucket_root", path: "s3://minio", address: "http://minio", spec: `{"extfs":{"endpoint_url":"http://minio"}}`, want: "s3://minio/minio/"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			prefix := ExtfsPrefixForCollection(42)
			props, err := MakePropertiesFromStorageConfig(config, map[string]string{
				prefix + "address": tc.address, prefix + "bucket_name": "minio",
			})
			require.NoError(t, err)
			defer FreeProperties(props)
			got, err := normalizeExternalSourcePath(tc.path, props, ExternalSpecContext{
				CollectionID: 42, Source: "s3://minio/metadata/v1.json", Spec: tc.spec,
			})
			if tc.wantErr {
				require.Error(t, err)
				assert.Empty(t, got)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tc.want, got)
			}
		})
	}
}

func TestResolvedExternalPath_PreservesEmptyEndpoint(t *testing.T) {
	props, err := MakePropertiesFromStorageConfig(&indexpb.StorageConfig{StorageType: "local"}, nil)
	require.NoError(t, err)
	defer FreeProperties(props)
	for _, scheme := range []string{"s3", "oss", "gs", "abfss"} {
		t.Run(scheme, func(t *testing.T) {
			// Loon manifest paths retain the empty endpoint and escaped object key.
			path := scheme + ":///bucket/table/p=a%252Fb/data.parquet"
			extfs := ExternalSpecContext{CollectionID: 42, Source: scheme + "://bucket/table"}
			require.True(t, isAbsoluteExternalPath(path))
			got, err := normalizeExternalResolvedPath(path, props, extfs)
			require.NoError(t, err)
			assert.Equal(t, path, got)
			got, err = resolveExternalResolvedPath(path, props, extfs)
			require.NoError(t, err)
			assert.Equal(t, path, got)
		})
	}
}

func TestResolveExternalSourcePath_InputBoundaries(t *testing.T) {
	config := &indexpb.StorageConfig{StorageType: "local"}
	for _, tc := range []struct {
		name, source, address, bucket, want string
		wantErr                             bool
	}{
		{name: "empty_source", want: "files/data"},
		{name: "malformed_source", source: "s3://%zz/key", wantErr: true},
		{name: "local_source", source: "/local/metadata.json", want: "files/data"},
		{name: "missing_bucket", source: "s3://minio/metadata.json", wantErr: true},
		{name: "malformed_address", source: "s3://minio/metadata.json", bucket: "minio", address: "http://%zz", wantErr: true},
		{name: "bucket_source_without_address", source: "s3://minio/metadata.json", bucket: "minio", want: "s3://minio/files/data"},
		{name: "legacy_endpoint_without_address", source: "minio://localhost:9000/minio/metadata.json", bucket: "minio", want: "minio://localhost:9000/minio/files/data"},
		{name: "other_host_without_address", source: "s3://other/metadata.json", bucket: "minio", want: "s3://other/files/data"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			prefix := ExtfsPrefixForCollection(42)
			props, err := MakePropertiesFromStorageConfig(config, map[string]string{
				prefix + "address": tc.address, prefix + "bucket_name": tc.bucket,
			})
			require.NoError(t, err)
			defer FreeProperties(props)
			extfs := ExternalSpecContext{CollectionID: 42, Source: tc.source}
			got, err := resolveExternalSourcePath("files/data", props, extfs)
			if tc.wantErr {
				require.Error(t, err)
				assert.Empty(t, got)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tc.want, got)
			}
		})
	}
}

func TestNormalizeExternalPathForFilesystemForm_InputBoundaries(t *testing.T) {
	config := &indexpb.StorageConfig{StorageType: "local"}
	extfs := ExternalSpecContext{CollectionID: 42, Source: "s3://minio/metadata.json"}
	lookupPath, key, err := normalizeExternalPathForFilesystemForm("files/data", nil, extfs, externalPathResolved)
	require.NoError(t, err)
	assert.Equal(t, "files/data", lookupPath)
	assert.Equal(t, "files/data", key)

	prefix := ExtfsPrefixForCollection(42)
	props, err := MakePropertiesFromStorageConfig(config, map[string]string{
		prefix + "address": "http://%zz", prefix + "bucket_name": "minio",
	})
	require.NoError(t, err)
	defer FreeProperties(props)
	for _, path := range []string{"files/data", "s3://other-bucket/data"} {
		lookupPath, key, err = normalizeExternalPathForFilesystemForm(path, props, extfs, externalPathResolved)
		require.Error(t, err)
		assert.Empty(t, lookupPath)
		assert.Empty(t, key)
	}
}

func TestExternalFileReaders_LocalBackend(t *testing.T) {
	tmpDir := t.TempDir()
	config := &indexpb.StorageConfig{StorageType: "local", BucketName: tmpDir, RootPath: tmpDir}
	path := filepath.Join(tmpDir, "metadata.json")
	data := []byte(`{"format_version":4}`)
	require.NoError(t, WriteFile(config, path, data))
	got, err := ReadFile(config, path)
	require.NoError(t, err)
	assert.Equal(t, data, got)
	got, err = readExternalSourceFile(config, path, ExternalSpecContext{})
	require.NoError(t, err)
	assert.Equal(t, data, got)

	emptyPath := filepath.Join(tmpDir, "empty.json")
	require.NoError(t, WriteFile(config, emptyPath, nil))
	got, err = ReadFile(config, emptyPath)
	require.NoError(t, err)
	assert.Empty(t, got)

	_, err = ReadFile(config, filepath.Join(tmpDir, "missing.json"))
	require.Error(t, err)
	_, err = ReadFile(nil, path)
	require.Error(t, err)
	_, err = ReadFileWithExternalSpec(config, path, ExternalSpecContext{
		CollectionID: 42, Source: "s3://minio/metadata.json",
		Spec: `{"format":"milvus-table","extfs":{"endpoint_url":"http://user@minio"}}`,
	})
	require.Error(t, err)
	patch := mockey.Mock(normalizeExternalPathForFilesystemForm).
		Return("", "", fmt.Errorf("path normalization failed")).Build()
	_, err = ReadFile(config, path)
	patch.UnPatch()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "normalize external file path")
	_, err = ReadFile(&indexpb.StorageConfig{StorageType: "unsupported"}, path)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to get filesystem")
}

func TestReadMilvusTableSnapshotMetadata_InputBoundaries(t *testing.T) {
	config := &indexpb.StorageConfig{StorageType: "local"}
	spec := `{"format":"milvus-table"}`
	_, err := ReadMilvusTableSnapshotMetadata("metadata.avro", spec, config, ExternalSpecContext{})
	require.Error(t, err)
	_, err = ReadMilvusTableSnapshotMetadata("metadata.json", spec, nil, ExternalSpecContext{})
	require.Error(t, err)
	patch := mockey.Mock(readFileWithExternalSpec).Return([]byte("not JSON"), nil).Build()
	defer patch.UnPatch()
	_, err = ReadMilvusTableSnapshotMetadata("metadata.json", spec, config, ExternalSpecContext{})
	require.Error(t, err)
}

func TestNormalizeExternalSourcePath_UsesInjectedExtfsEndpoint(t *testing.T) {
	config := &indexpb.StorageConfig{
		StorageType: "local",
		BucketName:  "/tmp",
		RootPath:    "/tmp",
	}
	extfs := ExternalSpecContext{
		CollectionID: 42,
		Source:       "s3://liyiyang-test/all_types_v2/",
		Spec:         `{"format":"parquet","extfs":{"cloud_provider":"aws","region":"us-west-2","access_key_id":"ak","access_key_value":"sk"}}`,
	}

	props, err := MakePropertiesFromStorageConfig(config, nil)
	require.NoError(t, err)
	defer FreeProperties(props)
	require.NoError(t, injectExternalSpecProperties(props, extfs.CollectionID, extfs.Source, extfs.Spec))

	got, err := normalizeExternalSourcePath(extfs.Source, props, extfs)
	require.NoError(t, err)
	assert.Equal(t, "s3://s3.us-west-2.amazonaws.com/liyiyang-test/all_types_v2/", got)

	got, err = normalizeExternalSourcePath("s3://liyiyang-test/a/b/file.parquet?versionId=1", props, extfs)
	require.NoError(t, err)
	assert.Equal(t, "s3://s3.us-west-2.amazonaws.com/liyiyang-test/a/b/file.parquet?versionId=1", got)
}

func TestInjectExternalSpecProperties_AppliesExternalIops(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	initialKey := params.CommonCfg.StorageIopsInitialRate.Key
	maxKey := params.CommonCfg.StorageIopsMaxRate.Key
	t.Cleanup(func() {
		params.Reset(initialKey)
		params.Reset(maxKey)
	})

	require.NoError(t, params.Save(initialKey, "3000"))
	require.NoError(t, params.Save(maxKey, "0"))
	config := &indexpb.StorageConfig{
		StorageType: "local",
		BucketName:  t.TempDir(),
		RootPath:    t.TempDir(),
	}
	props, err := MakePropertiesFromStorageConfig(config, nil)
	require.NoError(t, err)
	defer FreeProperties(props)

	require.NoError(t, injectExternalSpecProperties(
		props,
		42,
		"s3://my-bucket/key",
		`{"format":"parquet","extfs":{"iops_initial_rate":"9000","iops_max_rate":"10000"}}`,
	))
	prefix := ExtfsPrefixForCollection(42)
	assert.Equal(t, "3000", loonPropertyString(props, prefix+"iops_initial_rate"))
	assert.Equal(t, "0", loonPropertyString(props, prefix+"iops_max_rate"))
	assert.Empty(t, loonPropertyString(props, "fs.iops_initial_rate"))
	assert.Empty(t, loonPropertyString(props, "fs.iops_max_rate"))
}

func TestInjectExternalSpecProperties_Boundaries(t *testing.T) {
	require.Error(t, injectExternalSpecProperties(nil, 42, "s3://my-bucket/key", ""))

	config := &indexpb.StorageConfig{
		StorageType: "local",
		BucketName:  t.TempDir(),
		RootPath:    t.TempDir(),
	}
	props, err := MakePropertiesFromStorageConfig(config, nil)
	require.NoError(t, err)
	defer FreeProperties(props)

	require.NoError(t, injectExternalSpecProperties(props, 42, "", ""))
	require.Error(t, injectExternalSpecProperties(props, 42, "invalid", ""))
}

func TestInjectExternalSpecProperties_PaimonScanMode(t *testing.T) {
	paramtable.Init()
	const source = "s3://bucket/table"
	for _, test := range []struct {
		name, field, want string
		wantErr           error
	}{
		{name: "omitted"},
		{name: "auto", field: `,"scan_mode":"auto"`, want: "auto"},
		{name: "direct-file", field: `,"scan_mode":"direct-file"`, want: "direct-file"},
		{name: "data-split", field: `,"scan_mode":"data-split"`, want: "data-split"},
		{name: "empty", field: `,"scan_mode":""`, want: "auto"},
		{name: "null", field: `,"scan_mode":null`, want: "auto"},
		{name: "invalid_mode", field: `,"scan_mode":"native"`, wantErr: ErrLoonPermanent},
		{name: "invalid_type", field: `,"scan_mode":true`, wantErr: merr.ErrParameterInvalid},
	} {
		t.Run(test.name, func(t *testing.T) {
			spec := fmt.Sprintf(`{"format":"paimon-table","extfs":{"cloud_provider":"aws","region":"us-east-1","access_key_id":"ak","access_key_value":"sk"}%s}`, test.field)
			validationErr := externalspec.ValidateSourceAndSpec(source, spec)
			config := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}
			props, err := MakePropertiesFromStorageConfig(config, nil)
			require.NoError(t, err)
			defer FreeProperties(props)
			err = injectExternalSpecProperties(props, 42, source, spec)
			if test.wantErr != nil {
				require.Error(t, validationErr)
				require.ErrorIs(t, err, test.wantErr)
				return
			}
			require.NoError(t, validationErr)
			require.NoError(t, err)
			require.Equal(t, test.want, loonPropertyString(props, "paimon.scan_mode"))
		})
	}
}

func TestInjectExternalSpecProperties_LegacyKeys(t *testing.T) {
	paramtable.Init()
	config := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}
	props, err := MakePropertiesFromStorageConfig(config, nil)
	require.NoError(t, err)
	defer FreeProperties(props)
	const spec = `{"FORMAT":"paimon-table","Snapshot_Id":9007199254740993,"SCAN_MODE":"data-split","EXTFS":{"cloud_provider":"aws","region":"us-east-1","access_key_id":"ak","access_key_value":"sk"}}`
	require.NoError(t, injectExternalSpecProperties(props, 42, "s3://bucket/table", spec))
	require.Equal(t, "data-split", loonPropertyString(props, "paimon.scan_mode"))
	require.Equal(t, "9007199254740993", loonPropertyString(props, "reader.exttable.snapshot_id"))
	require.Equal(t, "us-east-1", loonPropertyString(props, ExtfsPrefixForCollection(42)+"region"))
}

// A persisted spec that sets one key twice stops at the Go boundary instead of
// reaching native code as a merge of both values.
func TestInjectExternalSpecProperties_RejectsCollidingKeys(t *testing.T) {
	paramtable.Init()
	config := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}
	props, err := MakePropertiesFromStorageConfig(config, nil)
	require.NoError(t, err)
	defer FreeProperties(props)
	for _, tc := range []struct{ spec, wantErr string }{
		{`{"FORMAT":"paimon-table","SCAN_MODE":"auto","scan_mode":"data-split"}`, `external spec keys "SCAN_MODE" and "scan_mode" differ only in case`},
		{`{"extfs":{"cloud_provider":"gcp","use_iam":"true"},"Extfs":{"gcp_target_service_account":"other@project.iam.gserviceaccount.com"}}`, `external spec keys "extfs" and "Extfs" differ only in case`},
		{`{"extfs":{"cloud_provider":"aws","region":"us-east-1","region":"eu-west-1"}}`, `extfs key "region" appears more than once`},
	} {
		err := injectExternalSpecProperties(props, 42, "s3://bucket/table", tc.spec)
		require.ErrorIs(t, err, merr.ErrParameterInvalid, tc.spec)
		require.ErrorContains(t, err, tc.wantErr, tc.spec)
		source, cSpec, cleanup, err := newCExternalContext("s3://bucket/table", tc.spec)
		require.ErrorIs(t, err, merr.ErrParameterInvalid, tc.spec)
		require.Nil(t, source)
		require.Nil(t, cSpec)
		require.Nil(t, cleanup)
	}
}

func TestNewCExternalContextRejectsMalformedSpec(t *testing.T) {
	source, spec, cleanup, err := newCExternalContext("s3://bucket/table", `{"Format":"paimon-table","Scan_Mode":true}`)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.Nil(t, source)
	require.Nil(t, spec)
	require.Nil(t, cleanup)
}

func TestNormalizeExternalSourcePath_UsesExplicitEndpointURL(t *testing.T) {
	config := &indexpb.StorageConfig{
		StorageType: "local",
		BucketName:  "/tmp",
		RootPath:    "/tmp",
	}
	extfs := ExternalSpecContext{
		CollectionID: 42,
		Source:       "s3://iceberg-warehouse/metadata/v1.json",
		Spec:         `{"format":"iceberg-table","extfs":{"endpoint_url":"http://rook-ceph-rgw.storage.svc:80","cloud_provider":"minio","region":"us-east-1","access_key_id":"ak","access_key_value":"sk","use_virtual_host":"false"}}`,
	}

	props, err := MakePropertiesFromStorageConfig(config, nil)
	require.NoError(t, err)
	defer FreeProperties(props)
	require.NoError(t, injectExternalSpecProperties(props, extfs.CollectionID, extfs.Source, extfs.Spec))

	prefix := ExtfsPrefixForCollection(extfs.CollectionID)
	assert.Equal(t, "http://rook-ceph-rgw.storage.svc:80", loonPropertyString(props, prefix+"address"))
	assert.Equal(t, "iceberg-warehouse", loonPropertyString(props, prefix+"bucket_name"))
	assert.Equal(t, "false", loonPropertyString(props, prefix+"use_ssl"))

	got, err := normalizeExternalSourcePath(extfs.Source, props, extfs)
	require.NoError(t, err)
	assert.Equal(t, "s3://rook-ceph-rgw.storage.svc:80/iceberg-warehouse/metadata/v1.json", got)

	got, err = normalizeExternalSourcePath("s3://iceberg-warehouse/data/part-00001.parquet", props, extfs)
	require.NoError(t, err)
	assert.Equal(t, "s3://rook-ceph-rgw.storage.svc:80/iceberg-warehouse/data/part-00001.parquet", got)
}

func TestNormalizeExternalSourcePath_ExplicitEndpointPathForms(t *testing.T) {
	config := &indexpb.StorageConfig{
		StorageType: "local",
		BucketName:  "/tmp",
		RootPath:    "/tmp",
	}
	for _, test := range []struct {
		name     string
		source   string
		endpoint string
		want     string
	}{
		{
			name:     "regular_key",
			source:   "s3://minio/metadata/v1.json",
			endpoint: "http://minio",
			want:     "s3://minio/minio/metadata/v1.json",
		},
		{
			name:     "key_starts_with_bucket",
			source:   "s3://minio/minio/metadata/v1.json",
			endpoint: "http://minio",
			want:     "s3://minio/minio/minio/metadata/v1.json",
		},
		{
			name:     "bucket_root",
			source:   "s3://minio",
			endpoint: "http://minio",
			want:     "s3://minio/minio/",
		},
		{
			name:     "bucket_root_with_slash",
			source:   "s3://minio/",
			endpoint: "http://minio",
			want:     "s3://minio/minio/",
		},
		{
			name:     "bucket_root_different_endpoint",
			source:   "s3://minio",
			endpoint: "http://storage:9000",
			want:     "s3://storage:9000/minio/",
		},
		{
			name:     "bucket_root_with_slash_different_endpoint",
			source:   "s3://minio/",
			endpoint: "http://storage:9000",
			want:     "s3://storage:9000/minio/",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			extfs := ExternalSpecContext{
				CollectionID: 42,
				Source:       test.source,
				Spec:         fmt.Sprintf(`{"format":"parquet","extfs":{"endpoint_url":%q,"region":"us-east-1","access_key_id":"ak","access_key_value":"sk"}}`, test.endpoint),
			}
			props, err := MakePropertiesFromStorageConfig(config, nil)
			require.NoError(t, err)
			defer FreeProperties(props)
			require.NoError(t, injectExternalSpecProperties(props, extfs.CollectionID, extfs.Source, extfs.Spec))

			prefix := ExtfsPrefixForCollection(extfs.CollectionID)
			assert.Equal(t, test.endpoint, loonPropertyString(props, prefix+"address"))
			assert.Equal(t, "minio", loonPropertyString(props, prefix+"bucket_name"))

			got, err := normalizeExternalSourcePath(extfs.Source, props, extfs)
			require.NoError(t, err)
			assert.Equal(t, test.want, got)

			gotAgain, err := normalizeExternalResolvedPath(got, props, extfs)
			require.NoError(t, err)
			assert.Equal(t, got, gotAgain)
		})
	}
}

func TestNormalizeExternalSourcePath_EqualHostUsesDeclaredPathForm(t *testing.T) {
	config := &indexpb.StorageConfig{
		StorageType: "local",
		BucketName:  "/tmp",
		RootPath:    "/tmp",
	}
	extfs := ExternalSpecContext{
		CollectionID: 42,
		Source:       "s3://minio/metadata/v1.json",
		Spec:         `{"format":"milvus-table","extfs":{"endpoint_url":"http://minio","region":"us-east-1","access_key_id":"ak","access_key_value":"sk"}}`,
	}
	props, err := MakePropertiesFromStorageConfig(config, nil)
	require.NoError(t, err)
	defer FreeProperties(props)
	require.NoError(t, injectExternalSpecProperties(props, extfs.CollectionID, extfs.Source, extfs.Spec))

	path := "s3://minio/minio/files/insert_log/1"
	got, err := normalizeExternalSourcePath(path, props, extfs)
	require.NoError(t, err)
	assert.Equal(t, "s3://minio/minio/minio/files/insert_log/1", got)

	got, err = normalizeExternalResolvedPath(path, props, extfs)
	require.NoError(t, err)
	assert.Equal(t, path, got)
}

func TestNormalizeExternalSourcePath_EndpointFormUnchanged(t *testing.T) {
	config := &indexpb.StorageConfig{
		StorageType: "local",
		BucketName:  "/tmp",
		RootPath:    "/tmp",
	}
	source := "s3://s3.us-west-2.amazonaws.com/liyiyang-test/all_types_v2/"
	extfs := ExternalSpecContext{
		CollectionID: 42,
		Source:       source,
		Spec:         `{"format":"parquet","extfs":{"cloud_provider":"aws","region":"us-west-2","access_key_id":"ak","access_key_value":"sk"}}`,
	}

	props, err := MakePropertiesFromStorageConfig(config, nil)
	require.NoError(t, err)
	defer FreeProperties(props)
	require.NoError(t, injectExternalSpecProperties(props, extfs.CollectionID, extfs.Source, extfs.Spec))

	got, err := normalizeExternalSourcePath(source, props, extfs)
	require.NoError(t, err)
	assert.Equal(t, source, got)
}

func TestNormalizeExternalSourcePath_NoRewriteCases(t *testing.T) {
	config := &indexpb.StorageConfig{
		StorageType: "local",
		BucketName:  "/tmp",
		RootPath:    "/tmp",
	}
	prefix := ExtfsPrefixForCollection(42)
	props, err := MakePropertiesFromStorageConfig(config, map[string]string{
		prefix + "address":     "https://s3.us-west-2.amazonaws.com",
		prefix + "bucket_name": "liyiyang-test",
	})
	require.NoError(t, err)
	defer FreeProperties(props)

	path := "s3://liyiyang-test/all_types_v2/"

	got, err := normalizeExternalSourcePath(path, props, ExternalSpecContext{CollectionID: 42})
	require.NoError(t, err)
	assert.Equal(t, path, got)

	got, err = normalizeExternalSourcePath(
		path,
		nil,
		ExternalSpecContext{CollectionID: 42, Source: "s3://liyiyang-test/all_types_v2/"},
	)
	require.NoError(t, err)
	assert.Equal(t, path, got)

	got, err = normalizeExternalSourcePath(
		"relative/path",
		props,
		ExternalSpecContext{CollectionID: 42, Source: "s3://liyiyang-test/all_types_v2/"},
	)
	require.NoError(t, err)
	assert.Equal(t, "relative/path", got)

	got, err = normalizeExternalSourcePath(
		"s3://other-bucket/all_types_v2/",
		props,
		ExternalSpecContext{CollectionID: 42, Source: "s3://liyiyang-test/all_types_v2/"},
	)
	require.NoError(t, err)
	assert.Equal(t, "s3://other-bucket/all_types_v2/", got)

	equalProps, err := MakePropertiesFromStorageConfig(config, map[string]string{
		prefix + "address":     "http://minio",
		prefix + "bucket_name": "minio",
	})
	require.NoError(t, err)
	defer FreeProperties(equalProps)
	legacyPath := "s3://minio/metadata/v1.json"
	got, err = normalizeExternalSourcePath(
		legacyPath,
		equalProps,
		ExternalSpecContext{CollectionID: 42, Source: legacyPath},
	)
	require.NoError(t, err)
	assert.Equal(t, legacyPath, got)
}

func TestNormalizeExternalSourcePath_BareAddress(t *testing.T) {
	config := &indexpb.StorageConfig{
		StorageType: "local",
		BucketName:  "/tmp",
		RootPath:    "/tmp",
	}
	prefix := ExtfsPrefixForCollection(42)
	props, err := MakePropertiesFromStorageConfig(config, map[string]string{
		prefix + "address":     "s3.us-west-2.amazonaws.com",
		prefix + "bucket_name": "liyiyang-test",
	})
	require.NoError(t, err)
	defer FreeProperties(props)

	got, err := normalizeExternalSourcePath(
		"s3://liyiyang-test/all_types_v2/",
		props,
		ExternalSpecContext{CollectionID: 42, Source: "s3://liyiyang-test/all_types_v2/"},
	)
	require.NoError(t, err)
	assert.Equal(t, "s3://s3.us-west-2.amazonaws.com/liyiyang-test/all_types_v2/", got)
}

func TestResolveExternalSourcePath_UsesSourceBucketRoot(t *testing.T) {
	config := &indexpb.StorageConfig{
		StorageType: "local",
		BucketName:  "/tmp",
		RootPath:    "/tmp",
	}
	extfs := ExternalSpecContext{
		CollectionID: 42,
		Source:       "s3://source-bucket/snapshots/100/metadata/200.json",
		Spec:         `{"format":"milvus-table","extfs":{"cloud_provider":"aws","region":"us-west-2","access_key_id":"ak","access_key_value":"sk"}}`,
	}

	props, err := MakePropertiesFromStorageConfig(config, nil)
	require.NoError(t, err)
	defer FreeProperties(props)
	require.NoError(t, injectExternalSpecProperties(props, extfs.CollectionID, extfs.Source, extfs.Spec))

	got, err := resolveExternalSourcePath("files/insert_log/1/2/3", props, extfs)
	require.NoError(t, err)
	assert.Equal(t, "s3://s3.us-west-2.amazonaws.com/source-bucket/files/insert_log/1/2/3", got)
}

func TestNormalizeExternalPathForFilesystemForm_RemoteURI(t *testing.T) {
	config := &indexpb.StorageConfig{
		StorageType: "local",
		BucketName:  "/tmp",
		RootPath:    "/tmp",
	}
	prefix := ExtfsPrefixForCollection(42)
	props, err := MakePropertiesFromStorageConfig(config, map[string]string{
		prefix + "address":     "http://localhost:9000",
		prefix + "bucket_name": "a-bucket",
	})
	require.NoError(t, err)
	defer FreeProperties(props)

	lookupPath, filePath, err := normalizeExternalPathForFilesystemForm(
		"s3://localhost:9000/a-bucket/files/snapshots/metadata.json",
		props,
		ExternalSpecContext{CollectionID: 42, Source: "s3://localhost:9000/a-bucket/files/"},
		externalPathSource,
	)
	require.NoError(t, err)
	assert.Equal(t, "s3://localhost:9000/a-bucket/files/snapshots/metadata.json", lookupPath)
	assert.Equal(t, "files/snapshots/metadata.json", filePath)

	lookupPath, filePath, err = normalizeExternalPathForFilesystemForm(
		"s3://a-bucket/files/snapshots/metadata.json",
		props,
		ExternalSpecContext{CollectionID: 42, Source: "s3://a-bucket/files/"},
		externalPathSource,
	)
	require.NoError(t, err)
	assert.Equal(t, "s3://localhost:9000/a-bucket/files/snapshots/metadata.json", lookupPath)
	assert.Equal(t, "files/snapshots/metadata.json", filePath)

	lookupPath, filePath, err = normalizeExternalPathForFilesystemForm(
		"s3://other-bucket/files/snapshots/metadata.json",
		props,
		ExternalSpecContext{CollectionID: 42, Source: "s3://a-bucket/files/"},
		externalPathSource,
	)
	require.NoError(t, err)
	assert.Equal(t, "s3://other-bucket/files/snapshots/metadata.json", lookupPath)
	assert.Equal(t, "s3://other-bucket/files/snapshots/metadata.json", filePath)

	lookupPath, filePath, err = normalizeExternalPathForFilesystemForm(
		"files/source/_delta/9001",
		props,
		ExternalSpecContext{CollectionID: 42, Source: "s3://a-bucket/snapshots/100/metadata/200.json"},
		externalPathSource,
	)
	require.NoError(t, err)
	assert.Equal(t, "s3://localhost:9000/a-bucket/files/source/_delta/9001", lookupPath)
	assert.Equal(t, "files/source/_delta/9001", filePath)
}

func TestNormalizeExternalPathForFilesystemForm_EqualHostUsesDeclaredPathForm(t *testing.T) {
	config := &indexpb.StorageConfig{
		StorageType: "local",
		BucketName:  "/tmp",
		RootPath:    "/tmp",
	}
	extfs := ExternalSpecContext{
		CollectionID: 42,
		Source:       "s3://minio/metadata/v1.json",
		Spec:         `{"format":"milvus-table","extfs":{"endpoint_url":"http://minio","region":"us-east-1","access_key_id":"ak","access_key_value":"sk"}}`,
	}
	props, err := MakePropertiesFromStorageConfig(config, nil)
	require.NoError(t, err)
	defer FreeProperties(props)
	require.NoError(t, injectExternalSpecProperties(props, extfs.CollectionID, extfs.Source, extfs.Spec))

	path := "s3://minio/minio/files/insert_log/1"
	lookupPath, filePath, err := normalizeExternalPathForFilesystemForm(path, props, extfs, externalPathSource)
	require.NoError(t, err)
	assert.Equal(t, "s3://minio/minio/minio/files/insert_log/1", lookupPath)
	assert.Equal(t, "minio/files/insert_log/1", filePath)

	lookupPath, filePath, err = normalizeExternalResolvedPathForFilesystem(path, props, extfs)
	require.NoError(t, err)
	assert.Equal(t, path, lookupPath)
	assert.Equal(t, "files/insert_log/1", filePath)
}

func TestResolveFFIReaderFragments_EqualHostPreservesResolvedPaths(t *testing.T) {
	config := &indexpb.StorageConfig{
		StorageType: "local",
		BucketName:  "/tmp",
		RootPath:    "/tmp",
	}
	extfs := ExternalSpecContext{
		CollectionID: 42,
		Source:       "s3://minio/metadata/v1.json",
		Spec:         `{"format":"parquet","extfs":{"endpoint_url":"http://minio","region":"us-east-1","access_key_id":"ak","access_key_value":"sk"}}`,
	}
	fragments := []Fragment{{
		FilePath: "s3://minio/minio/files/insert_log/1",
		RowCount: 1,
	}}

	resolved, err := resolveFFIReaderFragments(fragments, config, extfs)
	require.NoError(t, err)
	require.Len(t, resolved, 1)
	assert.Equal(t, fragments[0].FilePath, resolved[0].FilePath)
}

// ==================== SampleExternalFieldSizes Tests ====================

func TestSampleExternalFieldSizes_InvalidSchemaSpec(t *testing.T) {
	config := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}
	result, err := SampleExternalFieldSizes(
		"unused-manifest", 100, 42, "", "",
		&schemapb.CollectionSchema{ExternalSpec: `{"Scan_Mode":true}`}, config,
	)
	require.Nil(t, result)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
}

func TestSampleExternalFieldSizes_NilStorageConfig(t *testing.T) {
	result, err := SampleExternalFieldSizes(
		`{"base_path":"/tmp","ver":1}`, 100, 42,
		"s3://bucket/data/", `{"format":"parquet"}`,
		nil,
		nil,
	)
	assert.Nil(t, result)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "storageConfig is required")
}

func TestSampleExternalFieldSizes_EmptyManifestPath(t *testing.T) {
	config := &indexpb.StorageConfig{
		StorageType: "local",
		BucketName:  "/tmp",
		RootPath:    "/tmp",
	}
	result, err := SampleExternalFieldSizes(
		"", 100, 42,
		"", "",
		nil,
		config,
	)
	assert.Nil(t, result)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "manifest_path is empty")
}

func TestSampleExternalFieldSizes_InvalidManifestPath(t *testing.T) {
	config := &indexpb.StorageConfig{
		StorageType: "local",
		BucketName:  "/tmp",
		RootPath:    "/tmp",
	}
	// Valid JSON but manifest file doesn't exist
	result, err := SampleExternalFieldSizes(
		`{"base_path":"/nonexistent/path","ver":1}`, 100, 42,
		"", "",
		nil,
		config,
	)
	assert.Nil(t, result)
	assert.Error(t, err)
}

func TestSampleExternalFieldSizes_WithSpec(t *testing.T) {
	config := &indexpb.StorageConfig{
		StorageType: "local",
		BucketName:  "/tmp",
		RootPath:    "/tmp",
	}
	// Will fail at manifest read (no real file), but validates that
	// properties construction with extfs injection via cgo doesn't panic.
	result, err := SampleExternalFieldSizes(
		`{"base_path":"/nonexistent","ver":1}`, 100, 42,
		"s3://s3.us-west-2.amazonaws.com/ext-bucket/data/",
		`{"format":"parquet","extfs":{"region":"us-west-2","use_ssl":"true"}}`,
		nil,
		config,
	)
	assert.Nil(t, result)
	assert.Error(t, err)
}

// ==================== ExploreFilesReturnManifestPath Tests ====================

func TestExploreFilesReturnManifestPath_InvalidDir(t *testing.T) {
	tmpDir := t.TempDir()
	config := &indexpb.StorageConfig{StorageType: "local", BucketName: tmpDir, RootPath: tmpDir}

	_, _, err := ExploreFilesReturnManifestPath(
		[]string{"col1"}, "parquet", "/nonexistent/base", "/nonexistent/explore", config, ExternalSpecContext{},
	)
	assert.Error(t, err)
}

func TestExploreFilesReturnManifestPath_EmptyColumns(t *testing.T) {
	tmpDir := t.TempDir()
	config := &indexpb.StorageConfig{StorageType: "local", BucketName: tmpDir, RootPath: tmpDir}

	_, _, err := ExploreFilesReturnManifestPath(
		[]string{}, "parquet", "/nonexistent", "/nonexistent", config, ExternalSpecContext{},
	)
	assert.Error(t, err)
}

func TestExploreFilesReturnManifestPath_PropertiesError(t *testing.T) {
	_, _, err := ExploreFilesReturnManifestPath(
		[]string{"col1"}, "parquet", "/base", "/explore", nil, ExternalSpecContext{},
	)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "properties")
}

func TestResolveMilvusTableSnapshotMetadataPathRejectsNonJSONPath(t *testing.T) {
	spec := `{"format":"milvus-table"}`

	t.Run("accepts snapshot metadata JSON path", func(t *testing.T) {
		externalSource := "s3://bucket/snapshots/100/metadata/200.json"
		metadataPath, err := resolveMilvusTableSnapshotMetadataPath(externalSource, spec)
		require.NoError(t, err)
		assert.Equal(t, externalSource, metadataPath)
	})

	t.Run("accepts encoded JSON extension", func(t *testing.T) {
		externalSource := "s3://bucket/snapshots/100/metadata/200%2Ejson"
		metadataPath, err := resolveMilvusTableSnapshotMetadataPath(externalSource, spec)
		require.NoError(t, err)
		assert.Equal(t, externalSource, metadataPath)
	})

	for name, externalSource := range map[string]string{
		"base path":                          "s3://bucket",
		"query masquerading as extension":    "s3://bucket/snapshots/100/metadata/200?marker=.json",
		"fragment masquerading as extension": "s3://bucket/snapshots/100/metadata/200#.json",
		"query on JSON path":                 "s3://bucket/snapshots/100/metadata/200.json?version=1",
		"fragment on JSON path":              "s3://bucket/snapshots/100/metadata/200.json#latest",
		"malformed URL":                      "s3://bucket/snapshots/100/metadata/%zz.json",
	} {
		t.Run("rejects "+name, func(t *testing.T) {
			_, err := resolveMilvusTableSnapshotMetadataPath(externalSource, spec)
			require.Error(t, err)
			assert.ErrorIs(t, err, merr.ErrParameterInvalid)
			// The refresh classifier in createTasksForJob keys off the merr error
			// type, so the origin must keep its InputError classification through
			// any wrapping. Assert it here so a future merr.Wrap that drops the
			// type is caught at the source instead of silently turning the refresh
			// terminal error back into a retryable one.
			assert.Equal(t, merr.InputError, merr.GetErrorType(err))
			assert.Contains(t, err.Error(), "snapshot metadata JSON path")
		})
	}
}

// ==================== ReadFileInfosFromManifestPath Tests ====================

func TestReadFileInfosFromManifestPath_InvalidPath(t *testing.T) {
	tmpDir := t.TempDir()
	config := &indexpb.StorageConfig{StorageType: "local", BucketName: tmpDir, RootPath: tmpDir}

	_, err := ReadFileInfosFromManifestPath("/nonexistent/manifest.json", config)
	assert.Error(t, err)
}

func TestReadFileInfosFromManifestPath_NilConfig(t *testing.T) {
	_, err := ReadFileInfosFromManifestPath("/manifest.json", nil)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "properties")
}

func TestBuildMilvusTableFileInfosFromSnapshotMetadata(t *testing.T) {
	metadata := &datapb.SnapshotMetadata{
		FormatVersion: 2,
		ManifestList: []string{
			"segment-20.avro",
			"segment-10.avro",
		},
		Storagev2ManifestList: []*datapb.StorageV2SegmentManifest{
			{SegmentId: 20, Manifest: `{"base_path":"source/20","ver":1}`},
			{SegmentId: 10, Manifest: `{"base_path":"source/10","ver":2}`},
		},
	}
	metadataBytes, err := protojson.MarshalOptions{UseProtoNames: true}.Marshal(metadata)
	require.NoError(t, err)

	segments := map[string]*datapb.SegmentDescription{
		"segment-10.avro": {SegmentId: 10, NumOfRows: 100},
		"segment-20.avro": {SegmentId: 20, NumOfRows: 200},
	}
	fileInfos, err := buildMilvusTableFileInfosFromSnapshotMetadata(metadataBytes, func(manifestPath string, formatVersion int32) (*datapb.SegmentDescription, error) {
		require.Equal(t, int32(2), formatVersion)
		return segments[manifestPath], nil
	}, nil)

	require.NoError(t, err)
	require.Equal(t, []FileInfo{
		{FilePath: `{"base_path":"source/10","ver":2}`, NumRows: 100, SourceSegmentID: 10},
		{FilePath: `{"base_path":"source/20","ver":1}`, NumRows: 200, SourceSegmentID: 20},
	}, fileInfos)
}

func TestBuildMilvusTableFileInfosFromSnapshotMetadata_ResolvesManifestBasePath(t *testing.T) {
	metadata := &datapb.SnapshotMetadata{
		FormatVersion: 2,
		ManifestList:  []string{"segment-manifest.avro"},
		Storagev2ManifestList: []*datapb.StorageV2SegmentManifest{
			{SegmentId: 10, Manifest: `{"base_path":"files/insert_log/10","ver":2}`},
		},
	}
	metadataBytes, err := protojson.MarshalOptions{UseProtoNames: true}.Marshal(metadata)
	require.NoError(t, err)

	resolvedManifest := MarshalManifestPath("s3://source-bucket/files/insert_log/10", 2)
	fileInfos, err := buildMilvusTableFileInfosFromSnapshotMetadata(
		metadataBytes,
		func(manifestPath string, formatVersion int32) (*datapb.SegmentDescription, error) {
			require.Equal(t, "segment-manifest.avro", manifestPath)
			require.Equal(t, int32(2), formatVersion)
			return &datapb.SegmentDescription{
				SegmentId: 10,
				NumOfRows: 100,
			}, nil
		},
		func(manifestPath string) (string, error) {
			return resolveMilvusTableSourceManifestPath(manifestPath, func(sourcePath string) (string, error) {
				return "s3://source-bucket/" + sourcePath, nil
			})
		},
	)

	require.NoError(t, err)
	require.Equal(t, []FileInfo{
		{FilePath: resolvedManifest, NumRows: 100, SourceSegmentID: 10},
	}, fileInfos)
}

// Resolving a source base only changes how the manifest object is addressed,
// so the size recorded for it still holds.
func TestResolveMilvusTableSourceManifestPathKeepsSize(t *testing.T) {
	got, err := resolveMilvusTableSourceManifestPath(`{"ver":2,"base_path":"files/insert_log/10","size":2048}`,
		func(sourcePath string) (string, error) { return "s3://source-bucket/" + sourcePath, nil })
	require.NoError(t, err)
	assert.Equal(t, `{"ver":2,"base_path":"s3://source-bucket/files/insert_log/10","size":2048}`, got)
}

func TestResolveMilvusTableSegmentDeltalogPaths(t *testing.T) {
	segment := &datapb.SegmentDescription{
		Deltalogs: []*datapb.FieldBinlog{{
			Binlogs: []*datapb.Binlog{{
				LogPath: "files/delta_log/10/1",
			}},
		}},
	}

	err := resolveMilvusTableSegmentDeltalogPaths(segment, func(sourcePath string) (string, error) {
		return "s3://source-bucket/" + sourcePath, nil
	})

	require.NoError(t, err)
	require.Equal(t, "s3://source-bucket/files/delta_log/10/1", segment.GetDeltalogs()[0].GetBinlogs()[0].GetLogPath())
}

func TestBuildMilvusTableFileInfosFromSnapshotMetadata_NoStorageV2(t *testing.T) {
	metadataBytes, err := protojson.MarshalOptions{UseProtoNames: true}.Marshal(&datapb.SnapshotMetadata{})
	require.NoError(t, err)

	_, err = buildMilvusTableFileInfosFromSnapshotMetadata(metadataBytes, nil, nil)

	require.Error(t, err)
	assert.True(t, IsMilvusTableStorageV2ManifestListMissing(err))
	assert.Contains(t, err.Error(), "storagev2_manifest_list")
	assert.Contains(t, err.Error(), "common.storage.useLoonFFI=true")
}

func TestBuildMilvusTableFileInfosFromSnapshotMetadata_SegmentFailures(t *testing.T) {
	for _, tc := range []struct {
		name   string
		reason string
	}{
		{"no_reader", "requires source segment manifests"},
		{"read_error", "read source segment manifest"},
		{"empty_segment", "empty segment"},
		{"empty_manifest", "empty storagev2 manifest"},
		{"resolve_error", "resolve source segment manifest"},
		{"missing_segment", "no source segment manifest"},
		{"zero_rows", "non-positive row count"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			metadata := &datapb.SnapshotMetadata{
				ManifestList: []string{"segment.avro"},
				Storagev2ManifestList: []*datapb.StorageV2SegmentManifest{
					{SegmentId: 10, Manifest: MarshalManifestPath("source/10", 1)},
				},
			}
			read := func(string, int32) (*datapb.SegmentDescription, error) {
				switch tc.name {
				case "read_error":
					return nil, context.DeadlineExceeded
				case "empty_segment":
					return nil, nil
				case "missing_segment":
					return &datapb.SegmentDescription{SegmentId: 20, NumOfRows: 1}, nil
				case "zero_rows":
					return &datapb.SegmentDescription{SegmentId: 10}, nil
				default:
					return &datapb.SegmentDescription{SegmentId: 10, NumOfRows: 1}, nil
				}
			}
			if tc.name == "no_reader" {
				read = nil
			}
			if tc.name == "empty_manifest" {
				metadata.Storagev2ManifestList[0].Manifest = ""
			}
			resolve := func(manifest string) (string, error) {
				if tc.name == "resolve_error" {
					return "", context.DeadlineExceeded
				}
				return manifest, nil
			}
			data, err := protojson.Marshal(metadata)
			require.NoError(t, err)
			_, err = buildMilvusTableFileInfosFromSnapshotMetadata(data, read, resolve)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.reason)
			assert.NotErrorIs(t, err, merr.ErrDataIntegrity)
			assert.NotErrorIs(t, err, merr.ErrOperationNotSupported)
		})
	}
}

func TestMilvusTableSnapshotMetadataInvalid(t *testing.T) {
	for _, tc := range []struct {
		name    string
		data    string
		wantErr error
	}{
		{"truncated_json", `{"corrupt manifest`, merr.ErrDataIntegrity},
		{"empty_object", "", merr.ErrDataIntegrity},
		{"invalid_field_type", `{"format_version":"invalid"}`, merr.ErrDataIntegrity},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Exercise both consumers with real parsing. Only object I/O is patched.
			read := mockey.Mock(readExternalSourceFile).Return([]byte(tc.data), nil).Build()
			defer read.UnPatch()
			_, err := ReadMilvusTableSnapshotMetadata("s3://bucket/metadata.json",
				`{"format":"milvus-table"}`, nil, ExternalSpecContext{})
			require.Error(t, err)
			assert.ErrorIs(t, merr.Wrap(err, "outer context"), tc.wantErr)
			assert.Equal(t, merr.Code(tc.wantErr), merr.Code(err))
			assert.Contains(t, err.Error(), "parse milvus snapshot metadata")

			_, err = buildMilvusTableFileInfosFromSnapshotMetadata([]byte(tc.data), nil, nil)
			require.Error(t, err)
			assert.ErrorIs(t, err, tc.wantErr)
			assert.Equal(t, merr.Code(tc.wantErr), merr.Code(err))
		})
	}
}

func TestReadMilvusTableSnapshotMetadata_ReadFailureIsNotInvalidMetadata(t *testing.T) {
	for _, readErr := range []error{context.DeadlineExceeded, ErrLoonTransient} {
		t.Run(readErr.Error(), func(t *testing.T) {
			read := mockey.Mock(readExternalSourceFile).Return(nil, readErr).Build()
			defer read.UnPatch()
			_, err := ReadMilvusTableSnapshotMetadata("s3://bucket/metadata.json",
				`{"format":"milvus-table"}`, nil, ExternalSpecContext{})
			require.Error(t, err)
			assert.ErrorIs(t, err, readErr)
			assert.NotErrorIs(t, err, merr.ErrDataIntegrity)
			assert.NotErrorIs(t, err, merr.ErrOperationNotSupported)
		})
	}
}

func TestReadMilvusTableSnapshotMetadata_ValidMetadata(t *testing.T) {
	for _, version := range []int32{2, 99999} {
		t.Run(fmt.Sprintf("version_%d", version), func(t *testing.T) {
			data := []byte(fmt.Sprintf(`{"format_version":%d}`, version))
			read := mockey.Mock(readExternalSourceFile).Return(data, nil).Build()
			defer read.UnPatch()
			metadata, err := ReadMilvusTableSnapshotMetadata("s3://bucket/metadata.json",
				`{"format":"milvus-table"}`, nil, ExternalSpecContext{})
			require.NoError(t, err)
			assert.Equal(t, version, metadata.GetFormatVersion())
		})
	}
}

func TestReadMilvusTableSnapshotMetadata_InvalidSource(t *testing.T) {
	for _, tc := range []struct {
		source string
		spec   string
	}{
		{"s3://bucket/directory", `{"format":"milvus-table"}`},
		{"s3://bucket/metadata.json", `{`},
	} {
		t.Run(tc.source, func(t *testing.T) {
			_, err := ReadMilvusTableSnapshotMetadata(tc.source, tc.spec, nil, ExternalSpecContext{})
			require.Error(t, err)
			assert.NotErrorIs(t, err, merr.ErrDataIntegrity)
			assert.NotErrorIs(t, err, merr.ErrOperationNotSupported)
		})
	}
}

func TestBuildMilvusTableFileInfosFromSnapshotMetadata_SourceSegmentDeltalogsSkipped(t *testing.T) {
	metadata := &datapb.SnapshotMetadata{
		FormatVersion: 2,
		ManifestList:  []string{"segment-manifest.avro"},
		Storagev2ManifestList: []*datapb.StorageV2SegmentManifest{
			{SegmentId: 10, Manifest: `{"base_path":"source/10","ver":2}`},
		},
	}
	metadataBytes, err := protojson.MarshalOptions{UseProtoNames: true}.Marshal(metadata)
	require.NoError(t, err)

	expected := []*datapb.FieldBinlog{{
		Binlogs: []*datapb.Binlog{{LogPath: "files/source/10/_delta/1", EntriesNum: 8}},
	}}
	fileInfos, err := buildMilvusTableFileInfosFromSnapshotMetadata(metadataBytes, func(manifestPath string, formatVersion int32) (*datapb.SegmentDescription, error) {
		require.Equal(t, "segment-manifest.avro", manifestPath)
		require.Equal(t, int32(2), formatVersion)
		return &datapb.SegmentDescription{
			SegmentId:    10,
			SegmentLevel: datapb.SegmentLevel_L1,
			NumOfRows:    100,
			Deltalogs:    expected,
		}, nil
	}, nil)

	require.NoError(t, err)
	require.Len(t, fileInfos, 1)
	require.Equal(t, int64(10), fileInfos[0].SourceSegmentID)
	require.Empty(t, fileInfos[0].Deltalogs)
}

func TestBuildMilvusTableFileInfosFromSnapshotMetadata_L0Deltalogs(t *testing.T) {
	metadata := &datapb.SnapshotMetadata{
		FormatVersion: 2,
		ManifestList:  []string{"source-manifest.avro", "l0-manifest.avro"},
		Storagev2ManifestList: []*datapb.StorageV2SegmentManifest{
			{SegmentId: 10, Manifest: `{"base_path":"source/10","ver":2}`},
		},
	}
	metadataBytes, err := protojson.MarshalOptions{UseProtoNames: true}.Marshal(metadata)
	require.NoError(t, err)

	l0Deltalogs := []*datapb.FieldBinlog{{
		FieldID: 100,
		Binlogs: []*datapb.Binlog{{
			LogPath:    "files/delta_log/1",
			EntriesNum: 8,
		}},
	}}
	fileInfos, err := buildMilvusTableFileInfosFromSnapshotMetadata(metadataBytes, func(manifestPath string, formatVersion int32) (*datapb.SegmentDescription, error) {
		require.Equal(t, int32(2), formatVersion)
		switch manifestPath {
		case "source-manifest.avro":
			return &datapb.SegmentDescription{
				SegmentId:    10,
				SegmentLevel: datapb.SegmentLevel_L1,
				NumOfRows:    100,
			}, nil
		case "l0-manifest.avro":
			return &datapb.SegmentDescription{
				SegmentId:    20,
				SegmentLevel: datapb.SegmentLevel_L0,
				Deltalogs:    l0Deltalogs,
			}, nil
		default:
			return nil, fmt.Errorf("unexpected manifest path %s", manifestPath)
		}
	}, nil)

	require.NoError(t, err)
	require.Len(t, fileInfos, 1)
	require.Equal(t, int64(10), fileInfos[0].SourceSegmentID)
	require.Equal(t, l0Deltalogs, fileInfos[0].Deltalogs)
}

func TestBuildMilvusTableFileInfosFromSnapshotMetadata_DeltalogsBySegmentLevel(t *testing.T) {
	for _, tc := range []struct {
		name          string
		manifestList  []string
		wantDeltalogs bool
	}{
		{name: "source_segment", manifestList: []string{"source-manifest.avro"}, wantDeltalogs: false},
		{name: "l0_overlay", manifestList: []string{"source-manifest.avro", "l0-manifest.avro"}, wantDeltalogs: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			metadata := &datapb.SnapshotMetadata{
				FormatVersion: 2,
				ManifestList:  tc.manifestList,
				Storagev2ManifestList: []*datapb.StorageV2SegmentManifest{
					{SegmentId: 10, Manifest: `{"base_path":"source/10","ver":2}`},
				},
			}
			metadataBytes, err := protojson.MarshalOptions{UseProtoNames: true}.Marshal(metadata)
			require.NoError(t, err)

			fileInfos, err := buildMilvusTableFileInfosFromSnapshotMetadata(
				metadataBytes,
				func(manifestPath string, formatVersion int32) (*datapb.SegmentDescription, error) {
					require.Equal(t, int32(2), formatVersion)
					switch manifestPath {
					case "source-manifest.avro":
						return &datapb.SegmentDescription{
							SegmentId:    10,
							SegmentLevel: datapb.SegmentLevel_L1,
							NumOfRows:    100,
						}, nil
					case "l0-manifest.avro":
						return &datapb.SegmentDescription{
							SegmentId:    20,
							SegmentLevel: datapb.SegmentLevel_L0,
							Deltalogs: []*datapb.FieldBinlog{{
								FieldID: 100,
								Binlogs: []*datapb.Binlog{{
									LogPath:    "files/delta_log/1",
									EntriesNum: 1,
								}},
							}},
						}, nil
					default:
						return nil, fmt.Errorf("unexpected manifest path %s", manifestPath)
					}
				},
				nil,
			)

			require.NoError(t, err)
			require.Len(t, fileInfos, 1)
			if tc.wantDeltalogs {
				require.Len(t, fileInfos[0].Deltalogs, 1)
				require.Len(t, fileInfos[0].Deltalogs[0].GetBinlogs(), 1)
				assert.Equal(t, "files/delta_log/1", fileInfos[0].Deltalogs[0].GetBinlogs()[0].GetLogPath())
			} else {
				assert.Empty(t, fileInfos[0].Deltalogs)
			}
		})
	}
}

func TestReadMilvusSnapshotSegmentManifest_Deltalogs(t *testing.T) {
	data, err := snapshotio.MarshalSegmentManifest(&datapb.SegmentDescription{
		SegmentId:      100,
		PartitionId:    10,
		SegmentLevel:   datapb.SegmentLevel_L1,
		ChannelName:    "by-dev-rootcoord-dml_0_100v0",
		NumOfRows:      128,
		StorageVersion: 3,
		IsSorted:       true,
		Deltalogs: []*datapb.FieldBinlog{{
			FieldID: 100,
			Binlogs: []*datapb.Binlog{{
				EntriesNum:    8,
				TimestampFrom: 1,
				TimestampTo:   2,
				LogPath:       "delta/100/1",
				LogSize:       64,
				LogID:         1,
				MemorySize:    64,
			}},
		}},
	})
	require.NoError(t, err)

	segment, err := readMilvusSnapshotSegmentManifest("manifest.avro", snapshotio.SnapshotFormatVersion, func(path string) ([]byte, error) {
		require.Equal(t, "manifest.avro", path)
		return data, nil
	})
	require.NoError(t, err)
	require.Equal(t, int64(100), segment.GetSegmentId())
	require.Len(t, segment.GetDeltalogs(), 1)
	require.Len(t, segment.GetDeltalogs()[0].GetBinlogs(), 1)
	require.Equal(t, "delta/100/1", segment.GetDeltalogs()[0].GetBinlogs()[0].GetLogPath())
}

func TestReadMilvusSnapshotSegmentManifest_ParseErrorIncludesPath(t *testing.T) {
	_, err := readMilvusSnapshotSegmentManifest("bad-manifest.avro", snapshotio.SnapshotFormatVersion, func(path string) ([]byte, error) {
		require.Equal(t, "bad-manifest.avro", path)
		return []byte("not a segment manifest"), nil
	})

	require.Error(t, err)
	assert.Contains(t, err.Error(), "parse source segment manifest bad-manifest.avro")
}

// ==================== GetFileInfo Additional Tests ====================

func TestGetFileInfo_PropertiesError(t *testing.T) {
	_, err := GetFileInfo("parquet", "/some/file.parquet", nil, ExternalSpecContext{})
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "properties")
}

func TestMakePropertiesFromStorageConfig_NilConfig(t *testing.T) {
	_, err := MakePropertiesFromStorageConfig(nil, nil)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "storageConfig is required")
}

func TestMakePropertiesFromStorageConfig_LocalType(t *testing.T) {
	tmpDir := t.TempDir()
	config := &indexpb.StorageConfig{
		StorageType: "local",
		BucketName:  tmpDir,
		RootPath:    tmpDir,
	}
	props, err := MakePropertiesFromStorageConfig(config, nil)
	assert.NoError(t, err)
	assert.NotNil(t, props)
	defer FreeProperties(props)
}

func TestMakePropertiesFromStorageConfig_AllFields(t *testing.T) {
	defer mockey.Mock(initcore.S3CRTQueueSizes).Return(uint32(250)).Build().UnPatch()

	config := &indexpb.StorageConfig{
		Address:           "localhost:9000",
		BucketName:        "test-bucket",
		AccessKeyID:       "access-key",
		SecretAccessKey:   "secret-key",
		RootPath:          "/data",
		StorageType:       "minio",
		CloudProvider:     "aws",
		IAMEndpoint:       "http://iam.example.com",
		Region:            "us-east-1",
		SslCACert:         "cert-content",
		GcpCredentialJSON: `{"type":"service_account"}`,
		UseSSL:            true,
		UseIAM:            true,
		UseVirtualHost:    true,
		RequestTimeoutMs:  5000,
		MaxConnections:    237,
		SslTlsMinVersion:  "1.3",
		UseCrc32CChecksum: true,
	}
	props, err := MakePropertiesFromStorageConfig(config, nil)
	assert.NoError(t, err)
	assert.NotNil(t, props)
	defer FreeProperties(props)
	for key, want := range map[string]string{
		PropertyFSAddress: "localhost:9000", PropertyFSBucketName: "test-bucket",
		PropertyFSAccessKeyID: "access-key", PropertyFSAccessKeyValue: "secret-key",
		PropertyFSRootPath: "/data", PropertyFSStorageType: "minio",
		PropertyFSCloudProvider: "aws", PropertyFSIAMEndpoint: "http://iam.example.com",
		PropertyFSRegion: "us-east-1", PropertyFSSSLCACert: "cert-content",
		PropertyFSGCPCredentialJSON: `{"type":"service_account"}`,
		PropertyFSUseSSL:            "true", PropertyFSUseIAM: "true", PropertyFSUseVirtualHost: "true",
		PropertyFSRequestTimeoutMS: "5000", PropertyFSMaxConnections: "237",
		"fs.s3.crt_queue_sizes": "250",
		PropertyFSTLSMinVersion: "1.3", PropertyFSUseCRC32CChecksum: "true",
		PropertyFSS3UseCRT:            "",
		PropertyFSUseCustomPartUpload: "true", PropertyFSLogLevel: "warn",
		PropertyFSAzureForceFlatNamespace: "false",
	} {
		assert.Equal(t, want, loonPropertyString(props, key), key)
	}

	require.NoError(t, injectExternalSpecProperties(props, 42, "s3://bucket/data/", ""))
	assert.Equal(t, "250", loonPropertyString(props, "extfs.42.s3.crt_queue_sizes"))
}

func TestMakePropertiesFromStorageConfig_AzureForceFlatNamespace(t *testing.T) {
	params := paramtable.Get()
	params.Save(params.MinioCfg.AzureForceFlatNamespace.Key, "true")
	defer params.Reset(params.MinioCfg.AzureForceFlatNamespace.Key)

	props, err := MakePropertiesFromStorageConfig(&indexpb.StorageConfig{
		Address:       "core.windows.net",
		AccessKeyID:   "account",
		BucketName:    "container",
		RootPath:      "files",
		StorageType:   "remote",
		CloudProvider: "azure",
	}, nil)
	require.NoError(t, err)
	defer FreeProperties(props)
	assert.Equal(t, "true", loonPropertyString(props, PropertyFSAzureForceFlatNamespace))
}

// An unset MaxConnections must leave the key absent, not emit "0".
// milvus-storage only falls back to its registered default (100) when the key
// is missing; an explicit "0" survives into s3_client_builder, which takes
// max(max(io_capacity, 25), max_connections), lowering the connection cap.
// It also feeds ArrowFileSystemConfig's cache key, so a "0" producer and a
// "100" producer would resolve to two different cached filesystems.
func TestMakePropertiesFromStorageConfig_MaxConnectionsUnsetOmitsKey(t *testing.T) {
	defer mockey.Mock(initcore.S3CRTQueueSizes).Return(uint32(0)).Build().UnPatch()

	config := &indexpb.StorageConfig{
		Address:          "localhost:9000",
		BucketName:       "test-bucket",
		StorageType:      "minio",
		RequestTimeoutMs: 5000,
		// MaxConnections deliberately left at its zero value.
	}
	props, err := MakePropertiesFromStorageConfig(config, nil)
	assert.NoError(t, err)
	assert.NotNil(t, props)
	defer FreeProperties(props)

	assert.Empty(t, loonPropertyString(props, PropertyFSMaxConnections),
		"unset MaxConnections must not be emitted as \"0\"")
	assert.Empty(t, loonPropertyString(props, "fs.s3.crt_queue_sizes"))
	// The neighboring integer field is still emitted, so this is a targeted
	// guard rather than the whole block going missing.
	assert.Equal(t, "5000", loonPropertyString(props, PropertyFSRequestTimeoutMS))
}

func TestMakePropertiesFromStorageConfig_AzureRequestCredentials(t *testing.T) {
	t.Setenv("AZURE_STORAGE_CONNECTION_STRING", "AccountName=ambient;AccountKey=ambient-key")
	config := &indexpb.StorageConfig{
		StorageType:     "remote",
		CloudProvider:   "azure",
		AccessKeyID:     "request-account",
		SecretAccessKey: "request-key",
	}

	props, err := MakePropertiesFromStorageConfig(config, nil)
	require.NoError(t, err)
	defer FreeProperties(props)
	assert.Equal(t, "request-account", loonPropertyString(props, PropertyFSAccessKeyID))
	assert.Equal(t, "request-key", loonPropertyString(props, PropertyFSAccessKeyValue))
}

// ==================== FetchFragmentsFromExternalSourceWithRange Tests ====================

func TestNoRawDataExploreManifestPositions(t *testing.T) {
	paramtable.Init()
	root := t.TempDir()
	sourceDir := filepath.Join(root, "source")
	require.NoError(t, os.Mkdir(sourceDir, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(sourceDir, "fixture.parquet"), nil, 0o600))
	config := &indexpb.StorageConfig{StorageType: "local", BucketName: root, RootPath: root}

	const physicalPrefix = "s3://endpoint:9000/bucket/"
	files := []FileInfo{
		{FilePath: physicalPrefix + "a-.parquet", NumRows: 3},
		{FilePath: physicalPrefix + "a?b.parquet", NumRows: 3},
		{FilePath: physicalPrefix + "a#b?.parquet", NumRows: 3},
		{FilePath: physicalPrefix + "a%20b.parquet", NumRows: 3},
		{FilePath: physicalPrefix + "space 雪//./../part.parquet", NumRows: 3},
		{FilePath: physicalPrefix + "_SUCCESS"},
	}
	read := mockey.Mock(ReadFileInfosFromManifestPath).To(func(_ string, _ *indexpb.StorageConfig, _ ...bool) ([]FileInfo, error) {
		// Simulate independent reads of the same raw Loon listing.
		return slices.Clone(files), nil
	}).Build()
	defer read.UnPatch()

	for _, tc := range []struct {
		name      string
		enabled   bool
		wantPaths []string
		wantKeys  []string
	}{
		{
			name:    "enabled",
			enabled: true,
			wantPaths: []string{
				"a%23b%3F.parquet", "a%2520b.parquet", "a%3Fb.parquet", "a-.parquet", "space%20%E9%9B%AA//./../part.parquet",
			},
			wantKeys: []string{"a#b?.parquet", "a%20b.parquet", "a?b.parquet", "a-.parquet", "space 雪//./../part.parquet"},
		},
		{
			name: "ordinary",
			wantPaths: []string{
				"a#b?.parquet", "a%20b.parquet", "a-.parquet", "a?b.parquet", "space 雪//./../part.parquet",
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			extfs := ExternalSpecContext{NoRawDataMode: tc.enabled}
			opts := ExternalFetchOptions{RowLimit: 2, NoRawDataMode: tc.enabled}
			explored, manifestPath, err := ExploreFilesReturnManifestPath([]string{"col1"}, "parquet", filepath.Join(root, tc.name), sourceDir, config, extfs)
			require.NoError(t, err)
			require.Len(t, explored, len(tc.wantPaths))
			var retained []Fragment
			for i, expected := range tc.wantPaths {
				assert.Equal(t, physicalPrefix+expected, explored[i].FilePath)
				fragments, err := FetchFragmentsFromExternalSourceWithRange(
					t.Context(), "parquet", nil, "", config, int64(i), int64(i+1), manifestPath, opts,
				)
				require.NoError(t, err)
				require.Len(t, fragments, 2)
				assert.Equal(t, explored[i].FilePath, fragments[0].FilePath)
				assert.Equal(t, explored[i].FilePath, fragments[1].FilePath)
				assert.Equal(t, []int64{0, 2, 2, 3}, []int64{
					fragments[0].StartRow, fragments[0].EndRow, fragments[1].StartRow, fragments[1].EndRow,
				})
				if tc.enabled {
					retained = append(retained, fragments...)
					uri, err := url.Parse(fragments[0].FilePath)
					require.NoError(t, err)
					assert.Equal(t, "/bucket/"+tc.wantKeys[i], uri.Path)
					assert.Empty(t, uri.Fragment)
					assert.Empty(t, uri.RawQuery)
				}
			}
			if tc.enabled {
				segmentManifest, err := CreateManifestForSegment(filepath.Join(root, "segment"), []string{"col1"}, "parquet", retained, config)
				require.NoError(t, err)
				readBack, err := ReadFragmentsFromManifest(segmentManifest, config, []string{"col1"})
				require.NoError(t, err)
				require.Len(t, readBack, len(retained))
				for i, fragment := range retained {
					assert.Equal(t, fragment.FilePath, readBack[i].FilePath)
					assert.Equal(t, fragment.StartRow, readBack[i].StartRow)
					assert.Equal(t, fragment.EndRow, readBack[i].EndRow)
				}
			}
		})
	}
}

func TestNoRawDataExploreEndpointIdentity(t *testing.T) {
	const escapedKey = "path//./../a%23%3F%2520.parquet"
	const endpointSpec = `{"format":"parquet","extfs":{"endpoint_url":"http://endpoint:9000"}}`
	const volumeSpec = `{"format":"parquet","cloud_extra":{"volume_uri":"volume://namespace/source"}}`
	for _, tc := range []struct {
		name, source, spec, address, expectedHost string
	}{
		{"bucket_qualified", "s3://bucket/" + escapedKey, endpointSpec, "http://endpoint:9000", "endpoint:9000"},
		{"endpoint_qualified", "s3://endpoint:9000/bucket/" + escapedKey, "", "http://endpoint:9000", "endpoint:9000"},
		{"resolved_volume", "s3://endpoint:9000/bucket/" + escapedKey, volumeSpec, "http://endpoint:9000", "endpoint:9000"},
		{"different_endpoint", "s3://other:9000/bucket/" + escapedKey, "", "http://other:9000", "other:9000"},
		{"endpoint_equals_bucket", "s3://bucket/" + escapedKey, `{"format":"parquet","extfs":{"endpoint_url":"http://bucket"}}`, "http://bucket", "bucket"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			extfs := ExternalSpecContext{CollectionID: 42, Source: tc.source, Spec: tc.spec}
			prefix := ExtfsPrefixForCollection(extfs.CollectionID)
			props, err := MakePropertiesFromStorageConfig(&indexpb.StorageConfig{StorageType: "local"}, map[string]string{
				prefix + "address": tc.address, prefix + "bucket_name": "bucket",
			})
			require.NoError(t, err)
			defer FreeProperties(props)
			physical, err := normalizeExternalSourcePath(tc.source, props, extfs)
			require.NoError(t, err)
			uri, err := url.Parse(physical)
			require.NoError(t, err)
			// Loon listing returns the decoded object key under the resolved authority.
			files, skipped, err := normalizeExploreFileInfos([]FileInfo{{FilePath: uri.Scheme + "://" + uri.Host + uri.Path}}, "parquet", true)
			require.NoError(t, err)
			require.Zero(t, skipped)
			require.Len(t, files, 1)
			assert.Equal(t, "s3://"+tc.expectedHost+"/bucket/"+escapedKey, files[0].FilePath)
			resolved, err := normalizeExternalResolvedPath(files[0].FilePath, props, extfs)
			require.NoError(t, err)
			assert.Equal(t, files[0].FilePath, resolved)
		})
	}
}

func TestNoRawDataExploreRejectsMalformedListing(t *testing.T) {
	for _, path := range []string{
		"relative/object.parquet",
		"s3:///bucket/object.parquet",
		"s3://endpoint//object.parquet",
		"s3://endpoint/object.parquet",
		"s3://user:secret@endpoint/bucket/object.parquet",
		"s3://endpoint?signature=example/bucket/object.parquet",
		"volume://endpoint/bucket/object.parquet",
	} {
		files, _, err := normalizeExploreFileInfos([]FileInfo{{FilePath: path}}, "parquet", true)
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
		require.Empty(t, files)
		assert.NotContains(t, err.Error(), path)
	}
}

func TestFetchFragmentsFromExternalSourceWithRange_HappyPath(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	config := &indexpb.StorageConfig{StorageType: "local", BucketName: tmpDir, RootPath: tmpDir}

	// Mock ReadFileInfosFromManifestPath to return 3 files
	mockRead := mockey.Mock(ReadFileInfosFromManifestPath).Return([]FileInfo{
		{FilePath: "f1.parquet", NumRows: 1000},
		{FilePath: "f2.parquet", NumRows: 2000},
		{FilePath: "f3.parquet", NumRows: 3000},
	}, nil).Build()
	defer mockRead.UnPatch()

	fragments, err := FetchFragmentsFromExternalSourceWithRange(
		ctx, "parquet", []string{"col1"}, "s3://endpoint/bucket/path", config,
		0, 3, "/manifest.json", ExternalFetchOptions{CollectionID: 1, RowLimit: 5000},
	)
	assert.NoError(t, err)
	assert.NotEmpty(t, fragments)
}

func TestFetchFragmentsFromExternalSourceWithRange_PreservesOpaqueProperties(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	config := &indexpb.StorageConfig{StorageType: "local", BucketName: tmpDir, RootPath: tmpDir}
	properties := map[string]string{
		"metadata":  `{"version":1,"read_path":"direct-file","bucket":7,"snapshot_id":3,"record_count":10}`,
		"file_size": "0",
	}
	mockRead := mockey.Mock(ReadFileInfosFromManifestPath).Return([]FileInfo{{
		FilePath: "logical-split", NumRows: 10, Properties: properties,
	}}, nil).Build()
	defer mockRead.UnPatch()

	fragments, err := FetchFragmentsFromExternalSourceWithRange(
		ctx, "paimon-table", []string{"pk"}, "s3://endpoint/bucket/table", config,
		0, 1, "/manifest.json", ExternalFetchOptions{CollectionID: 1, RowLimit: 4},
	)
	require.NoError(t, err)
	require.Len(t, fragments, 3)
	for _, fragment := range fragments {
		assert.Equal(t, properties, fragment.Properties)
	}
}

func TestFetchFragmentsFromExternalSourceWithRange_RejectsMalformedPaimonMetadata(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	config := &indexpb.StorageConfig{StorageType: "local", BucketName: tmpDir, RootPath: tmpDir}
	mockRead := mockey.Mock(ReadFileInfosFromManifestPath).Return([]FileInfo{{
		FilePath: "logical-split",
		NumRows:  10,
		Properties: map[string]string{
			"metadata": "not-json",
		},
	}}, nil).Build()
	defer mockRead.UnPatch()

	_, err := FetchFragmentsFromExternalSourceWithRange(
		ctx, "paimon-table", []string{"pk"}, "s3://endpoint/bucket/table", config,
		0, 1, "/manifest.json", ExternalFetchOptions{CollectionID: 1, RowLimit: 4},
	)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "invalid Paimon metadata descriptor")
}

func TestFetchFragmentsFromExternalSourceWithRange_PreservesAtomicPaimonDataSplit(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	config := &indexpb.StorageConfig{StorageType: "local", BucketName: tmpDir, RootPath: tmpDir}
	// Exactly what the explore pass attaches: the opaque descriptor and
	// nothing else. Atomicity must be derived from it, not from discrete
	// paimon.* properties nothing populates in production.
	properties := map[string]string{
		"metadata": `{"version":1,"read_path":"data-split","bucket":7,"snapshot_id":3,"record_count":10}`,
	}
	mockRead := mockey.Mock(ReadFileInfosFromManifestPath).Return([]FileInfo{{
		FilePath: "data-split", NumRows: 10, Properties: properties,
	}}, nil).Build()
	defer mockRead.UnPatch()

	fragments, err := FetchFragmentsFromExternalSourceWithRange(
		ctx, "paimon-table", []string{"pk"}, "s3://endpoint/bucket/table", config,
		0, 1, "/manifest.json", ExternalFetchOptions{CollectionID: 1, RowLimit: 4},
	)
	require.NoError(t, err)
	require.Len(t, fragments, 1)
	assert.Equal(t, int64(0), fragments[0].StartRow)
	assert.Equal(t, int64(10), fragments[0].EndRow)
	assert.Equal(t, properties, fragments[0].Properties)
}

func TestFetchFragmentsFromExternalSourceWithRange_EmptyManifest(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	config := &indexpb.StorageConfig{StorageType: "local", BucketName: tmpDir, RootPath: tmpDir}

	_, err := FetchFragmentsFromExternalSourceWithRange(
		ctx, "parquet", nil, "", config,
		0, 10, "", ExternalFetchOptions{},
	)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "manifest path is required")

	mockRead := mockey.Mock(ReadFileInfosFromManifestPath).Return([]FileInfo{}, nil).Build()
	defer mockRead.UnPatch()
	for _, format := range []string{"parquet", "iceberg-table", "lance-table", "paimon-table"} {
		t.Run(format, func(t *testing.T) {
			fragments, err := FetchFragmentsFromExternalSourceWithRange(ctx, format, nil, "", config,
				0, 0, "/empty-manifest.avro", ExternalFetchOptions{})
			if format == "paimon-table" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
			require.Empty(t, fragments)
		})
	}
	_, err = FetchFragmentsFromExternalSourceWithRange(ctx, "paimon-table", nil, "", config,
		0, 1, "/empty-manifest.avro", ExternalFetchOptions{})
	require.Error(t, err)
}

func TestFetchFragmentsFromExternalSourceWithRange_ReadManifestFailed(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	config := &indexpb.StorageConfig{StorageType: "local", BucketName: tmpDir, RootPath: tmpDir}

	mockRead := mockey.Mock(ReadFileInfosFromManifestPath).
		Return(nil, fmt.Errorf("manifest read error")).Build()
	defer mockRead.UnPatch()

	_, err := FetchFragmentsFromExternalSourceWithRange(
		ctx, "parquet", nil, "", config,
		0, 10, "/manifest.json", ExternalFetchOptions{},
	)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "manifest")
}

func TestFetchFragmentsFromExternalSourceWithRange_IndexOutOfRange(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	config := &indexpb.StorageConfig{StorageType: "local", BucketName: tmpDir, RootPath: tmpDir}

	mockRead := mockey.Mock(ReadFileInfosFromManifestPath).Return([]FileInfo{
		{FilePath: "f1.parquet", NumRows: 100},
	}, nil).Build()
	defer mockRead.UnPatch()

	_, err := FetchFragmentsFromExternalSourceWithRange(
		ctx, "parquet", nil, "", config,
		5, 10, "/manifest.json", ExternalFetchOptions{},
	)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "fileIndexBegin")
}

func TestFetchFragmentsFromExternalSourceWithRange_NeedsFileInfo(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	config := &indexpb.StorageConfig{StorageType: "local", BucketName: tmpDir, RootPath: tmpDir}

	// File with NumRows=0 needs GetFileInfo
	mockRead := mockey.Mock(ReadFileInfosFromManifestPath).Return([]FileInfo{
		{FilePath: "f1.parquet", NumRows: 0},
	}, nil).Build()
	defer mockRead.UnPatch()

	mockGetInfo := mockey.Mock(GetFileInfo).Return(&FileInfo{
		FilePath: "f1.parquet", NumRows: 500,
	}, nil).Build()
	defer mockGetInfo.UnPatch()

	fragments, err := FetchFragmentsFromExternalSourceWithRange(
		ctx, "parquet", nil, "", config,
		0, 1, "/manifest.json", ExternalFetchOptions{CollectionID: 1, RowLimit: 1000},
	)
	assert.NoError(t, err)
	assert.Len(t, fragments, 1)
	assert.Equal(t, int64(500), fragments[0].RowCount)
}

func TestFetchFragmentsFromExternalSourceWithRange_GetFileInfoFailed(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	config := &indexpb.StorageConfig{StorageType: "local", BucketName: tmpDir, RootPath: tmpDir}

	mockRead := mockey.Mock(ReadFileInfosFromManifestPath).Return([]FileInfo{
		{FilePath: "f1.parquet", NumRows: 0},
	}, nil).Build()
	defer mockRead.UnPatch()

	mockGetInfo := mockey.Mock(GetFileInfo).
		Return(nil, fmt.Errorf("get file info error")).Build()
	defer mockGetInfo.UnPatch()

	_, err := FetchFragmentsFromExternalSourceWithRange(
		ctx, "parquet", nil, "", config,
		0, 1, "/manifest.json", ExternalFetchOptions{CollectionID: 1},
	)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "get file info")
}

func TestFetchFragmentsFromExternalSourceWithRange_FileIndexEndClamped(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	config := &indexpb.StorageConfig{StorageType: "local", BucketName: tmpDir, RootPath: tmpDir}

	mockRead := mockey.Mock(ReadFileInfosFromManifestPath).Return([]FileInfo{
		{FilePath: "f1.parquet", NumRows: 100},
		{FilePath: "f2.parquet", NumRows: 200},
	}, nil).Build()
	defer mockRead.UnPatch()

	// fileIndexEnd (99) > len(fileInfos) (2), should be clamped
	fragments, err := FetchFragmentsFromExternalSourceWithRange(
		ctx, "parquet", nil, "", config,
		0, 99, "/manifest.json", ExternalFetchOptions{CollectionID: 1, RowLimit: 1000},
	)
	assert.NoError(t, err)
	assert.NotEmpty(t, fragments)
}

func TestFetchFragmentsFromExternalSourceWithRange_NoRawDataZeroRowParquet(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	config := &indexpb.StorageConfig{StorageType: "local", BucketName: tmpDir, RootPath: tmpDir}

	t.Run("mixed_zero_and_positive_rows_skips_empty_files", func(t *testing.T) {
		mockRead := mockey.Mock(ReadFileInfosFromManifestPath).Return([]FileInfo{
			{FilePath: "s3://endpoint/bucket/part-0.parquet", NumRows: 100},
			{FilePath: "s3://endpoint/bucket/empty.parquet", NumRows: 0},
			{FilePath: "s3://endpoint/bucket/part-1.parquet", NumRows: 200},
		}, nil).Build()
		defer mockRead.UnPatch()

		mockGetInfo := mockey.Mock(GetFileInfo).To(func(_ string, filePath string, _ *indexpb.StorageConfig, _ ExternalSpecContext) (*FileInfo, error) {
			return &FileInfo{FilePath: filePath, NumRows: 0}, nil
		}).Build()
		defer mockGetInfo.UnPatch()

		fragments, err := FetchFragmentsFromExternalSourceWithRange(
			ctx, "parquet", []string{"vec"}, "s3://endpoint/bucket", config,
			0, 3, "/manifest.json", ExternalFetchOptions{CollectionID: 1, RowLimit: 1000, NoRawDataMode: true},
		)
		require.NoError(t, err)
		require.Len(t, fragments, 2)
		assert.Equal(t, "s3://endpoint/bucket/part-0.parquet", fragments[0].FilePath)
		assert.Equal(t, int64(100), fragments[0].RowCount)
		assert.Equal(t, "s3://endpoint/bucket/part-1.parquet", fragments[1].FilePath)
		assert.Equal(t, int64(200), fragments[1].RowCount)
	})

	t.Run("all_zero_rows_skipped_for_collection_level_validation", func(t *testing.T) {
		mockRead := mockey.Mock(ReadFileInfosFromManifestPath).Return([]FileInfo{
			{FilePath: "s3://endpoint/bucket/empty-0.parquet", NumRows: 0},
			{FilePath: "s3://endpoint/bucket/empty-1.parquet", NumRows: 0},
		}, nil).Build()
		defer mockRead.UnPatch()

		mockGetInfo := mockey.Mock(GetFileInfo).To(func(_ string, filePath string, _ *indexpb.StorageConfig, _ ExternalSpecContext) (*FileInfo, error) {
			return &FileInfo{FilePath: filePath, NumRows: 0}, nil
		}).Build()
		defer mockGetInfo.UnPatch()

		fragments, err := FetchFragmentsFromExternalSourceWithRange(
			ctx, "parquet", []string{"vec"}, "s3://endpoint/bucket", config,
			0, 2, "/manifest.json", ExternalFetchOptions{CollectionID: 1, RowLimit: 1000, NoRawDataMode: true},
		)
		require.NoError(t, err)
		assert.Empty(t, fragments)
	})
}

func TestMakePropertiesFromStorageConfig_WithExtraKVs(t *testing.T) {
	tmpDir := t.TempDir()
	config := &indexpb.StorageConfig{
		StorageType: "local",
		BucketName:  tmpDir,
		RootPath:    tmpDir,
	}
	extra := map[string]string{
		"writer.policy": "split",
		"custom.key":    "custom.value",
	}
	props, err := MakePropertiesFromStorageConfig(config, extra)
	assert.NoError(t, err)
	assert.NotNil(t, props)
	defer FreeProperties(props)
}

// ==================== rowLimitOrDefault Tests ====================

func TestRowLimitOrDefault(t *testing.T) {
	t.Run("zero falls back to default", func(t *testing.T) {
		o := ExternalFetchOptions{RowLimit: 0}
		assert.Equal(t, int64(DefaultFragmentRowLimit), o.rowLimitOrDefault())
	})
	t.Run("negative falls back to default", func(t *testing.T) {
		o := ExternalFetchOptions{RowLimit: -1}
		assert.Equal(t, int64(DefaultFragmentRowLimit), o.rowLimitOrDefault())
	})
	t.Run("positive used as-is", func(t *testing.T) {
		o := ExternalFetchOptions{RowLimit: 1234}
		assert.Equal(t, int64(1234), o.rowLimitOrDefault())
	})
}

// ==================== fetchRowCountsConcurrently Tests ====================

func TestFetchRowCountsConcurrently_AllKnownSkipsFFI(t *testing.T) {
	// All fileInfos already have NumRows > 0 → no GetFileInfo call.
	mockCalled := int32(0)
	m := mockey.Mock(GetFileInfo).To(func(format, path string, cfg *indexpb.StorageConfig, extfs ExternalSpecContext) (*FileInfo, error) {
		atomic.AddInt32(&mockCalled, 1)
		return &FileInfo{FilePath: path, NumRows: 99}, nil
	}).Build()
	defer m.UnPatch()

	fileInfos := []FileInfo{
		{FilePath: "a", NumRows: 10},
		{FilePath: "b", NumRows: 20},
		{FilePath: "c", NumRows: 30},
	}
	got, err := fetchRowCountsConcurrently(context.Background(), "parquet", fileInfos, &indexpb.StorageConfig{}, ExternalSpecContext{})
	assert.NoError(t, err)
	assert.Equal(t, []int64{10, 20, 30}, got)
	assert.Equal(t, int32(0), atomic.LoadInt32(&mockCalled))
}

func TestFetchRowCountsConcurrently_MissingFilled(t *testing.T) {
	m := mockey.Mock(GetFileInfo).To(func(format, path string, cfg *indexpb.StorageConfig, extfs ExternalSpecContext) (*FileInfo, error) {
		return &FileInfo{FilePath: path, NumRows: 777}, nil
	}).Build()
	defer m.UnPatch()

	fileInfos := []FileInfo{
		{FilePath: "a", NumRows: 10},
		{FilePath: "b", NumRows: 0},
		{FilePath: "c", NumRows: -1},
	}
	got, err := fetchRowCountsConcurrently(context.Background(), "parquet", fileInfos, &indexpb.StorageConfig{}, ExternalSpecContext{})
	assert.NoError(t, err)
	assert.Equal(t, []int64{10, 777, 777}, got)
}

func TestFetchRowCountsConcurrently_WorkerErrorPropagated(t *testing.T) {
	m := mockey.Mock(GetFileInfo).Return(nil, fmt.Errorf("fake ffi failure")).Build()
	defer m.UnPatch()

	_, err := fetchRowCountsConcurrently(context.Background(), "parquet",
		[]FileInfo{{FilePath: "x", NumRows: 0}}, &indexpb.StorageConfig{}, ExternalSpecContext{})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to get file info")
}

func TestFetchRowCountsConcurrently_CtxPreCancelled(t *testing.T) {
	// Mock returns nil synchronously; ctx is canceled before launching workers.
	m := mockey.Mock(GetFileInfo).Return(&FileInfo{NumRows: 10}, nil).Build()
	defer m.UnPatch()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := fetchRowCountsConcurrently(ctx, "parquet",
		[]FileInfo{{FilePath: "x", NumRows: 0}}, &indexpb.StorageConfig{}, ExternalSpecContext{})
	require.Error(t, err)
	assert.ErrorIs(t, err, context.Canceled)
}

// TestFetchRowCountsConcurrently_CtxCancelledDuringRun verifies the
// post-BlockOnAll ctx.Err() guard: workers ignore ctx and return success, but
// the ctx is canceled mid-run — the function must still return ctx.Err()
// rather than a half-filled rowCounts slice.
func TestFetchRowCountsConcurrently_CtxCancelledDuringRun(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	m := mockey.Mock(GetFileInfo).To(func(_ string, _ string, _ *indexpb.StorageConfig, _ ExternalSpecContext) (*FileInfo, error) {
		cancel()
		return &FileInfo{NumRows: 10}, nil
	}).Build()
	defer m.UnPatch()

	_, err := fetchRowCountsConcurrently(ctx, "parquet",
		[]FileInfo{{FilePath: "x", NumRows: 0}}, &indexpb.StorageConfig{}, ExternalSpecContext{})
	require.Error(t, err)
	assert.ErrorIs(t, err, context.Canceled)
}

// Import validates columns from the source manifest before committing a target.
func TestMilvusTableImportPreservesFieldIDMapping(t *testing.T) {
	dir := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
	source, err := CommitManifestUpdates(MarshalManifestPath(filepath.Join(dir, "source"), ManifestEarliest), cfg,
		&ManifestUpdates{ColumnGroups: []ColumnGroupEntry{{
			Columns: []string{"101", "102", "103"}, Format: "parquet",
			Files: []ColumnGroupFileEntry{{Path: filepath.Join(dir, "data.parquet"), EndIndex: 3}},
		}}})
	require.NoError(t, err)
	const mapping = `{"101":"103","103":"101"}`
	manifest, err := CreateMilvusTableManifestFromSegmentManifests(filepath.Join(dir, "target"), []string{"101", "103"},
		[]Fragment{{
			FilePath: source, RowCount: 3, EndRow: 3,
			Properties: map[string]string{MilvusTableFieldIDMappingProperty: mapping},
		}}, cfg, ExternalSpecContext{})
	require.NoError(t, err)
	groups, err := readManifestColumnGroupEntries(manifest, cfg, []string{"101", "103"})
	require.NoError(t, err)
	require.Len(t, groups, 1)
	require.Equal(t, []string{"101", "103"}, groups[0].Columns)
	require.Len(t, groups[0].Files, 1)
	require.JSONEq(t, mapping, groups[0].Files[0].Properties[MilvusTableFieldIDMappingProperty])
}

func TestMilvusTableImportProjectsFieldIDMapping(t *testing.T) {
	dir := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
	properties := map[string]string{MilvusTableFieldIDMappingProperty: `{"999":"998"}`, "opaque": "preserved"}
	source, err := CommitManifestUpdates(MarshalManifestPath(filepath.Join(dir, "source"), ManifestEarliest), cfg,
		&ManifestUpdates{ColumnGroups: []ColumnGroupEntry{
			{Columns: []string{"1", "101", "102"}, Format: "parquet", Files: []ColumnGroupFileEntry{
				{Path: filepath.Join(dir, "first.parquet"), EndIndex: 2, Properties: properties},
				{Path: filepath.Join(dir, "second.parquet"), StartIndex: 2, EndIndex: 3, Properties: properties},
			}},
			{Columns: []string{"103"}, Format: "parquet", Files: []ColumnGroupFileEntry{
				{Path: filepath.Join(dir, "third.parquet"), EndIndex: 3, Properties: properties},
			}},
			{Columns: []string{"104"}, Format: "parquet", Files: []ColumnGroupFileEntry{
				{Path: filepath.Join(dir, "omitted.parquet"), EndIndex: 3},
			}},
		}})
	require.NoError(t, err)
	manifest, err := CreateMilvusTableManifestFromSegmentManifests(filepath.Join(dir, "target"), []string{"1", "101", "103"},
		[]Fragment{{FilePath: source, RowCount: 3, EndRow: 3, Properties: map[string]string{
			MilvusTableFieldIDMappingProperty: `{"103":"101","1":"1","101":"103","105":"104"}`,
		}}}, cfg, ExternalSpecContext{})
	require.NoError(t, err)
	groups, err := readManifestColumnGroupEntries(manifest, cfg, []string{"1", "101", "103"})
	require.NoError(t, err)
	require.Len(t, groups, 2)
	require.Equal(t, []string{"1", "101"}, groups[0].Columns)
	require.Equal(t, []string{"103"}, groups[1].Columns)
	require.Len(t, groups[0].Files, 2)
	require.Len(t, groups[1].Files, 1)
	for i, want := range []string{`{"1":"1","103":"101"}`, `{"101":"103"}`} {
		for _, file := range groups[i].Files {
			require.Equal(t, want, file.Properties[MilvusTableFieldIDMappingProperty])
			require.Equal(t, "preserved", file.Properties["opaque"])
			require.Equal(t, source, file.Properties[milvusTableSourceManifestPathProperty])
			require.Equal(t, "3", file.Properties[milvusTableSourceRowCountProperty])
		}
	}
}

func TestMilvusTableImportRejectsInvalidFieldIDMapping(t *testing.T) {
	for _, tc := range []struct {
		name    string
		mapping string
		message string
	}{
		{name: "missing source", mapping: `{"1":"1"}`, message: "missing source column 101"},
		{name: "missing timestamp", mapping: `{"201":"101"}`, message: "missing source column 1"},
		{name: "empty object", mapping: `{}`, message: "missing source column"},
		{name: "duplicate source", mapping: `{"1":"1","201":"101","202":"101"}`, message: "duplicate source field ID 101"},
		{name: "duplicate target", mapping: `{"1":"1","201":"101","201":"102"}`, message: "Duplicate field ID mapping key"},
		{name: "target leading zero", mapping: `{"1":"1","0201":"101"}`, message: "canonical nonnegative int64"},
		{name: "source leading zero", mapping: `{"1":"1","201":"0101"}`, message: "canonical nonnegative int64"},
		{name: "negative target", mapping: `{"1":"1","-1":"101"}`, message: "canonical nonnegative int64"},
		{name: "negative source", mapping: `{"1":"1","201":"-101"}`, message: "canonical nonnegative int64"},
		{name: "plus sign", mapping: `{"1":"1","+201":"101"}`, message: "canonical nonnegative int64"},
		{name: "empty target", mapping: `{"1":"1","":"101"}`, message: "canonical nonnegative int64"},
		{name: "overflow", mapping: `{"1":"1","9223372036854775808":"101"}`, message: "canonical nonnegative int64"},
		{name: "numeric source", mapping: `{"1":"1","201":101}`, message: "must be a string"},
		{name: "null source", mapping: `{"1":"1","201":null}`, message: "must be a string"},
		{name: "nested source", mapping: `{"1":"1","201":{"nested":"101"}}`, message: "must be a string"},
		{name: "array", mapping: `[]`, message: "must be an object"},
		{name: "null", mapping: `null`, message: "must be an object"},
		{name: "malformed", mapping: `{`, message: "Invalid field ID mapping JSON"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
			source, err := CommitManifestUpdates(MarshalManifestPath(filepath.Join(dir, "source"), ManifestEarliest), cfg,
				&ManifestUpdates{ColumnGroups: []ColumnGroupEntry{{
					Columns: []string{"1", "101"}, Format: "parquet",
					Files: []ColumnGroupFileEntry{{Path: filepath.Join(dir, "data.parquet"), EndIndex: 3}},
				}}})
			require.NoError(t, err)
			result, err := CreateMilvusTableManifestFromSegmentManifests(filepath.Join(dir, "target"), []string{"1", "101"},
				[]Fragment{{FilePath: source, RowCount: 3, EndRow: 3, Properties: map[string]string{
					MilvusTableFieldIDMappingProperty: tc.mapping,
				}}}, cfg, ExternalSpecContext{})
			require.ErrorContains(t, err, tc.message)
			require.ErrorIs(t, err, ErrLoonPermanent)
			require.Empty(t, result)
			manifests, err := filepath.Glob(filepath.Join(dir, "target", "_metadata", "manifest-*.avro"))
			require.NoError(t, err)
			require.Empty(t, manifests)

			// The same malformed contract is a persisted-data error on read.
			persisted, err := CommitManifestUpdates(MarshalManifestPath(filepath.Join(dir, "persisted"), ManifestEarliest), cfg,
				&ManifestUpdates{ColumnGroups: []ColumnGroupEntry{{
					Columns: []string{"1", "101"}, Format: "parquet",
					Files: []ColumnGroupFileEntry{{
						Path: "data.parquet", EndIndex: 3,
						Properties: map[string]string{MilvusTableFieldIDMappingProperty: tc.mapping},
					}},
				}}})
			require.NoError(t, err)
			_, _, err = readMilvusTableRefreshFragments(persisted, cfg, nil, map[string]string{"201": "101"})
			require.Error(t, err)
			require.True(t, merr.IsSegcoreDataFormatBroken(err), "%v", err)
		})
	}
}

func TestMilvusTableImportLegacyStripsSourceMapping(t *testing.T) {
	dir := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
	source, err := CommitManifestUpdates(MarshalManifestPath(filepath.Join(dir, "source"), ManifestEarliest), cfg,
		&ManifestUpdates{ColumnGroups: []ColumnGroupEntry{{
			Columns: []string{"101"}, Format: "parquet",
			Files: []ColumnGroupFileEntry{{Path: filepath.Join(dir, "data.parquet"), EndIndex: 3, Properties: map[string]string{
				MilvusTableFieldIDMappingProperty: `{"999":"998"}`, "opaque": "preserved",
			}}},
		}}})
	require.NoError(t, err)
	manifest, err := CreateMilvusTableManifestFromSegmentManifests(filepath.Join(dir, "target"), []string{"101"},
		[]Fragment{{FilePath: source, RowCount: 3, EndRow: 3}}, cfg, ExternalSpecContext{})
	require.NoError(t, err)
	groups, err := readManifestColumnGroupEntries(manifest, cfg, []string{"101"})
	require.NoError(t, err)
	require.Len(t, groups, 1)
	require.Len(t, groups[0].Files, 1)
	require.NotContains(t, groups[0].Files[0].Properties, MilvusTableFieldIDMappingProperty)
	require.Equal(t, "preserved", groups[0].Files[0].Properties["opaque"])
}

func TestMilvusTableImportRebindsBloomFilterStats(t *testing.T) {
	for _, tc := range []struct {
		name    string
		mapping string
		mode    MilvusTablePrimaryKeyMode
		wantKey string
	}{
		{name: "bound external PK", mapping: `{"201":"101","202":"102"}`, mode: MilvusTablePrimaryKeyModeExternal, wantKey: "bloom_filter.201"},
		{name: "legacy external PK", mode: MilvusTablePrimaryKeyModeExternal, wantKey: "bloom_filter.101"},
		{name: "virtual PK", mapping: `{"201":"101"}`, mode: MilvusTablePrimaryKeyModeVirtual},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
			bloomPath := filepath.Join(dir, "source-bloom")
			source, err := CommitManifestUpdates(MarshalManifestPath(filepath.Join(dir, "source"), ManifestEarliest), cfg,
				&ManifestUpdates{ColumnGroups: []ColumnGroupEntry{{
					Columns: []string{"101", "102"}, Format: "parquet",
					Files: []ColumnGroupFileEntry{{Path: filepath.Join(dir, "data.parquet"), EndIndex: 3}},
				}}, Stats: []StatEntry{
					{Key: "bloom_filter.101", Files: []string{bloomPath}, Metadata: map[string]string{"memory_size": "32", "opaque": "preserved"}},
					{Key: "bloom_filter.102", Files: []string{filepath.Join(dir, "omitted-bloom")}},
					{Key: "text_index.101", Files: []string{filepath.Join(dir, "source-text")}},
				}})
			require.NoError(t, err)
			targetTextPath := filepath.Join(dir, "target-text")
			manifest, err := createMilvusTableManifest(context.Background(), filepath.Join(dir, "target"), []string{"101"},
				[]Fragment{{FilePath: source, RowCount: 3, EndRow: 3, Properties: map[string]string{
					MilvusTableFieldIDMappingProperty: tc.mapping,
				}}}, cfg, ExternalSpecContext{MilvusTablePKMode: tc.mode},
				&ManifestUpdates{Stats: []StatEntry{{Key: "text_index.201", Files: []string{targetTextPath}}}})
			require.NoError(t, err)
			stats, err := GetManifestStats(manifest, cfg)
			require.NoError(t, err)
			if tc.wantKey == "" {
				require.NotContains(t, stats, "bloom_filter.101")
				require.NotContains(t, stats, "bloom_filter.201")
			} else {
				require.Contains(t, stats, tc.wantKey)
				require.Equal(t, []string{bloomPath}, stats[tc.wantKey].Paths)
				require.Equal(t, map[string]string{"memory_size": "32", "opaque": "preserved"}, stats[tc.wantKey].Metadata)
			}
			if tc.mapping != "" {
				require.NotContains(t, stats, "bloom_filter.101")
				require.NotContains(t, stats, "bloom_filter.102")
				require.NotContains(t, stats, "bloom_filter.202")
			}
			require.NotContains(t, stats, "text_index.101")
			require.Equal(t, []string{targetTextPath}, stats["text_index.201"].Paths)
		})
	}
}

func TestMilvusTableImportRejectsMissingColumn(t *testing.T) {
	for _, tc := range []struct {
		name          string
		sourceColumns []string
		required      []string
		missing       string
	}{
		{name: "partial overlap", sourceColumns: []string{"100", "102"}, required: []string{"100", "103"}, missing: "103"},
		{name: "no overlap", sourceColumns: []string{"102"}, required: []string{"103"}, missing: "103"},
		{name: "missing timestamp", sourceColumns: []string{"100"}, required: []string{"100", "1"}, missing: "1"},
		{name: "mixed group subset", sourceColumns: []string{"100", "102", "103"}, required: []string{"100", "103"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
			source, err := CommitManifestUpdates(MarshalManifestPath(filepath.Join(dir, "source"), ManifestEarliest), cfg,
				&ManifestUpdates{ColumnGroups: []ColumnGroupEntry{{
					Columns: tc.sourceColumns, Format: "parquet",
					Files: []ColumnGroupFileEntry{{Path: filepath.Join(dir, "data.parquet"), EndIndex: 3}},
				}}})
			require.NoError(t, err)
			result, err := CreateMilvusTableManifestFromSegmentManifests(filepath.Join(dir, "target"), tc.required,
				[]Fragment{{FilePath: source, RowCount: 3, EndRow: 3}}, cfg, ExternalSpecContext{})
			if tc.missing == "" {
				require.NoError(t, err)
				missing, err := ManifestMissingColumns(result, cfg, tc.required)
				require.NoError(t, err)
				require.Empty(t, missing)
			} else {
				require.Error(t, err)
				require.Empty(t, result)
				require.ErrorIs(t, err, merr.ErrOperationNotSupported)
				require.ErrorIs(t, err, ErrLoonPermanent)
				require.Equal(t, merr.Code(merr.ErrOperationNotSupported), merr.Code(err))
				require.Contains(t, err.Error(), "field_id="+tc.missing)
				require.Contains(t, err.Error(), "new snapshot")
				// No target manifest may be published when only part of the projection exists.
				manifests, err := filepath.Glob(filepath.Join(dir, "target", "_metadata", "manifest-*.avro"))
				require.NoError(t, err)
				require.Empty(t, manifests)
			}
		})
	}
}

func TestGetMilvusTableSourceDeltalogs(t *testing.T) {
	dir := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
	source, err := CommitManifestUpdates(MarshalManifestPath(filepath.Join(dir, "source"), ManifestEarliest), cfg,
		&ManifestUpdates{
			ColumnGroups: []ColumnGroupEntry{{
				Columns: []string{"100", "102"}, Format: "parquet",
				Files: []ColumnGroupFileEntry{{Path: filepath.Join(dir, "data.parquet"), EndIndex: 3}},
			}},
			DeltaLogs: []DeltaLogEntry{{Path: filepath.Join(dir, "_delta", "88"), NumEntries: 2}, {Path: filepath.Join(dir, "_delta", "89"), NumEntries: 0}},
		})
	require.NoError(t, err)
	for _, tc := range []struct {
		name    string
		columns []string
		missing string
	}{
		{name: "subset", columns: []string{"100"}},
		{name: "complete", columns: []string{"100", "102"}},
		{name: "missing field", columns: []string{"100", "103"}, missing: "103"},
		{name: "missing timestamp", columns: []string{"100", "1"}, missing: "1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs, err := GetMilvusTableSourceDeltalogs(source, cfg, ExternalSpecContext{}, tc.columns)
			if tc.missing != "" {
				require.Error(t, err)
				require.Nil(t, logs)
				require.ErrorIs(t, err, merr.ErrOperationNotSupported)
				require.Equal(t, merr.Code(merr.ErrOperationNotSupported), merr.Code(err))
				require.Contains(t, err.Error(), "field_id="+tc.missing)
				require.Contains(t, err.Error(), "new snapshot")
			} else {
				require.NoError(t, err)
				require.Len(t, logs, 1)
				require.Len(t, logs[0].GetBinlogs(), 2)
				require.Equal(t, int64(2), logs[0].GetBinlogs()[0].GetEntriesNum())
				require.Equal(t, int64(0), logs[0].GetBinlogs()[1].GetEntriesNum())
				require.Equal(t, filepath.Join(dir, "_delta", "89"), logs[0].GetBinlogs()[1].GetLogPath())
			}
		})
	}
	// Other callers can still read deletes without imposing a column contract.
	logs, err := GetDeltaLogsFromManifestWithExtfs(source, cfg, ExternalSpecContext{})
	require.NoError(t, err)
	require.Len(t, logs[0].GetBinlogs(), 2)
}

func TestGetMilvusTableSourceDeltalogs_ReadFailure(t *testing.T) {
	readErr := merr.WrapErrServiceUnavailableMsg("source storage unavailable")
	read := mockey.Mock(MakePropertiesFromStorageConfig).Return(nil, readErr).Build()
	defer read.UnPatch()
	logs, err := GetMilvusTableSourceDeltalogs(MarshalManifestPath("source", 1), &indexpb.StorageConfig{}, ExternalSpecContext{}, []string{"103"})
	require.ErrorIs(t, err, readErr)
	require.Nil(t, logs)
	require.NotContains(t, err.Error(), "backfill")
}

func TestMilvusTableRefreshRejectsMissingSourceColumn(t *testing.T) {
	dir := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
	makeManifest := func(name string, columns []string) string {
		manifest, err := CommitManifestUpdates(MarshalManifestPath(filepath.Join(dir, name), ManifestEarliest), cfg,
			&ManifestUpdates{ColumnGroups: []ColumnGroupEntry{{
				Columns: columns, Format: "parquet",
				Files: []ColumnGroupFileEntry{{Path: filepath.Join(dir, name+".parquet"), EndIndex: 3}},
			}}})
		require.NoError(t, err)
		return manifest
	}
	source := makeManifest("source", []string{"100"})
	target := makeManifest("target", []string{"100", "103"})
	result, err := RefreshMilvusTableManifest(context.Background(), target, []string{"100", "103"},
		[]Fragment{{FilePath: source, RowCount: 3, EndRow: 3}}, cfg, ExternalSpecContext{}, nil)
	require.Error(t, err)
	require.ErrorIs(t, err, merr.ErrOperationNotSupported)
	require.Contains(t, err.Error(), "field_id=103")
	require.Empty(t, result.ManifestPath)
	missing, err := ManifestMissingColumns(target, cfg, []string{"100", "103"})
	require.NoError(t, err)
	require.Empty(t, missing, "the last committed manifest remains intact")
}

func TestMilvusTableImportSourceReadFailurePreservesClassification(t *testing.T) {
	dir := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
	source := MarshalManifestPath(filepath.Join(dir, "missing-source"), 1)
	result, err := CreateMilvusTableManifestFromSegmentManifests(filepath.Join(dir, "target"), []string{"100"},
		[]Fragment{{FilePath: source, RowCount: 3, EndRow: 3}}, cfg, ExternalSpecContext{})
	require.Error(t, err)
	require.Empty(t, result)
	require.NotErrorIs(t, err, merr.ErrOperationNotSupported)
	require.NotContains(t, err.Error(), "backfill")
}

func TestMilvusTableManifestBindingValidation(t *testing.T) {
	for _, test := range []struct {
		name      string
		mapping   string
		columns   []string
		extra     []ColumnGroupEntry
		expected  map[string]string
		missing   []string
		errorText string
	}{
		{name: "resolved IDs", mapping: `{"103":"101"}`, columns: []string{"101"}, expected: map[string]string{"103": "101"}},
		{name: "new logical field", mapping: `{"103":"101"}`, columns: []string{"101"}, expected: map[string]string{"101": "102", "103": "101"}, missing: []string{"101"}},
		{name: "source identity changed", mapping: `{"103":"101"}`, columns: []string{"101"}, expected: map[string]string{"103": "102"}, errorText: "Field ID changed"},
		{name: "legacy identity", columns: []string{"101"}, expected: map[string]string{"101": "101"}},
		{name: "legacy identity changed", columns: []string{"101"}, expected: map[string]string{"101": "103"}, errorText: "Field ID changed"},
		{name: "incomplete group", mapping: `{"103":"101"}`, columns: []string{"101", "102"}, errorText: "does not cover every"},
		{name: "noncanonical source", mapping: `{"103":"0101"}`, columns: []string{"0101"}, errorText: "Invalid field ID"},
		{name: "duplicate key", mapping: `{"103":"101","103":"101"}`, columns: []string{"101"}, errorText: "Duplicate field ID"},
		{name: "unmapped extra group", mapping: `{"103":"101"}`, columns: []string{"101"}, extra: []ColumnGroupEntry{{Columns: []string{"103"}, Format: "parquet", Files: []ColumnGroupFileEntry{{Path: "local.parquet", EndIndex: 3}}}}, errorText: "has no field ID mapping"},
		{
			name: "unbound imported group", mapping: `{"103":"101"}`, columns: []string{"101"},
			extra: []ColumnGroupEntry{{
				Columns: []string{"104"}, Format: "parquet",
				Files: []ColumnGroupFileEntry{{Path: "source.parquet", EndIndex: 3, Properties: map[string]string{
					milvusTableSourceManifestPathProperty: "source",
					milvusTableSourceRowCountProperty:     "3",
				}}},
			}},
			errorText: "has no field ID mapping",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir := t.TempDir()
			cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
			properties := map[string]string{}
			if test.mapping != "" {
				properties[MilvusTableFieldIDMappingProperty] = test.mapping
			}
			groups := []ColumnGroupEntry{{Columns: test.columns, Format: "parquet", Files: []ColumnGroupFileEntry{{Path: "source.parquet", EndIndex: 3, Properties: properties}}}}
			groups = append(groups, test.extra...)
			manifest, err := CommitManifestUpdates(MarshalManifestPath(filepath.Join(dir, "target"), ManifestEarliest), cfg, &ManifestUpdates{ColumnGroups: groups})
			require.NoError(t, err)
			_, missing, err := readMilvusTableRefreshFragments(manifest, cfg, nil, test.expected)
			if test.errorText != "" {
				require.ErrorContains(t, err, test.errorText)
				return
			}
			require.NoError(t, err)
			require.ElementsMatch(t, test.missing, missing)
		})
	}
}

func TestMilvusTableLegacyManifestColumnValidation(t *testing.T) {
	for _, tc := range []struct {
		name    string
		column  string
		invalid bool
	}{
		{name: "canonical", column: "102"},
		{name: "system field", column: "0"},
		{name: "maximum int64", column: "9223372036854775807"},
		{name: "text", column: "not-an-id", invalid: true},
		{name: "leading zero", column: "0102", invalid: true},
		{name: "negative", column: "-1", invalid: true},
		{name: "plus sign", column: "+102", invalid: true},
		{name: "empty", column: "", invalid: true},
		{name: "overflow", column: "9223372036854775808", invalid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
			manifest, err := CommitManifestUpdates(MarshalManifestPath(filepath.Join(dir, "target"), ManifestEarliest), cfg,
				&ManifestUpdates{ColumnGroups: []ColumnGroupEntry{{
					Columns: []string{"101", tc.column}, Format: "parquet",
					Files: []ColumnGroupFileEntry{{Path: "legacy.parquet", EndIndex: 3}},
				}}})
			require.NoError(t, err)
			// Even an unrequested corrupt column must be rejected, as on load.
			_, missing, err := readMilvusTableRefreshFragments(manifest, cfg, []string{"101"}, map[string]string{"101": "101"})
			if tc.invalid {
				require.Error(t, err)
				require.True(t, merr.IsSegcoreDataFormatBroken(err), "%v", err)
				return
			}
			require.NoError(t, err)
			require.Empty(t, missing)
		})
	}
}

func TestMilvusTableHistoricalStructManifest(t *testing.T) {
	for _, tc := range []struct {
		name   string
		stored []string
	}{
		{"whole parent", []string{"100"}},
		{"new child", []string{"100", "102"}},
		{"newer physical field", []string{"100", "102", "104"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
			source, err := CommitManifestUpdates(MarshalManifestPath(filepath.Join(dir, "source"), ManifestEarliest), cfg, &ManifestUpdates{ColumnGroups: []ColumnGroupEntry{{Columns: tc.stored, Format: "parquet", Files: []ColumnGroupFileEntry{{Path: filepath.Join(dir, "data.parquet"), EndIndex: 3}}}}, DeltaLogs: []DeltaLogEntry{{Path: filepath.Join(dir, "delta"), NumEntries: 1}}})
			require.NoError(t, err)
			ext := ExternalSpecContext{}
			required := []string{"100", "102", "103"}
			deltas, deltaErr := GetMilvusTableSourceDeltalogs(source, cfg, ext, required)
			target, err := CreateMilvusTableManifestFromSegmentManifests(filepath.Join(dir, "target"), required, []Fragment{{FilePath: source, RowCount: 3, EndRow: 3}}, cfg, ext)
			require.ErrorIs(t, deltaErr, merr.ErrOperationNotSupported)
			require.ErrorIs(t, err, merr.ErrOperationNotSupported)
			require.Empty(t, deltas)
			require.Empty(t, target)
		})
	}
}

func TestSampleExternalFieldSizesHistoricalStruct(t *testing.T) {
	for _, hasSibling := range []bool{false, true} {
		t.Run(fmt.Sprintf("sibling=%t", hasSibling), func(t *testing.T) {
			dir := t.TempDir()
			cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
			columns := []string{"1", "100"}
			fields := []arrow.Field{{Name: "1", Type: arrow.PrimitiveTypes.Int64}, {Name: "100", Type: arrow.PrimitiveTypes.Int64}}
			if hasSibling {
				columns = append(columns, "102")
				fields = append(fields, arrow.Field{Name: "102", Type: arrow.ListOf(arrow.PrimitiveTypes.Int64), Nullable: true})
			}
			as := arrow.NewSchema(fields, nil)
			b := array.NewRecordBuilder(memory.DefaultAllocator, as)
			defer b.Release()
			b.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2, 3}, nil)
			b.Field(1).(*array.Int64Builder).AppendValues([]int64{1, 2, 3}, nil)
			if hasSibling {
				list := b.Field(2).(*array.ListBuilder)
				list.Append(true)
				list.ValueBuilder().(*array.Int64Builder).AppendValues([]int64{10, 20, 30}, nil)
				list.AppendNull()
				list.Append(true)
			}
			rec := b.NewRecord()
			defer rec.Release()
			filename := filepath.Join(dir, "data.parquet")
			f, err := os.Create(filename)
			require.NoError(t, err)
			defer f.Close()
			writer, err := pqarrow.NewFileWriter(as, f, parquet.NewWriterProperties(), pqarrow.DefaultWriterProps())
			require.NoError(t, err)
			require.NoError(t, writer.Write(rec))
			require.NoError(t, writer.Close())
			manifest, err := CommitManifestUpdates(MarshalManifestPath(filepath.Join(dir, "source"), ManifestEarliest), cfg, &ManifestUpdates{ColumnGroups: []ColumnGroupEntry{{Columns: columns, Format: "parquet", Files: []ColumnGroupFileEntry{{Path: filename, EndIndex: 3}}}}})
			require.NoError(t, err)
			schema := &schemapb.CollectionSchema{ExternalSource: "s3://bucket/snapshot", ExternalSpec: `{"format":"milvus-table"}`, Fields: []*schemapb.FieldSchema{{Name: "id", FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true, ExternalField: "id"}}, StructArrayFields: []*schemapb.StructArrayFieldSchema{{Name: "clips", FieldID: 101, Nullable: true}}}
			for _, id := range []int64{102, 103} {
				child := &schemapb.FieldSchema{Name: fmt.Sprintf("clips[f%d]", id), FieldID: id, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, Nullable: true, ElementNullable: id == 103, TypeParams: []*commonpb.KeyValuePair{{Key: "max_capacity", Value: "4"}}}
				schema.StructArrayFields[0].Fields = append(schema.StructArrayFields[0].Fields, child)
			}
			_, err = SampleExternalFieldSizes(manifest, 3, 42, "", schema.ExternalSpec, schema, cfg)
			require.ErrorContains(t, err, "not found in schema")
		})
	}
}

func TestMilvusTableInlineV3RowsAndDeletes(t *testing.T) {
	metadata := &datapb.SnapshotMetadata{FormatVersion: 6, Storagev2ManifestList: []*datapb.StorageV2SegmentManifest{
		{SegmentId: 3, Manifest: MarshalManifestPath("source/3", 4), SegmentMeta: &datapb.SnapshotSegmentMeta{NumOfRows: 42}},
	}}
	raw, err := protojson.Marshal(metadata)
	require.NoError(t, err)
	files, err := buildMilvusTableFileInfosFromSnapshotMetadata(raw, nil, nil)
	require.NoError(t, err)
	require.Equal(t, []FileInfo{{SourceSegmentID: 3, NumRows: 42, FilePath: metadata.Storagev2ManifestList[0].Manifest}}, files)
	metadata.ManifestList = []string{"delete.avro"}
	metadata.SegmentIds = []int64{1, 3}
	raw, err = protojson.Marshal(metadata)
	require.NoError(t, err)
	l0 := &datapb.SegmentDescription{SegmentId: 1, SegmentLevel: datapb.SegmentLevel_L0, Deltalogs: []*datapb.FieldBinlog{{FieldID: 1}}}
	read := func(string, int32) (*datapb.SegmentDescription, error) { return l0, nil }
	files, err = buildMilvusTableFileInfosFromSnapshotMetadata(raw, read, nil)
	require.NoError(t, err)
	require.Equal(t, l0.Deltalogs, files[0].Deltalogs)
	l0.SegmentId = 3
	_, err = buildMilvusTableFileInfosFromSnapshotMetadata(raw, read, nil)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}

func TestBuildMilvusTableFileInfosFromSnapshotMetadata_SegmentIDs(t *testing.T) {
	for _, tc := range []struct {
		name string
		ids  []int64
		want string
	}{
		{"extra inline segment", []int64{1, 2}, "unexpected segment 3"},
		{"missing declared segment", []int64{1, 2, 3, 4}, "missing segment 4"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := protojson.Marshal(&datapb.SnapshotMetadata{
				FormatVersion: 6, SegmentIds: tc.ids, ManifestList: []string{"delete.avro", "data.avro"},
				Storagev2ManifestList: []*datapb.StorageV2SegmentManifest{
					{SegmentId: 2, Manifest: MarshalManifestPath("source/2", 1)},
					{SegmentId: 3, Manifest: MarshalManifestPath("source/3", 4), SegmentMeta: &datapb.SnapshotSegmentMeta{NumOfRows: 42}},
				},
			})
			require.NoError(t, err)
			read := func(path string, _ int32) (*datapb.SegmentDescription, error) {
				if path == "delete.avro" {
					return &datapb.SegmentDescription{SegmentId: 1, SegmentLevel: datapb.SegmentLevel_L0}, nil
				}
				return &datapb.SegmentDescription{SegmentId: 2, NumOfRows: 21}, nil
			}
			files, err := buildMilvusTableFileInfosFromSnapshotMetadata(raw, read, nil)
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
			require.ErrorContains(t, err, tc.want)
			require.Nil(t, files)
		})
	}
}

func TestFrozenRefreshReadsOnlyNewParquetFooter(t *testing.T) {
	const old = "s3://endpoint/bucket/old.parquet"
	const added = "s3://endpoint/bucket/new.parquet"
	opts := ExternalFetchOptions{NoRawDataMode: true, RowLimit: 100, FrozenParquetBaseline: SegmentFragments{
		22: {{FilePath: old, StartRow: 5, EndRow: 9, RowCount: 4}},
		33: {{FilePath: old, EndRow: 5, RowCount: 5}},
	}}
	defer mockey.Mock(ReadFileInfosFromManifestPath).Return([]FileInfo{{FilePath: old, NumRows: -1}, {FilePath: added, NumRows: -1}}, nil).Build().UnPatch()
	footer := mockey.Mock(GetFileInfo).To(func(_ string, path string, _ *indexpb.StorageConfig, _ ExternalSpecContext) (*FileInfo, error) {
		if path != added {
			return nil, merr.WrapErrDataIntegrityMsg("unexpected footer read")
		}
		return &FileInfo{NumRows: 2}, nil
	}).Build()
	defer footer.UnPatch()
	fragments, err := FetchFragmentsFromExternalSourceWithRange(t.Context(), "parquet", nil, "s3://endpoint/bucket", &indexpb.StorageConfig{}, 0, 2, "manifest", opts)
	require.NoError(t, err)
	require.Equal(t, 1, footer.Times())
	require.Len(t, fragments, 3)
	require.Equal(t, added, fragments[0].FilePath)
	require.Equal(t, int64(5), fragments[1].EndRow)
	require.Equal(t, int64(9), fragments[2].EndRow)
	opts.FrozenParquetBaseline[22][0].StartRow = 6
	_, err = FetchFragmentsFromExternalSourceWithRange(t.Context(), "parquet", nil, "s3://endpoint/bucket", &indexpb.StorageConfig{}, 0, 2, "manifest", opts)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}
