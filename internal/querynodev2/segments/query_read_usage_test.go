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

package segments

import (
	"path/filepath"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/segments/state"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestCollectSealedPredicateReadUsage(t *testing.T) {
	root := t.TempDir()
	config := &indexpb.StorageConfig{StorageType: "local", RootPath: root}
	base := filepath.Join(root, "insert_log/1/2/7")
	columns := []string{"100", "101", "102"}
	groups := func(file, sizes string) []packed.ColumnGroupEntry {
		return []packed.ColumnGroupEntry{{
			Columns: columns, Format: "parquet",
			Files: []packed.ColumnGroupFileEntry{{
				Path: file, EndIndex: 8,
				Properties: map[string]string{"column_uncompressed_sizes": sizes},
			}},
		}}
	}
	path, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(base, packed.ManifestEarliest), config, &packed.ManifestUpdates{
		ColumnGroups: groups("first.parquet", `{"100":33,"101":0}`),
	})
	require.NoError(t, err)
	nextPath, err := packed.CommitManifestUpdates(path, config, &packed.ManifestUpdates{
		DropColumns: columns, ColumnGroups: groups("next.parquet", `{"100":32,"101":5}`),
	})
	require.NoError(t, err)
	info := &querypb.SegmentLoadInfo{
		SegmentID: 7, ManifestPath: path, NumOfRows: 8, StorageVersion: storage.StorageV3,
		Stats: &datapb.Statistics{FieldLogicalSizes: &datapb.FieldLogicalSizes{
			Fields: map[int64]*datapb.FieldLogicalSize{100: {PayloadBytes: 999}, 102: {PayloadBytes: 1}},
		}},
	}
	collection := NewCollectionWithoutSegcoreForTest(1, &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, DataType: schemapb.DataType_Int32},
		{FieldID: 101, DataType: schemapb.DataType_VarChar},
		{FieldID: 102, DataType: schemapb.DataType_Int64},
	}})
	native := &readinessNativeSegment{}
	physical := &LocalSegment{
		baseSegment: baseSegment{loadInfo: atomic.NewPointer(info)},
		ptrLock:     state.NewLoadStateLock(state.LoadStateDataLoaded),
		csegment:    native,
	}
	defer mockey.Mock(segcore.PinSealedReadState).Return(segcore.CSegment(native), nil).Build().UnPatch()
	openManifest := func(path string) *packed.LoadManifest {
		t.Helper()
		manifest, err := packed.OpenLoadManifest(t.Context(), path, config)
		require.NoError(t, err)
		t.Cleanup(manifest.Close)
		return manifest
	}
	prepare := func(manifest *packed.LoadManifest, reuse ReadState, info *querypb.SegmentLoadInfo) ReadState {
		t.Helper()
		read, err := prepareReadStateForTest(packed.WithLoadManifest(t.Context(), manifest), physical, reuse, info, collection)
		require.NoError(t, err)
		t.Cleanup(read.ReleaseReadState)
		return read
	}
	manifest := openManifest(path)
	nextManifest := openManifest(nextPath)
	nextInfo := &querypb.SegmentLoadInfo{SegmentID: 7, ManifestPath: nextPath, NumOfRows: 8}
	read := prepare(manifest, nil, info)
	wrongRevision := prepare(manifest, read, nextInfo)
	wrongRows := prepare(manifest, read, &querypb.SegmentLoadInfo{SegmentID: 7, ManifestPath: path, NumOfRows: 9})
	next := prepare(nextManifest, read, nextInfo)
	manifest.Close()
	nextManifest.Close()

	usage, err := CollectPlannedReadUsage(t.Context(), []Segment{read}, []int64{100, 101, 100})
	require.NoError(t, err)
	bytes, err := querymeter.BillableBytes(usage, 0)
	require.NoError(t, err)
	require.EqualValues(t, 66, bytes)
	usage, err = CollectPlannedReadUsage(t.Context(), []Segment{next}, []int64{100, 101, 100})
	require.NoError(t, err)
	bytes, err = querymeter.BillableBytes(usage, 0)
	require.NoError(t, err)
	require.EqualValues(t, 69, bytes)
	for _, invalid := range []struct {
		read  Segment
		field int64
	}{{read, 102}, {wrongRevision, 100}, {wrongRows, 100}} {
		_, err := CollectPlannedReadUsage(t.Context(), []Segment{invalid.read}, []int64{invalid.field})
		require.ErrorIs(t, err, merr.ErrServiceInternal)
	}

	usage, err = CollectPlannedReadUsage(t.Context(), []Segment{wrongRevision}, nil)
	require.NoError(t, err)
	require.NotNil(t, usage)
	require.Zero(t, usage.GetDataBytes())
}

func TestCollectSealedTextLobReadUsage(t *testing.T) {
	root := t.TempDir()
	config := &indexpb.StorageConfig{StorageType: "local", RootPath: root}
	partitionBase := filepath.Join(root, "insert_log/1/2")
	base := filepath.Join(partitionBase, "9")
	inlinePath, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(base, packed.ManifestEarliest), config, &packed.ManifestUpdates{
		ColumnGroups: []packed.ColumnGroupEntry{{
			Columns: []string{"100", "101"}, Format: "parquet",
			Files: []packed.ColumnGroupFileEntry{{
				Path: "data.parquet", EndIndex: 4,
				Properties: map[string]string{"column_uncompressed_sizes": `{"100":32,"101":120}`},
			}},
		}},
	})
	require.NoError(t, err)

	// External LOB files (including a REUSE_ALL file with valid_rows < total_rows) contribute full total_bytes.
	lobPath, err := packed.AddLobFilesToTransaction(inlinePath, config, []packed.LobFileInfo{
		{Path: filepath.Join(partitionBase, "lobs/101/_data/f1.vortex"), FieldID: 101, TotalRows: 4, ValidRows: 1, FileSizeBytes: 8000, TotalBytes: 100000},
		{Path: filepath.Join(partitionBase, "lobs/101/_data/f2.vortex"), FieldID: 101, TotalRows: 2, ValidRows: 2, FileSizeBytes: 4000, TotalBytes: 50000},
	})
	require.NoError(t, err)

	// Legacy manifest entry (total_rows > 0 && total_bytes == 0) fails closed for the TEXT field only.
	legacyBase := filepath.Join(partitionBase, "10")
	legacyPath, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(legacyBase, packed.ManifestEarliest), config, &packed.ManifestUpdates{
		ColumnGroups: []packed.ColumnGroupEntry{{
			Columns: []string{"100", "101"}, Format: "parquet",
			Files: []packed.ColumnGroupFileEntry{{
				Path: "data.parquet", EndIndex: 4,
				Properties: map[string]string{"column_uncompressed_sizes": `{"100":32,"101":120}`},
			}},
		}},
	})
	require.NoError(t, err)
	legacyPath, err = packed.AddLobFilesToTransaction(legacyPath, config, []packed.LobFileInfo{
		{Path: filepath.Join(partitionBase, "lobs/101/_data/legacy.vortex"), FieldID: 101, TotalRows: 4, ValidRows: 4, FileSizeBytes: 8000, TotalBytes: 0},
	})
	require.NoError(t, err)

	collection := NewCollectionWithoutSegcoreForTest(1, &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, DataType: schemapb.DataType_Text},
	}})
	native := &readinessNativeSegment{}
	defer mockey.Mock(segcore.PinSealedReadState).Return(segcore.CSegment(native), nil).Build().UnPatch()

	prepare := func(segID int64, manifestPath string) ReadState {
		t.Helper()
		manifest, err := packed.OpenLoadManifest(t.Context(), manifestPath, config)
		require.NoError(t, err)
		defer manifest.Close()
		info := &querypb.SegmentLoadInfo{
			SegmentID: segID, ManifestPath: manifestPath, NumOfRows: 4, StorageVersion: storage.StorageV3,
		}
		physical := &LocalSegment{
			baseSegment: baseSegment{loadInfo: atomic.NewPointer(info)},
			ptrLock:     state.NewLoadStateLock(state.LoadStateDataLoaded),
			csegment:    native,
		}
		read, err := prepareReadStateForTest(packed.WithLoadManifest(t.Context(), manifest), physical, nil, info, collection)
		require.NoError(t, err)
		t.Cleanup(read.ReleaseReadState)
		return read
	}

	inlineRead := prepare(9, inlinePath)
	usage, err := CollectPlannedReadUsage(t.Context(), []Segment{inlineRead}, []int64{101})
	require.NoError(t, err)
	bytes, err := querymeter.BillableBytes(usage, 0)
	require.NoError(t, err)
	require.EqualValues(t, 120, bytes)

	lobRead := prepare(9, lobPath)
	usage, err = CollectPlannedReadUsage(t.Context(), []Segment{lobRead}, []int64{100, 101})
	require.NoError(t, err)
	bytes, err = querymeter.BillableBytes(usage, 0)
	require.NoError(t, err)
	require.EqualValues(t, 32+120+100000+50000, bytes)

	legacyRead := prepare(10, legacyPath)
	_, err = CollectPlannedReadUsage(t.Context(), []Segment{legacyRead}, []int64{101})
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	usage, err = CollectPlannedReadUsage(t.Context(), []Segment{legacyRead}, []int64{100})
	require.NoError(t, err)
	bytes, err = querymeter.BillableBytes(usage, 0)
	require.NoError(t, err)
	require.EqualValues(t, 32, bytes)
}
