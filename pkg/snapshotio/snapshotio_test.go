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

package snapshotio

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"math"
	"path"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/iskorotkov/avro/v2/ocf"
	"github.com/minio/minio-go/v7"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	objectstore "github.com/milvus-io/milvus/pkg/v3/objectstorage/store"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
	"github.com/milvus-io/milvus/pkg/v3/storagev2"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type snapshotTestStore struct {
	copy  func(context.Context, objectstore.CopyRequest) (int64, error)
	read  func(context.Context, objectstore.Object) ([]byte, error)
	write func(context.Context, objectstore.Object, []byte) error
}

func (s snapshotTestStore) Read(ctx context.Context, o objectstore.Object) ([]byte, error) {
	return s.read(ctx, o)
}

func (s snapshotTestStore) Write(ctx context.Context, o objectstore.Object, b []byte) error {
	return s.write(ctx, o, b)
}

func (s snapshotTestStore) Copy(ctx context.Context, req objectstore.CopyRequest) (int64, error) {
	return s.copy(ctx, req)
}

func newMemoryObjectStore(objects map[string][]byte) snapshotTestStore {
	return snapshotTestStore{
		read: func(_ context.Context, o objectstore.Object) ([]byte, error) {
			b, ok := objects[o.Key]
			if !ok {
				return nil, merr.WrapErrIoKeyNotFound(o.Key)
			}
			return append([]byte(nil), b...), nil
		},
		write: func(_ context.Context, o objectstore.Object, b []byte) error {
			objects[o.Key] = append([]byte(nil), b...)
			return nil
		},
	}
}

func TestSnapshotCopyDependencyAndLocationValidation(t *testing.T) {
	ctx := context.Background()
	readCalls := 0
	store := snapshotTestStore{read: func(context.Context, objectstore.Object) ([]byte, error) {
		readCalls++
		return nil, merr.ErrIoPermissionDenied
	}}
	store.copy = func(context.Context, objectstore.CopyRequest) (int64, error) {
		t.Fatal("invalid plan reached copying")
		return 0, nil
	}
	var err error
	for _, uri := range []string{"", "s3://", "s3://bucket/metadata.json"} {
		_, err := CopySnapshot(ctx, store, store, CopyRequest{SourceMetadataURI: uri, TargetRoot: "s3://target/dest"}, Options{Concurrency: 1})
		require.Error(t, err)
	}
	for _, req := range []CopyRequest{
		{SourceMetadataURI: "s3://bucket/root/snapshots/100/metadata/1.json", TargetRoot: ""},
		{SourceMetadataURI: "s3://bucket/root/snapshots/100/metadata/1.json", TargetRoot: "s3://target"},
		{SourceMetadataURI: "s3://bucket/root/snapshots/100/metadata/1.json", TargetRoot: "https://host/bucket/"},
		{SourceMetadataURI: "s3://bucket/root/snapshots/100/metadata/1.json", TargetRoot: "/"},
	} {
		_, err := CopySnapshot(ctx, store, store, req, Options{Concurrency: 1})
		require.Error(t, err)
	}
	_, err = CopySnapshot(ctx, store, nil, CopyRequest{SourceMetadataURI: "s3://bucket/root/snapshots/100/metadata/1.json", TargetRoot: "s3://target/dest"}, Options{Concurrency: 1})
	require.Error(t, err)
	require.Zero(t, readCalls, "invalid request or target must fail before reading source metadata")
	_, err = CopySnapshot(ctx, store, store, CopyRequest{SourceMetadataURI: "s3://bucket/root/snapshots/100/metadata/1.json", TargetRoot: "s3://target/dest"}, Options{Concurrency: 1})
	require.ErrorIs(t, err, merr.ErrIoPermissionDenied)
	require.Equal(t, 1, readCalls)

	snapshot := &snapshotData{
		MetadataPath:  "s3://source/root/snapshots/100/metadata/1.json",
		SnapshotInfo:  &datapb.SnapshotInfo{Id: 1, CollectionId: 100},
		Collection:    &datapb.CollectionDescription{},
		ManifestPaths: []string{"root/snapshots/100/manifests/1/10.avro"},
	}
	for _, root := range []string{"", "/", "s3://", "s3://target", "s3://target/", "https://host/bucket", "https://host/bucket/", "minio://host/bucket/", "relative/path", "https://host/bucket/a//b", "https://user:secret@host/bucket/root", "s3://target/root?token=x", "s3://target/root#fragment", "s3://target/root/../x"} {
		_, err = resolveSnapshotTarget(store, root)
		require.Error(t, err)
	}
	resolved, err := resolveSnapshotTarget(store, "s3://target/dest")
	require.NoError(t, err)
	for _, r := range [][2]int64{{-1, 1}, {0, 0}, {0, 2}} {
		_, err = copyRange(ctx, copyRangeInternalRequest{
			snapshot:   snapshot,
			targetIO:   resolved,
			targetRoot: "s3://target/dest",
			start:      r[0],
			end:        r[1],
			permits:    make(chan struct{}, 1),
		})
		require.Error(t, err)
	}
	_, err = publishSnapshot(ctx, resolved, PreparedExport{MetadataURI: "s3://target/dest/snapshots/100/metadata/1.json", StagingMetadataURI: "s3://other/dest/_staging/metadata.json"})
	require.Error(t, err)
	_, err = publishSnapshot(ctx, resolved, PreparedExport{MetadataURI: "s3://target/dest/snapshots/100/metadata/1.json", StagingMetadataURI: "s3://target/dest/_staging/metadata.json"})
	require.ErrorIs(t, err, merr.ErrIoPermissionDenied)
	_, err = publishSnapshot(ctx, resolved, PreparedExport{MetadataURI: "relative/path", StagingMetadataURI: "s3://target/dest/_staging/metadata.json"})
	require.Error(t, err)
	_, err = resolveSnapshotTarget(nil, "s3://target/dest")
	require.Error(t, err)
}

func TestReadManifestBytes(t *testing.T) {
	for _, mode := range []string{"success", "zero", "bad descriptor", "empty base", "negative revision", "foreign bucket", "read error", "decode error", "nil result", "cancel before read", "cancel after read", "cancel after decode"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			base, descriptor := "root/segment", `{"base_path":"root/segment","ver":7}`
			switch mode {
			case "zero":
				descriptor = `{"base_path":"root/segment","ver":0}`
			case "bad descriptor":
				descriptor = "{bad"
			case "empty base":
				descriptor = `{"base_path":"","ver":7}`
			case "negative revision":
				descriptor = `{"base_path":"root/segment","ver":-1}`
			case "foreign bucket":
				descriptor = `{"base_path":"s3://other/root/segment","ver":7}`
			case "cancel before read":
				cancel()
			}
			reads, decodes := 0, 0
			src := &objectStoreIO{
				bucket: "source",
				root:   "root",
				reader: snapshotTestStore{read: func(_ context.Context, o objectstore.Object) ([]byte, error) {
					reads++
					require.Equal(t, "source", o.Bucket)
					require.Equal(t, "root/segment/_metadata/manifest-7.avro", o.Key)
					if mode == "read error" {
						return nil, merr.ErrIoPermissionDenied
					}
					if mode == "cancel after read" {
						cancel()
					}
					return []byte("manifest bytes"), nil
				}},
			}
			defer mockey.Mock(DecodeManifest).To(func(data []byte, gotBase string) (*format.NativeManifestFiles, error) {
				decodes++
				require.Equal(t, []byte("manifest bytes"), data)
				require.Equal(t, base, gotBase)
				if mode == "decode error" {
					return nil, merr.ErrDataIntegrity
				}
				if mode == "nil result" {
					return nil, nil
				}
				if mode == "cancel after decode" {
					cancel()
				}
				return &format.NativeManifestFiles{ColumnFiles: []string{"root/segment/data"}}, nil
			}).Build().UnPatch()
			files, err := readManifestBytes(ctx, src, "source", "", descriptor, false)
			switch mode {
			case "success":
				require.NoError(t, err)
				require.Equal(t, "root/segment/_metadata/manifest-7.avro", files.ManifestFile)
				require.Equal(t, []string{"root/segment/data"}, files.ColumnFiles)
				require.Equal(t, 1, reads)
				require.Equal(t, 1, decodes)
			case "zero":
				require.NoError(t, err)
				require.Empty(t, files.ManifestFile)
				require.Zero(t, reads)
				require.Zero(t, decodes)
			default:
				require.Error(t, err)
				require.Nil(t, files)
				if strings.HasPrefix(mode, "cancel") {
					require.ErrorIs(t, err, context.Canceled)
				}
				if mode == "read error" {
					require.ErrorIs(t, err, merr.ErrIoPermissionDenied)
				}
				if mode == "decode error" {
					require.ErrorIs(t, err, merr.ErrDataIntegrity)
				}
				if mode == "foreign bucket" {
					require.Zero(t, reads)
				}
			}
		})
	}
}

func TestPlanFileCopies(t *testing.T) {
	for _, mode := range []string{"deduplicate", "conflict", "mapping error"} {
		t.Run(mode, func(t *testing.T) {
			items, err := PlanFileCopies([]string{"s3://bucket/key", "key"}, func(src string) (FileCopy, error) {
				if mode == "mapping error" {
					return FileCopy{}, merr.ErrDataIntegrity
				}
				if mode == "conflict" && src == "key" {
					src = "other"
				}
				return FileCopy{SourcePath: src, DestinationPath: "target"}, nil
			})
			if mode != "deduplicate" {
				require.ErrorIs(t, err, merr.ErrDataIntegrity)
				require.Nil(t, items)
				return
			}
			require.Len(t, items, 1)
			require.Equal(t, "s3://bucket/key", items[0].SourcePath)
		})
	}
}

func TestExecuteFileCopies(t *testing.T) {
	for _, mode := range []string{"known", "metadata", "negative", "overflow", "provider error", "unconfirmed", "late confirmation", "size and provider error"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			items := []FileCopy{{SourcePath: "a", DestinationPath: "b", IsMetadata: mode == "metadata"}}
			if mode == "overflow" {
				items = append(items, FileCopy{SourcePath: "c", DestinationPath: "d"})
			}
			var progress int64
			report, err := ExecuteFileCopies(ctx, items, make(chan struct{}, 1), func(context.Context, FileCopy) (FileCopyOutcome, error) {
				outcome := FileCopyOutcome{Confirmed: true, Bytes: 3}
				switch mode {
				case "negative":
					outcome.Bytes = -1
				case "overflow":
					outcome.Bytes = math.MaxInt64
				case "provider error":
					return FileCopyOutcome{}, merr.ErrIoPermissionDenied
				case "unconfirmed":
					return FileCopyOutcome{}, nil
				case "late confirmation":
					cancel()
					return outcome, context.DeadlineExceeded
				case "size and provider error":
					outcome.Bytes = -1
					return outcome, merr.ErrIoPermissionDenied
				}
				return outcome, nil
			}, func(n int64) { progress += n })
			switch mode {
			case "known":
				require.NoError(t, err)
				require.EqualValues(t, 3, report.CopiedBytes)
			case "metadata":
				require.NoError(t, err)
				require.Zero(t, report.CopiedBytes)
			case "negative", "overflow":
				require.ErrorIs(t, err, merr.ErrDataIntegrity)
			case "provider error", "size and provider error":
				require.ErrorIs(t, err, merr.ErrIoPermissionDenied)
			case "unconfirmed":
				require.ErrorIs(t, err, merr.ErrServiceInternal)
			case "late confirmation":
				require.ErrorIs(t, err, context.DeadlineExceeded)
			}
			if mode == "provider error" || mode == "unconfirmed" {
				require.Empty(t, report.CopiedPaths)
			} else {
				require.Len(t, report.CopiedPaths, len(items))
			}
			require.Equal(t, report.CopiedBytes, progress)
		})
	}
	_, err := ExecuteFileCopies(context.Background(), nil, make(chan struct{}, 1), nil, nil)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}

func TestExecuteFileCopiesDrainsConfirmedWrites(t *testing.T) {
	started := make(chan struct{})
	report, err := ExecuteFileCopies(context.Background(), []FileCopy{
		{SourcePath: "active", DestinationPath: "confirmed"},
		{SourcePath: "failed", DestinationPath: "absent"},
	}, make(chan struct{}, 2), func(ctx context.Context, file FileCopy) (FileCopyOutcome, error) {
		if file.SourcePath == "failed" {
			<-started
			return FileCopyOutcome{}, merr.ErrIoPermissionDenied
		}
		close(started)
		<-ctx.Done()
		return FileCopyOutcome{Confirmed: true, Bytes: 7}, nil
	}, nil)
	require.ErrorIs(t, err, merr.ErrIoPermissionDenied)
	require.Equal(t, []string{"confirmed"}, report.CopiedPaths)
	require.EqualValues(t, 7, report.CopiedBytes)
}

func TestEnumerateSegmentFilesRawInventory(t *testing.T) {
	logs := func(p string) []*datapb.FieldBinlog {
		return []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: p}}}}
	}
	native := &format.NativeManifestFiles{
		ManifestFile: "base/_metadata/manifest",
		ColumnFiles:  []string{"s3://bucket/base/data", "base/data"}, DeltaFiles: []string{"base/delta"},
		StatsFiles: []string{"base/stats"}, LobFiles: []format.LobFileInfo{{Path: "base/lob"}},
	}
	segment := &datapb.SegmentDescription{
		StorageVersion: storageV3, SegmentId: 3, NumOfRows: 1,
		Deltalogs: logs("base/delta"), IndexFiles: []*indexpb.IndexFilePathInfo{{IndexFilePaths: []string{"base/index"}}},
	}
	got, err := EnumerateSegmentFiles(context.Background(), segment, func(context.Context, string) (*format.NativeManifestFiles, error) { return native, nil })
	require.NoError(t, err)
	require.Same(t, native, got.Manifest)
	paths := []string{}
	for _, ref := range got.Files {
		paths = append(paths, ref.Path)
		require.Empty(t, ref.NormalizedPath)
	}
	require.ElementsMatch(t, []string{"s3://bucket/base/data", "base/data", "base/delta", "base/stats", "base/lob", "base/_metadata/manifest", "base/delta", "base/index"}, paths)

	segment.StorageVersion = storageV2
	segment.ManifestPath = "v2-manifest"
	segment.Binlogs = logs("insert")
	segment.TextIndexFiles = map[int64]*datapb.TextIndexStats{1: {Files: []string{"text"}}}
	segment.JsonKeyIndexFiles = map[int64]*datapb.JsonKeyStats{1: {Files: []string{"json-key"}}, 2: {Files: []string{"json-stats"}, JsonKeyStatsDataFormat: 2}}
	got, err = EnumerateSegmentFiles(context.Background(), segment, nil)
	require.NoError(t, err)
	require.Nil(t, got.Manifest)
	kinds := map[string]SnapshotFileType{}
	for _, ref := range got.Files {
		kinds[ref.Path] = ref.Type
	}
	require.Equal(t, map[string]SnapshotFileType{
		"insert": SnapshotFileTypeInsertBinlog, "text": SnapshotFileTypeTextIndexFile,
		"json-key": SnapshotFileTypeJSONKeyIndexFile, "json-stats": SnapshotFileTypeJSONStatsFile,
		"v2-manifest": SnapshotFileTypeStorageV2Manifest, "base/delta": SnapshotFileTypeDeltaBinlog, "base/index": SnapshotFileTypeIndexFile,
	}, kinds)
}

func TestEnumerateSegmentFilesErrors(t *testing.T) {
	for _, mode := range []string{"nil-segment", "nil-reader", "nil-inventory", "read-error", "cancel-before", "cancel-during", "missing-manifest"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			segment := &datapb.SegmentDescription{StorageVersion: storageV3, NumOfRows: 1}
			reader := ManifestReader(func(context.Context, string) (*format.NativeManifestFiles, error) {
				switch mode {
				case "nil-inventory":
					return nil, nil
				case "read-error":
					return nil, merr.ErrServiceUnavailable
				case "cancel-during":
					cancel()
				}
				return &format.NativeManifestFiles{}, nil
			})
			switch mode {
			case "nil-segment":
				segment = nil
			case "nil-reader":
				reader = nil
			case "cancel-before":
				cancel()
			}
			got, err := EnumerateSegmentFiles(ctx, segment, reader)
			require.Nil(t, got)
			require.Error(t, err)
			switch mode {
			case "read-error":
				require.ErrorIs(t, err, merr.ErrServiceUnavailable)
			case "cancel-before", "cancel-during":
				require.ErrorIs(t, err, context.Canceled)
			}
		})
	}
}

func TestDecodeManifest(t *testing.T) {
	legacy := []byte{
		0xac, 0xb1, 0xca, 0xd4, 0x09, 0x02, 0x00, 0x02, 0x14, 'd', 'e', 'l', 'e', 't',
		'e', '.', 'l', 'o', 'g', 0x00, 0x0e, 0x00, 0x02, 0x08, 'r', 'o', 'w', 's',
		0x02, 0x10, 's', 't', 'a', 't', '.', 'b', 'i', 'n', 0x00, 0x00,
	}
	files, err := DecodeManifest(legacy, "root/segment")
	require.NoError(t, err)
	require.Equal(t, []string{"root/segment/_delta/delete.log"}, files.DeltaFiles)
	require.Equal(t, []string{"root/segment/_stats/stat.bin"}, files.StatsFiles)
	emptyReference := append(append([]byte(nil), legacy[:8]...), 0)
	emptyReference = append(emptyReference, legacy[19:]...)
	_, err = DecodeManifest(emptyReference, "root/segment")
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	unsupportedDelta := append([]byte(nil), legacy...)
	unsupportedDelta[19] = 2
	for _, tc := range []struct {
		name, base string
		data       []byte
	}{
		{"empty", "root/segment", nil},
		{"missing base", "", legacy},
		{"corrupt", "root/segment", []byte("invalid")},
		{"truncated", "root/segment", legacy[:5]},
		{"unsupported delta", "root/segment", unsupportedDelta},
	} {
		t.Run(tc.name, func(t *testing.T) {
			files, err := DecodeManifest(tc.data, tc.base)
			if len(tc.data) == 0 || tc.base == "" {
				require.ErrorIs(t, err, merr.ErrDataIntegrity)
			} else {
				require.ErrorIs(t, err, objectstorage.ErrLoonPermanent)
			}
			require.Nil(t, files)
		})
	}
}

func TestDecodeManifestLobTotalBytesAndProperties(t *testing.T) {
	const manifestSchema = `{
		"type": "record",
		"name": "Manifest",
		"namespace": "milvus_storage",
		"fields": [
			{"name": "column_groups", "type": {"type": "array", "items": {
				"type": "record", "name": "ColumnGroup", "fields": [
					{"name": "columns", "type": {"type": "array", "items": "string"}},
					{"name": "files", "type": {"type": "array", "items": {
						"type": "record", "name": "ColumnGroupFile", "fields": [
							{"name": "path", "type": "string"},
							{"name": "start_index", "type": "long", "default": 0},
							{"name": "end_index", "type": "long", "default": 0},
							{"name": "properties", "type": {"type": "map", "values": "string"}, "default": {}}
						]
					}}},
					{"name": "format", "type": "string"}
				]
			}}},
			{"name": "delta_logs", "type": {"type": "array", "items": {
				"type": "record", "name": "DeltaLog", "fields": [
					{"name": "path", "type": "string"},
					{"name": "type", "type": "int"},
					{"name": "num_entries", "type": "long"}
				]
			}}},
			{"name": "stats", "type": {"type": "map", "values": {
				"type": "record", "name": "Statistics", "fields": [
					{"name": "paths", "type": {"type": "array", "items": "string"}},
					{"name": "metadata", "type": {"type": "map", "values": "string"}, "default": {}}
				]
			}}, "default": {}},
			{"name": "indexes", "type": {"type": "array", "items": {
				"type": "record", "name": "Index", "fields": [
					{"name": "column_name", "type": "string"},
					{"name": "index_name", "type": "string", "default": ""},
					{"name": "index_type", "type": "string"},
					{"name": "path", "type": "string"}
				]
			}}, "default": []},
			{"name": "lob_files", "type": {"type": "array", "items": {
				"type": "record", "name": "LobFileInfo", "fields": [
					{"name": "path", "type": "string"},
					{"name": "field_id", "type": "long"},
					{"name": "total_rows", "type": "long"},
					{"name": "valid_rows", "type": "long"},
					{"name": "file_size_bytes", "type": "long"},
					{"name": "total_bytes", "type": "long", "default": 0},
					{"name": "properties", "type": {"type": "map", "values": "string"}, "default": {}}
				]
			}}, "default": []}
		]
	}`

	var buf bytes.Buffer
	enc, err := ocf.NewEncoder(manifestSchema, &buf)
	require.NoError(t, err)
	require.NoError(t, enc.Encode(map[string]any{
		"column_groups": []any{},
		"delta_logs":    []any{},
		"stats":         map[string]any{},
		"indexes":       []any{},
		"lob_files": []any{
			map[string]any{
				"path":            "101/_data/a.vortex",
				"field_id":        int64(101),
				"total_rows":      int64(10),
				"valid_rows":      int64(7),
				"file_size_bytes": int64(4096),
				"total_bytes":     int64(131072),
				"properties":      map[string]string{"codec": "zstd", "k": "v"},
			},
			map[string]any{
				"path":            "101/_data/b.vortex",
				"field_id":        int64(101),
				"total_rows":      int64(2),
				"valid_rows":      int64(2),
				"file_size_bytes": int64(1024),
				"total_bytes":     int64(65536),
				"properties":      map[string]string{},
			},
		},
	}))
	require.NoError(t, enc.Close())

	files, err := DecodeManifest(buf.Bytes(), "root/partition/segment")
	require.NoError(t, err)
	require.Equal(t, []format.LobFileInfo{
		{
			Path:          "root/partition/lobs/101/_data/a.vortex",
			FieldID:       101,
			TotalRows:     10,
			ValidRows:     7,
			FileSizeBytes: 4096,
			TotalBytes:    131072,
			Properties:    map[string]string{"codec": "zstd", "k": "v"},
		},
		{
			Path:          "root/partition/lobs/101/_data/b.vortex",
			FieldID:       101,
			TotalRows:     2,
			ValidRows:     2,
			FileSizeBytes: 1024,
			TotalBytes:    65536,
		},
	}, files.LobFiles)
}

func TestSnapshotTargetObjectURI(t *testing.T) {
	for _, tc := range []struct{ root, key, want string }{
		{"s3://bucket/root", "root/_staging/metadata.json", "s3://bucket/root/_staging/metadata.json"},
		{"s3://s3.us-west-2.amazonaws.com/bucket/root/", "root/a.json", "s3://s3.us-west-2.amazonaws.com/bucket/root/a.json"},
		{"https://host:9000/bucket/root/", "root/a.json", "https://host:9000/bucket/root/a.json"},
		{"http://host/bucket", "a.json", "http://host/bucket/a.json"},
		{"minio://host/bucket/", "a.json", "minio://host/bucket/a.json"},
		{"gs://bucket/root", "root/a.json", "gs://bucket/root/a.json"},
		{"azure://account.blob.core.windows.net/bucket/root", "root/a.json", "azure://account.blob.core.windows.net/bucket/root/a.json"},
		{"https://host/bucket/a%20b%25%23", "a b%#/x.json", "https://host/bucket/a%20b%25%23/x.json"},
		{"/tmp/root", "/tmp/root/a.json", "/tmp/root/a.json"},
	} {
		t.Run(tc.root, func(t *testing.T) {
			got, err := format.SnapshotTargetObjectURI(tc.root, tc.key)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
			_, key, _, err := format.ParseObjectURI(got, false)
			require.NoError(t, err)
			require.Equal(t, tc.key, key)
		})
	}
	for _, tc := range []struct{ root, key string }{
		{"s3://", "a"},
		{"relative", "a"},
		{"s3://bucket/root", "../a"},
		{"https://host/bucket/a//b", "a/b/x"},
		{"s3://bucket/a%2F%2Fb", "a/b/x"},
		{"s3://bucket/root?secret=x", "a"},
		{"https://user:secret@host/bucket/root", "a"},
	} {
		_, err := format.SnapshotTargetObjectURI(tc.root, tc.key)
		require.Error(t, err)
	}
}

func TestPublicationStorageLocation(t *testing.T) {
	store := snapshotTestStore{read: func(context.Context, objectstore.Object) ([]byte, error) {
		t.Fatal("mismatched publication must fail before storage access")
		return nil, nil
	}}
	resolved, err := resolveSnapshotTarget(store, "https://host/bucket/root")
	require.NoError(t, err)
	for _, staging := range []string{
		"https://other/bucket/root/_staging/metadata.json",
		"http://host/bucket/root/_staging/metadata.json",
		"s3://bucket/root/_staging/metadata.json",
		"root/_staging/metadata.json",
	} {
		_, err := publishSnapshot(context.Background(), resolved, PreparedExport{
			MetadataURI: "https://host/bucket/root/snapshots/100/metadata/1.json", StagingMetadataURI: staging,
		})
		require.Error(t, err)
	}
}

func TestSnapshotSegmentVisitorPreservesRelocationIdentity(t *testing.T) {
	ctx := context.Background()
	metadata := &datapb.SnapshotMetadata{
		FormatVersion: 6, Layout: datapb.SnapshotLayout_SnapshotLayoutSelfContained,
		SnapshotInfo: &datapb.SnapshotInfo{Id: 2, CollectionId: 1, S3Location: "s3://old/root/snapshots/1/metadata/2.json"},
		Collection:   &datapb.CollectionDescription{},
		ManifestList: []string{"s3://old/root/snapshots/1/manifests/20.avro"},
	}
	segment := &datapb.SegmentDescription{
		SegmentId: 20, StorageVersion: 2, SegmentLevel: datapb.SegmentLevel_L1,
		Binlogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{
			{LogPath: "s3://old/root/files/original"},
			{LogPath: "s3://new/root/files/destination"},
			{LogPath: "s3://unrelated/root/files/foreign"},
		}}},
	}
	data, err := format.MarshalSegmentManifest(segment)
	require.NoError(t, err)
	srcIO := &objectStoreIO{
		bucket: "new",
		root:   "root",
		reader: snapshotTestStore{read: func(context.Context, objectstore.Object) ([]byte, error) {
			return data, nil
		}},
	}
	reader := newSnapshotReader(srcIO, make(chan struct{}, 1))
	snapshot, err := reader.readSnapshotFromMetadata("s3://new/root/snapshots/1/metadata/2.json", metadata)
	require.NoError(t, err)
	require.True(t, snapshot.shouldRebase)
	visits := 0
	err = reader.visitSnapshotSegments(ctx, snapshot, snapshot.oldRoot, snapshot.newRoot, snapshot.shouldRebase,
		func(_ context.Context, one *snapshotData) error {
			visits++
			logs := one.Segments[0].Binlogs[0].Binlogs
			require.Equal(t, "root/files/original", logs[0].LogPath)
			require.Equal(t, "s3://new/root/files/destination", logs[1].LogPath)
			require.Equal(t, "s3://unrelated/root/files/foreign", logs[2].LogPath)
			return nil
		})
	require.NoError(t, err)
	require.Equal(t, 1, visits)
}

func TestCopyObjectFilesClassifiesProviderErrors(t *testing.T) {
	ctx := context.Background()
	item := FileCopy{SourcePath: "root/src", DestinationPath: "dest/dst"}
	typedSizeErr := &objectstore.CopySizeError{Err: merr.ErrIoPermissionDenied}
	for _, tc := range []struct {
		name           string
		cause          error
		wantErr        error
		wantRetryable  bool
		wantNonRetry   bool
		wantSizeErr    bool
		wantSameSizeAs *objectstore.CopySizeError
	}{
		{
			name:         "raw NoSuchKey",
			cause:        minio.ErrorResponse{Code: "NoSuchKey", Message: "missing"},
			wantErr:      merr.ErrIoKeyNotFound,
			wantNonRetry: true,
		},
		{
			name:          "raw SlowDown",
			cause:         minio.ErrorResponse{Code: "SlowDown", Message: "throttled"},
			wantErr:       merr.ErrIoTooManyRequests,
			wantRetryable: true,
		},
		{
			name:         "raw AccessDenied",
			cause:        minio.ErrorResponse{Code: "AccessDenied", Message: "denied"},
			wantErr:      merr.ErrIoPermissionDenied,
			wantNonRetry: true,
		},
		{
			name:         "raw error inside CopySizeError",
			cause:        &objectstore.CopySizeError{Err: minio.ErrorResponse{Code: "AccessDenied", Message: "stat denied"}},
			wantErr:      merr.ErrIoPermissionDenied,
			wantNonRetry: true,
			wantSizeErr:  true,
		},
		{
			name:           "typed error inside CopySizeError preserves pointer",
			cause:          typedSizeErr,
			wantErr:        merr.ErrIoPermissionDenied,
			wantNonRetry:   true,
			wantSizeErr:    true,
			wantSameSizeAs: typedSizeErr,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := snapshotTestStore{copy: func(context.Context, objectstore.CopyRequest) (int64, error) {
				return 0, tc.cause
			}}
			var progress int64
			report, err := copyObjectFiles(ctx, []FileCopy{item}, "src-bucket", "dst-bucket", store, make(chan struct{}, 1), func(n int64) {
				progress += n
			})
			require.ErrorIs(t, err, tc.wantErr)
			require.Equal(t, tc.wantRetryable, merr.IsRetryableErr(err))
			require.Equal(t, tc.wantNonRetry, merr.IsNonRetryableErr(err))
			var gotSizeErr *objectstore.CopySizeError
			require.Equal(t, tc.wantSizeErr, errors.As(err, &gotSizeErr))
			if tc.wantSameSizeAs != nil {
				require.Same(t, tc.wantSameSizeAs, gotSizeErr)
			}
			require.Zero(t, report.CopiedBytes)
			require.Zero(t, progress)
			if tc.wantSizeErr {
				require.Equal(t, []string{item.DestinationPath}, report.CopiedPaths)
			} else {
				require.Empty(t, report.CopiedPaths)
			}
			require.ErrorIs(t, CopyObjectFiles(ctx, []FileCopy{item}, "src-bucket", "dst-bucket", store, make(chan struct{}, 1), nil), tc.wantErr)
		})
	}
}

func TestProjectNativeManifestFilesNilHandle(t *testing.T) {
	_, err := ProjectNativeManifestFiles(nil, `{"base_path":"root","ver":1}`)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}

func TestPrepareSegmentRangesSourceRootAndBareKeyOverlap(t *testing.T) {
	ctx := context.Background()

	t.Run("bare key empty snapshot rejects same-bucket overwrite", func(t *testing.T) {
		objects := make(map[string][]byte)
		metaPath := "files/snapshots/100/metadata/1.json"
		metaBytes, err := protojson.Marshal(&datapb.SnapshotMetadata{
			FormatVersion: format.SnapshotFormatVersion,
			SnapshotInfo:  &datapb.SnapshotInfo{Id: 1, CollectionId: 100, S3Location: metaPath},
			Collection:    &datapb.CollectionDescription{},
			Layout:        datapb.SnapshotLayout_SnapshotLayoutReferenced,
		})
		require.NoError(t, err)
		objects[metaPath] = metaBytes
		store := newMemoryObjectStore(objects)
		_, err = PrepareSegmentRanges(ctx, PrepareRangesRequest{
			Source:               store,
			Target:               store,
			SourceBucket:         "same-bucket",
			SourceRoot:           "files",
			SourceMetadataPath:   metaPath,
			ExpectedSnapshotID:   1,
			ExpectedCollectionID: 100,
			TargetBucket:         "same-bucket",
			TargetRoot:           "minio://minio:9000/same-bucket/files",
		})
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "overwrite its source")
	})

	t.Run("referenced snapshot uses explicit source root consistently", func(t *testing.T) {
		sourceObjects := make(map[string][]byte)
		targetObjects := make(map[string][]byte)
		metaPath := "other-root/snapshots/100/metadata/2.json"
		segManifest := `{"base_path":"legacy-root/insert_log/100/1/10","ver":1}`
		metaBytes, err := protojson.Marshal(&datapb.SnapshotMetadata{
			FormatVersion:         format.SnapshotFormatVersion,
			SnapshotInfo:          &datapb.SnapshotInfo{Id: 2, CollectionId: 100, S3Location: metaPath},
			Collection:            &datapb.CollectionDescription{},
			ManifestList:          []string{"other-root/snapshots/100/manifests/2/10.avro"},
			SegmentIds:            []int64{10},
			Storagev2ManifestList: []*datapb.StorageV2SegmentManifest{{SegmentId: 10, Manifest: segManifest}},
			Layout:                datapb.SnapshotLayout_SnapshotLayoutReferenced,
		})
		require.NoError(t, err)
		sourceObjects[metaPath] = metaBytes
		res, err := PrepareSegmentRanges(ctx, PrepareRangesRequest{
			Source:               newMemoryObjectStore(sourceObjects),
			Target:               newMemoryObjectStore(targetObjects),
			SourceBucket:         "src-bucket",
			SourceRoot:           "legacy-root",
			SourceMetadataPath:   metaPath,
			ExpectedSnapshotID:   2,
			ExpectedCollectionID: 100,
			TargetBucket:         "dst-bucket",
			TargetRoot:           "minio://minio:9000/dst-bucket/exports/out",
			Ranges: []RangeCopyResult{{
				SourceMetadataURI: metaPath,
				SnapshotID:        2,
				CollectionID:      100,
				TargetRoot:        "minio://minio:9000/dst-bucket/exports/out",
				SegmentStart:      0,
				SegmentEnd:        1,
				CopiedFiles:       1,
				TotalFiles:        1,
			}},
		})
		require.NoError(t, err)
		require.Equal(t, "minio://minio:9000/dst-bucket/exports/out/snapshots/100/metadata/2.json", res.MetadataURI)
		stagingBytes, ok := targetObjects[format.GetSnapshotStagingMetadataPath("exports/out")]
		require.True(t, ok)
		staged := &datapb.SnapshotMetadata{}
		require.NoError(t, protojson.Unmarshal(stagingBytes, staged))
		require.Len(t, staged.GetStoragev2ManifestList(), 1)
		require.JSONEq(t, `{"base_path":"exports/out/files/insert_log/100/1/10","ver":1}`, staged.GetStoragev2ManifestList()[0].GetManifest())
	})
}

func TestCopySnapshotSourceAndMetadataValidation(t *testing.T) {
	ctx := context.Background()

	t.Run("rejects bare relative source metadata URI", func(t *testing.T) {
		store := snapshotTestStore{}
		_, err := CopySnapshot(ctx, store, store, CopyRequest{
			SourceMetadataURI: "root/snapshots/100/metadata/1.json",
			TargetRoot:        "s3://bucket/exports/attempt-1",
		}, Options{Concurrency: 1})
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
	})

	t.Run("rejects mixing local source and remote target", func(t *testing.T) {
		store := snapshotTestStore{}
		_, err := CopySnapshot(ctx, store, store, CopyRequest{
			SourceMetadataURI: "/tmp/root/snapshots/100/metadata/1.json",
			TargetRoot:        "s3://bucket/exports/attempt-1",
		}, Options{Concurrency: 1})
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
	})

	t.Run("rejects mismatched metadata identity before copying", func(t *testing.T) {
		objects := make(map[string][]byte)
		metaBytes, err := protojson.Marshal(&datapb.SnapshotMetadata{
			FormatVersion: format.SnapshotFormatVersion,
			SnapshotInfo:  &datapb.SnapshotInfo{Id: 999, CollectionId: 100},
			Collection:    &datapb.CollectionDescription{},
			ManifestList:  []string{"src/snapshots/100/manifests/1/10.avro"},
			SegmentIds:    []int64{10},
			Layout:        datapb.SnapshotLayout_SnapshotLayoutReferenced,
		})
		require.NoError(t, err)
		objects["src/snapshots/100/metadata/1.json"] = metaBytes
		copied := false
		reader := newMemoryObjectStore(objects)
		target := snapshotTestStore{copy: func(context.Context, objectstore.CopyRequest) (int64, error) {
			copied = true
			return 0, nil
		}}
		_, err = CopySnapshot(ctx, reader, target, CopyRequest{
			SourceMetadataURI: "s3://src-bucket/src/snapshots/100/metadata/1.json",
			TargetRoot:        "s3://dst-bucket/exports/attempt-1",
		}, Options{Concurrency: 1})
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
		require.False(t, copied, "copy must not execute when metadata location disagrees with snapshot_info")
	})
}

func TestSnapshotExportFiles_BucketOverlap(t *testing.T) {
	for _, mode := range []string{"disjoint", "metadata", "literal metadata", "Avro", "data", "cross bucket"} {
		t.Run(mode, func(t *testing.T) {
			root := t.TempDir()
			target := path.Join(root, "backup")
			if mode == "literal metadata" {
				target += "?Version=1"
			}
			sourceRoot := path.Join(root, "source")
			if mode == "data" || mode == "cross bucket" {
				sourceRoot = path.Join(target, "files")
			}
			manifestDir, metadata := format.GetSnapshotPaths(target, 100, 1)
			snapshot := &snapshotData{
				SnapshotInfo:  &datapb.SnapshotInfo{Id: 1, CollectionId: 100},
				Collection:    &datapb.CollectionDescription{},
				MetadataPath:  path.Join(sourceRoot, "metadata.json"),
				ManifestPaths: []string{path.Join(sourceRoot, "1.avro")},
				Segments: []*datapb.SegmentDescription{{
					SegmentId: 1,
					Binlogs:   []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: path.Join(sourceRoot, "data")}}}},
				}},
			}
			switch mode {
			case "metadata", "literal metadata":
				snapshot.MetadataPath = metadata
			case "Avro":
				snapshot.ManifestPaths[0] = format.GetSegmentManifestPath(manifestDir, 1)
			}
			targetBucket := "source"
			if mode == "cross bucket" {
				targetBucket = "target"
			}
			srcIO := &objectStoreIO{bucket: "source", root: sourceRoot}
			dstIO := &objectStoreIO{bucket: targetBucket}
			items, _, _, err := planSnapshotExportFiles(context.Background(), srcIO, dstIO, snapshot, target, nil, nil, nil)
			if mode != "disjoint" && mode != "cross bucket" {
				require.ErrorContains(t, err, "overlaps source snapshot object")
				require.Nil(t, items)
				return
			}
			require.NoError(t, err)
			require.Len(t, items, 2)
			require.Equal(t, snapshot.Segments[0].Binlogs[0].Binlogs[0].LogPath, items[0].SourcePath)
			require.Equal(t, path.Join(target, "files/data"), items[0].DestinationPath)
		})
	}
}

func TestSnapshotExportFiles_InvalidInputs(t *testing.T) {
	for _, mode := range []string{"nil snapshot", "nil info", "nil collection", "nil segment", "nil index", "nil source", "nil target", "external collection", "foreign target", "empty root", "missing bundle root", "manifest count", "foreign Avro"} {
		t.Run(mode, func(t *testing.T) {
			root := t.TempDir()
			srcIO := &objectStoreIO{bucket: "bucket", root: root}
			dstIO := &objectStoreIO{bucket: "bucket", root: root}
			snapshot := &snapshotData{SnapshotInfo: &datapb.SnapshotInfo{Id: 1, CollectionId: 100}, Collection: &datapb.CollectionDescription{}}
			target := path.Join(root, "export")
			switch mode {
			case "nil snapshot":
				snapshot = nil
			case "nil info":
				snapshot.SnapshotInfo = nil
			case "nil collection":
				snapshot.Collection = nil
			case "nil segment":
				snapshot.Segments = []*datapb.SegmentDescription{nil}
			case "nil index":
				snapshot.Indexes = []*indexpb.IndexInfo{nil}
			case "nil source":
				srcIO = nil
			case "nil target":
				dstIO = nil
			case "external collection":
				snapshot.Collection.Schema = &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{ExternalField: "source_id"}}}
			case "foreign target":
				target = "s3://other/export"
			case "empty root":
				target = "/"
			case "missing bundle root":
				snapshot.Layout = datapb.SnapshotLayout_SnapshotLayoutSelfContained
			case "manifest count":
				snapshot.Segments = []*datapb.SegmentDescription{{SegmentId: 1}}
			case "foreign Avro":
				snapshot.Segments = []*datapb.SegmentDescription{{SegmentId: 1}}
				snapshot.ManifestPaths = []string{"s3://other/1.avro"}
			}
			items, _, _, err := planSnapshotExportFiles(context.Background(), srcIO, dstIO, snapshot, target, nil, nil, nil)
			require.Error(t, err)
			require.Nil(t, items, "invalid preparation must never return a usable copy list")
		})
	}
}

func TestSnapshotExportMetadata_RequiresCompleteMetadata(t *testing.T) {
	err := prepareSnapshotExportMetadata(context.Background(), &objectStoreIO{}, &snapshotData{}, nil)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}

func TestSnapshotExportManifest_V6PathsAndIndexMarker(t *testing.T) {
	for _, mode := range []string{"legacy", "V3 unknown", "V3 empty", "V3 indexes", "invalid path", "encode failure"} {
		t.Run(mode, func(t *testing.T) {
			logs := func() []*datapb.FieldBinlog {
				return []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: "source/data"}, {LogPath: ""}}}}
			}
			segment := &datapb.SegmentDescription{
				SegmentId: 1, Binlogs: logs(), Deltalogs: logs(), Statslogs: logs(), Bm25Statslogs: logs(),
				IndexFiles:        []*indexpb.IndexFilePathInfo{{IndexFilePaths: []string{"s3://bucket/source/index", "source-sibling/index"}}},
				TextIndexFiles:    map[int64]*datapb.TextIndexStats{1: {Files: []string{"source/text"}}},
				JsonKeyIndexFiles: map[int64]*datapb.JsonKeyStats{2: {Files: []string{"source/json"}}},
			}
			if strings.HasPrefix(mode, "V3") {
				segment.StorageVersion = storageV3
				segment.Binlogs[0].Binlogs[0].LogPath = "legacy/insert/placeholder"
				segment.TextIndexFiles[1].Files = []string{"source/text", "manifest-owned/text", "relative.v3"}
				switch mode {
				case "V3 empty":
					segment.ManifestHasIndex = proto.Bool(false)
				case "V3 indexes":
					segment.ManifestHasIndex = proto.Bool(true)
				}
			} else if mode == "invalid path" {
				segment.Deltalogs[0].Binlogs[0].LogPath = "source/../outside"
			} else if mode == "encode failure" {
				defer mockey.Mock(format.MarshalSegmentManifest).Return(nil, merr.ErrServiceUnavailable).Build().UnPatch()
			}
			before := proto.Clone(segment)
			data, err := marshalSnapshotExportManifest(segment, "source", "target")
			require.True(t, proto.Equal(before, segment))
			if mode == "invalid path" || mode == "encode failure" {
				require.Error(t, err)
				require.Nil(t, data)
				if mode == "encode failure" {
					require.ErrorIs(t, err, merr.ErrServiceUnavailable)
				}
				return
			}
			require.NoError(t, err)
			exported, err := format.ParseSegmentManifest(data, format.SnapshotFormatVersion)
			require.NoError(t, err)
			require.Equal(t, []string{"target/files/index", "target/files/source-sibling/index"}, exported.GetIndexFiles()[0].IndexFilePaths)
			for _, fieldLogs := range [][]*datapb.FieldBinlog{exported.Deltalogs, exported.Statslogs, exported.Bm25Statslogs} {
				require.Equal(t, "target/files/data", fieldLogs[0].Binlogs[0].LogPath)
				require.Empty(t, fieldLogs[0].Binlogs[1].LogPath)
			}
			if mode == "legacy" {
				require.Equal(t, "target/files/data", exported.Binlogs[0].Binlogs[0].LogPath)
				require.Equal(t, []string{"target/files/text"}, exported.TextIndexFiles[1].Files)
				require.Equal(t, []string{"target/files/json"}, exported.JsonKeyIndexFiles[2].Files)
			} else {
				require.Empty(t, exported.Binlogs)
				require.Equal(t, mode != "V3 empty", exported.GetManifestHasIndex())
				require.Equal(t, []string{"target/files/text", "manifest-owned/text", "relative.v3"}, exported.TextIndexFiles[1].Files)
				require.Equal(t, []string{"source/json"}, exported.JsonKeyIndexFiles[2].Files)
			}
		})
	}
	t.Run("V3 empty sourceRoot and invalid text path", func(t *testing.T) {
		seg := &datapb.SegmentDescription{
			SegmentId:      2,
			StorageVersion: storageV3,
			TextIndexFiles: map[int64]*datapb.TextIndexStats{
				1: {Files: []string{"insert_log/100/1/2/_stats/text_index.1/0", "manifest-owned/text", ""}},
			},
		}
		data, err := marshalSnapshotExportManifest(seg, "", "target")
		require.NoError(t, err)
		exported, err := format.ParseSegmentManifest(data, format.SnapshotFormatVersion)
		require.NoError(t, err)
		require.Equal(t, []string{
			"target/files/insert_log/100/1/2/_stats/text_index.1/0",
			"manifest-owned/text",
			"",
		}, exported.GetTextIndexFiles()[1].GetFiles())

		seg.TextIndexFiles[1].Files = []string{"source/../outside"}
		_, err = marshalSnapshotExportManifest(seg, "source", "target")
		require.Error(t, err)
	})
}

func TestSnapshotExportSegment_RequiresOneSegment(t *testing.T) {
	for _, segments := range [][]*datapb.SegmentDescription{nil, {nil}, {{SegmentId: 1}, {SegmentId: 2}}} {
		err := copySnapshotExportSegment(context.Background(), "", nil, &snapshotData{Segments: segments}, "", "", nil, nil, nil)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
	}
}

func TestSnapshotExportShard_CanceledAfterManifestWrites(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	objects := make(map[string][]byte)
	store := newMemoryObjectStore(objects)
	targetIO := &objectStoreIO{bucket: "dst", root: "target", store: store, reader: store}
	snapshot := &snapshotData{SnapshotInfo: &datapb.SnapshotInfo{Id: 1, CollectionId: 100}, Segments: []*datapb.SegmentDescription{{SegmentId: 1}}}
	manifestDir, _ := format.GetSnapshotPaths("target", 100, 1)
	destination := format.GetSegmentManifestPath(manifestDir, 1)
	var original func(context.Context, []FileCopy, chan struct{}, func(context.Context, FileCopy) error) error
	calls := 0
	defer mockey.Mock(CopyFiles).Origin(&original).To(func(ctx context.Context, items []FileCopy, permits chan struct{}, copyFn func(context.Context, FileCopy) error) error {
		err := original(ctx, items, permits, copyFn)
		calls++
		if calls == 2 {
			// Exercise cancellation immediately after the last executor has drained
			// and checked its context, but before the shard publishes completion.
			cancel()
		}
		return err
	}).Build().UnPatch()
	err := copySnapshotExportSegment(ctx, "src", []FileCopy{{SourcePath: "source/1.avro", DestinationPath: destination, IsMetadata: true}},
		snapshot, "source", "target", targetIO, make(chan struct{}, 1), nil)
	require.ErrorIs(t, err, context.Canceled)
	_, exists := objects[destination]
	require.True(t, exists, "confirmed Avro writes do not override cancellation")
}

func TestSnapshotSegmentVisitorValidation(t *testing.T) {
	for _, kind := range []string{"unbuffered", "duplicate native mapping", "rebase descriptor", "invalid path", "outside bundle", "cancel after read"} {
		t.Run(kind, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			snapshot := &snapshotData{
				ManifestPaths: []string{"bundle/snapshots/100/manifests/1/1.avro"},
				MetadataPath:  "bundle/snapshots/100/metadata/1.json",
				SegmentIDs:    []int64{1},
			}
			segment := &datapb.SegmentDescription{SegmentId: 1}
			permits := make(chan struct{}, 1)
			rebase := false
			switch kind {
			case "unbuffered":
				permits = make(chan struct{})
			case "duplicate native mapping":
				snapshot.StorageManifests = []*datapb.StorageV2SegmentManifest{
					{SegmentId: 1, Manifest: "a"}, {SegmentId: 1, Manifest: "b"},
				}
			case "rebase descriptor":
				segment.ManifestPath = "{invalid-descriptor"
				rebase = true
			case "invalid path":
				segment.Deltalogs = []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: "../escape"}}}}
			case "outside bundle":
				snapshot.Layout = datapb.SnapshotLayout_SnapshotLayoutSelfContained
				segment.Deltalogs = []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: "outside/delta"}}}}
			}
			defer mockey.Mock((*snapshotReader).readSegmentManifest).To(func(context.Context, string, int) (*datapb.SegmentDescription, error) {
				if kind == "cancel after read" {
					cancel()
				}
				return segment, nil
			}).Build().UnPatch()
			visits := 0
			err := newSnapshotReader(nil, permits).visitSnapshotSegments(
				ctx, snapshot, "old", "bundle", rebase,
				func(context.Context, *snapshotData) error { visits++; return nil })
			require.Error(t, err)
			require.Zero(t, visits, "invalid segment must not enter the copy stage")
			require.Empty(t, permits)
		})
	}
}

func TestSnapshotSegmentVisitorCancellationWhileWaitingForPermit(t *testing.T) {
	// An occupied permit must remain owned by the other operation on cancellation.
	permits := make(chan struct{}, 1)
	permits <- struct{}{}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	snapshot := &snapshotData{ManifestPaths: []string{"1.avro"}}
	err := newSnapshotReader(nil, permits).visitSnapshotSegments(
		ctx, snapshot, "", "", false,
		func(context.Context, *snapshotData) error {
			t.Error("copy must not start without a read permit")
			return nil
		})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Len(t, permits, 1)
}

func TestCopySnapshotBoundaryAndCompatibilityRegressions(t *testing.T) {
	ctx := context.Background()

	t.Run("CopySnapshot writes canonical snake_case metadata JSON and handles wrapped NoSuchKey / fs.ErrNotExist", func(t *testing.T) {
		for _, missingErr := range []error{
			fmt.Errorf("wrapped s3 read: %w", minio.ErrorResponse{Code: "NoSuchKey", Message: "missing"}),
			fmt.Errorf("local read: %w", fs.ErrNotExist),
		} {
			srcObjects := make(map[string][]byte)
			dstObjects := make(map[string][]byte)
			metaPath := "src/snapshots/100/metadata/1.json"
			manifestPath := "src/snapshots/100/manifests/1/10.avro"
			segBytes, err := format.MarshalSegmentManifest(&datapb.SegmentDescription{
				SegmentId: 10,
				Binlogs:   []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: "src/data/1"}}}},
			})
			require.NoError(t, err)
			srcObjects[manifestPath] = segBytes
			srcObjects["src/data/1"] = []byte("rows")
			metaBytes, err := format.MarshalSnapshotMetadata(&datapb.SnapshotMetadata{
				FormatVersion: format.SnapshotFormatVersion,
				SnapshotInfo:  &datapb.SnapshotInfo{Id: 1, CollectionId: 100, S3Location: "s3://src-bucket/" + metaPath},
				Collection:    &datapb.CollectionDescription{},
				ManifestList:  []string{manifestPath},
				SegmentIds:    []int64{10},
				Layout:        datapb.SnapshotLayout_SnapshotLayoutReferenced,
			})
			require.NoError(t, err)
			srcObjects[metaPath] = metaBytes

			target := snapshotTestStore{
				read: func(_ context.Context, o objectstore.Object) ([]byte, error) {
					b, ok := dstObjects[o.Key]
					if !ok {
						return nil, missingErr
					}
					return append([]byte(nil), b...), nil
				},
				write: func(_ context.Context, o objectstore.Object, b []byte) error {
					dstObjects[o.Key] = append([]byte(nil), b...)
					return nil
				},
				copy: func(_ context.Context, req objectstore.CopyRequest) (int64, error) {
					b, ok := srcObjects[req.Source.Key]
					if !ok {
						return 0, missingErr
					}
					dstObjects[req.Destination.Key] = append([]byte(nil), b...)
					return int64(len(b)), nil
				},
			}

			res, err := CopySnapshot(ctx, newMemoryObjectStore(srcObjects), target, CopyRequest{
				SourceMetadataURI: "s3://src-bucket/" + metaPath,
				TargetRoot:        "s3://dst-bucket/export",
			}, Options{Concurrency: 2})
			require.NoError(t, err)
			published, ok := dstObjects["export/snapshots/100/metadata/1.json"]
			require.True(t, ok)
			var raw map[string]any
			require.NoError(t, json.Unmarshal(published, &raw))
			require.Contains(t, raw, "format_version")
			require.Contains(t, raw, "manifest_list")
			require.NotContains(t, raw, "formatVersion")
			require.NotContains(t, raw, "manifestList")
			require.Equal(t, "s3://dst-bucket/export/snapshots/100/metadata/1.json", res.MetadataURI)
		}
	})

	t.Run("CopySnapshot rejects repeated path separators in source URI before reading", func(t *testing.T) {
		readCalled := false
		store := snapshotTestStore{read: func(context.Context, objectstore.Object) ([]byte, error) {
			readCalled = true
			return nil, merr.ErrServiceInternal
		}}
		_, err := CopySnapshot(ctx, store, store, CopyRequest{
			SourceMetadataURI: "s3://src-bucket/a//b/snapshots/100/metadata/1.json",
			TargetRoot:        "s3://dst-bucket/export",
		}, Options{Concurrency: 1})
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.False(t, readCalled)
	})

	t.Run("CopySnapshot rejects full-URI binlog referencing different endpoint with same bucket", func(t *testing.T) {
		srcObjects := make(map[string][]byte)
		metaPath := "src/snapshots/100/metadata/1.json"
		manifestPath := "src/snapshots/100/manifests/1/10.avro"
		segBytes, err := format.MarshalSegmentManifest(&datapb.SegmentDescription{
			SegmentId: 10,
			Binlogs:   []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: "minio://host-b:9000/shared-bucket/src/data/1"}}}},
		})
		require.NoError(t, err)
		srcObjects[manifestPath] = segBytes
		srcObjects["src/data/1"] = []byte("wrong-endpoint-data")
		metaBytes, err := format.MarshalSnapshotMetadata(&datapb.SnapshotMetadata{
			FormatVersion: format.SnapshotFormatVersion,
			SnapshotInfo:  &datapb.SnapshotInfo{Id: 1, CollectionId: 100, S3Location: "minio://host-a:9000/shared-bucket/" + metaPath},
			Collection:    &datapb.CollectionDescription{},
			ManifestList:  []string{manifestPath},
			SegmentIds:    []int64{10},
			Layout:        datapb.SnapshotLayout_SnapshotLayoutReferenced,
		})
		require.NoError(t, err)
		srcObjects[metaPath] = metaBytes

		copied := false
		target := snapshotTestStore{copy: func(context.Context, objectstore.CopyRequest) (int64, error) {
			copied = true
			return 1, nil
		}}
		_, err = CopySnapshot(ctx, newMemoryObjectStore(srcObjects), target, CopyRequest{
			SourceMetadataURI: "minio://host-a:9000/shared-bucket/" + metaPath,
			TargetRoot:        "minio://host-a:9000/dst-bucket/export",
		}, Options{Concurrency: 1})
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
		require.False(t, copied)
	})
}

func TestRangeAPIBoundaryValidation(t *testing.T) {
	ctx := context.Background()
	ioCalled := false
	store := snapshotTestStore{
		read: func(context.Context, objectstore.Object) ([]byte, error) {
			ioCalled = true
			return nil, merr.ErrServiceInternal
		},
		write: func(context.Context, objectstore.Object, []byte) error {
			ioCalled = true
			return merr.ErrServiceInternal
		},
	}

	t.Run("PrepareSegmentRanges rejects TargetRoot bucket mismatch before I/O", func(t *testing.T) {
		ioCalled = false
		_, err := PrepareSegmentRanges(ctx, PrepareRangesRequest{
			Source:             store,
			Target:             store,
			SourceBucket:       "src-bucket",
			SourceMetadataPath: "s3://src-bucket/root/snapshots/100/metadata/1.json",
			TargetBucket:       "bucket-b",
			TargetRoot:         "s3://bucket-a/export",
		})
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.False(t, ioCalled)
	})

	t.Run("CopySegmentRange rejects SourceMetadataPath bucket mismatch and nil permits before I/O", func(t *testing.T) {
		ioCalled = false
		_, err := CopySegmentRange(ctx, RangeCopyRequest{
			Source:             store,
			Target:             store,
			SourceBucket:       "bucket-b",
			SourceMetadataPath: "s3://bucket-a/root/snapshots/100/metadata/1.json",
			TargetBucket:       "dst-bucket",
			TargetRoot:         "s3://dst-bucket/export",
			Permits:            make(chan struct{}, 1),
		})
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.False(t, ioCalled)

		_, err = CopySegmentRange(ctx, RangeCopyRequest{
			Source:             store,
			Target:             store,
			SourceBucket:       "bucket-a",
			SourceMetadataPath: "s3://bucket-a/root/snapshots/100/metadata/1.json",
			TargetBucket:       "dst-bucket",
			TargetRoot:         "s3://dst-bucket/export",
			Permits:            nil,
		})
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.False(t, ioCalled)
	})

	t.Run("PrepareSegmentRanges rejects empty external collection snapshot", func(t *testing.T) {
		srcObjects := make(map[string][]byte)
		metaPath := "root/snapshots/100/metadata/1.json"
		metaBytes, err := format.MarshalSnapshotMetadata(&datapb.SnapshotMetadata{
			FormatVersion: format.SnapshotFormatVersion,
			SnapshotInfo:  &datapb.SnapshotInfo{Id: 1, CollectionId: 100, S3Location: metaPath},
			Collection: &datapb.CollectionDescription{
				Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{ExternalField: "col"}}},
			},
			Layout: datapb.SnapshotLayout_SnapshotLayoutReferenced,
		})
		require.NoError(t, err)
		srcObjects[metaPath] = metaBytes
		_, err = PrepareSegmentRanges(ctx, PrepareRangesRequest{
			Source:             newMemoryObjectStore(srcObjects),
			Target:             newMemoryObjectStore(make(map[string][]byte)),
			SourceBucket:       "src-bucket",
			SourceRoot:         "root",
			SourceMetadataPath: metaPath,
			TargetBucket:       "dst-bucket",
			TargetRoot:         "s3://dst-bucket/export",
		})
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
	})
}

func TestPrepareSnapshotExportMetadataClearsIndexFilesFromManifestForPortableV6(t *testing.T) {
	ctx := t.Context()
	objects := make(map[string][]byte)
	store := newMemoryObjectStore(objects)
	targetIO := &objectStoreIO{reader: store, store: store, bucket: "dst"}
	baseSnapshot := &snapshotData{
		SnapshotInfo:           &datapb.SnapshotInfo{Id: 7, CollectionId: 10, Name: "summary_export"},
		Collection:             &datapb.CollectionDescription{Schema: &schemapb.CollectionSchema{Name: "c"}},
		BuildIDs:               []int64{501},
		IndexFilesFromManifest: true,
	}

	avroURI := "avro/snapshots/10/metadata/7.json"
	avroPlan := &snapshotExportPlan{
		TargetRoot:    "avro",
		MetadataURI:   avroURI,
		ManifestPaths: []string{"avro/snapshots/10/manifests/100.avro"},
		StorageManifests: []*datapb.StorageV2SegmentManifest{
			{
				SegmentId: 100,
				Manifest:  "avro/files/10/1/100/_metadata/manifest-1",
			},
		},
	}
	require.NoError(t, prepareSnapshotExportMetadata(ctx, targetIO, baseSnapshot, avroPlan))
	avroBytes, err := targetIO.Read(ctx, format.GetSnapshotStagingMetadataPath(avroPlan.TargetRoot))
	require.NoError(t, err)
	avroMeta, err := format.ParseSnapshotMetadata(avroBytes)
	require.NoError(t, err)
	require.False(t, avroMeta.GetIndexFilesFromManifest(), "portable V6 export materializes explicit IndexFiles and clears IndexFilesFromManifest")
}

func TestListSnapshotExportFiles_DuplicateInlineIndex(t *testing.T) {
	const base = "root/insert_log/100/1/10"
	segment := &datapb.SegmentDescription{
		SegmentId: 10, PartitionId: 1, StorageVersion: storageV3, ManifestHasIndex: proto.Bool(true),
		ManifestPath: storagev2.MarshalManifestPath(base, 1),
	}
	snapshot := &snapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{CollectionId: 100},
		Segments:     []*datapb.SegmentDescription{segment},
		Indexes:      []*indexpb.IndexInfo{{IndexID: 7, FieldID: 101, IndexName: "vec"}},
		StorageManifests: []*datapb.StorageV2SegmentManifest{{
			SegmentId: 10, Manifest: segment.ManifestPath, SegmentMeta: &datapb.SnapshotSegmentMeta{ManifestHasIndex: true},
		}},
	}
	entry := storagev2.ManifestIndexInfo{
		IndexID: 7, FieldID: 101, IndexName: "vec", IndexType: "FLAT", BuildID: 70, IndexVersion: 1,
		IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED,
		Path:                  base + "/_index/70/1", IndexFileKeys: []string{"idx"},
	}
	read := func(context.Context, string) (*format.NativeManifestFiles, error) {
		return &format.NativeManifestFiles{
			ManifestFile: storagev2.ManifestObjectPath(base, 1), Indexes: []storagev2.ManifestIndexInfo{entry, entry},
		}, nil
	}
	_, _, _, err := listSnapshotExportFiles(t.Context(), snapshot, "root", "export", "src", nil, read, nil)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.ErrorContains(t, err, "invalid index identity")
	require.Empty(t, segment.IndexFiles, "a rejected inventory must not publish partial index files")
}

func TestCopySegmentRange_LegacyReadManifestStillReadsInlineStats(t *testing.T) {
	ctx := t.Context()
	srcObjects := make(map[string][]byte)
	dstObjects := make(map[string][]byte)

	metaPath := "root/snapshots/100/metadata/7.json"
	segBase := "root/insert_log/100/1/10"
	manifestFile := segBase + "/_metadata/manifest-1"
	dataFile := segBase + "/data.parquet"
	textFile := "root/text_log/100/1/10/101/idx"
	srcObjects[manifestFile] = []byte("manifest-bytes")
	srcObjects[dataFile] = []byte("parquet-bytes")
	srcObjects[textFile] = []byte("text-index-bytes")

	descriptor := storagev2.MarshalManifestPath(segBase, 1)
	metaBytes, err := format.MarshalSnapshotMetadata(&datapb.SnapshotMetadata{
		FormatVersion: format.SnapshotFormatVersion,
		SnapshotInfo:  &datapb.SnapshotInfo{Id: 7, CollectionId: 100, Name: "inline_stats", S3Location: metaPath},
		Collection:    &datapb.CollectionDescription{VirtualChannelNames: []string{"ch0"}},
		SegmentIds:    []int64{10},
		BuildIds:      []int64{501},
		Layout:        datapb.SnapshotLayout_SnapshotLayoutReferenced,
		Storagev2ManifestList: []*datapb.StorageV2SegmentManifest{
			{
				SegmentId: 10,
				Manifest:  descriptor,
				SegmentMeta: &datapb.SnapshotSegmentMeta{
					PartitionId:       1,
					SegmentLevel:      datapb.SegmentLevel_L1,
					ChannelIndex:      proto.Int32(0),
					NumOfRows:         10,
					TextIndexBuildIds: map[int64]int64{101: 501},
				},
			},
		},
	})
	require.NoError(t, err)
	srcObjects[metaPath] = metaBytes

	statsReaderCalled := false
	defer mockey.Mock(readManifestBytes).To(func(_ context.Context, _ *objectStoreIO, _, _, _ string, includeStats bool) (*format.NativeManifestFiles, error) {
		require.True(t, includeStats, "CopySegmentRange default stats reader must decode with includeStats=true")
		statsReaderCalled = true
		return &format.NativeManifestFiles{
			ManifestFile: manifestFile,
			ColumnFiles:  []string{dataFile},
			TextIndexStats: map[int64]*datapb.TextIndexStats{
				101: {FieldID: 101, BuildID: 501, Files: []string{textFile}},
			},
		}, nil
	}).Build().UnPatch()

	dstStore := newMemoryObjectStore(dstObjects)
	var copiedKeys []string
	dstStore.copy = func(_ context.Context, req objectstore.CopyRequest) (int64, error) {
		b, ok := srcObjects[req.Source.Key]
		if !ok {
			return 0, merr.WrapErrIoKeyNotFound(req.Source.Key)
		}
		dstObjects[req.Destination.Key] = append([]byte(nil), b...)
		copiedKeys = append(copiedKeys, req.Source.Key)
		return int64(len(b)), nil
	}

	legacyReaderCalled := false
	res, err := CopySegmentRange(ctx, RangeCopyRequest{
		Source:             newMemoryObjectStore(srcObjects),
		Target:             dstStore,
		SourceBucket:       "src-bucket",
		SourceRoot:         "root",
		SourceMetadataPath: metaPath,
		TargetBucket:       "dst-bucket",
		TargetRoot:         "s3://dst-bucket/dst",
		SegmentStart:       0,
		SegmentEnd:         1,
		Permits:            make(chan struct{}, 1),
		// Legacy caller sets only ReadManifest (without stats) and omits ReadManifestWithStats.
		ReadManifest: func(context.Context, string) (*format.NativeManifestFiles, error) {
			legacyReaderCalled = true
			return &format.NativeManifestFiles{
				ManifestFile: manifestFile,
				ColumnFiles:  []string{dataFile},
			}, nil
		},
	})
	require.NoError(t, err)
	require.Greater(t, res.CopiedFiles, int64(0))
	require.True(t, statsReaderCalled, "inline V3 segment with text stats must use default stats-capable manifest reader")
	require.False(t, legacyReaderCalled, "legacy stats-free ReadManifest must not be reused as ReadManifestWithStats")
	manifestDir, _ := format.GetSnapshotPaths("dst", 100, 7)
	exportedBytes, ok := dstObjects[format.GetSegmentManifestPath(manifestDir, 10)]
	require.True(t, ok, "inline V3 segment must materialize portable V6 .avro manifest")
	exported, err := format.ParseSegmentManifest(exportedBytes, format.SnapshotFormatVersion)
	require.NoError(t, err)
	require.Equal(t, []string{"dst/files/text_log/100/1/10/101/idx"}, exported.GetTextIndexFiles()[101].GetFiles())
	require.Equal(t, int64(501), exported.GetTextIndexFiles()[101].GetBuildID())
	_ = copiedKeys
}

// Compactions before #57830 gave every output segment the same text index
// build ID, so an export must accept one build ID in several segments.
func TestExportSegmentsSharingTextBuildID(t *testing.T) {
	ctx := t.Context()
	const (
		metaPath   = "root/snapshots/100/metadata/7.json"
		targetRoot = "s3://dst-bucket/dst"
		sharedID   = int64(501)
	)
	segmentBase := func(id int64) string { return fmt.Sprintf("root/insert_log/100/1/%d", id) }
	textFile := func(id int64) string { return segmentBase(id) + "/_stats/text_index.101/idx" }

	srcObjects := make(map[string][]byte)
	manifests := make(map[string]*format.NativeManifestFiles)
	metadata := &datapb.SnapshotMetadata{
		FormatVersion:          format.SnapshotFormatVersion,
		SnapshotInfo:           &datapb.SnapshotInfo{Id: 7, CollectionId: 100, Name: "shared_text_build", S3Location: metaPath},
		Collection:             &datapb.CollectionDescription{VirtualChannelNames: []string{"ch0"}},
		SegmentIds:             []int64{10, 11},
		BuildIds:               []int64{sharedID},
		Layout:                 datapb.SnapshotLayout_SnapshotLayoutReferenced,
		IndexFilesFromManifest: true,
	}
	for _, id := range metadata.GetSegmentIds() {
		descriptor := storagev2.MarshalManifestPath(segmentBase(id), 1)
		files := &format.NativeManifestFiles{
			ManifestFile: segmentBase(id) + "/_metadata/manifest-1",
			ColumnFiles:  []string{segmentBase(id) + "/data.parquet"},
			StatsFiles:   []string{textFile(id)},
			TextIndexStats: map[int64]*datapb.TextIndexStats{
				101: {FieldID: 101, BuildID: sharedID, Files: []string{textFile(id)}},
			},
		}
		manifests[descriptor] = files
		for _, key := range []string{files.ManifestFile, files.ColumnFiles[0], textFile(id)} {
			srcObjects[key] = []byte(key)
		}
		metadata.Storagev2ManifestList = append(metadata.Storagev2ManifestList, &datapb.StorageV2SegmentManifest{
			SegmentId: id,
			Manifest:  descriptor,
			SegmentMeta: &datapb.SnapshotSegmentMeta{
				PartitionId:       1,
				SegmentLevel:      datapb.SegmentLevel_L1,
				ChannelIndex:      proto.Int32(0),
				NumOfRows:         10,
				TextIndexBuildIds: map[int64]int64{101: sharedID},
			},
		})
	}
	metaBytes, err := format.MarshalSnapshotMetadata(metadata)
	require.NoError(t, err)
	srcObjects[metaPath] = metaBytes
	readManifest := func(_ context.Context, descriptor string) (*format.NativeManifestFiles, error) {
		return manifests[descriptor], nil
	}

	for name, ranges := range map[string][][2]int64{
		"one range":  {{0, 2}},
		"two ranges": {{0, 1}, {1, 2}},
	} {
		t.Run(name, func(t *testing.T) {
			dstObjects := make(map[string][]byte)
			var mu sync.Mutex
			target := newMemoryObjectStore(dstObjects)
			write := target.write
			target.write = func(ctx context.Context, o objectstore.Object, b []byte) error {
				mu.Lock()
				defer mu.Unlock()
				return write(ctx, o, b)
			}
			target.copy = func(ctx context.Context, req objectstore.CopyRequest) (int64, error) {
				b, ok := srcObjects[req.Source.Key]
				if !ok {
					return 0, merr.WrapErrIoKeyNotFound(req.Source.Key)
				}
				return int64(len(b)), target.write(ctx, req.Destination, b)
			}
			prepare := PrepareRangesRequest{
				Source:             newMemoryObjectStore(srcObjects),
				Target:             target,
				SourceBucket:       "src-bucket",
				SourceRoot:         "root",
				SourceMetadataPath: metaPath,
				TargetBucket:       "dst-bucket",
				TargetRoot:         targetRoot,
			}
			for _, r := range ranges {
				res, err := CopySegmentRange(ctx, RangeCopyRequest{
					Source:                prepare.Source,
					Target:                target,
					SourceBucket:          prepare.SourceBucket,
					SourceRoot:            prepare.SourceRoot,
					SourceMetadataPath:    metaPath,
					TargetBucket:          prepare.TargetBucket,
					TargetRoot:            targetRoot,
					SegmentStart:          r[0],
					SegmentEnd:            r[1],
					Permits:               make(chan struct{}, 2),
					ReadManifest:          readManifest,
					ReadManifestWithStats: readManifest,
				})
				require.NoError(t, err)
				require.Equal(t, []int64{sharedID}, res.ResolvedBuildIDs)
				prepare.Ranges = append(prepare.Ranges, *res)
			}
			_, err := PrepareSegmentRanges(ctx, prepare)
			require.NoError(t, err)

			staged, err := format.ParseSnapshotMetadata(dstObjects[format.GetSnapshotStagingMetadataPath("dst")])
			require.NoError(t, err)
			require.Equal(t, []int64{sharedID}, staged.GetBuildIds())
			manifestDir, _ := format.GetSnapshotPaths("dst", 100, 7)
			for _, id := range metadata.GetSegmentIds() {
				segment, err := format.ParseSegmentManifest(dstObjects[format.GetSegmentManifestPath(manifestDir, id)], format.SnapshotFormatVersion)
				require.NoError(t, err)
				text := segment.GetTextIndexFiles()[101]
				require.Equal(t, sharedID, text.GetBuildID())
				require.Len(t, text.GetFiles(), 1)
				require.Equal(t, textFile(id), string(dstObjects[text.GetFiles()[0]]), "each segment must keep its own text index file")
			}

			// Sharing an ID must not hide one that is missing or unknown.
			last := &prepare.Ranges[len(prepare.Ranges)-1]
			last.ResolvedBuildIDs = []int64{sharedID, 999}
			_, err = PrepareSegmentRanges(ctx, prepare)
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
			require.ErrorContains(t, err, "unexpected build 999")
			for i := range prepare.Ranges {
				prepare.Ranges[i].ResolvedBuildIDs = nil
			}
			_, err = PrepareSegmentRanges(ctx, prepare)
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
			require.ErrorContains(t, err, "snapshot build 501 is missing")
		})
	}
}
