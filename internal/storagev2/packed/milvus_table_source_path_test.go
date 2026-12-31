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

package packed

import (
	"context"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	snapshotio "github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// The source snapshot lives in bucket "snapshots" behind endpoint storage:9000.
var milvusTableTestExtfs = ExternalSpecContext{
	CollectionID: 42,
	Source:       "s3://snapshots/metadata/v1.json",
	Spec: `{"format":"milvus-table","extfs":{"cloud_provider":"minio","endpoint_url":"http://storage:9000",` +
		`"region":"us-east-1","access_key_id":"ak","access_key_value":"sk"}}`,
}

const milvusTableTestExternalPrefix = "s3://storage:9000/snapshots/"

func TestCheckMilvusTableExternalPath(t *testing.T) {
	for _, tc := range []struct {
		path     string
		external bool
	}{
		{path: "s3://storage:9000/snapshots/files/insert_log/1/2/3", external: true},
		{path: "minio://storage:9000/snapshots/files/insert_log/1/2/3", external: true},
		{path: "s3:///snapshots/files/insert_log/1/2/3", external: true},
		{path: "/var/lib/milvus/data/insert_log/1/2/3"},
		{path: "files/insert_log/1/2/3"},
		{path: "../files/insert_log/1/2/3"},
		{path: ""},
		// milvus-storage cannot parse it as a URI and treats it as a path.
		{path: "s3://storage:9000/snapshots/files/insert_log/1 2"},
		// milvus-storage rejects these as storage URIs; a manifest reader
		// would join them under the manifest base path.
		{path: "s3://snapshots//files/delta_log/1/2/20/7"},
		{path: "s3://snapshots/%2Ffiles/delta_log/1/2/20/7"},
		{path: "s3://h//../../files/_delta/7"},
		{path: "s3://snapshots"},
		// The key starts with '/', so stripping the bucket leaves an
		// absolute path.
		{path: "s3://storage:9000/snapshots//files/delta_log/1/2/20/7"},
		{path: "s3://storage:9000/snapshots/%2Ffiles/delta_log/1/2/20/7"},
	} {
		t.Run(tc.path, func(t *testing.T) {
			err := checkMilvusTableExternalPath(tc.path, tc.path)
			if tc.external {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.ErrorContains(t, err, "external source storage")
		})
	}
}

func milvusTableTestSnapshot(t *testing.T, manifestPath string, basePath string) []byte {
	t.Helper()
	metadata := &datapb.SnapshotMetadata{
		FormatVersion: snapshotio.SnapshotFormatVersion,
		ManifestList:  []string{manifestPath},
		Storagev2ManifestList: []*datapb.StorageV2SegmentManifest{{
			SegmentId: 10,
			Manifest:  MarshalManifestPath(basePath, 2),
		}},
	}
	data, err := protojson.MarshalOptions{UseProtoNames: true}.Marshal(metadata)
	require.NoError(t, err)
	return data
}

func milvusTableTestSegment(t *testing.T, segment *datapb.SegmentDescription) []byte {
	t.Helper()
	data, err := snapshotio.MarshalSegmentManifest(segment)
	require.NoError(t, err)
	return data
}

// exploreMilvusTableTestSource explores a snapshot served by a fake external
// store and returns the paths the explore read.
func exploreMilvusTableTestSource(t *testing.T, objects map[string][]byte) ([]FileInfo, []string, error) {
	t.Helper()
	config := manifestTestStorageConfig(t)
	dir := config.GetRootPath()
	var reads []string
	patch := mockey.Mock(readFileWithExternalSpec).
		To(func(_ *indexpb.StorageConfig, path string, _ ExternalSpecContext, _ externalPathForm) ([]byte, error) {
			reads = append(reads, path)
			data, ok := objects[path]
			if !ok {
				return nil, merr.WrapErrIoKeyNotFound(path)
			}
			return data, nil
		}).Build()
	defer patch.UnPatch()
	infos, _, err := ExploreFilesReturnManifestPath(nil, "milvus-table", dir, milvusTableTestExtfs.Source, config, milvusTableTestExtfs)
	return infos, reads, err
}

func TestExploreMilvusTableResolvesSnapshotPathsInExternalSource(t *testing.T) {
	segment := milvusTableTestSegment(t, &datapb.SegmentDescription{
		SegmentId: 10, SegmentLevel: datapb.SegmentLevel_L1, NumOfRows: 100,
	})
	infos, reads, err := exploreMilvusTableTestSource(t, map[string][]byte{
		milvusTableTestExtfs.Source:                        milvusTableTestSnapshot(t, "metadata/10.avro", "files/insert_log/1/2/10"),
		milvusTableTestExternalPrefix + "metadata/10.avro": segment,
	})
	require.NoError(t, err)
	require.Equal(t, []string{milvusTableTestExtfs.Source, milvusTableTestExternalPrefix + "metadata/10.avro"}, reads)
	require.Len(t, infos, 1)
	require.Equal(t, MarshalManifestPath(milvusTableTestExternalPrefix+"files/insert_log/1/2/10", 2), infos[0].FilePath)
}

func TestExploreMilvusTableRejectsSnapshotPathsOutsideExternalSource(t *testing.T) {
	const localSegment = "/var/lib/milvus/data/insert_log/1/2/10"
	l1 := &datapb.SegmentDescription{SegmentId: 10, SegmentLevel: datapb.SegmentLevel_L1, NumOfRows: 100}
	l0 := &datapb.SegmentDescription{
		SegmentId: 20, SegmentLevel: datapb.SegmentLevel_L0,
		Deltalogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{
			LogPath: "/var/lib/milvus/data/delta_log/1/2/20/7", EntriesNum: 1,
		}}}},
	}
	l0WithDeltalog := func(logPath string) *datapb.SegmentDescription {
		return &datapb.SegmentDescription{
			SegmentId: 20, SegmentLevel: datapb.SegmentLevel_L0,
			Deltalogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{
				LogPath: logPath, EntriesNum: 1,
			}}}},
		}
	}
	type rejectCase struct {
		name     string
		manifest string
		base     string
		segment  *datapb.SegmentDescription
		badPath  string
	}
	cases := []rejectCase{
		{name: "absolute manifest base path", manifest: "metadata/10.avro", base: localSegment, segment: l1, badPath: localSegment},
		{name: "absolute segment manifest", manifest: "/var/lib/milvus/data/snapshots/1/manifests/10.avro", base: "files/insert_log/1/2/10", segment: l1, badPath: "/var/lib/milvus/data/snapshots/1/manifests/10.avro"},
		{name: "absolute deltalog", manifest: "metadata/10.avro", base: "files/insert_log/1/2/10", segment: l0, badPath: "/var/lib/milvus/data/delta_log/1/2/20/7"},
	}
	// Deltalog URIs of the external source whose key starts with '/', and one
	// that milvus-storage cannot parse.
	for _, logPath := range []string{
		"s3://snapshots//files/delta_log/1/2/20/7",
		"s3://snapshots/%2Ffiles/delta_log/1/2/20/7",
		milvusTableTestExternalPrefix + "/files/delta_log/1/2/20/7",
		"s3://h//../../files/_delta/7",
	} {
		cases = append(cases, rejectCase{
			name: "deltalog " + logPath, manifest: "metadata/10.avro", base: "files/insert_log/1/2/10",
			segment: l0WithDeltalog(logPath), badPath: logPath,
		})
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			infos, reads, err := exploreMilvusTableTestSource(t, map[string][]byte{
				milvusTableTestExtfs.Source:                        milvusTableTestSnapshot(t, tc.manifest, tc.base),
				milvusTableTestExternalPrefix + "metadata/10.avro": milvusTableTestSegment(t, tc.segment),
			})
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			// DataCoord fails the refresh at once on an input error instead
			// of retrying it.
			require.Equal(t, merr.InputError, merr.GetErrorType(err))
			require.ErrorContains(t, err, "external source storage: "+tc.badPath)
			require.Nil(t, infos)
			for _, read := range reads {
				require.False(t, strings.HasPrefix(read, "/"), "read %s outside the external source", read)
			}
		})
	}
}

// Only a self-contained snapshot has its paths rebased onto its current root.
// Other snapshots are read as written, and an absolute path in them must still
// not be read from this cluster's storage, even when the file is there.
func TestExploreMilvusTableDoesNotReadSegmentManifestInClusterStorage(t *testing.T) {
	config := manifestTestStorageConfig(t)
	exploreDir := config.GetRootPath()
	// This cluster's storage is the local filesystem rooted at "/", so it
	// holds every absolute path.
	config.RootPath = "/"
	localManifest := filepath.Join(t.TempDir(), "10.avro")
	require.NoError(t, os.WriteFile(localManifest, milvusTableTestSegment(t, &datapb.SegmentDescription{
		SegmentId: 10, SegmentLevel: datapb.SegmentLevel_L1, NumOfRows: 4242,
	}), 0o600))

	for _, layout := range []datapb.SnapshotLayout{
		datapb.SnapshotLayout_SnapshotLayoutUnknown,
		datapb.SnapshotLayout_SnapshotLayoutReferenced,
	} {
		t.Run(layout.String(), func(t *testing.T) {
			snapshot, err := protojson.MarshalOptions{UseProtoNames: true}.Marshal(&datapb.SnapshotMetadata{
				FormatVersion: snapshotio.SnapshotFormatVersion,
				Layout:        layout,
				ManifestList:  []string{localManifest},
				Storagev2ManifestList: []*datapb.StorageV2SegmentManifest{{
					SegmentId: 10,
					Manifest:  MarshalManifestPath("files/insert_log/1/2/10", 2),
				}},
			})
			require.NoError(t, err)

			var readFile func(*indexpb.StorageConfig, string, ExternalSpecContext, externalPathForm) ([]byte, error)
			var otherReads []string
			patch := mockey.Mock(readFileWithExternalSpec).Origin(&readFile).
				To(func(storageConfig *indexpb.StorageConfig, path string, extfs ExternalSpecContext, form externalPathForm) ([]byte, error) {
					// The external source serves the snapshot metadata; every
					// other read goes to the real filesystem.
					if path == milvusTableTestExtfs.Source {
						return snapshot, nil
					}
					otherReads = append(otherReads, path)
					return readFile(storageConfig, path, extfs, form)
				}).Build()
			defer patch.UnPatch()

			infos, _, err := ExploreFilesReturnManifestPath(nil, "milvus-table", exploreDir,
				milvusTableTestExtfs.Source, config, milvusTableTestExtfs)
			require.ErrorIs(t, err, merr.ErrParameterInvalid, "explored %+v", infos)
			require.ErrorContains(t, err, "external source storage: "+localManifest)
			require.Nil(t, infos)
			require.Empty(t, otherReads)
		})
	}
}

func TestResolveMilvusTableSourceColumnGroups(t *testing.T) {
	config := manifestTestStorageConfig(t)
	props, err := MakePropertiesFromStorageConfig(config, nil)
	require.NoError(t, err)
	defer FreeProperties(props)
	require.NoError(t, injectExternalSpecProperties(props, milvusTableTestExtfs.CollectionID, milvusTableTestExtfs.Source, milvusTableTestExtfs.Spec))

	resolve := func(path string) (string, error) {
		groups, err := createColumnGroups([]string{"100"}, "parquet", []Fragment{{FilePath: path, EndRow: 1}})
		require.NoError(t, err)
		source := &ColumnGroups{cColumnGroups: groups}
		defer source.Destroy()
		resolvedGroups, err := resolveMilvusTableSourceColumnGroups(groups, props, milvusTableTestExtfs)
		if err != nil {
			return "", err
		}
		resolved := &ColumnGroups{cColumnGroups: resolvedGroups}
		defer resolved.Destroy()
		entries, err := columnGroupEntriesFromC(resolvedGroups)
		require.NoError(t, err)
		require.Len(t, entries, 1)
		require.Len(t, entries[0].Files, 1)
		return entries[0].Files[0].Path, nil
	}

	// Relative paths of a source manifest are keys of the external source.
	got, err := resolve("files/insert_log/1/2/10/_data/1.parquet")
	require.NoError(t, err)
	require.Equal(t, milvusTableTestExternalPrefix+"files/insert_log/1/2/10/_data/1.parquet", got)

	got, err = resolve(milvusTableTestExternalPrefix + "files/insert_log/1/2/10/_data/1.parquet")
	require.NoError(t, err)
	require.Equal(t, milvusTableTestExternalPrefix+"files/insert_log/1/2/10/_data/1.parquet", got)

	for _, path := range []string{
		"/var/lib/milvus/data/insert_log/1/2/10/_data/1.parquet",
		// Not a URI to milvus-storage, so it would be read as a path.
		"s3://storage:9000/snapshots/files/insert_log/1/2/10/_data/1 2.parquet",
		// URIs whose key starts with '/'.
		"s3://snapshots//files/insert_log/1/2/10/_data/1.parquet",
		"s3://snapshots/%2Ffiles/insert_log/1/2/10/_data/1.parquet",
		milvusTableTestExternalPrefix + "/files/insert_log/1/2/10/_data/1.parquet",
		// milvus-storage cannot parse it as a storage URI.
		"s3://h//../../files/insert_log/1/2/10/_data/1.parquet",
	} {
		_, err := resolve(path)
		require.ErrorIs(t, err, ErrLoonPermanent, path)
		require.ErrorContains(t, err, "external source storage", path)
	}
}

// The import and the Go readers check a source manifest's base path before
// they read the manifest.
func TestMilvusTableSourceManifestOutsideExternalSourceIsRejected(t *testing.T) {
	config := manifestTestStorageConfig(t)
	dir := config.GetRootPath()
	// A real StorageV3 manifest in this cluster's storage.
	source := createBaseManifest(t, filepath.Join(dir, "insert_log/1/2/10"), config)
	target := filepath.Join(dir, "insert_log/3/4/30")

	_, err := CreateMilvusTableManifestFromSegmentManifests(target, []string{"100"},
		[]Fragment{{FilePath: source, EndRow: 1, RowCount: 1}}, config, milvusTableTestExtfs)
	require.ErrorIs(t, err, ErrLoonPermanent)
	require.ErrorContains(t, err, "external source storage")

	manifestReads := 0
	readPatch := mockey.Mock(getDeltaLogsFromManifest).
		To(func(_ string, _ *indexpb.StorageConfig, _ ExternalSpecContext, _ []string, _ ...uint32) ([]*datapb.FieldBinlog, error) {
			manifestReads++
			return nil, nil
		}).Build()
	deltalogs, err := GetMilvusTableSourceDeltalogs(source, config, milvusTableTestExtfs, []string{"100"})
	readPatch.UnPatch()
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.Nil(t, deltalogs)
	require.Zero(t, manifestReads)

	reader, err := NewMilvusTableSourceFFIPackedReader(source, nil, []string{"100"}, DefaultReadBufferSize, config, nil, milvusTableTestExtfs)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.Nil(t, reader)

	// Without an external source, source manifests are in this cluster's storage.
	_, err = CreateMilvusTableManifestFromSegmentManifests(target, []string{"pk", "ts"},
		[]Fragment{{FilePath: source, EndRow: 1, RowCount: 1}}, config, ExternalSpecContext{})
	require.NoError(t, err)
}

func TestMilvusTableSourceManifestDeltalogsOutsideExternalSourceAreRejected(t *testing.T) {
	config := manifestTestStorageConfig(t)
	const localDeltalog = "/var/lib/milvus/data/delta_log/1/2/10/7"
	deltalogs := []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{
		{LogPath: "files/insert_log/1/2/10/_delta/6", EntriesNum: 1},
		{LogPath: localDeltalog, EntriesNum: 1},
	}}}
	// The source manifest is in the external source, but it lists a deltalog
	// that is not.
	patch := mockey.Mock(getDeltaLogsFromManifest).
		To(func(_ string, _ *indexpb.StorageConfig, _ ExternalSpecContext, _ []string, _ ...uint32) ([]*datapb.FieldBinlog, error) {
			return deltalogs, nil
		}).Build()
	defer patch.UnPatch()
	manifest := MarshalManifestPath(milvusTableTestExternalPrefix+"files/insert_log/1/2/10", 2)

	got, err := GetMilvusTableSourceDeltalogs(manifest, config, milvusTableTestExtfs, []string{"100"})
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "external source storage: "+localDeltalog)
	require.Nil(t, got)

	// URIs of the external source whose key starts with '/'.
	for _, badDeltalog := range []string{
		"s3://snapshots//files/delta_log/1/2/10/7",
		"s3://snapshots/%2Ffiles/delta_log/1/2/10/7",
		milvusTableTestExternalPrefix + "/files/delta_log/1/2/10/7",
	} {
		deltalogs[0].Binlogs[1].LogPath = badDeltalog
		got, err := GetMilvusTableSourceDeltalogs(manifest, config, milvusTableTestExtfs, []string{"100"})
		require.ErrorIs(t, err, merr.ErrParameterInvalid, badDeltalog)
		require.ErrorContains(t, err, "external source storage: "+badDeltalog)
		require.Nil(t, got)
	}

	// Deltalogs that are all in the external source are returned.
	deltalogs[0].Binlogs = deltalogs[0].Binlogs[:1]
	got, err = GetMilvusTableSourceDeltalogs(manifest, config, milvusTableTestExtfs, []string{"100"})
	require.NoError(t, err)
	require.Equal(t, deltalogs, got)
}

func TestCheckMilvusTableSourceDeltalogPaths(t *testing.T) {
	config := manifestTestStorageConfig(t)
	check := func(path string) error {
		return CheckMilvusTableSourceDeltalogPaths([]*datapb.FieldBinlog{{
			FieldID: 100, Binlogs: []*datapb.Binlog{{LogPath: path, EntriesNum: 1}},
		}}, config, milvusTableTestExtfs)
	}
	require.NoError(t, check("files/insert_log/1/2/10/_delta/7"))
	require.NoError(t, check(milvusTableTestExternalPrefix+"files/insert_log/1/2/10/_delta/7"))
	require.ErrorIs(t, check("/var/lib/milvus/data/insert_log/1/2/10/_delta/7"), merr.ErrParameterInvalid)
	// Without an external source, paths are not checked.
	require.NoError(t, CheckMilvusTableSourceDeltalogPaths([]*datapb.FieldBinlog{{
		FieldID: 100, Binlogs: []*datapb.Binlog{{LogPath: "/var/lib/milvus/data/delta_log/7", EntriesNum: 1}},
	}}, config, ExternalSpecContext{}))
}

func milvusTableTestSourceSchema() *arrow.Schema {
	return arrow.NewSchema([]arrow.Field{
		{Name: "pk", Type: arrow.PrimitiveTypes.Int64, Metadata: arrow.NewMetadata([]string{ArrowFieldIdMetadataKey}, []string{"100"})},
		{Name: "ts", Type: arrow.PrimitiveTypes.Int64, Metadata: arrow.NewMetadata([]string{ArrowFieldIdMetadataKey}, []string{"101"})},
	}, nil)
}

// A Milvus snapshot only has column groups in the formats Milvus writes.
// Readers of some formats, such as Iceberg, open more files that a file's
// properties name.
func TestMilvusTableSourceColumnGroupsMustUseMilvusFormats(t *testing.T) {
	config := manifestTestStorageConfig(t)
	dir := config.GetRootPath()
	dataFile := filepath.Join(dir, "insert_log/1/2/10/_data/1.parquet")
	source, err := CommitManifestUpdates(MarshalManifestPath(filepath.Join(dir, "insert_log/1/2/10"), ManifestEarliest), config,
		&ManifestUpdates{ColumnGroups: []ColumnGroupEntry{{
			Columns: []string{"100", "101"},
			Format:  "iceberg-table",
			Files:   []ColumnGroupFileEntry{{Path: dataFile, StartIndex: 0, EndIndex: 1}},
		}}})
	require.NoError(t, err)

	// The import checks the format whether or not the source is external. The
	// manifest is in this cluster's storage, so import it without one.
	target := filepath.Join(dir, "insert_log/3/4/30")
	got, err := CreateMilvusTableManifestFromSegmentManifests(target, []string{"100", "101"},
		[]Fragment{{FilePath: source, EndRow: 1, RowCount: 1}}, config, ExternalSpecContext{})
	require.ErrorIs(t, err, ErrLoonPermanent)
	require.ErrorContains(t, err, "format must be parquet or vortex: iceberg-table")
	require.Empty(t, got)

	// The source reader used for virtual-PK delete translation. The manifest
	// base path passes as one in the external source.
	patch := mockey.Mock(checkMilvusTableSourceManifestPath).Return(nil).Build()
	defer patch.UnPatch()
	reader, err := NewMilvusTableSourceFFIPackedReader(source, milvusTableTestSourceSchema(), []string{"100"},
		DefaultReadBufferSize, config, nil, milvusTableTestExtfs)
	require.ErrorIs(t, err, ErrLoonPermanent)
	require.ErrorContains(t, err, "format must be parquet or vortex: iceberg-table")
	require.Nil(t, reader)
}

// The source reader used for virtual-PK delete translation resolves source
// column groups before it opens them.
func TestMilvusTableSourceReaderRejectsColumnGroupsInClusterStorage(t *testing.T) {
	config := manifestTestStorageConfig(t)
	dir := config.GetRootPath()
	// A real StorageV3 manifest whose column-group files are in this
	// cluster's storage.
	source := createBaseManifest(t, filepath.Join(dir, "insert_log/1/2/10"), config)
	schema := milvusTableTestSourceSchema()

	// Without an external source, it is read from this cluster's storage.
	reader, err := NewMilvusTableSourceFFIPackedReader(source, schema, []string{"pk"},
		DefaultReadBufferSize, config, nil, ExternalSpecContext{})
	require.NoError(t, err)
	require.NoError(t, reader.Close())

	// With an external source, its base path passes as one in the external
	// source, and only the column groups it lists are outside it.
	patch := mockey.Mock(checkMilvusTableSourceManifestPath).Return(nil).Build()
	defer patch.UnPatch()
	reader, err = NewMilvusTableSourceFFIPackedReader(source, schema, []string{"pk"},
		DefaultReadBufferSize, config, nil, milvusTableTestExtfs)
	require.ErrorIs(t, err, ErrLoonPermanent)
	require.ErrorContains(t, err, "external source storage: "+dir)
	require.Nil(t, reader)
}

// The snapshot metadata is the first file a milvus-table source reads.
func TestReadMilvusTableSourceMetadataRejectsClusterStoragePath(t *testing.T) {
	config := manifestTestStorageConfig(t)
	// This cluster's storage is the local filesystem rooted at "/".
	config.RootPath = "/"
	local := filepath.Join(t.TempDir(), "v1.json")
	require.NoError(t, os.WriteFile(local, []byte("{}"), 0o600))

	data, err := readExternalSourceFile(config, local, milvusTableTestExtfs)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "external source storage: "+local)
	require.Nil(t, data)

	// Without an external source, the file is read from this cluster's storage.
	data, err = readExternalSourceFile(config, local, ExternalSpecContext{})
	require.NoError(t, err)
	require.Equal(t, []byte("{}"), data)
}

// A path that passes the check reaches the filesystem read below it.
func TestReadMilvusTableSourceMetadataReadsExternalSourcePath(t *testing.T) {
	config := manifestTestStorageConfig(t)
	read := mockey.Mock(readFilesystemFile).Return([]byte("{}"), nil).Build()
	defer read.UnPatch()

	for _, path := range []string{
		"metadata/v1.json",
		"s3://snapshots/metadata/v1.json",
		milvusTableTestExternalPrefix + "metadata/v1.json",
		// A key that starts with '/' is still read from the external source.
		"s3://snapshots//metadata/v1.json",
		milvusTableTestExternalPrefix + "/metadata/v1.json",
	} {
		data, err := readExternalSourceFile(config, path, milvusTableTestExtfs)
		require.NoError(t, err, path)
		require.Equal(t, []byte("{}"), data, path)
	}
	require.Equal(t, 5, read.Times())

	_, err := readExternalSourceFile(config, "", milvusTableTestExtfs)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.Equal(t, 5, read.Times())
}

func TestCheckMilvusTableSourceFilePaths(t *testing.T) {
	config := manifestTestStorageConfig(t)
	check := func(path string) error {
		return CheckMilvusTableSourceFilePaths([]string{
			milvusTableTestExternalPrefix + "files/stats_log/1/2/10/100/1",
			path,
		}, config, milvusTableTestExtfs)
	}
	require.NoError(t, check("files/stats_log/1/2/10/100/2"))
	require.NoError(t, check("s3://snapshots/files/stats_log/1/2/10/100/2"))
	require.NoError(t, check(milvusTableTestExternalPrefix+"files/stats_log/1/2/10/100/2"))
	for _, path := range []string{
		"/var/lib/milvus/data/stats_log/1/2/10/100/2",
		"s3://snapshots//files/stats_log/1/2/10/100/2",
		milvusTableTestExternalPrefix + "/files/stats_log/1/2/10/100/2",
		"",
	} {
		require.ErrorIs(t, check(path), merr.ErrParameterInvalid, path)
	}
	// Without an external source, paths are not checked.
	require.NoError(t, CheckMilvusTableSourceFilePaths([]string{"/var/lib/milvus/data/stats_log/1"}, config, ExternalSpecContext{}))
}

// milvusTableImportProperties are the properties the import writes for each
// file of a target column group. A refresh reads such a file as the source
// manifest it was imported from.
func milvusTableImportProperties() map[string]string {
	return map[string]string{
		milvusTableSourceManifestPathProperty: MarshalManifestPath(milvusTableTestExternalPrefix+"files/insert_log/1/2/10", 1),
		milvusTableSourceRowCountProperty:     "2",
	}
}

// commitTargetColumnGroups commits a target manifest whose files carry the
// properties the import writes. The first column group and the first file of
// the second are valid; the second group is in format and its second file is
// at path.
func commitTargetColumnGroups(t *testing.T, config *indexpb.StorageConfig, segment int, format, path string) string {
	t.Helper()
	return commitTargetColumnGroupsFile(t, config, segment, format, path, milvusTableImportProperties())
}

// commitTargetColumnGroupsFile is commitTargetColumnGroups with the file at
// path carrying pathProperties in place of the import's properties.
func commitTargetColumnGroupsFile(t *testing.T, config *indexpb.StorageConfig, segment int, format, path string, pathProperties map[string]string) string {
	t.Helper()
	valid := milvusTableTestExternalPrefix + "files/insert_log/1/2/10/_data/"
	properties := milvusTableImportProperties()
	basePath := filepath.Join(config.GetRootPath(), "insert_log/3/4", strconv.Itoa(segment))
	manifest, err := CommitManifestUpdates(MarshalManifestPath(basePath, ManifestEarliest), config,
		&ManifestUpdates{ColumnGroups: []ColumnGroupEntry{
			{Columns: []string{"100"}, Format: "parquet", Files: []ColumnGroupFileEntry{
				{Path: valid + "1.parquet", EndIndex: 2, Properties: properties},
			}},
			{Columns: []string{"101"}, Format: format, Files: []ColumnGroupFileEntry{
				{Path: valid + "2.parquet", EndIndex: 1, Properties: properties},
				{Path: path, StartIndex: 1, EndIndex: 2, Properties: pathProperties},
			}},
		}})
	require.NoError(t, err)
	return manifest
}

func TestCheckMilvusTableColumnGroupPaths(t *testing.T) {
	for _, tc := range []struct {
		name     string
		format   string
		path     string
		rejected bool
	}{
		{name: "uri", format: "parquet", path: milvusTableTestExternalPrefix + "files/insert_log/1/2/10/_data/3.parquet"},
		{name: "vortex", format: "vortex", path: milvusTableTestExternalPrefix + "files/insert_log/1/2/10/_data/3.vortex"},
		{name: "absolute path", format: "parquet", path: "/var/lib/milvus/data/insert_log/1/2/10/_data/3.parquet", rejected: true},
		{name: "key starting with slash", format: "parquet", path: "s3://snapshots//files/insert_log/1/2/10/_data/3.parquet", rejected: true},
		{name: "other format", format: "iceberg-table", path: milvusTableTestExternalPrefix + "files/insert_log/1/2/10/_data/3.parquet", rejected: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := manifestTestStorageConfig(t)
			manifest := commitTargetColumnGroups(t, config, 30, tc.format, tc.path)
			err := CheckMilvusTableColumnGroupPaths(context.Background(), manifest, config, milvusTableTestExtfs)
			switch {
			case !tc.rejected:
				require.NoError(t, err)
			case tc.format != "parquet":
				require.ErrorIs(t, err, merr.ErrParameterInvalid)
				require.ErrorContains(t, err, "format must be parquet or vortex: "+tc.format)
			default:
				// The path the manifest returns for the second file of the
				// second group is checked, not the source manifest the import
				// records for the file. milvus-storage reads a URI whose key
				// starts with '/' as a path under the manifest's _data/.
				groups, readErr := readManifestFileColumnGroups(context.Background(), manifest, config)
				require.NoError(t, readErr)
				require.ErrorIs(t, err, merr.ErrParameterInvalid)
				require.ErrorContains(t, err, "external source storage: "+groups[1].Files[1].Path+":")
				require.NotContains(t, err.Error(), "base_path")
			}
			// Without an external source, paths are not checked.
			require.NoError(t, CheckMilvusTableColumnGroupPaths(context.Background(), manifest, config, ExternalSpecContext{}))
		})
	}
}

// The check reads the target manifest in the Talon stage that the rest of a
// QueryNode load reads segment manifests in.
func TestCheckMilvusTableColumnGroupPathsReadsManifestInTalonStage(t *testing.T) {
	config := manifestTestStorageConfig(t)
	manifest := MarshalManifestPath(filepath.Join(config.GetRootPath(), "insert_log/3/4/5"), 1)
	failure := errors.New("injected property failure")
	var stages []uint32
	patch := mockey.Mock(MakePropertiesFromStorageConfig).When(
		func(_ *indexpb.StorageConfig, _ map[string]string, requested ...uint32) bool {
			stages = append(stages, requested...)
			return true
		}).Return(nil, failure).Build()
	defer patch.UnPatch()

	require.ErrorIs(t, CheckMilvusTableColumnGroupPaths(context.Background(), manifest, config, milvusTableTestExtfs), failure)
	require.Equal(t, []uint32{common.TalonStageManifest}, stages)
}

// A target the import writes passes the check a QueryNode runs when it loads
// the segment. For each file the import records the source manifest it was
// imported from; the check reads the file path itself.
func TestImportedMilvusTableColumnGroupsPassLoadCheck(t *testing.T) {
	config := manifestTestStorageConfig(t)
	dir := config.GetRootPath()
	sourceBase := filepath.Join(dir, "insert_log/1/2/10")
	source, err := CommitManifestUpdates(MarshalManifestPath(sourceBase, ManifestEarliest), config,
		&ManifestUpdates{ColumnGroups: []ColumnGroupEntry{
			{Columns: []string{"100"}, Format: "parquet", Files: []ColumnGroupFileEntry{
				{Path: filepath.Join(sourceBase, "_data/1.parquet"), EndIndex: 2},
			}},
			{Columns: []string{"101"}, Format: "parquet", Files: []ColumnGroupFileEntry{
				{Path: filepath.Join(sourceBase, "_data/2.parquet"), EndIndex: 1},
				{Path: filepath.Join(sourceBase, "_data/3.parquet"), StartIndex: 1, EndIndex: 2},
			}},
		}})
	require.NoError(t, err)

	// The import, with a source in this cluster's storage and no external
	// source. Its file paths stay in this cluster's storage.
	imported, err := CreateMilvusTableManifestFromSegmentManifests(filepath.Join(dir, "insert_log/3/4/30"),
		[]string{"100", "101"}, []Fragment{{FilePath: source, EndRow: 2, RowCount: 2}}, config, ExternalSpecContext{})
	require.NoError(t, err)
	groups, err := readManifestFileColumnGroups(context.Background(), imported, config)
	require.NoError(t, err)
	require.Len(t, groups, 2)
	require.Len(t, groups[1].Files, 2)
	for _, group := range groups {
		for _, file := range group.Files {
			require.Equal(t, source, file.Properties[milvusTableSourceManifestPathProperty])
		}
	}
	err = CheckMilvusTableColumnGroupPaths(context.Background(), imported, config, milvusTableTestExtfs)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "external source storage: "+filepath.Join(sourceBase, "_data/1.parquet"))
	require.NoError(t, CheckMilvusTableColumnGroupPaths(context.Background(), imported, config, ExternalSpecContext{}))

	// The same target with the file paths the import records for a file of
	// the external source, keeping the properties the import wrote.
	props, err := MakePropertiesFromStorageConfig(config, nil)
	require.NoError(t, err)
	defer FreeProperties(props)
	require.NoError(t, injectExternalSpecProperties(props, milvusTableTestExtfs.CollectionID, milvusTableTestExtfs.Source, milvusTableTestExtfs.Spec))
	for i, sourcePath := range []string{
		"files/insert_log/1/2/10/_data/1.parquet",
		"s3://snapshots/files/insert_log/1/2/10/_data/1.parquet",
		milvusTableTestExternalPrefix + "files/insert_log/1/2/10/_data/1.parquet",
	} {
		sourceGroups, err := createColumnGroups([]string{"100"}, "parquet", []Fragment{{FilePath: sourcePath, EndRow: 1}})
		require.NoError(t, err)
		sourceColumnGroups := &ColumnGroups{cColumnGroups: sourceGroups}
		resolvedGroups, err := resolveMilvusTableSourceColumnGroups(sourceGroups, props, milvusTableTestExtfs)
		sourceColumnGroups.Destroy()
		require.NoError(t, err, sourcePath)
		resolved, err := columnGroupEntriesFromC(resolvedGroups)
		(&ColumnGroups{cColumnGroups: resolvedGroups}).Destroy()
		require.NoError(t, err)
		uri := resolved[0].Files[0].Path

		target := make([]ColumnGroupEntry, 0, len(groups))
		for _, group := range groups {
			files := make([]ColumnGroupFileEntry, 0, len(group.Files))
			for _, file := range group.Files {
				file.Path = uri
				files = append(files, file)
			}
			target = append(target, ColumnGroupEntry{Columns: group.Columns, Format: group.Format, Files: files})
		}
		manifest, err := CommitManifestUpdates(
			MarshalManifestPath(filepath.Join(dir, "insert_log/3/4", strconv.Itoa(31+i)), ManifestEarliest), config,
			&ManifestUpdates{ColumnGroups: target})
		require.NoError(t, err)
		require.NoError(t, CheckMilvusTableColumnGroupPaths(context.Background(), manifest, config, milvusTableTestExtfs), sourcePath)
	}
}

// milvus-storage reads an empty column-group or stats path in a manifest as
// the manifest's _data/ or _stats/ directory, so the checks see that path. A
// path given to the C++ column-group resolver directly must not be empty: a
// reader would open it through this cluster's own storage.
func TestMilvusTableEmptySourceFilePaths(t *testing.T) {
	config := manifestTestStorageConfig(t)
	base := filepath.Join(config.GetRootPath(), "insert_log/3/4/30")
	manifest, err := CommitManifestUpdates(MarshalManifestPath(base, ManifestEarliest), config,
		&ManifestUpdates{
			ColumnGroups: []ColumnGroupEntry{{
				Columns: []string{"100", "101"}, Format: "parquet",
				Files: []ColumnGroupFileEntry{{Path: "", StartIndex: 0, EndIndex: 1}},
			}},
			Stats: []StatEntry{{Key: "bloom_filter.100", Files: []string{""}}},
		})
	require.NoError(t, err)

	groups, err := readManifestFileColumnGroups(context.Background(), manifest, config)
	require.NoError(t, err)
	require.Equal(t, base+"/_data/", groups[0].Files[0].Path)
	err = CheckMilvusTableColumnGroupPaths(context.Background(), manifest, config, milvusTableTestExtfs)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "external source storage: "+base+"/_data/")

	stats, err := GetManifestStats(manifest, config)
	require.NoError(t, err)
	require.Equal(t, []string{base + "/_stats/"}, stats["bloom_filter.100"].Paths)
	err = CheckMilvusTableSourceFilePaths(stats["bloom_filter.100"].Paths, config, milvusTableTestExtfs)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "external source storage: "+base+"/_stats/")

	// The column-group resolver used by the import and the source reader for
	// virtual-PK delete translation.
	props, err := MakePropertiesFromStorageConfig(config, nil)
	require.NoError(t, err)
	defer FreeProperties(props)
	cGroups, err := createColumnGroups([]string{"100"}, "parquet", []Fragment{{FilePath: "", EndRow: 1}})
	require.NoError(t, err)
	source := &ColumnGroups{cColumnGroups: cGroups}
	defer source.Destroy()
	for _, extfs := range []ExternalSpecContext{{}, milvusTableTestExtfs} {
		require.NoError(t, injectExternalSpecProperties(props, extfs.CollectionID, extfs.Source, extfs.Spec))
		_, err = resolveMilvusTableSourceColumnGroups(cGroups, props, extfs)
		require.ErrorIs(t, err, ErrLoonPermanent)
		require.ErrorContains(t, err, "source file path is empty")
	}
}

// Milvus writes some column groups of a milvus-table target into the segment's
// own _data/ directory: a refresh wrote the column groups of function output
// fields there before such fields were rejected, and a backfill commits its
// column groups there. The check accepts a file under that directory, with the
// path and the base in lexical normal form, and no other path in this cluster's
// storage.
func TestMilvusTableSegmentOwnDataFile(t *testing.T) {
	for _, base := range []string{"files/insert_log/4242/1/9001", "/var/lib/milvus/data/insert_log/4242/1/9001"} {
		partition := path.Dir(base)
		for _, tc := range []struct {
			name string
			path string
			own  bool
		}{
			{name: "file in _data", path: base + "/_data/0_x.parquet", own: true},
			{name: "_data directory", path: base + "/_data"},
			{name: "_data directory with a slash", path: base + "/_data/"},
			{name: "dot", path: base + "/_data/."},
			{name: "dot dot", path: base + "/_data/.."},
			{name: "file in the base directory", path: base + "/0_x.parquet"},
			{name: "file in _stats", path: base + "/_stats/bm25.102/0"},
			{name: "file in a directory under _data", path: base + "/_data/sub/0_x.parquet", own: true},
			{name: "directory under _data", path: base + "/_data/sub/"},
			{name: "_data prefix without its slash", path: base + "/_data_x.parquet"},
			{name: "_DATA directory", path: base + "/_DATA/0_x.parquet"},
			{name: "double slash", path: base + "//_data/0_x.parquet"},
			{name: "dot segment", path: base + "/./_data/0_x.parquet"},
			{name: "dot dot back into _data", path: base + "/_data/sub/../0_x.parquet"},
			{name: "dot dot out of the base", path: base + "/../9002/_data/0_x.parquet"},
			{name: "dot dot out of _data", path: base + "/_data/../../9002/_data/0_x.parquet"},
			// Paths without a scheme are not decoded: this is a directory name.
			{name: "encoded dot dot", path: base + "/_data/%2e%2e/%2e%2e/9002/_data/0_x.parquet", own: true},
			{name: "another segment", path: partition + "/9002/_data/0_x.parquet"},
			{name: "segment ID with the same prefix", path: partition + "/90010/_data/0_x.parquet"},
			{name: "leading slash", path: "/" + base + "/_data/0_x.parquet"},
			{name: "uri", path: "s3://bucket/" + strings.TrimPrefix(base, "/") + "/_data/0_x.parquet"},
			{name: "empty", path: ""},
		} {
			t.Run(base+"/"+tc.name, func(t *testing.T) {
				require.Equal(t, tc.own, isSegmentOwnDataFile(tc.path, base))
			})
		}
	}
	// The base must be in lexical normal form as well.
	for _, base := range []string{"", "files/insert_log/4242/1/9001/", "files/insert_log/4242/1/9002/../9001"} {
		require.False(t, isSegmentOwnDataFile(base+"/_data/0_x.parquet", base), base)
	}
}

// commitSegmentOwnColumnGroup writes column under basePath/_data/ with the
// packed writer, as a refresh writes function output fields and a backfill
// writes the columns it fills, and commits it onto manifest, dropping
// dropColumns as a backfill does.
func commitSegmentOwnColumnGroup(t *testing.T, config *indexpb.StorageConfig, basePath, manifest, column string, dropColumns []string) string {
	t.Helper()
	schema := arrow.NewSchema([]arrow.Field{{
		Name: column, Type: arrow.PrimitiveTypes.Int64,
		Metadata: arrow.NewMetadata([]string{ArrowFieldIdMetadataKey}, []string{column}),
	}}, nil)
	writer, err := NewFFIPackedWriter(basePath, schema, []storagecommon.ColumnGroup{{Columns: []int{0}}}, config, nil)
	require.NoError(t, err)
	writer.AsNewColumnGroups()
	builder := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer builder.Release()
	builder.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2}, nil)
	record := builder.NewRecord()
	defer record.Release()
	require.NoError(t, writer.WriteRecordBatch(record))
	output, err := writer.Close()
	require.NoError(t, err)
	defer output.Destroy()
	manifest, err = CommitManifestUpdates(manifest, config, &ManifestUpdates{NewFiles: output, DropColumns: dropColumns})
	require.NoError(t, err)
	return manifest
}

// A target that a refresh wrote with a function output field, and one that a
// backfill then changed, pass the check; a path that leaves the segment's own
// _data/ directory is rejected.
func TestMilvusTableColumnGroupsInSegmentDataDir(t *testing.T) {
	config := manifestTestStorageConfig(t)
	partition := filepath.Join(config.GetRootPath(), "insert_log/3/4")
	basePath := filepath.Join(partition, "50")
	imported := milvusTableTestExternalPrefix + "files/insert_log/1/2/10/_data/"
	manifest, err := CommitManifestUpdates(MarshalManifestPath(basePath, ManifestEarliest), config,
		&ManifestUpdates{ColumnGroups: []ColumnGroupEntry{
			{Columns: []string{"100"}, Format: "parquet", Files: []ColumnGroupFileEntry{
				{Path: imported + "1.parquet", EndIndex: 2, Properties: milvusTableImportProperties()},
			}},
			{Columns: []string{"101"}, Format: "parquet", Files: []ColumnGroupFileEntry{
				{Path: imported + "2.parquet", EndIndex: 2, Properties: milvusTableImportProperties()},
			}},
		}})
	require.NoError(t, err)

	manifest = commitSegmentOwnColumnGroup(t, config, basePath, manifest, "102", nil)
	groups, err := readManifestFileColumnGroups(context.Background(), manifest, config)
	require.NoError(t, err)
	require.Len(t, groups, 3)
	require.True(t, strings.HasPrefix(groups[2].Files[0].Path, basePath+"/_data/"), groups[2].Files[0].Path)
	require.NoError(t, CheckMilvusTableColumnGroupPaths(context.Background(), manifest, config, milvusTableTestExtfs))

	manifest = commitSegmentOwnColumnGroup(t, config, basePath, manifest, "101", []string{"101"})
	groups, err = readManifestFileColumnGroups(context.Background(), manifest, config)
	require.NoError(t, err)
	require.Len(t, groups, 3)
	require.NoError(t, CheckMilvusTableColumnGroupPaths(context.Background(), manifest, config, milvusTableTestExtfs))

	// The file under test is one Milvus wrote, without the import's
	// properties, unless imported is set.
	for i, tc := range []struct {
		name     string
		path     string
		imported bool
		rejected bool
	}{
		{name: "file name", path: "0_x.parquet"},
		{name: "file in _data", path: basePath + "/_data/0_x.parquet"},
		{name: "relative dot dot back into _data", path: "sub/../0_x.parquet"},
		{name: "imported file in _data", path: basePath + "/_data/0_x.parquet", imported: true, rejected: true},
		{name: "relative dot dot", path: "../../51/_data/0_x.parquet", rejected: true},
		{name: "encoded dot dot", path: "%2e%2e/%2e%2e/51/_data/0_x.parquet"},
		{name: "dot dot out of _data", path: basePath + "/_data/../../51/_data/0_x.parquet", rejected: true},
		{name: "dot dot out of the base", path: basePath + "/../51/_data/0_x.parquet", rejected: true},
		{name: "double slash", path: basePath + "//_data/0_x.parquet", rejected: true},
		{name: "file in a directory under _data", path: basePath + "/_data/sub/0_x.parquet"},
		{name: "imported file in a directory under _data", path: basePath + "/_data/sub/0_x.parquet", imported: true, rejected: true},
		{name: "file in _stats", path: basePath + "/_stats/bm25.102/0", rejected: true},
		{name: "segment ID with the same prefix", path: basePath + "0/_data/0_x.parquet", rejected: true},
		{name: "_data prefix without its slash", path: basePath + "/_data_x.parquet", rejected: true},
		{name: "_DATA directory", path: basePath + "/_DATA/0_x.parquet", rejected: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			segment := 60 + i
			var properties map[string]string
			if tc.imported {
				properties = milvusTableImportProperties()
			}
			manifest := commitTargetColumnGroupsFile(t, config, segment, "parquet",
				strings.ReplaceAll(tc.path, basePath, filepath.Join(partition, strconv.Itoa(segment))), properties)
			err := CheckMilvusTableColumnGroupPaths(context.Background(), manifest, config, milvusTableTestExtfs)
			if !tc.rejected {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			groups, readErr := readManifestFileColumnGroups(context.Background(), manifest, config)
			require.NoError(t, readErr)
			require.ErrorContains(t, err, "external source storage: "+groups[1].Files[1].Path+":")
		})
	}
}
