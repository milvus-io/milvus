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
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"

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
