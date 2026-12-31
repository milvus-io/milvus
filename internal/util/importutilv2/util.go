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

package importutilv2

import (
	"context"
	"fmt"
	"path/filepath"

	"github.com/samber/lo"

	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/importutilv2/binlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const (
	JSONFileExt    = ".json"
	JSONLFileExt   = ".jsonl"
	NDJSONFileExt  = ".ndjson"
	NumpyFileExt   = ".npy"
	ParquetFileExt = ".parquet"
	CSVFileExt     = ".csv"
)

// FileType is the reader format of an import file, derived from its path suffix
// by GetFileType. It is a Go enum, not a wire type: DataCoord and the DataNode
// both derive it from the file path, so it never travels in a plan.
type FileType int

const (
	FileTypeUnspecified FileType = iota
	FileTypeJSON
	FileTypeJSONLines
	FileTypeNumpy
	FileTypeParquet
	FileTypeCsv
	FileTypeBackupBinlog
)

func (t FileType) String() string {
	switch t {
	case FileTypeJSON:
		return "Json"
	case FileTypeJSONLines:
		return "JsonLines"
	case FileTypeNumpy:
		return "Numpy"
	case FileTypeParquet:
		return "Parquet"
	case FileTypeCsv:
		return "Csv"
	case FileTypeBackupBinlog:
		return "BackupBinlog"
	default:
		return "Unspecified"
	}
}

func isJSONLinesType(ft string) bool {
	return ft == JSONLFileExt || ft == NDJSONFileExt
}

// GetImportFileSize sums the source objects without reading their contents.
// Backup and L0 requests contain prefixes, while ordinary imports name objects.
// Snapshot files carry manifest references instead of paths; their size is unknown here.
func GetImportFileSize(ctx context.Context, cm storage.ChunkManager, file *internalpb.ImportFile, options Options) (int64, error) {
	if file.GetSnapshotSource() != nil {
		return 0, nil
	}
	paths := file.GetPaths()
	switch {
	case IsL0Import(options):
		if len(paths) != 1 {
			return 0, merr.WrapErrImportFailedMsg("there should be one L0 prefix, but got %d paths", len(paths))
		}
		var err error
		paths, _, err = storage.ListAllChunkWithPrefix(ctx, cm, paths[0], true)
		if err != nil {
			return 0, err
		}
	case IsBackup(options):
		insertLogs, deltaLogs, err := binlog.ExpandObjects(ctx, cm, paths)
		if err != nil {
			return 0, err
		}
		paths = append(lo.Flatten(lo.Values(insertLogs)), deltaLogs...)
	}
	return storage.GetFilesSize(ctx, paths, cm)
}

// PreImportV3Metadata identifies tasks that need no row scan and whether
// their single metadata reader needs space for a Parquet footer.
func PreImportV3Metadata(files []*internalpb.ImportFile, options Options) (metadataOnly, hasParquet bool) {
	if IsBackup(options) {
		return true, false
	}
	for _, file := range files {
		kind, err := GetFileType(file)
		if err != nil || (kind != FileTypeParquet && kind != FileTypeNumpy) {
			return false, false
		}
		hasParquet = hasParquet || kind == FileTypeParquet
	}
	return len(files) > 0, hasParquet
}

func GetFileType(file *internalpb.ImportFile) (FileType, error) {
	if len(file.GetPaths()) == 0 {
		return FileTypeUnspecified, merr.WrapErrImportFailed("no file to import")
	}
	exts := lo.Map(file.GetPaths(), func(path string, _ int) string {
		return filepath.Ext(path)
	})

	ext := exts[0]
	for i := 1; i < len(exts); i++ {
		// *.jsonl equals *.ndjson
		if isJSONLinesType(exts[i]) && isJSONLinesType(ext) {
			continue
		}
		if exts[i] != ext {
			return FileTypeUnspecified, merr.WrapErrImportFailed(
				fmt.Sprintf("inconsistency in file types, (%s) vs (%s)",
					file.GetPaths()[0], file.GetPaths()[i]))
		}
	}

	switch ext {
	case JSONFileExt, JSONLFileExt, NDJSONFileExt:
		if len(file.GetPaths()) != 1 {
			return FileTypeUnspecified, merr.WrapErrImportFailed("for JSON import, accepts only one file")
		}
		if isJSONLinesType(ext) {
			return FileTypeJSONLines, nil
		} else {
			return FileTypeJSON, nil
		}
	case NumpyFileExt:
		return FileTypeNumpy, nil
	case ParquetFileExt:
		if len(file.GetPaths()) != 1 {
			return FileTypeUnspecified, merr.WrapErrImportFailed("for Parquet import, accepts only one file")
		}
		return FileTypeParquet, nil
	case CSVFileExt:
		if len(file.GetPaths()) != 1 {
			return FileTypeUnspecified, merr.WrapErrImportFailed("for CSV import, accepts only one file")
		}
		return FileTypeCsv, nil
	}
	return FileTypeUnspecified, merr.WrapErrImportFailedMsg("unexpected file type, files=%v", file.GetPaths())
}
