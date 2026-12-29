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
	"fmt"
	"path/filepath"
	"strings"

	"github.com/samber/lo"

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
	LanceFileExt   = ".lance"
)

// FileType is the reader format of an import file. GetFileType derives it from the
// path suffix, or from lance_source for a part of a Lance dataset. It is a Go enum,
// not a wire type: DataCoord and the DataNode both derive it, so it never travels in
// a plan.
type FileType int

const (
	FileTypeUnspecified FileType = iota
	FileTypeJSON
	FileTypeJSONLines
	FileTypeNumpy
	FileTypeParquet
	FileTypeCsv
	FileTypeBackupBinlog
	FileTypeLance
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
	case FileTypeLance:
		return "Lance"
	case FileTypeBackupBinlog:
		return "BackupBinlog"
	default:
		return "Unspecified"
	}
}

func isJSONLinesType(ft string) bool {
	return ft == JSONLFileExt || ft == NDJSONFileExt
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

// importFileExt returns the extension that decides the reader of an import path.
// A Lance source is a dataset directory, not a file, so its path is the dataset
// directory and must end with ".lance"; a trailing "/" is allowed. Other formats
// keep using the plain file extension.
func importFileExt(path string) string {
	if ext := filepath.Ext(strings.TrimRight(path, "/")); ext == LanceFileExt {
		return ext
	}
	return filepath.Ext(path)
}

// urlPathPunctuation is what RFC 3986 allows unescaped in a URL path besides
// letters and digits.
const urlPathPunctuation = "-._~!$&'()*+,;=:@/"

// opensOwnKey reports whether Lance opens exactly the key that path names. Lance
// and milvus-storage put a dataset path into a URL without escaping it, and a URL
// parser ends the path at '#' or '?', decodes '%', and resolves "." and ".."
// segments. Any of these opens another key, possibly one that a check of the path
// as written has refused. A URL cannot hold a space or a non-ASCII character, Lance
// rejects an empty segment, and a ':' in the first one makes it a URL scheme.
func opensOwnKey(path string) bool {
	if strings.ContainsFunc(path, func(r rune) bool {
		isAlnum := 'a' <= r && r <= 'z' || 'A' <= r && r <= 'Z' || '0' <= r && r <= '9'
		return !isAlnum && !strings.ContainsRune(urlPathPunctuation, r)
	}) {
		return false
	}
	segments := strings.Split(strings.TrimPrefix(strings.TrimRight(path, "/"), "/"), "/")
	for _, segment := range segments {
		if segment == "" || segment == "." || segment == ".." {
			return false
		}
	}
	return strings.HasPrefix(path, "/") || !strings.Contains(segments[0], ":")
}

// FileName names an import file in messages and in the progress of its job. The
// files a Lance dataset was split into all have the name of the dataset.
func FileName(file *internalpb.ImportFile) string {
	if source := file.GetLanceSource(); source != nil {
		return fmt.Sprintf("%v", []string{source.GetDatasetPath()})
	}
	return fmt.Sprintf("%v", file.GetPaths())
}

func GetFileType(file *internalpb.ImportFile) (FileType, error) {
	if file.GetLanceSource() != nil {
		return FileTypeLance, nil
	}
	if len(file.GetPaths()) == 0 {
		return FileTypeUnspecified, merr.WrapErrImportFailed("no file to import")
	}
	exts := lo.Map(file.GetPaths(), func(path string, _ int) string {
		return importFileExt(path)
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
	case LanceFileExt:
		if len(file.GetPaths()) != 1 {
			return FileTypeUnspecified, merr.WrapErrImportFailed("for Lance import, accepts only one dataset directory")
		}
		if path := file.GetPaths()[0]; !opensOwnKey(path) {
			return FileTypeUnspecified, merr.WrapErrImportFailedMsg(
				"invalid Lance dataset path %q: use only ASCII letters, digits and %s, no empty, \".\" or \"..\" segment, "+
					"and no ':' in the first segment", path, urlPathPunctuation)
		}
		return FileTypeLance, nil
	}
	return FileTypeUnspecified, merr.WrapErrImportFailedMsg("unexpected file type, files=%v", file.GetPaths())
}
