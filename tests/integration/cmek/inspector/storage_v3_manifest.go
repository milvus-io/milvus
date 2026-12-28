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

package inspector

import (
	"bytes"
	"encoding/json"
	"fmt"
	"path"
	"strconv"
	"strings"

	"github.com/cockroachdb/errors"
	"github.com/iskorotkov/avro/v2/ocf"
	strictjson "sigs.k8s.io/json"

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type ManifestLocatorV3 struct {
	BasePath string `json:"base_path"`
	Version  int64  `json:"ver"`
}

func (locator ManifestLocatorV3) ObjectPath() string {
	return path.Join(locator.BasePath, "_metadata", fmt.Sprintf("manifest-%d.avro", locator.Version))
}

func ParseManifestLocatorV3(raw string) (ManifestLocatorV3, error) {
	var locator ManifestLocatorV3
	if err := json.Unmarshal([]byte(raw), &locator); err != nil {
		return locator, err
	}
	if locator.BasePath == "" || locator.Version <= 0 {
		return locator, errors.New("invalid manifest base path or revision")
	}
	return locator, nil
}

type ManifestReferenceV3 struct {
	CollectionID int64
	SegmentID    int64
	Rows         int64
	Locator      ManifestLocatorV3
}

func LocateManifestsV3(segments []*datapb.SegmentInfo, collectionID int64) ([]ManifestReferenceV3, error) {
	if len(segments) == 0 || collectionID <= 0 {
		return nil, errors.New("no current storage v3 segments")
	}
	references := make([]ManifestReferenceV3, 0, len(segments))
	seen := make(map[int64]bool)
	paths := make(map[string]bool)
	for _, segment := range segments {
		if segment.GetID() <= 0 || seen[segment.GetID()] || segment.GetCollectionID() != collectionID ||
			segment.GetStorageVersion() != 3 || segment.GetNumOfRows() <= 0 {
			return nil, errors.New("invalid or duplicate storage v3 segment")
		}
		locator, err := ParseManifestLocatorV3(segment.GetManifestPath())
		if err != nil {
			return nil, err
		}
		if paths[locator.ObjectPath()] {
			return nil, errors.New("multiple segments reference the same manifest")
		}
		seen[segment.GetID()], paths[locator.ObjectPath()] = true, true
		references = append(references, ManifestReferenceV3{collectionID, segment.GetID(), segment.GetNumOfRows(), locator})
	}
	return references, nil
}

// Decode only known object families. Column groups and LOBs have different roots.
type manifestV3 struct {
	ColumnGroups []manifestV3ColumnGroup `json:"column_groups"`
	LOBFiles     []LOBObjectV3           `json:"lob_files"`
	VOEGroup     []json.RawMessage       `json:"voe_group"`
	// Each of these artifact families has its own inspection boundary.
	DeltaLogs json.RawMessage    `json:"delta_logs"`
	Stats     json.RawMessage    `json:"stats"`
	Indexes   json.RawMessage    `json:"indexes"`
	Summary   *manifestV3Summary `json:"summary"`
}

type manifestV3Summary struct {
	FileSize              int64 `json:"file_size"`
	MemorySize            int64 `json:"memory_size"`
	FileSizeMissingMask   int32 `json:"file_size_missing_mask"`
	MemorySizeMissingMask int32 `json:"memory_size_missing_mask"`
}

type manifestV3ColumnGroup struct {
	Columns []string         `json:"columns"`
	Files   []manifestV3File `json:"files"`
	Format  string           `json:"format"`
}

type manifestV3File struct {
	Path  string `json:"path"`
	Start int64  `json:"start_index"`
	End   int64  `json:"end_index"`
	// Accept only the native writer's size hints. Other properties can
	// redirect reads, e.g. a source manifest path.
	Properties struct {
		FileSize                uint64  `json:"file_size,string"`
		FooterSize              uint64  `json:"footer_size,string"`
		ColumnUncompressedSizes *string `json:"column_uncompressed_sizes"`
	} `json:"properties"`
}

// The column group writer optionally adds one byte count per physical column.
func (file manifestV3File) checkColumnSizes(columns []string) error {
	raw := file.Properties.ColumnUncompressedSizes
	if raw == nil {
		return nil
	}
	var sizes map[string]*uint64
	if err := json.Unmarshal([]byte(*raw), &sizes); err != nil {
		return errors.New("invalid column_uncompressed_sizes")
	}
	// Metadata-only drops narrow the visible group. The retained Parquet
	// file still reports byte counts for all its physical columns.
	for column, size := range sizes {
		id, err := strconv.ParseInt(column, 10, 64)
		if err != nil || id < 0 || strconv.FormatInt(id, 10) != column || size == nil {
			return merr.WrapErrDataIntegrityMsg("invalid column_uncompressed_sizes entry")
		}
	}
	for _, column := range columns {
		if sizes[column] == nil {
			return errors.New("column_uncompressed_sizes does not match the column group")
		}
	}
	return nil
}

type ColumnGroupObjectV3 struct {
	Path    string
	Columns []string
	Start   int64
	End     int64
	Rows    int64
}

type LOBObjectV3 struct {
	Path          string `json:"path"`
	FieldID       int64  `json:"field_id"`
	TotalRows     int64  `json:"total_rows"`
	ValidRows     int64  `json:"valid_rows"`
	FileSizeBytes int64  `json:"file_size_bytes"`
	TotalBytes    int64  `json:"total_bytes"`
	// These flushes and snapshot exports must not redirect LOB reads.
	Properties struct{} `json:"properties"`
}

type RawObjectsV3 struct {
	Groups []ColumnGroupObjectV3
	LOBs   []LOBObjectV3
}

func (objects *RawObjectsV3) LOBRows() int64 {
	var rows int64
	for _, lob := range objects.LOBs {
		rows += lob.ValidRows
	}
	return rows
}

// ParseParquetObjectsV3 keeps the non-TEXT baseline strict.
func ParseParquetObjectsV3(raw []byte, basePath string) ([]ColumnGroupObjectV3, error) {
	objects, err := ParseRawObjectsV3(raw, basePath, "parquet", 0)
	if err != nil {
		return nil, err
	}
	return objects.Groups, nil
}

// ParseRawObjectsV3 inventories one flush revision. A zero textFieldID forbids
// LOBs. A TEXT field may be inline-only, so the campaign checks expected counts.
func ParseRawObjectsV3(raw []byte, basePath, format string, textFieldID int64) (*RawObjectsV3, error) {
	if textFieldID < 0 {
		return nil, errors.New("invalid TEXT field ID")
	}
	if format != "parquet" && format != "vortex" {
		return nil, errors.New("unsupported column group format")
	}
	if basePath == "" {
		return nil, errors.New("invalid manifest base path")
	}
	decoder, err := ocf.NewDecoder(bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	defer decoder.Close()
	if !decoder.HasNext() {
		return nil, errors.New("manifest has no record")
	}
	var record map[string]any
	if err := decoder.Decode(&record); err != nil {
		return nil, err
	}
	if decoder.HasNext() {
		return nil, errors.New("manifest has multiple records")
	}
	if err := decoder.Error(); err != nil {
		return nil, err
	}
	encoded, err := json.Marshal(record)
	if err != nil {
		return nil, err
	}
	// Avro field names are case-sensitive. A case-folding projection can
	// silently replace an unknown Path reference with the known path.
	var manifest manifestV3
	violations, err := strictjson.UnmarshalStrict(encoded, &manifest)
	if err != nil {
		return nil, err
	}
	if len(violations) != 0 {
		return nil, violations[0]
	}
	return manifest.rawObjects(basePath, format, textFieldID)
}

func (manifest *manifestV3) rawObjects(basePath, format string, textFieldID int64) (*RawObjectsV3, error) {
	if textFieldID == 0 && len(manifest.LOBFiles) != 0 {
		return nil, errors.New("unexpected LOB objects in non-TEXT manifest")
	}
	if len(manifest.VOEGroup) != 0 {
		return nil, errors.New("unexpected VOE objects in manifest")
	}
	if len(manifest.ColumnGroups) == 0 {
		return nil, errors.New("manifest has no column groups")
	}
	var objects RawObjectsV3
	seen := make(map[string]bool)
	columns := make(map[string]bool)
	for _, group := range manifest.ColumnGroups {
		if group.Format != format {
			return nil, errors.Errorf("expected %s column group", format)
		}
		if len(group.Columns) == 0 || len(group.Files) == 0 {
			return nil, errors.New("manifest has empty column group")
		}
		for _, column := range group.Columns {
			if id, err := strconv.ParseInt(column, 10, 64); err != nil || id < 0 || columns[column] {
				return nil, errors.New("invalid or duplicate manifest column")
			}
			columns[column] = true
		}
		for _, file := range group.Files {
			if err := file.checkColumnSizes(group.Columns); err != nil {
				return nil, err
			}
			if file.Path == "" || file.Path != path.Clean(file.Path) || file.Start < 0 || file.End <= file.Start {
				return nil, errors.New("invalid or duplicate manifest raw-data object")
			}
			name := file.Path
			if !path.IsAbs(name) && !strings.HasPrefix(name, basePath+"/") {
				if strings.HasPrefix(name, "../") {
					return nil, errors.New("column group path outside data directory")
				}
				name = path.Join(basePath, "_data", name)
			}
			if seen[name] {
				return nil, errors.New("duplicate resolved manifest raw-data object")
			}
			seen[name] = true
			objects.Groups = append(objects.Groups, ColumnGroupObjectV3{Path: name, Columns: group.Columns, Start: file.Start, End: file.End, Rows: file.End - file.Start})
		}
	}
	field := strconv.FormatInt(textFieldID, 10)
	if textFieldID != 0 && !columns[field] {
		return nil, errors.New("missing TEXT column in manifest")
	}
	// LOB paths are relative to the partition's lobs/ directory, not the segment.
	root := path.Join(path.Dir(basePath), "lobs")
	expectedDir := path.Join(root, field, "_data")
	for _, lob := range manifest.LOBFiles {
		if lob.FieldID != textFieldID || lob.FileSizeBytes <= 0 || lob.TotalRows <= 0 || lob.ValidRows <= 0 || lob.ValidRows > lob.TotalRows {
			return nil, errors.New("invalid LOB field or row count")
		}
		if lob.Path != path.Clean(lob.Path) {
			return nil, errors.New("non-canonical LOB path")
		}
		if !path.IsAbs(lob.Path) && !strings.HasPrefix(lob.Path, root+"/") {
			lob.Path = path.Join(root, lob.Path)
		}
		if path.Dir(lob.Path) != expectedDir || path.Ext(lob.Path) != ".vx" || seen[lob.Path] {
			return nil, errors.New("invalid or duplicate LOB object")
		}
		seen[lob.Path] = true
		objects.LOBs = append(objects.LOBs, lob)
	}
	return &objects, nil
}
