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
	"encoding/json"
	"math"
	"path"
	"strconv"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/schemautil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type lobFileSizeEntry struct {
	Path          string
	FieldID       int64
	TotalRows     int64
	ValidRows     int64
	FileSizeBytes int64
	TotalBytes    int64
}

type seenLobFile struct {
	fieldID    int64
	totalBytes int64
}

const columnUncompressedSizesProperty = "column_uncompressed_sizes"

func fieldUncompressedSizes(
	schema *schemapb.CollectionSchema,
	groups []ColumnGroupEntry,
	lobEntries []lobFileSizeEntry,
	numRows int64,
) (map[int64]uint64, bool) {
	if schema == nil || numRows <= 0 {
		return nil, false
	}
	sizes, complete := columnUncompressedSizes(groups, numRows)
	if len(sizes) == 0 {
		return nil, false
	}
	lobSizes, invalidLobFields, lobOK := lobUncompressedSizes(lobEntries)
	if !lobOK {
		return nil, false
	}
	resolver := typeutil.NewStorageColumnResolver(schema)
	complete = complete && schema.GetExternalSource() == "" && !resolver.IsMilvusTable() && !typeutil.IsExternalCollection(schema)
	if complete {
		for column := range sizes {
			id, err := strconv.ParseInt(column, 10, 64)
			if err != nil || id < 0 || strconv.FormatInt(id, 10) != column {
				complete = false
				break
			}
		}
	}
	if complete {
		for id := range lobSizes {
			if _, ok := sizes[strconv.FormatInt(id, 10)]; !ok {
				complete = false
				break
			}
		}
	}
	if complete {
		for id := range invalidLobFields {
			if _, ok := sizes[strconv.FormatInt(id, 10)]; !ok {
				complete = false
				break
			}
		}
	}
	fields := make(map[int64]uint64, len(sizes))
	for _, field := range typeutil.GetAllFieldSchemas(schema) {
		column, stored := resolver.ManifestStoredColumnName(field)
		if !stored {
			continue
		}
		id := field.GetFieldID()
		_, invalidLob := invalidLobFields[id]
		lobBytes, hasLob := lobSizes[id]
		if size, ok := sizes[column]; ok {
			if invalidLob {
				continue
			}
			if hasLob {
				if lobBytes > math.MaxUint64-size {
					continue
				}
				fields[id] = size + lobBytes
			} else {
				fields[id] = size
			}
		} else if complete && !invalidLob && !hasLob && !common.IsSystemField(id) && !field.GetIsFunctionOutput() &&
			(field.GetNullable() || field.GetDefaultValue() != nil || schemautil.IsAddedStructSubField(field)) {
			fields[id] = 0
		}
	}
	return fields, complete
}

func isValidLobSizeEntry(entry lobFileSizeEntry) bool {
	if entry.TotalRows < 0 || entry.ValidRows < 0 || entry.FileSizeBytes < 0 || entry.TotalBytes < 0 {
		return false
	}
	// Legacy manifests (v5/v6) default total_bytes to 0 for non-empty LOB files.
	// Fail closed rather than under-counting or falling back to encoded file size.
	if (entry.TotalRows > 0 || entry.ValidRows > 0 || entry.FileSizeBytes > 0) && entry.TotalBytes == 0 {
		return false
	}
	return true
}

func lobUncompressedSizes(entries []lobFileSizeEntry) (map[int64]uint64, map[int64]struct{}, bool) {
	if len(entries) == 0 {
		return nil, nil, true
	}
	lobSizes := make(map[int64]uint64)
	invalidFields := make(map[int64]struct{})
	seenPaths := make(map[string]seenLobFile, len(entries))
	markInvalid := func(fieldID int64) {
		invalidFields[fieldID] = struct{}{}
		delete(lobSizes, fieldID)
	}
	for _, entry := range entries {
		if entry.FieldID < 0 {
			return nil, nil, false
		}
		// Manifest::ReadFrom resolves an empty LOB path to the partition's
		// lobs/ directory. Check the final component without changing the key.
		_, name := path.Split(entry.Path)
		switch name {
		case "", ".", "..", "lobs":
			if entry.FieldID == 0 {
				return nil, nil, false
			}
			markInvalid(entry.FieldID)
			continue
		}
		if seen, duplicate := seenPaths[entry.Path]; duplicate {
			if seen.fieldID != entry.FieldID {
				markInvalid(seen.fieldID)
				markInvalid(entry.FieldID)
				continue
			}
			if !isValidLobSizeEntry(entry) || seen.totalBytes != entry.TotalBytes {
				markInvalid(entry.FieldID)
			}
			continue
		}
		seenPaths[entry.Path] = seenLobFile{
			fieldID:    entry.FieldID,
			totalBytes: entry.TotalBytes,
		}
		if !isValidLobSizeEntry(entry) {
			markInvalid(entry.FieldID)
			continue
		}
		if _, invalid := invalidFields[entry.FieldID]; invalid {
			continue
		}
		bytes := uint64(entry.TotalBytes)
		current := lobSizes[entry.FieldID]
		if bytes > math.MaxUint64-current {
			markInvalid(entry.FieldID)
			continue
		}
		lobSizes[entry.FieldID] = current + bytes
	}
	return lobSizes, invalidFields, true
}

func columnUncompressedSizes(groups []ColumnGroupEntry, numRows int64) (map[string]uint64, bool) {
	result := make(map[string]uint64)
	seen := make(map[string]struct{})
	complete := len(groups) > 0 && numRows > 0
	for _, group := range groups {
		if len(group.Columns) == 0 {
			complete = false
		}
		sizes := groupColumnUncompressedSizes(group, numRows)
		for _, column := range group.Columns {
			if column == "" {
				complete = false
				continue
			}
			if _, duplicate := seen[column]; duplicate {
				delete(result, column)
				continue
			}
			seen[column] = struct{}{}
			if size, ok := sizes[column]; ok {
				result[column] = size
			}
		}
	}
	return result, complete && len(result) == len(seen)
}

func groupColumnUncompressedSizes(group ColumnGroupEntry, numRows int64) map[string]uint64 {
	totals := make(map[string]uint64, len(group.Columns))
	for _, column := range group.Columns {
		totals[column] = 0
	}
	var rows int64
	paths := make(map[string]struct{}, len(group.Files))
	for _, file := range group.Files {
		// Native writer ranges start at zero in each rolled file. A file's
		// byte totals cannot be apportioned to an external row slice.
		if file.StartIndex != 0 || file.EndIndex <= 0 || file.EndIndex > numRows-rows {
			return nil
		}
		if _, duplicate := paths[file.Path]; duplicate || file.Path == "" {
			return nil
		}
		paths[file.Path] = struct{}{}
		rows += file.EndIndex

		var sizes map[string]json.RawMessage
		raw := file.Properties[columnUncompressedSizesProperty]
		if raw == "" || json.Unmarshal([]byte(raw), &sizes) != nil {
			return nil
		}
		for column, total := range totals {
			bytes, err := strconv.ParseUint(string(sizes[column]), 10, 64)
			if err != nil || bytes > math.MaxUint64-total {
				delete(totals, column)
				continue
			}
			totals[column] = total + bytes
		}
	}
	if rows != numRows {
		return nil
	}
	return totals
}
