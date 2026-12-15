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

// Package backfillstats validates writer measurements against immutable column-group files.
package backfillstats

import (
	"math"
	"strconv"

	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type Report struct {
	BaseVersion int64   `json:"baseVersion"`
	Groups      []Group `json:"groups"`
}

type Group struct {
	FieldIDs []int64 `json:"fieldIds"`
	Format   string  `json:"format"`
	Files    []File  `json:"files"`
}

type File struct {
	Path       string          `json:"path"`
	StartIndex int64           `json:"startIndex"`
	EndIndex   int64           `json:"endIndex"`
	MemorySize *int64          `json:"memorySize"`
	Fields     map[int64]Field `json:"fields"`
}

type Field struct {
	NullCount         *int64 `json:"nullCount"`
	ValidElementCount *int64 `json:"validElementCount"`
}

type Measurement struct {
	MemorySize         int64
	NullCounts         map[int64]int64
	ValidElementCounts map[int64]int64
}

// Measure requires an explicit count (including zero) for every physical column.
// Optional element counts must cover every file or be absent in every file.
func (g Group) Measure(data packed.ColumnGroupEntry, rows int64) (Measurement, error) {
	var zero Measurement
	if rows <= 0 || len(g.FieldIDs) == 0 || len(g.FieldIDs) != len(data.Columns) || g.Format != data.Format ||
		len(g.Files) == 0 || len(g.Files) != len(data.Files) {
		return zero, merr.WrapErrParameterInvalidMsg("backfill statistics disagree with column group %v", data.Columns)
	}
	m := Measurement{NullCounts: make(map[int64]int64), ValidElementCounts: make(map[int64]int64)}
	for i, id := range g.FieldIDs {
		if _, dup := m.NullCounts[id]; dup || strconv.FormatInt(id, 10) != data.Columns[i] {
			return zero, merr.WrapErrParameterInvalidMsg("backfill statistics field %d disagrees with column group %v", id, data.Columns)
		}
		m.NullCounts[id] = 0
	}
	var covered int64
	seen := make(map[string]bool, len(g.Files))
	for i, f := range g.Files {
		expected := data.Files[i]
		if f.Path == "" || seen[f.Path] || f.Path != expected.Path || f.StartIndex != expected.StartIndex || f.EndIndex != expected.EndIndex ||
			f.StartIndex < 0 || f.EndIndex <= f.StartIndex || len(f.Fields) != len(g.FieldIDs) {
			return zero, merr.WrapErrParameterInvalidMsg("backfill statistics have invalid or mismatched file %q", f.Path)
		}
		seen[f.Path] = true
		n := f.EndIndex - f.StartIndex
		if n > rows-covered || f.MemorySize == nil || *f.MemorySize < 0 || *f.MemorySize > math.MaxInt64-m.MemorySize {
			return zero, merr.WrapErrParameterInvalidMsg("invalid row coverage or memory size for backfill file %q", f.Path)
		}
		covered += n
		m.MemorySize += *f.MemorySize
		for _, id := range g.FieldIDs {
			field := f.Fields[id]
			if field.NullCount == nil || *field.NullCount < 0 || *field.NullCount > n {
				return zero, merr.WrapErrParameterInvalidMsg("missing or invalid nullCount for backfill field %d file %q", id, f.Path)
			}
			m.NullCounts[id] += *field.NullCount
			previous, known := m.ValidElementCounts[id]
			if i > 0 && known != (field.ValidElementCount != nil) {
				return zero, merr.WrapErrParameterInvalidMsg("partial validElementCount for backfill field %d", id)
			}
			if count := field.ValidElementCount; count != nil {
				if *count < 0 || *count > math.MaxInt64-previous {
					return zero, merr.WrapErrParameterInvalidMsg("invalid validElementCount for backfill field %d", id)
				}
				m.ValidElementCounts[id] = previous + *count
			}
		}
	}
	if covered != rows {
		return zero, merr.WrapErrParameterInvalidMsg("backfill statistics cover %d rows, expected %d", covered, rows)
	}
	return m, nil
}
