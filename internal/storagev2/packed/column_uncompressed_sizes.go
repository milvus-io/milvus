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
	"strconv"
)

const columnUncompressedSizesProperty = "column_uncompressed_sizes"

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
