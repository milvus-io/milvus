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

package external

import (
	"maps"
	"regexp"
	"slices"

	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

var fingerprintV1 = regexp.MustCompile(`^v1:[0-9a-f]{64}$`)

type refreshPlan struct {
	format    string
	files     []packed.Fragment
	positions map[string]int
	used      []bool
}

func supportsFingerprintReuse(format string) bool {
	return format == externalspec.FormatLanceTable || format == externalspec.FormatDeltaLakeTable
}

func planRefresh(format string, files []packed.Fragment) (*refreshPlan, error) {
	fingerprinted := supportsFingerprintReuse(format)
	p := &refreshPlan{
		format:    format,
		files:     files,
		positions: make(map[string]int, len(files)),
		used:      make([]bool, len(files)),
	}
	// Planning rejects duplicate files. Row ranges and Paimon split descriptors distinguish fragments sharing a path.
	for i, f := range files {
		if fingerprinted {
			fp := f.Properties["fingerprint"]
			if f.EndRow <= f.StartRow {
				return nil, merr.WrapErrDataIntegrityMsg("invalid explored %s fragment %d", format, i)
			}
			// A legacy scan can be replayed for a rebuild, never for matching.
			if !fingerprintV1.MatchString(fp) {
				continue
			}
		}
		p.positions[packed.FragmentIdentity(f, format)] = i
	}
	return p, nil
}

// Follow manifest order regardless of Explore order. Parallel projections
// must refer to the same slice at each offset.
func (p *refreshPlan) match(groups []packed.ColumnGroupEntry, rows int64) []int {
	var matched []int
	var seen map[int]bool
	for _, g := range groups {
		if g.Format != p.format {
			continue
		}
		first := matched == nil
		if len(g.Files) == 0 || (!first && len(g.Files) != len(matched)) {
			return nil
		}
		if first {
			matched = make([]int, len(g.Files))
			seen = make(map[int]bool, len(g.Files))
		}
		for i, f := range g.Files {
			key := packed.FragmentIdentity(packed.Fragment{
				FilePath:   f.Path,
				StartRow:   f.StartIndex,
				EndRow:     f.EndIndex,
				Properties: f.Properties,
			}, p.format)
			pos, ok := p.positions[key]
			if !ok || p.used[pos] {
				return nil
			}
			if first {
				if seen[pos] {
					return nil
				}
				seen[pos] = true
				matched[i] = pos
				rows -= p.files[pos].RowCount
			} else if pos != matched[i] {
				return nil
			}
		}
	}
	if rows != 0 {
		return nil
	}
	return matched
}

// Only consume slices after the segment passes the function and schema checks.
// Added columns must follow the same row order as the retained groups.
func (p *refreshPlan) consume(matched []int, needFragments bool) []packed.Fragment {
	var fragments []packed.Fragment
	if needFragments {
		fragments = make([]packed.Fragment, len(matched))
	}
	for i, pos := range matched {
		p.used[pos] = true
		if needFragments {
			fragments[i] = p.files[pos]
		}
	}
	return fragments
}

func (p *refreshPlan) propertyUpdates(groups []packed.ColumnGroupEntry, matched []int) []packed.ColumnGroupEntry {
	var changed []packed.ColumnGroupEntry
	for _, g := range groups {
		if g.Format != p.format {
			continue
		}
		var files []packed.ColumnGroupFileEntry
		for i, pos := range matched {
			fresh := p.files[pos].Properties
			if maps.Equal(g.Files[i].Properties, fresh) {
				continue
			}
			if files == nil {
				files = slices.Clone(g.Files)
			}
			// Replace the whole map so obsolete keys disappear.
			files[i].Properties = maps.Clone(fresh)
		}
		if files != nil {
			g.Files = files
			changed = append(changed, g)
		}
	}
	return changed
}

func (t *RefreshExternalCollectionTask) matchTableSegment(p *refreshPlan, seg *datapb.SegmentInfo) ([]int, []packed.ColumnGroupEntry, error) {
	if len(p.positions) == 0 {
		return nil, nil, nil
	}
	base := seg.GetManifestPath()
	_, version, err := packed.UnmarshalManifestPath(base)
	if err != nil || version <= 0 {
		return nil, nil, nil
	}
	groups, err := packed.ReadManifestColumnGroups(base, t.req.GetStorageConfig())
	if err != nil {
		return nil, nil, err
	}
	return p.match(groups, seg.GetNumOfRows()), groups, nil
}
