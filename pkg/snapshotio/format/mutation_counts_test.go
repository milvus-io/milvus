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

package format

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestRestoredMutationCounts(t *testing.T) {
	for _, c := range []struct {
		name  string
		stats *datapb.Statistics
		files []*datapb.Binlog
		ok    bool
	}{
		{"zero entries", nil, []*datapb.Binlog{{UpdateKeys: 10}}, false},
		{"too few keys", nil, []*datapb.Binlog{{UpdateKeys: 1, EntriesNum: 1000}}, false},
		{"one key per row", nil, []*datapb.Binlog{{UpdateKeys: 23, EntriesNum: 23}}, true},
		{"multi key", nil, []*datapb.Binlog{{UpdateKeys: 100, EntriesNum: 23}}, true},
		{"empty legacy", nil, []*datapb.Binlog{{}}, true},
		{"valid then corrupt", nil, []*datapb.Binlog{{EntriesNum: 3}, {UpdateKeys: 2, EntriesNum: 3}}, false},
		{"negative rows", nil, []*datapb.Binlog{{UpdateKeys: 1, EntriesNum: -1}}, false},
		{"negative updates", &datapb.Statistics{UpdateNumRows: -1}, nil, false},
		{"overflow stats", &datapb.Statistics{UpdateNumRows: math.MaxInt64, DeleteNumRows: 1}, nil, false},
		{"negative file", nil, []*datapb.Binlog{{UpdateKeys: -1, EntriesNum: 1}}, false},
		{"overflow mixed", nil, []*datapb.Binlog{{UpdateKeys: math.MaxInt64, EntriesNum: 1}, {EntriesNum: 1}}, false},
		{"overflow updates", nil, []*datapb.Binlog{{UpdateKeys: 1, EntriesNum: 1}, {UpdateKeys: math.MaxInt64, EntriesNum: 1}}, false},
		{"max", &datapb.Statistics{UpdateNumRows: math.MaxInt64}, []*datapb.Binlog{{UpdateKeys: math.MaxInt64, EntriesNum: 10}}, true},
		{"legacy", nil, []*datapb.Binlog{{EntriesNum: 10}}, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			segment := &datapb.SegmentDescription{SegmentId: 100, Stats: c.stats, Deltalogs: []*datapb.FieldBinlog{{Binlogs: c.files}}}
			raw, err := MarshalSegmentManifest(segment)
			require.NoError(t, err)
			out, err := ParseSegmentManifest(raw, SnapshotFormatVersion)
			wrapped := ManifestEntryToSegment(SegmentToManifestEntry(segment))
			if c.ok {
				require.NoError(t, err)
				require.NotNil(t, out)
				require.NotNil(t, wrapped)
				return
			}
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
			require.Nil(t, out)
			if c.stats != nil {
				require.NotNil(t, wrapped)
				require.Nil(t, wrapped.GetStats())
			} else {
				require.Nil(t, wrapped, "invalid delta counters returned a partial segment")
			}
		})
	}
}

func TestUpdateOnlySegmentStats(t *testing.T) {
	stats := &datapb.Statistics{UpdateNumRows: 3}
	require.True(t, HasNonEmptySegmentStats(stats))
	require.True(t, HasDeltaSegmentStats(stats))
}
