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

package datacoord

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestManifestStatsSummaryReaders(t *testing.T) {
	const (
		base     = "files/insert_log/1/1/42"
		textPath = base + "/_stats/text_index.100/9001/7/index.v3"
		jsonFile = "shared_key_index/data"
	)
	h, cut := anchorFixture(t)
	seg := admissionSegment(42)
	seg.Binlogs = nil
	seg.StorageVersion = storage.StorageV3
	seg.ManifestPath = packed.MarshalManifestPath(base, 17)
	seg.TextStatsLogs = map[int64]*datapb.TextIndexStats{
		100: {FieldID: 100, BuildID: 9001, Version: 7},
	}
	seg.JsonKeyStats = map[int64]*datapb.JsonKeyStats{
		101: {FieldID: 101, BuildID: 9002, Version: 5},
	}
	h.s.meta.Segments.SetSegment(seg.ID, seg)
	original := proto.CloneOf(seg.SegmentInfo)

	t.Run("canceled file expansion fails the batch", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		require.ErrorIs(t, expandSegmentStats(ctx, []*datapb.SegmentInfo{proto.CloneOf(original)}), context.Canceled)
	})

	var readErr error
	expand := mockey.Mock(packed.ExpandManifestStats).To(func(_ context.Context, info *datapb.SegmentInfo, _ *indexpb.StorageConfig) error {
		if readErr != nil && info.GetID() == original.GetID() {
			return readErr
		}
		text, jsonStats := info.GetTextStatsLogs()[100], info.GetJsonKeyStats()[101]
		text.Files = []string{textPath}
		jsonStats.Files = []string{jsonFile}
		return nil
	}).Build()
	defer expand.UnPatch()

	t.Run("GetSegmentInfo expands summaries only on request", func(t *testing.T) {
		for _, includeUnhealthy := range []bool{false, true} {
			req := &datapb.GetSegmentInfoRequest{SegmentIDs: []int64{seg.ID}, IncludeUnHealthy: includeUnhealthy}
			before := expand.Times()
			resp, err := h.s.GetSegmentInfo(t.Context(), req)
			require.NoError(t, err)
			require.NoError(t, merr.Error(resp.GetStatus()))
			require.Equal(t, before, expand.Times())
			require.Len(t, resp.Infos, 1)
			require.True(t, proto.Equal(original, resp.Infos[0]))
			resp.Infos[0].TextStatsLogs[100].BuildID++
			require.True(t, proto.Equal(original, h.s.meta.GetSegment(t.Context(), seg.ID).SegmentInfo))

			req.IncludeStatsFiles = true
			resp, err = h.s.GetSegmentInfo(t.Context(), req)
			require.NoError(t, err)
			require.NoError(t, merr.Error(resp.GetStatus()))
			require.Equal(t, before+1, expand.Times())
			require.Len(t, resp.Infos, 1)
			require.Equal(t, []string{textPath}, resp.Infos[0].TextStatsLogs[100].Files)
			require.Equal(t, []string{jsonFile}, resp.Infos[0].JsonKeyStats[101].Files)
			require.True(t, proto.Equal(original, h.s.meta.GetSegment(t.Context(), seg.ID).SegmentInfo))
		}
	})

	t.Run("GetSegmentInfo keeps existing lists without manifest reads", func(t *testing.T) {
		full := seg.Clone()
		full.ID = 44
		full.ManifestPath = packed.MarshalManifestPath("files/insert_log/1/1/44", 17)
		full.TextStatsLogs[100].Files = []string{"existing-text"}
		full.JsonKeyStats[101].Files = []string{"existing-json"}
		h.s.meta.Segments.SetSegment(full.ID, full)
		defer h.s.meta.Segments.DropSegment(full.ID)
		before := expand.Times()
		for _, includeFiles := range []bool{false, true} {
			req := &datapb.GetSegmentInfoRequest{SegmentIDs: []int64{full.ID}, IncludeStatsFiles: includeFiles}
			resp, err := h.s.GetSegmentInfo(t.Context(), req)
			require.NoError(t, err)
			require.NoError(t, merr.Error(resp.GetStatus()))
			require.Len(t, resp.Infos, 1)
			require.True(t, proto.Equal(full.SegmentInfo, resp.Infos[0]))
			require.Equal(t, before, expand.Times())
		}
	})

	t.Run("both snapshot paths capture complete files on detached segments", func(t *testing.T) {
		legacy, err := h.GenSnapshot(t.Context(), seg.CollectionID, []*msgpb.MsgPosition{cut})
		require.NoError(t, err)
		anchored := &snapshotstorage.SnapshotData{}
		require.NoError(t, h.appendSnapshotBase(t.Context(), anchored, seg.SegmentInfo, 17, nil, nil))
		for _, data := range []*snapshotstorage.SnapshotData{legacy, anchored} {
			require.Len(t, data.Segments, 1)
			desc := data.Segments[0]
			require.Equal(t, original.ManifestPath, desc.ManifestPath)
			require.Equal(t, []string{textPath}, desc.TextIndexFiles[100].Files)
			require.Equal(t, []string{base + "/_stats/json_stats.101/" + jsonFile}, desc.JsonKeyIndexFiles[101].Files)
		}
		require.True(t, proto.Equal(original, h.s.meta.GetSegment(t.Context(), seg.ID).SegmentInfo))
	})

	t.Run("manifest failure cannot publish a partial response or snapshot", func(t *testing.T) {
		readErr = merr.WrapErrDataIntegrityMsg("missing stats")
		// A successful sibling may have already populated its detached copy.
		sibling := seg.Clone()
		sibling.ID = 43
		sibling.ManifestPath = packed.MarshalManifestPath("files/insert_log/1/1/43", 17)
		h.s.meta.Segments.SetSegment(sibling.ID, sibling)
		req := &datapb.GetSegmentInfoRequest{SegmentIDs: []int64{sibling.ID, seg.ID}}
		resp, err := h.s.GetSegmentInfo(t.Context(), req)
		require.NoError(t, err)
		require.NoError(t, merr.Error(resp.GetStatus()))
		require.Len(t, resp.GetInfos(), 2)
		req.IncludeStatsFiles = true
		resp, err = h.s.GetSegmentInfo(t.Context(), req)
		require.NoError(t, err)
		require.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrDataIntegrity)
		require.Empty(t, resp.GetInfos())
		require.Empty(t, h.s.meta.GetSegment(t.Context(), sibling.ID).GetTextStatsLogs()[100].GetFiles())
		require.Empty(t, h.s.meta.GetSegment(t.Context(), sibling.ID).GetJsonKeyStats()[101].GetFiles())
		h.s.meta.Segments.DropSegment(sibling.ID)
		legacy, err := h.GenSnapshot(t.Context(), seg.CollectionID, []*msgpb.MsgPosition{cut})
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
		require.Nil(t, legacy)
		anchored := &snapshotstorage.SnapshotData{}
		require.ErrorIs(t, h.appendSnapshotBase(t.Context(), anchored, seg.SegmentInfo, 17, nil, nil), merr.ErrDataIntegrity)
		require.Empty(t, anchored.Segments)
		require.Empty(t, anchored.SegmentIDs)
	})
}
