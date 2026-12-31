package flusherimpl

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/flushcommon/metacache"
	"github.com/milvus-io/milvus/internal/flushcommon/metacache/pkoracle"
	"github.com/milvus-io/milvus/internal/flushcommon/pipeline"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/util/idalloc"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

func TestRecoverSyncsV2BinlogIDsBeforeStartingServices(t *testing.T) {
	files := []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 1001}}}}
	for _, tc := range []struct {
		name     string
		segment  *datapb.SegmentInfo
		buildErr error
		syncIDs  bool
	}{
		{name: "empty channel"},
		{name: "failed recovery", buildErr: context.Canceled},
		{name: "no previous files", segment: &datapb.SegmentInfo{State: commonpb.SegmentState_Growing, StorageVersion: storage.StorageV2}},
		{name: "flushed", segment: &datapb.SegmentInfo{State: commonpb.SegmentState_Flushed, StorageVersion: storage.StorageV2, Binlogs: files}},
		{name: "V1", segment: &datapb.SegmentInfo{State: commonpb.SegmentState_Growing, StorageVersion: storage.StorageV1, Binlogs: files}},
		{name: "V3", segment: &datapb.SegmentInfo{State: commonpb.SegmentState_Growing, StorageVersion: storage.StorageV3, Binlogs: files}},
		{name: "legacy V2", segment: &datapb.SegmentInfo{State: commonpb.SegmentState_Growing, StorageVersion: storage.StorageV2, Binlogs: files}, syncIDs: true},
		{name: "streaming V2", segment: &datapb.SegmentInfo{State: commonpb.SegmentState_Growing, StorageVersion: storage.StorageV2, Binlogs: files, IsCreatedByStreaming: true}, syncIDs: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resource.InitForTest(t)
			t.Cleanup(resource.Resource().TimeTickInspector().Close)
			// This node cached an older range while writing another WAL.
			next := idalloc.NewMAllocator(resource.Resource().IDAllocator())
			cached, err := next.AllocOne()
			require.NoError(t, err)
			previous := idalloc.NewIDAllocator(resource.Resource().MixCoordClient())
			last, err := previous.Allocate(t.Context())
			require.NoError(t, err)

			cache := metacache.NewMetaCache(&datapb.ChannelWatchInfo{Vchan: &datapb.VchannelInfo{}}, nil, nil)
			if tc.segment != nil {
				cache.AddSegment(tc.segment, func(*datapb.SegmentInfo) pkoracle.PkStat { return nil }, metacache.NoneBm25StatsFactory)
			}
			service := &dataSyncServiceWrapper{ds: pipeline.NewDataSyncServiceWithMetaCache(cache)}
			build := mockey.Mock((*flusherComponents).buildDataSyncServiceWithRetry).Return(service, tc.buildErr).Build()
			defer build.UnPatch()
			var first int64
			start := mockey.Mock((*dataSyncServiceWrapper).Start).To(func(*dataSyncServiceWrapper) {
				first, err = next.AllocOne()
				require.NoError(t, err)
			}).Build()
			defer start.UnPatch()

			fc := newTestWALFlusher(nil).flusherComponents
			err = fc.recover(t.Context(), map[string]*datapb.GetChannelRecoveryInfoResponse{"v1": {}})
			require.ErrorIs(t, err, tc.buildErr)
			if tc.buildErr != nil {
				require.Zero(t, first)
				first, err = next.AllocOne()
				require.NoError(t, err)
			}
			if tc.syncIDs {
				require.Greater(t, first, int64(last))
			} else {
				require.Equal(t, cached+1, first)
			}
		})
	}
}
