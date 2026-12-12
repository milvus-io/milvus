package gc

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

func TestL0RetentionProtectsCompactedLogsThroughBothSweeps(t *testing.T) {
	ctx := t.Context()
	m, dm, err := newMemoryMetaWithSnapshot(t)
	require.NoError(t, err)
	root := t.TempDir()
	defer mockey.Mock(binlog.GetRootPath).Return(root).Build().UnPatch()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	gc := NewGarbageCollector(m, meta.NewMockHandler(), GcTestDomainOption(dm, GcOption{
		Cli: cm, StreamingNodeCatalog: MockCheckpointCatalog(t, 90),
	}))
	defer gc.Close()
	const (
		ch   = "p_1v0"
		idle = "p_1v1"
	)
	views := dataview.NewManager(m.Catalog.(dataview.Catalog), nil)
	m.DataViewManager = views
	_, err = views.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{
		CollectionID: 1, VChannels: []string{ch, idle}, TransformStarts: map[string]uint64{ch: 10, idle: 60},
	})
	require.NoError(t, err)
	// The parent covers deletes through 30. Its replacement covers through 100.
	view, commit, abort, err := views.PrepareFlush(ctx, dataview.FlushDataViewEvent{
		CollectionID: 1, GrowingTransformStarts: map[string]uint64{ch: 100},
		Segments: []dataview.LoadableSegment{{SegmentID: 11, PartitionID: 10, VChannel: ch, TransformStartAfterTimetick: 30}},
	})
	require.NoError(t, err)
	defer abort()
	require.NoError(t, m.Catalog.(dataview.Catalog).SaveDataView(ctx, view))
	commit()
	parent, err := views.Latest(ctx, 1)
	require.NoError(t, err)
	require.NotNil(t, parent)
	defer parent.Deref()
	_, err = views.RecomputeNow(ctx, 1, func(context.Context, int64, *viewpb.DataViewOfCollection) ([]dataview.LoadableSegment, error) {
		return []dataview.LoadableSegment{{SegmentID: 12, PartitionID: 10, VChannel: ch, TransformStartAfterTimetick: 100}}, nil
	})
	require.NoError(t, err)
	require.NoError(t, views.GarbageCollect(ctx, 1, 1))

	add := func(id int64, channel string, end, commitTs uint64) string {
		t.Helper()
		file := metautil.BuildDeltaLogPath(root, 1, 10, id, 1000+id)
		require.NoError(t, cm.Write(ctx, file, []byte("delta")))
		require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: id, CollectionID: 1, PartitionID: 10, InsertChannel: channel, Level: datapb.SegmentLevel_L0,
			State: commonpb.SegmentState_Dropped, Compacted: true, DroppedAt: uint64(time.Now().Add(-time.Hour).UnixNano()),
			CommitTimestamp: commitTs, DmlPosition: &msgpb.MsgPosition{ChannelName: channel, Timestamp: end},
			Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogID: 1000 + id}}}},
		})))
		return file
	}
	needed := add(21, ch, 50, 0)
	covered := add(22, ch, 30, 0)
	imported := add(23, ch, 20, 70)
	other := add(24, idle, 60, 0)
	stalled := add(25, idle, 61, 0)
	lagging := add(26, ch, 95, 0)
	orphan := metautil.BuildDeltaLogPath(root, 1, 10, 21, 9999)
	require.NoError(t, cm.Write(ctx, orphan, []byte("orphan")))
	gc.RecycleDroppedSegments(ctx, nil)
	gc.RecycleUnusedBinlogFiles(ctx)
	require.FileExists(t, needed)
	require.FileExists(t, imported)
	require.FileExists(t, stalled)
	require.NoFileExists(t, covered)
	require.NoFileExists(t, other)
	require.NoFileExists(t, orphan)
	require.NotNil(t, m.GetSegment(ctx, 21))
	require.Nil(t, m.GetSegment(ctx, 22))
	require.Len(t, m.CommittedL0Segments(1, ch, 10), 3)

	parent.Deref()
	require.NoError(t, views.GarbageCollect(ctx, 1, 1))
	gc.RecycleDroppedSegments(ctx, nil)
	require.NoFileExists(t, needed)
	require.NoFileExists(t, imported)
	require.Nil(t, m.GetSegment(ctx, 21))
	require.FileExists(t, stalled)
	require.FileExists(t, lagging, "the physical WAL checkpoint still applies")

	// A terminal drop releases an idle channel once its last reader exits.
	last, err := views.Latest(ctx, 1)
	require.NoError(t, err)
	require.NotNil(t, last)
	_, err = views.OnDropCollection(ctx, 1)
	require.NoError(t, err)
	lookups := 0
	gc.Option.CollectionDropped = func(context.Context, int64) (bool, error) {
		lookups++
		return true, nil
	}
	unknown := add(27, idle, 0, 0)
	gc.RecycleDroppedSegments(ctx, nil)
	require.FileExists(t, stalled)
	require.FileExists(t, unknown)
	last.Deref()
	gc.RecycleDroppedSegments(ctx, nil)
	require.Equal(t, 1, lookups, "look up terminal state once per collection and sweep")
	require.NoFileExists(t, stalled)
	require.NoFileExists(t, unknown)
	require.FileExists(t, lagging)
}

func TestL0RetentionUnknownBoundsAndDrop(t *testing.T) {
	ctx := t.Context()
	m, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	gc := &GarbageCollector{Meta: m}
	segment := meta.NewSegmentInfo(&datapb.SegmentInfo{
		CollectionID: 1, InsertChannel: "p_1v0", Level: datapb.SegmentLevel_L0, State: commonpb.SegmentState_Dropped,
		DmlPosition: &msgpb.MsgPosition{Timestamp: 10},
	})
	require.False(t, gc.l0Retention(ctx, 1).covers(segment))
	views := dataview.NewManager(m.Catalog.(dataview.Catalog), nil)
	m.DataViewManager = views
	require.False(t, gc.l0Retention(ctx, 1).covers(segment))
	gc.Option.CollectionDropped = func(context.Context, int64) (bool, error) { return false, nil }
	require.False(t, gc.l0Retention(ctx, 1).covers(segment))
	_, err = views.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{
		CollectionID: 1, VChannels: []string{"p_1v0"}, TransformStarts: map[string]uint64{"p_1v0": 10},
	})
	require.NoError(t, err)
	require.True(t, gc.l0Retention(ctx, 1).covers(segment))
	require.False(t, gc.l0Retention(ctx, 2).covers(segment))
	segment.InsertChannel = "p_1v1"
	require.False(t, gc.l0Retention(ctx, 1).covers(segment))
	segment.InsertChannel = "p_1v0"
	segment.DmlPosition = nil
	require.False(t, gc.l0Retention(ctx, 1).covers(segment))
	ref, err := views.Latest(ctx, 1)
	require.NoError(t, err)
	_, err = views.OnDropCollection(ctx, 1)
	require.NoError(t, err)
	gc.Option.CollectionDropped = func(context.Context, int64) (bool, error) { return true, nil }
	require.False(t, gc.l0Retention(ctx, 1).covers(segment))
	ref.Deref()
	gc.Option.CollectionDropped = func(context.Context, int64) (bool, error) { return false, context.DeadlineExceeded }
	require.False(t, gc.l0Retention(ctx, 1).covers(segment))
	gc.Option.CollectionDropped = func(context.Context, int64) (bool, error) { return true, nil }
	require.True(t, gc.l0Retention(ctx, 1).covers(segment))
	m.DataViewManager = dataview.NewManager(m.Catalog.(dataview.Catalog), nil)
	require.True(t, gc.l0Retention(ctx, 1).covers(segment), "a terminal drop survives recovery")
}
