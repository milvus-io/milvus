package datacoord

import (
	"context"
	"fmt"
	"math"
	"path"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/broker"
	"github.com/milvus-io/milvus/internal/datacoord/copysegment"
	"github.com/milvus-io/milvus/internal/datacoord/gc"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/partitionstats"
	"github.com/milvus-io/milvus/internal/datacoord/snapshot"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/metastore/model"
	mocks2 "github.com/milvus-io/milvus/internal/mocks"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	snapshotformat "github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestRetrieveSegment(t *testing.T) {
	segment := func(id int64, state commonpb.SegmentState, parents ...int64) *meta.SegmentInfo {
		return meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:             id,
			State:          state,
			CompactionFrom: parents,
		})
	}

	t.Run("all direct parents indexed", func(t *testing.T) {
		segments := map[int64]*meta.SegmentInfo{
			1: segment(1, commonpb.SegmentState_Dropped),
			2: segment(2, commonpb.SegmentState_Dropped),
			3: segment(3, commonpb.SegmentState_Flushed, 1, 2),
		}
		indexed := typeutil.NewUniqueSet(1, 2)
		flushed, dropped := meta.RetrieveSegment(
			segments,
			typeutil.NewUniqueSet(3),
			typeutil.NewUniqueSet(1, 2),
			func(segmentID UniqueID) bool { return indexed.Contain(segmentID) },
			func(segmentID UniqueID) bool { return indexed.Contain(segmentID) },
		)

		assert.ElementsMatch(t, []int64{1, 2}, flushed.Collect())
		assert.Empty(t, dropped.Collect())
	})

	t.Run("one direct parent unindexed", func(t *testing.T) {
		segments := map[int64]*meta.SegmentInfo{
			1: segment(1, commonpb.SegmentState_Dropped),
			2: segment(2, commonpb.SegmentState_Dropped),
			3: segment(3, commonpb.SegmentState_Flushed, 1, 2),
		}
		indexed := typeutil.NewUniqueSet(1)
		flushed, dropped := meta.RetrieveSegment(
			segments,
			typeutil.NewUniqueSet(3),
			typeutil.NewUniqueSet(1, 2),
			func(segmentID UniqueID) bool { return indexed.Contain(segmentID) },
			func(segmentID UniqueID) bool { return indexed.Contain(segmentID) },
		)

		assert.Equal(t, []int64{3}, flushed.Collect())
		assert.ElementsMatch(t, []int64{1, 2}, dropped.Collect())
	})

	t.Run("does not walk to indexed grandparent", func(t *testing.T) {
		segments := map[int64]*meta.SegmentInfo{
			1: segment(1, commonpb.SegmentState_Dropped),
			2: segment(2, commonpb.SegmentState_Dropped, 1),
			3: segment(3, commonpb.SegmentState_Flushed, 2),
		}
		indexed := typeutil.NewUniqueSet(1)
		flushed, dropped := meta.RetrieveSegment(
			segments,
			typeutil.NewUniqueSet(3),
			typeutil.NewUniqueSet(1, 2),
			func(segmentID UniqueID) bool { return indexed.Contain(segmentID) },
			func(segmentID UniqueID) bool { return indexed.Contain(segmentID) },
		)

		assert.Equal(t, []int64{3}, flushed.Collect())
		assert.ElementsMatch(t, []int64{1, 2}, dropped.Collect())
	})

	t.Run("indexed child wins", func(t *testing.T) {
		segments := map[int64]*meta.SegmentInfo{
			1: segment(1, commonpb.SegmentState_Dropped),
			2: segment(2, commonpb.SegmentState_Flushed, 1),
		}
		indexed := typeutil.NewUniqueSet(1, 2)
		flushed, dropped := meta.RetrieveSegment(
			segments,
			typeutil.NewUniqueSet(2),
			typeutil.NewUniqueSet(1),
			func(segmentID UniqueID) bool { return indexed.Contain(segmentID) },
			func(segmentID UniqueID) bool { return indexed.Contain(segmentID) },
		)

		assert.Equal(t, []int64{2}, flushed.Collect())
		assert.Equal(t, []int64{1}, dropped.Collect())
	})

	t.Run("keeps compactFrom before retirement starts", func(t *testing.T) {
		segments := map[int64]*meta.SegmentInfo{
			1: segment(1, commonpb.SegmentState_Flushed),
			2: segment(2, commonpb.SegmentState_Flushed),
			3: segment(3, commonpb.SegmentState_Flushed, 1, 2),
			4: segment(4, commonpb.SegmentState_Flushed, 1, 2),
		}
		flushed, dropped := meta.RetrieveSegment(
			segments,
			typeutil.NewUniqueSet(1, 2, 3, 4),
			make(typeutil.UniqueSet),
			func(UniqueID) bool { return true },
			func(UniqueID) bool { return true },
		)

		assert.ElementsMatch(t, []int64{1, 2}, flushed.Collect())
		assert.Empty(t, dropped.Collect())
	})

	t.Run("keeps compactTo after retirement starts", func(t *testing.T) {
		segments := map[int64]*meta.SegmentInfo{
			1: segment(1, commonpb.SegmentState_Flushed),
			2: segment(2, commonpb.SegmentState_Dropped),
			3: segment(3, commonpb.SegmentState_Flushed, 1, 2),
			4: segment(4, commonpb.SegmentState_Flushed, 1, 2),
		}
		flushed, dropped := meta.RetrieveSegment(
			segments,
			typeutil.NewUniqueSet(1, 3, 4),
			typeutil.NewUniqueSet(2),
			func(UniqueID) bool { return true },
			func(UniqueID) bool { return true },
		)

		assert.ElementsMatch(t, []int64{3, 4}, flushed.Collect())
		assert.Equal(t, []int64{2}, dropped.Collect())
	})

	t.Run("deduplicates candidates from an immutable snapshot", func(t *testing.T) {
		segments := map[int64]*meta.SegmentInfo{
			1: segment(1, commonpb.SegmentState_Flushed),
			2: segment(2, commonpb.SegmentState_Flushed),
			3: segment(3, commonpb.SegmentState_Flushed, 1, 2),
			4: segment(4, commonpb.SegmentState_Flushed, 3),
		}
		flushed, _ := meta.RetrieveSegment(
			segments,
			typeutil.NewUniqueSet(1, 2, 3, 4),
			make(typeutil.UniqueSet),
			func(UniqueID) bool { return true },
			func(UniqueID) bool { return true },
		)

		assert.ElementsMatch(t, []int64{1, 2}, flushed.Collect())
	})

	t.Run("deduplicates selected ancestors across multiple generations", func(t *testing.T) {
		segments := map[int64]*meta.SegmentInfo{
			1: segment(1, commonpb.SegmentState_Dropped),
			2: segment(2, commonpb.SegmentState_Dropped),
			3: segment(3, commonpb.SegmentState_Dropped, 1, 2),
			4: segment(4, commonpb.SegmentState_Flushed, 1, 2),
			5: segment(5, commonpb.SegmentState_Flushed, 3),
		}
		// Segment 5 remains serviceable while segment 4 falls back to 1 and 2.
		// Recursive deduplication must remove 5 without selecting unready 3.
		indexed := typeutil.NewUniqueSet(1, 2, 5)
		flushed, dropped := meta.RetrieveSegment(
			segments,
			typeutil.NewUniqueSet(4, 5),
			typeutil.NewUniqueSet(1, 2, 3),
			func(segmentID UniqueID) bool { return indexed.Contain(segmentID) },
			func(segmentID UniqueID) bool { return indexed.Contain(segmentID) },
		)

		assert.ElementsMatch(t, []int64{1, 2}, flushed.Collect())
		assert.Equal(t, []int64{3}, dropped.Collect())
	})

	t.Run("keeps child when fallback parent is not explicitly ready", func(t *testing.T) {
		segments := map[int64]*meta.SegmentInfo{
			1: segment(1, commonpb.SegmentState_Dropped),
			2: segment(2, commonpb.SegmentState_Flushed, 1),
		}
		flushed, dropped := meta.RetrieveSegment(
			segments,
			typeutil.NewUniqueSet(2),
			typeutil.NewUniqueSet(1),
			func(segmentID UniqueID) bool { return segmentID == 1 },
			func(UniqueID) bool { return false },
		)

		assert.Equal(t, []int64{2}, flushed.Collect())
		assert.Equal(t, []int64{1}, dropped.Collect())
	})

	t.Run("cancels fallback on partial ancestor coverage", func(t *testing.T) {
		segments := map[int64]*meta.SegmentInfo{
			1: segment(1, commonpb.SegmentState_Dropped),
			2: segment(2, commonpb.SegmentState_Dropped),
			3: segment(3, commonpb.SegmentState_Dropped, 1, 2),
			4: segment(4, commonpb.SegmentState_Flushed, 1, 2),
			5: segment(5, commonpb.SegmentState_Dropped),
			6: segment(6, commonpb.SegmentState_Flushed, 3, 5),
		}
		indexed := typeutil.NewUniqueSet(1, 2, 6)
		flushed, dropped := meta.RetrieveSegment(
			segments,
			typeutil.NewUniqueSet(4, 6),
			typeutil.NewUniqueSet(1, 2, 3, 5),
			func(segmentID UniqueID) bool { return indexed.Contain(segmentID) },
			func(segmentID UniqueID) bool { return indexed.Contain(segmentID) },
		)

		assert.ElementsMatch(t, []int64{4, 6}, flushed.Collect())
		assert.ElementsMatch(t, []int64{1, 2, 3, 5}, dropped.Collect())
	})

	t.Run("expands partial coverage through ready parents", func(t *testing.T) {
		segments := map[int64]*meta.SegmentInfo{
			1: segment(1, commonpb.SegmentState_Dropped),
			2: segment(2, commonpb.SegmentState_Dropped),
			3: segment(3, commonpb.SegmentState_Dropped, 1, 2),
			4: segment(4, commonpb.SegmentState_Flushed, 1, 2),
			5: segment(5, commonpb.SegmentState_Dropped),
			6: segment(6, commonpb.SegmentState_Flushed, 3, 5),
		}
		indexed := typeutil.NewUniqueSet(1, 2, 3, 5, 6)
		flushed, dropped := meta.RetrieveSegment(
			segments,
			typeutil.NewUniqueSet(4, 6),
			typeutil.NewUniqueSet(1, 2, 3, 5),
			func(segmentID UniqueID) bool { return indexed.Contain(segmentID) },
			func(segmentID UniqueID) bool { return indexed.Contain(segmentID) },
		)

		assert.ElementsMatch(t, []int64{1, 2, 5}, flushed.Collect())
		assert.Equal(t, []int64{3}, dropped.Collect())
	})
}

func TestGetQueryVChanPositionsRetrieveM2N(t *testing.T) {
	svr := newTestServer(t)
	defer closeTestServer(t, svr)
	schema := meta.NewTestSchema()

	channel := "ch1"
	svr.meta.AddCollection(&meta.CollectionInfo{
		ID:         1,
		Partitions: []int64{0},
		Schema:     schema,
		StartPositions: []*commonpb.KeyDataPair{
			{
				Key:  channel,
				Data: []byte{8, 9, 10},
			},
		},
	})
	err := svr.indexMeta.CreateIndex(context.TODO(), &model.Index{
		CollectionID: 1,
		FieldID:      2,
		IndexID:      1,
	})
	require.NoError(t, err)

	segArgs := []struct {
		segID   int64
		state   commonpb.SegmentState
		level   datapb.SegmentLevel
		indexed bool
	}{
		{100, commonpb.SegmentState_Growing, datapb.SegmentLevel_L1, false},
		{200, commonpb.SegmentState_Flushing, datapb.SegmentLevel_L1, false},
		{300, commonpb.SegmentState_Flushed, datapb.SegmentLevel_L1, false},
		{400, commonpb.SegmentState_Dropped, datapb.SegmentLevel_L1, true},
		{401, commonpb.SegmentState_Dropped, datapb.SegmentLevel_L1, true},
		{402, commonpb.SegmentState_Dropped, datapb.SegmentLevel_L1, true},
		{403, commonpb.SegmentState_Flushed, datapb.SegmentLevel_L1, true},
		{404, commonpb.SegmentState_Flushed, datapb.SegmentLevel_L1, false},
		// (400[indexed], 401[indexed], 402(indexed) -> 403(indexed), 404(no index))
		{500, commonpb.SegmentState_Flushed, datapb.SegmentLevel_L2, true},
		{600, commonpb.SegmentState_Flushed, datapb.SegmentLevel_L2, false},
		{700, commonpb.SegmentState_Flushed, datapb.SegmentLevel_L0, false},
		{800, commonpb.SegmentState_Dropped, datapb.SegmentLevel_L1, false},
	}

	compactFroms := []int64{400, 401, 402}
	compactTos := []int64{403, 404}

	for _, arg := range segArgs {
		seg := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:            arg.segID,
			CollectionID:  1,
			InsertChannel: channel,
			State:         arg.state,
			Level:         arg.level,
			DmlPosition: &msgpb.MsgPosition{
				ChannelName: channel,
				MsgID:       []byte{1, 2, 3},
			},
			NumOfRows: 2048,
		})

		if lo.Contains(compactTos, arg.segID) {
			seg.CompactionFrom = compactFroms
		}
		err := svr.meta.AddSegment(context.TODO(), seg)
		require.NoError(t, err)

		if arg.indexed {
			err = svr.indexMeta.AddSegmentIndex(context.TODO(), &model.SegmentIndex{
				SegmentID: arg.segID,
				BuildID:   arg.segID,
				IndexID:   1,
			})
			assert.NoError(t, err)
			err = svr.indexMeta.FinishTask(&workerpb.IndexTaskInfo{
				BuildID: arg.segID,
				State:   commonpb.IndexState_Finished,
			})
			assert.NoError(t, err)
		}
	}

	info := svr.handler.GetQueryVChanPositions(&meta.ChannelMeta{Name: channel, CollectionID: 1}, -1)

	totalSegs := len(info.GetLevelZeroSegmentIds()) +
		len(info.GetUnflushedSegmentIds()) +
		len(info.GetFlushedSegmentIds()) +
		len(info.GetDroppedSegmentIds())
	assert.EqualValues(t, 1, info.CollectionID)
	assert.EqualValues(t, len(segArgs)-2, totalSegs)
	assert.ElementsMatch(t, []int64{700}, info.GetLevelZeroSegmentIds())
	assert.ElementsMatch(t, []int64{100}, info.GetUnflushedSegmentIds())
	assert.ElementsMatch(t, []int64{200, 300, 400, 401, 402, 500, 600}, info.GetFlushedSegmentIds())
	assert.ElementsMatch(t, []int64{800}, info.GetDroppedSegmentIds())

	assert.Empty(t, info.GetUnflushedSegments())
	assert.Empty(t, info.GetFlushedSegments())
	assert.Empty(t, info.GetDroppedSegments())
	assert.Empty(t, info.GetIndexedSegments())
	assert.Empty(t, info.GetIndexedSegmentIds())
}

func TestGetQueryVChanPositions(t *testing.T) {
	svr := newTestServer(t)
	defer closeTestServer(t, svr)
	schema := meta.NewTestSchema()
	svr.meta.AddCollection(&meta.CollectionInfo{
		ID:         0,
		Partitions: []int64{0, 1},
		Schema:     schema,
		StartPositions: []*commonpb.KeyDataPair{
			{
				Key:  "ch1",
				Data: []byte{8, 9, 10},
			},
		},
	})
	svr.meta.AddCollection(&meta.CollectionInfo{
		ID:     1,
		Schema: schema,
		StartPositions: []*commonpb.KeyDataPair{
			{
				Key:  "ch0",
				Data: []byte{8, 9, 10},
			},
		},
	})

	err := svr.indexMeta.CreateIndex(context.TODO(), &model.Index{
		CollectionID: 0,
		FieldID:      2,
		IndexID:      1,
	})
	assert.NoError(t, err)

	s1 := &datapb.SegmentInfo{
		ID:            1,
		CollectionID:  0,
		PartitionID:   0,
		InsertChannel: "ch1",
		State:         commonpb.SegmentState_Flushed,
		DmlPosition: &msgpb.MsgPosition{
			ChannelName: "ch1",
			MsgID:       []byte{1, 2, 3},
			MsgGroup:    "",
			Timestamp:   0,
		},
		NumOfRows: 2048,
	}
	err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(s1))
	assert.NoError(t, err)
	err = svr.indexMeta.AddSegmentIndex(context.TODO(), &model.SegmentIndex{
		SegmentID: 1,
		BuildID:   1,
		IndexID:   1,
	})
	assert.NoError(t, err)
	err = svr.indexMeta.FinishTask(&workerpb.IndexTaskInfo{
		BuildID: 1,
		State:   commonpb.IndexState_Finished,
	})
	assert.NoError(t, err)
	s2 := &datapb.SegmentInfo{
		ID:            2,
		CollectionID:  0,
		PartitionID:   0,
		InsertChannel: "ch1",
		State:         commonpb.SegmentState_Growing,
		StartPosition: &msgpb.MsgPosition{
			ChannelName: "ch1",
			MsgID:       []byte{8, 9, 10},
			MsgGroup:    "",
		},
		DmlPosition: &msgpb.MsgPosition{
			ChannelName: "ch1",
			MsgID:       []byte{1, 2, 3},
			MsgGroup:    "",
			Timestamp:   1,
		},
	}
	err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(s2))
	assert.NoError(t, err)
	s3 := &datapb.SegmentInfo{
		ID:            3,
		CollectionID:  0,
		PartitionID:   1,
		InsertChannel: "ch1",
		State:         commonpb.SegmentState_Growing,
		StartPosition: &msgpb.MsgPosition{
			ChannelName: "ch1",
			MsgID:       []byte{8, 9, 10},
			MsgGroup:    "",
		},
		DmlPosition: &msgpb.MsgPosition{
			ChannelName: "ch1",
			MsgID:       []byte{11, 12, 13},
			MsgGroup:    "",
			Timestamp:   2,
		},
	}
	err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(s3))
	assert.NoError(t, err)

	s4 := &datapb.SegmentInfo{
		ID:            4,
		CollectionID:  0,
		PartitionID:   common.AllPartitionsID,
		InsertChannel: "ch1",
		State:         commonpb.SegmentState_Flushed,
		StartPosition: &msgpb.MsgPosition{
			ChannelName: "ch1",
			MsgID:       []byte{8, 9, 10},
			MsgGroup:    "",
			Timestamp:   1,
		},
		DmlPosition: &msgpb.MsgPosition{
			ChannelName: "ch1",
			MsgID:       []byte{11, 12, 13},
			MsgGroup:    "",
			Timestamp:   2,
		},
		Level: datapb.SegmentLevel_L0,
	}
	err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(s4))
	assert.NoError(t, err)

	t.Run("get unexisted channel", func(t *testing.T) {
		vchan := svr.handler.GetQueryVChanPositions(&meta.ChannelMeta{Name: "chx1", CollectionID: 0})
		assert.Empty(t, vchan.UnflushedSegmentIds)
		assert.Empty(t, vchan.FlushedSegmentIds)
	})

	t.Run("empty collection", func(t *testing.T) {
		infos := svr.handler.GetQueryVChanPositions(&meta.ChannelMeta{Name: "ch0_suffix", CollectionID: 1})
		assert.EqualValues(t, 1, infos.CollectionID)
		assert.EqualValues(t, 0, len(infos.FlushedSegmentIds))
		assert.EqualValues(t, 0, len(infos.UnflushedSegmentIds))
		assert.EqualValues(t, 0, len(infos.GetLevelZeroSegmentIds()))
	})

	t.Run("filter partition", func(t *testing.T) {
		infos := svr.handler.GetQueryVChanPositions(&meta.ChannelMeta{Name: "ch1", CollectionID: 0}, 1)
		assert.EqualValues(t, 0, infos.CollectionID)
		assert.EqualValues(t, 1, len(infos.GetLevelZeroSegmentIds()))
		assert.EqualValues(t, uint64(1), infos.GetDeleteCheckpoint().GetTimestamp())
	})

	t.Run("empty collection with passed positions", func(t *testing.T) {
		vchannel := "ch_no_segment_1"
		pchannel := funcutil.ToPhysicalChannel(vchannel)
		infos := svr.handler.GetQueryVChanPositions(&meta.ChannelMeta{
			Name:         vchannel,
			CollectionID: 0,
			StartPosition: &msgpb.MsgPosition{
				ChannelName: pchannel,
				MsgID:       []byte{14, 15, 16},
			},
		})
		assert.EqualValues(t, 0, infos.CollectionID)
		assert.EqualValues(t, vchannel, infos.ChannelName)
		assert.EqualValues(t, 0, len(infos.GetLevelZeroSegmentIds()))
	})
}

func TestGetQueryVChanPositions_PartitionStats(t *testing.T) {
	svr := newTestServer(t)
	defer closeTestServer(t, svr)
	schema := meta.NewTestSchema()
	collectionID := int64(0)
	partitionID := int64(1)
	vchannel := "test_vchannel"
	version := int64(100)
	svr.meta.AddCollection(&meta.CollectionInfo{
		ID:     collectionID,
		Schema: schema,
	})
	svr.partitionStatsMeta.PartitionStatsInfos = map[string]map[int64]*partitionstats.PartitionStatsInfo{
		vchannel: {
			partitionID: {
				CurrentVersion: version,
				Infos: map[int64]*datapb.PartitionStatsInfo{
					version: {Version: version},
				},
			},
			partitionID + 1: {
				CurrentVersion: version + 1,
				Infos: map[int64]*datapb.PartitionStatsInfo{
					version + 1: {Version: version + 1},
				},
			},
		},
	}
	vChannelInfo := svr.handler.GetQueryVChanPositions(&meta.ChannelMeta{Name: vchannel, CollectionID: collectionID}, partitionID)
	statsVersions := vChannelInfo.GetPartitionStatsVersions()
	assert.Equal(t, 1, len(statsVersions))
	assert.Equal(t, int64(100), statsVersions[partitionID])

	vChannelInfo2 := svr.handler.GetQueryVChanPositions(&meta.ChannelMeta{Name: vchannel, CollectionID: collectionID})
	statsVersions2 := vChannelInfo2.GetPartitionStatsVersions()
	assert.Equal(t, 2, len(statsVersions2))
}

func TestGetQueryVChanPositions_Retrieve_unIndexed(t *testing.T) {
	t.Run("ab GC-ed, cde unIndexed", func(t *testing.T) {
		svr := newTestServer(t)
		defer closeTestServer(t, svr)
		schema := meta.NewTestSchema()
		svr.meta.AddCollection(&meta.CollectionInfo{
			ID:     0,
			Schema: schema,
		})
		err := svr.indexMeta.CreateIndex(context.TODO(), &model.Index{
			CollectionID: 0,
			FieldID:      2,
			IndexID:      1,
		})
		assert.NoError(t, err)
		c := &datapb.SegmentInfo{
			ID:            1,
			CollectionID:  0,
			PartitionID:   0,
			InsertChannel: "ch1",
			State:         commonpb.SegmentState_Dropped,
			DmlPosition: &msgpb.MsgPosition{
				ChannelName: "ch1",
				MsgID:       []byte{1, 2, 3},
				MsgGroup:    "",
				Timestamp:   1,
			},
			CompactionFrom: []int64{99, 100}, // a, b which have been GC-ed
		}
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(c))
		assert.NoError(t, err)
		d := &datapb.SegmentInfo{
			ID:            2,
			CollectionID:  0,
			PartitionID:   0,
			InsertChannel: "ch1",
			State:         commonpb.SegmentState_Dropped,
			DmlPosition: &msgpb.MsgPosition{
				ChannelName: "ch1",
				MsgID:       []byte{1, 2, 3},
				MsgGroup:    "",
				Timestamp:   1,
			},
		}
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(d))
		assert.NoError(t, err)
		e := &datapb.SegmentInfo{
			ID:            3,
			CollectionID:  0,
			PartitionID:   1,
			InsertChannel: "ch1",
			State:         commonpb.SegmentState_Flushed,
			DmlPosition: &msgpb.MsgPosition{
				ChannelName: "ch1",
				MsgID:       []byte{1, 2, 3},
				MsgGroup:    "",
				Timestamp:   1,
			},
			CompactionFrom: []int64{1, 2}, // c, d
			NumOfRows:      2048,
		}

		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(e))
		assert.NoError(t, err)
		// vchan := svr.handler.GetQueryVChanPositions(&channelMeta{Name: "ch1", CollectionID: 0})
		// assert.EqualValues(t, 2, len(vchan.FlushedSegmentIds))
		// assert.EqualValues(t, 0, len(vchan.UnflushedSegmentIds))
		// assert.ElementsMatch(t, []int64{c.GetID(), d.GetID()}, vchan.FlushedSegmentIds) // expected c, d
	})

	t.Run("a GC-ed, bcde unIndexed", func(t *testing.T) {
		svr := newTestServer(t)
		defer closeTestServer(t, svr)
		schema := meta.NewTestSchema()
		svr.meta.AddCollection(&meta.CollectionInfo{
			ID:     0,
			Schema: schema,
		})
		err := svr.indexMeta.CreateIndex(context.TODO(), &model.Index{
			CollectionID: 0,
			FieldID:      2,
			IndexID:      1,
		})
		assert.NoError(t, err)
		a := &datapb.SegmentInfo{
			ID:            99,
			CollectionID:  0,
			PartitionID:   0,
			InsertChannel: "ch1",
			State:         commonpb.SegmentState_Dropped,
			DmlPosition: &msgpb.MsgPosition{
				ChannelName: "ch1",
				MsgID:       []byte{1, 2, 3},
				MsgGroup:    "",
				Timestamp:   1,
			},
		}
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(a))
		assert.NoError(t, err)

		c := &datapb.SegmentInfo{
			ID:            1,
			CollectionID:  0,
			PartitionID:   0,
			InsertChannel: "ch1",
			State:         commonpb.SegmentState_Dropped,
			DmlPosition: &msgpb.MsgPosition{
				ChannelName: "ch1",
				MsgID:       []byte{1, 2, 3},
				MsgGroup:    "",
				Timestamp:   1,
			},
			CompactionFrom: []int64{99, 100}, // a, b which have been GC-ed
		}
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(c))
		assert.NoError(t, err)
		d := &datapb.SegmentInfo{
			ID:            2,
			CollectionID:  0,
			PartitionID:   0,
			InsertChannel: "ch1",
			State:         commonpb.SegmentState_Dropped,
			DmlPosition: &msgpb.MsgPosition{
				ChannelName: "ch1",
				MsgID:       []byte{1, 2, 3},
				MsgGroup:    "",
				Timestamp:   1,
			},
		}
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(d))
		assert.NoError(t, err)
		e := &datapb.SegmentInfo{
			ID:            3,
			CollectionID:  0,
			PartitionID:   1,
			InsertChannel: "ch1",
			State:         commonpb.SegmentState_Flushed,
			DmlPosition: &msgpb.MsgPosition{
				ChannelName: "ch1",
				MsgID:       []byte{1, 2, 3},
				MsgGroup:    "",
				Timestamp:   1,
			},
			CompactionFrom: []int64{1, 2}, // c, d
			NumOfRows:      2048,
		}

		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(e))
		assert.NoError(t, err)
		// vchan := svr.handler.GetQueryVChanPositions(&channelMeta{Name: "ch1", CollectionID: 0})
		// assert.EqualValues(t, 2, len(vchan.FlushedSegmentIds))
		// assert.EqualValues(t, 0, len(vchan.UnflushedSegmentIds))
		// assert.ElementsMatch(t, []int64{c.GetID(), d.GetID()}, vchan.FlushedSegmentIds) // expected c, d
	})

	t.Run("ab GC-ed, c unIndexed, de indexed", func(t *testing.T) {
		svr := newTestServer(t)
		defer closeTestServer(t, svr)
		schema := meta.NewTestSchema()
		svr.meta.AddCollection(&meta.CollectionInfo{
			ID:     0,
			Schema: schema,
		})
		err := svr.indexMeta.CreateIndex(context.TODO(), &model.Index{
			CollectionID: 0,
			FieldID:      2,
			IndexID:      1,
		})
		assert.NoError(t, err)
		c := &datapb.SegmentInfo{
			ID:            1,
			CollectionID:  0,
			PartitionID:   0,
			InsertChannel: "ch1",
			State:         commonpb.SegmentState_Dropped,
			DmlPosition: &msgpb.MsgPosition{
				ChannelName: "ch1",
				MsgID:       []byte{1, 2, 3},
				MsgGroup:    "",
				Timestamp:   1,
			},
			CompactionFrom: []int64{99, 100}, // a, b which have been GC-ed
		}
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(c))
		assert.NoError(t, err)
		d := &datapb.SegmentInfo{
			ID:            2,
			CollectionID:  0,
			PartitionID:   0,
			InsertChannel: "ch1",
			State:         commonpb.SegmentState_Dropped,
			DmlPosition: &msgpb.MsgPosition{
				ChannelName: "ch1",
				MsgID:       []byte{1, 2, 3},
				MsgGroup:    "",
				Timestamp:   1,
			},
		}
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(d))
		assert.NoError(t, err)
		err = svr.indexMeta.AddSegmentIndex(context.TODO(), &model.SegmentIndex{
			SegmentID: 2,
			BuildID:   1,
			IndexID:   1,
		})
		assert.NoError(t, err)
		err = svr.indexMeta.FinishTask(&workerpb.IndexTaskInfo{
			BuildID: 1,
			State:   commonpb.IndexState_Finished,
		})
		assert.NoError(t, err)
		e := &datapb.SegmentInfo{
			ID:            3,
			CollectionID:  0,
			PartitionID:   0,
			InsertChannel: "ch1",
			State:         commonpb.SegmentState_Flushed,
			DmlPosition: &msgpb.MsgPosition{
				ChannelName: "ch1",
				MsgID:       []byte{1, 2, 3},
				MsgGroup:    "",
				Timestamp:   1,
			},
			CompactionFrom: []int64{1, 2}, // c, d
			NumOfRows:      2048,
		}
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(e))
		assert.NoError(t, err)
		err = svr.indexMeta.AddSegmentIndex(context.TODO(), &model.SegmentIndex{
			SegmentID: 3,
			BuildID:   2,
			IndexID:   1,
		})
		assert.NoError(t, err)
		err = svr.indexMeta.FinishTask(&workerpb.IndexTaskInfo{
			BuildID: 2,
			State:   commonpb.IndexState_Finished,
		})
		assert.NoError(t, err)

		// vchan := svr.handler.GetQueryVChanPositions(&channelMeta{Name: "ch1", CollectionID: 0})
		// assert.EqualValues(t, 1, len(vchan.FlushedSegmentIds))
		// assert.EqualValues(t, 0, len(vchan.UnflushedSegmentIds))
		// assert.ElementsMatch(t, []int64{e.GetID()}, vchan.FlushedSegmentIds) // expected e
	})

	t.Run("complex derivation", func(t *testing.T) {
		// numbers indicate segmentID, letters indicate segment information
		// i: indexed,  u: unindexed,  g: gced
		//        1i,  2i,  3g     4i,  5i,  6i
		//        |    |    |      |    |    |
		//        \    |    /      \    |    /
		//         \   |   /        \   |   /
		//    7u,  [8i,9i,10i]      [11u, 12i]
		//    |     |  |  |          |     |
		//    \     |  /  \          /     |
		//     \    | /    \        /      |
		//       [13u]      [14i, 15u]    12i                       [19u](unsorted)
		//        |         |     |        |                              |
		//        \         /     \        /                              |
		//         \       /       \      /                               |
		//           [16u]          [17u]       [18u](unsorted)     [20u](sorted)      [21i](unsorted)
		// Segments 7-15 are not valid fallbacks for the current frontier, so keep
		// their children 16 and 17. The independent leaves 20 and 21 are unchanged.
		// Expected: flushed [16, 17, 20, 21], growing [18].
		svr := newTestServer(t)
		defer closeTestServer(t, svr)
		schema := meta.NewTestSchema()
		svr.meta.AddCollection(&meta.CollectionInfo{
			ID:         0,
			Partitions: []int64{0},
			Schema:     schema,
		})
		err := svr.indexMeta.CreateIndex(context.TODO(), &model.Index{
			CollectionID: 0,
			FieldID:      2,
			IndexID:      1,
		})
		assert.NoError(t, err)
		seg1 := &datapb.SegmentInfo{
			ID:            1,
			CollectionID:  0,
			PartitionID:   0,
			InsertChannel: "ch1",
			State:         commonpb.SegmentState_Dropped,
			DmlPosition: &msgpb.MsgPosition{
				ChannelName: "ch1",
				MsgID:       []byte{1, 2, 3},
				MsgGroup:    "",
				Timestamp:   1,
			},
			NumOfRows: 100,
		}
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg1))
		assert.NoError(t, err)
		seg2 := &datapb.SegmentInfo{
			ID:            2,
			CollectionID:  0,
			PartitionID:   0,
			InsertChannel: "ch1",
			State:         commonpb.SegmentState_Dropped,
			DmlPosition: &msgpb.MsgPosition{
				ChannelName: "ch1",
				MsgID:       []byte{1, 2, 3},
				MsgGroup:    "",
				Timestamp:   1,
			},
			NumOfRows: 100,
		}
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg2))
		assert.NoError(t, err)
		// seg3 was GCed
		seg4 := &datapb.SegmentInfo{
			ID:            4,
			CollectionID:  0,
			PartitionID:   0,
			InsertChannel: "ch1",
			State:         commonpb.SegmentState_Dropped,
			DmlPosition: &msgpb.MsgPosition{
				ChannelName: "ch1",
				MsgID:       []byte{1, 2, 3},
				MsgGroup:    "",
				Timestamp:   1,
			},
			NumOfRows: 100,
		}
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg4))
		assert.NoError(t, err)
		seg5 := &datapb.SegmentInfo{
			ID:            5,
			CollectionID:  0,
			PartitionID:   0,
			InsertChannel: "ch1",
			State:         commonpb.SegmentState_Dropped,
			DmlPosition: &msgpb.MsgPosition{
				ChannelName: "ch1",
				MsgID:       []byte{1, 2, 3},
				MsgGroup:    "",
				Timestamp:   1,
			},
			NumOfRows: 100,
		}
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg5))
		assert.NoError(t, err)
		seg6 := &datapb.SegmentInfo{
			ID:            6,
			CollectionID:  0,
			PartitionID:   0,
			InsertChannel: "ch1",
			State:         commonpb.SegmentState_Dropped,
			DmlPosition: &msgpb.MsgPosition{
				ChannelName: "ch1",
				MsgID:       []byte{1, 2, 3},
				MsgGroup:    "",
				Timestamp:   1,
			},
			NumOfRows: 100,
		}
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg6))
		assert.NoError(t, err)
		seg7 := &datapb.SegmentInfo{
			ID:            7,
			CollectionID:  0,
			PartitionID:   0,
			InsertChannel: "ch1",
			State:         commonpb.SegmentState_Dropped,
			DmlPosition: &msgpb.MsgPosition{
				ChannelName: "ch1",
				MsgID:       []byte{1, 2, 3},
				MsgGroup:    "",
				Timestamp:   1,
			},
			NumOfRows: 2048,
		}
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg7))
		assert.NoError(t, err)
		seg8 := &datapb.SegmentInfo{
			ID:            8,
			CollectionID:  0,
			PartitionID:   0,
			InsertChannel: "ch1",
			State:         commonpb.SegmentState_Dropped,
			DmlPosition: &msgpb.MsgPosition{
				ChannelName: "ch1",
				MsgID:       []byte{1, 2, 3},
				MsgGroup:    "",
				Timestamp:   1,
			},
			NumOfRows:           100,
			CompactionFrom:      []int64{1, 2, 3},
			CreatedByCompaction: true,
		}
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg8))
		assert.NoError(t, err)
		seg9 := &datapb.SegmentInfo{
			ID:            9,
			CollectionID:  0,
			PartitionID:   0,
			InsertChannel: "ch1",
			State:         commonpb.SegmentState_Dropped,
			DmlPosition: &msgpb.MsgPosition{
				ChannelName: "ch1",
				MsgID:       []byte{1, 2, 3},
				MsgGroup:    "",
				Timestamp:   1,
			},
			NumOfRows:           100,
			CompactionFrom:      []int64{1, 2, 3},
			CreatedByCompaction: true,
		}
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg9))
		assert.NoError(t, err)
		seg10 := &datapb.SegmentInfo{
			ID:            10,
			CollectionID:  0,
			PartitionID:   0,
			InsertChannel: "ch1",
			State:         commonpb.SegmentState_Dropped,
			DmlPosition: &msgpb.MsgPosition{
				ChannelName: "ch1",
				MsgID:       []byte{1, 2, 3},
				MsgGroup:    "",
				Timestamp:   1,
			},
			NumOfRows:           100,
			CompactionFrom:      []int64{1, 2, 3},
			CreatedByCompaction: true,
		}
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg10))
		assert.NoError(t, err)
		seg11 := &datapb.SegmentInfo{
			ID:            11,
			CollectionID:  0,
			PartitionID:   0,
			InsertChannel: "ch1",
			State:         commonpb.SegmentState_Dropped,
			DmlPosition: &msgpb.MsgPosition{
				ChannelName: "ch1",
				MsgID:       []byte{1, 2, 3},
				MsgGroup:    "",
				Timestamp:   1,
			},
			NumOfRows:           2048,
			CompactionFrom:      []int64{4, 5, 6},
			CreatedByCompaction: true,
		}
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg11))
		assert.NoError(t, err)
		seg12 := &datapb.SegmentInfo{
			ID:            12,
			CollectionID:  0,
			PartitionID:   0,
			InsertChannel: "ch1",
			State:         commonpb.SegmentState_Dropped,
			DmlPosition: &msgpb.MsgPosition{
				ChannelName: "ch1",
				MsgID:       []byte{1, 2, 3},
				MsgGroup:    "",
				Timestamp:   1,
			},
			NumOfRows:           100,
			CompactionFrom:      []int64{4, 5, 6},
			CreatedByCompaction: true,
		}
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg12))
		assert.NoError(t, err)
		seg13 := &datapb.SegmentInfo{
			ID:            13,
			CollectionID:  0,
			PartitionID:   0,
			InsertChannel: "ch1",
			State:         commonpb.SegmentState_Dropped,
			DmlPosition: &msgpb.MsgPosition{
				ChannelName: "ch1",
				MsgID:       []byte{1, 2, 3},
				MsgGroup:    "",
				Timestamp:   1,
			},
			NumOfRows:           2047,
			CompactionFrom:      []int64{7, 8, 9},
			CreatedByCompaction: true,
		}
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg13))
		assert.NoError(t, err)
		seg14 := &datapb.SegmentInfo{
			ID:            14,
			CollectionID:  0,
			PartitionID:   0,
			InsertChannel: "ch1",
			State:         commonpb.SegmentState_Dropped,
			DmlPosition: &msgpb.MsgPosition{
				ChannelName: "ch1",
				MsgID:       []byte{1, 2, 3},
				MsgGroup:    "",
				Timestamp:   1,
			},
			NumOfRows:           100,
			CompactionFrom:      []int64{10, 11},
			CreatedByCompaction: true,
		}
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg14))
		assert.NoError(t, err)
		seg15 := &datapb.SegmentInfo{
			ID:            15,
			CollectionID:  0,
			PartitionID:   0,
			InsertChannel: "ch1",
			State:         commonpb.SegmentState_Dropped,
			DmlPosition: &msgpb.MsgPosition{
				ChannelName: "ch1",
				MsgID:       []byte{1, 2, 3},
				MsgGroup:    "",
				Timestamp:   1,
			},
			NumOfRows:           2048,
			CompactionFrom:      []int64{10, 11},
			CreatedByCompaction: true,
		}
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg15))
		assert.NoError(t, err)
		seg16 := &datapb.SegmentInfo{
			ID:            16,
			CollectionID:  0,
			PartitionID:   0,
			InsertChannel: "ch1",
			State:         commonpb.SegmentState_Flushed,
			DmlPosition: &msgpb.MsgPosition{
				ChannelName: "ch1",
				MsgID:       []byte{1, 2, 3},
				MsgGroup:    "",
				Timestamp:   1,
			},
			NumOfRows:           2048,
			CompactionFrom:      []int64{13, 14},
			CreatedByCompaction: true,
		}
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg16))
		assert.NoError(t, err)
		seg17 := &datapb.SegmentInfo{
			ID:            17,
			CollectionID:  0,
			PartitionID:   0,
			InsertChannel: "ch1",
			State:         commonpb.SegmentState_Flushed,
			DmlPosition: &msgpb.MsgPosition{
				ChannelName: "ch1",
				MsgID:       []byte{1, 2, 3},
				MsgGroup:    "",
				Timestamp:   1,
			},
			NumOfRows:           2048,
			CompactionFrom:      []int64{12, 15},
			CreatedByCompaction: true,
		}
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg17))
		assert.NoError(t, err)
		seg18 := &datapb.SegmentInfo{
			ID:            18,
			CollectionID:  0,
			PartitionID:   0,
			InsertChannel: "ch1",
			State:         commonpb.SegmentState_Flushed,
			Level:         datapb.SegmentLevel_L1,
			DmlPosition: &msgpb.MsgPosition{
				ChannelName: "ch1",
				MsgID:       []byte{1, 2, 3},
				MsgGroup:    "",
				Timestamp:   1,
			},
			NumOfRows:      2048,
			CompactionFrom: []int64{},
			IsInvisible:    true,
			IsSorted:       false,
		}
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg18))
		assert.NoError(t, err)
		seg19 := &datapb.SegmentInfo{
			ID:            19,
			CollectionID:  0,
			PartitionID:   0,
			InsertChannel: "ch1",
			State:         commonpb.SegmentState_Dropped,
			Level:         datapb.SegmentLevel_L1,
			DmlPosition: &msgpb.MsgPosition{
				ChannelName: "ch1",
				MsgID:       []byte{1, 2, 3},
				MsgGroup:    "",
				Timestamp:   1,
			},
			NumOfRows:      2048,
			CompactionFrom: []int64{},
			IsInvisible:    true,
			IsSorted:       false,
		}
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg19))
		assert.NoError(t, err)
		seg20 := &datapb.SegmentInfo{
			ID:            20,
			CollectionID:  0,
			PartitionID:   0,
			InsertChannel: "ch1",
			State:         commonpb.SegmentState_Flushed,
			Level:         datapb.SegmentLevel_L1,
			DmlPosition: &msgpb.MsgPosition{
				ChannelName: "ch1",
				MsgID:       []byte{1, 2, 3},
				MsgGroup:    "",
				Timestamp:   1,
			},
			NumOfRows:           2048,
			CompactionFrom:      []int64{19},
			CreatedByCompaction: true,
			IsInvisible:         false,
			IsSorted:            true,
		}
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg20))
		assert.NoError(t, err)
		seg21 := &datapb.SegmentInfo{
			ID:            21,
			CollectionID:  0,
			PartitionID:   0,
			InsertChannel: "ch1",
			State:         commonpb.SegmentState_Flushed,
			Level:         datapb.SegmentLevel_L1,
			DmlPosition: &msgpb.MsgPosition{
				ChannelName: "ch1",
				MsgID:       []byte{1, 2, 3},
				MsgGroup:    "",
				Timestamp:   1,
			},
			NumOfRows:      100,
			CompactionFrom: []int64{},
			IsInvisible:    false,
			IsSorted:       false,
		}
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg21))
		assert.NoError(t, err)

		vchan := svr.handler.GetQueryVChanPositions(&meta.ChannelMeta{Name: "ch1", CollectionID: 0})
		assert.ElementsMatch(t, []int64{16, 17, 20, 21}, vchan.FlushedSegmentIds)
		assert.ElementsMatch(t, []int64{18}, vchan.UnflushedSegmentIds)
		assert.ElementsMatch(t, []int64{1, 2, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 19}, vchan.DroppedSegmentIds)
	})

	t.Run("compaction iterate", func(t *testing.T) {
		svr := newTestServer(t)
		defer closeTestServer(t, svr)
		schema := meta.NewTestSchema()
		svr.meta.AddCollection(&meta.CollectionInfo{
			ID:         0,
			Partitions: []int64{0},
			Schema:     schema,
		})
		err := svr.indexMeta.CreateIndex(context.TODO(), &model.Index{
			CollectionID: 0,
			FieldID:      2,
			IndexID:      1,
		})
		assert.NoError(t, err)
		seg1 := &datapb.SegmentInfo{
			ID:            1,
			CollectionID:  0,
			PartitionID:   0,
			InsertChannel: "ch1",
			State:         commonpb.SegmentState_Dropped,
			DmlPosition: &msgpb.MsgPosition{
				ChannelName: "ch1",
				MsgID:       []byte{1, 2, 3},
				MsgGroup:    "",
				Timestamp:   1,
			},
			NumOfRows: 100,
		}
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg1))
		assert.NoError(t, err)
		seg2 := &datapb.SegmentInfo{
			ID:            2,
			CollectionID:  0,
			PartitionID:   0,
			InsertChannel: "ch1",
			State:         commonpb.SegmentState_Dropped,
			DmlPosition: &msgpb.MsgPosition{
				ChannelName: "ch1",
				MsgID:       []byte{1, 2, 3},
				MsgGroup:    "",
				Timestamp:   1,
			},
			NumOfRows: 100,
		}
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg2))
		assert.NoError(t, err)
		seg3 := &datapb.SegmentInfo{
			ID:            3,
			CollectionID:  0,
			PartitionID:   0,
			InsertChannel: "ch1",
			State:         commonpb.SegmentState_Dropped,
			DmlPosition: &msgpb.MsgPosition{
				ChannelName: "ch1",
				MsgID:       []byte{1, 2, 3},
				MsgGroup:    "",
				Timestamp:   1,
			},
			NumOfRows:           100,
			CompactionFrom:      []int64{1, 2},
			IsInvisible:         true,
			CreatedByCompaction: true,
		}
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg3))
		assert.NoError(t, err)
		seg4 := &datapb.SegmentInfo{
			ID:            4,
			CollectionID:  0,
			PartitionID:   0,
			InsertChannel: "ch1",
			State:         commonpb.SegmentState_Dropped,
			DmlPosition: &msgpb.MsgPosition{
				ChannelName: "ch1",
				MsgID:       []byte{1, 2, 3},
				MsgGroup:    "",
				Timestamp:   1,
			},
			NumOfRows:           100,
			CompactionFrom:      []int64{1, 2},
			IsInvisible:         true,
			CreatedByCompaction: true,
		}
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg4))
		assert.NoError(t, err)
		seg5 := &datapb.SegmentInfo{
			ID:            5,
			CollectionID:  0,
			PartitionID:   0,
			InsertChannel: "ch1",
			State:         commonpb.SegmentState_Flushed,
			DmlPosition: &msgpb.MsgPosition{
				ChannelName: "ch1",
				MsgID:       []byte{1, 2, 3},
				MsgGroup:    "",
				Timestamp:   1,
			},
			NumOfRows:           100,
			CompactionFrom:      []int64{3},
			CreatedByCompaction: true,
		}
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg5))
		assert.NoError(t, err)
		seg6 := &datapb.SegmentInfo{
			ID:            6,
			CollectionID:  0,
			PartitionID:   0,
			InsertChannel: "ch1",
			State:         commonpb.SegmentState_Flushed,
			DmlPosition: &msgpb.MsgPosition{
				ChannelName: "ch1",
				MsgID:       []byte{1, 2, 3},
				MsgGroup:    "",
				Timestamp:   1,
			},
			NumOfRows:           100,
			CompactionFrom:      []int64{4},
			CreatedByCompaction: true,
		}
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg6))
		assert.NoError(t, err)
		seg7 := &datapb.SegmentInfo{
			ID:            7,
			CollectionID:  0,
			PartitionID:   0,
			InsertChannel: "ch1",
			State:         commonpb.SegmentState_Dropped,
			DmlPosition: &msgpb.MsgPosition{
				ChannelName: "ch1",
				MsgID:       []byte{1, 2, 3},
				MsgGroup:    "",
				Timestamp:   1,
			},
			NumOfRows:           100,
			CompactionFrom:      []int64{5, 6},
			IsInvisible:         true,
			CreatedByCompaction: true,
		}
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg7))
		assert.NoError(t, err)
		seg8 := &datapb.SegmentInfo{
			ID:            8,
			CollectionID:  0,
			PartitionID:   0,
			InsertChannel: "ch1",
			State:         commonpb.SegmentState_Dropped,
			DmlPosition: &msgpb.MsgPosition{
				ChannelName: "ch1",
				MsgID:       []byte{1, 2, 3},
				MsgGroup:    "",
				Timestamp:   1,
			},
			NumOfRows:           100,
			CompactionFrom:      []int64{5, 6},
			IsInvisible:         true,
			CreatedByCompaction: true,
		}
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg8))
		assert.NoError(t, err)
		seg9 := &datapb.SegmentInfo{
			ID:            9,
			CollectionID:  0,
			PartitionID:   0,
			InsertChannel: "ch1",
			State:         commonpb.SegmentState_Flushed,
			DmlPosition: &msgpb.MsgPosition{
				ChannelName: "ch1",
				MsgID:       []byte{1, 2, 3},
				MsgGroup:    "",
				Timestamp:   1,
			},
			NumOfRows:           100,
			CompactionFrom:      []int64{7},
			CreatedByCompaction: true,
		}
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg9))
		assert.NoError(t, err)
		seg10 := &datapb.SegmentInfo{
			ID:            10,
			CollectionID:  0,
			PartitionID:   0,
			InsertChannel: "ch1",
			State:         commonpb.SegmentState_Flushed,
			DmlPosition: &msgpb.MsgPosition{
				ChannelName: "ch1",
				MsgID:       []byte{1, 2, 3},
				MsgGroup:    "",
				Timestamp:   1,
			},
			NumOfRows:           100,
			CompactionFrom:      []int64{8},
			CreatedByCompaction: true,
		}
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg10))
		assert.NoError(t, err)

		vchan := svr.handler.GetQueryVChanPositions(&meta.ChannelMeta{Name: "ch1", CollectionID: 0})
		assert.ElementsMatch(t, []int64{5, 6}, vchan.FlushedSegmentIds)
		assert.ElementsMatch(t, []int64{}, vchan.UnflushedSegmentIds)
		assert.ElementsMatch(t, []int64{1, 2}, vchan.DroppedSegmentIds)
	})
}

func TestGetCurrentSegmentsView(t *testing.T) {
	svr := newTestServer(t)
	defer closeTestServer(t, svr)
	schema := meta.NewTestSchema()
	svr.meta.AddCollection(&meta.CollectionInfo{
		ID:         0,
		Partitions: []int64{0},
		Schema:     schema,
	})

	err := svr.indexMeta.CreateIndex(context.TODO(), &model.Index{
		CollectionID: 0,
		FieldID:      2,
		IndexID:      1,
	})
	assert.NoError(t, err)
	seg1 := &datapb.SegmentInfo{
		ID:            1,
		CollectionID:  0,
		PartitionID:   0,
		InsertChannel: "ch1",
		State:         commonpb.SegmentState_Dropped,
		DmlPosition: &msgpb.MsgPosition{
			ChannelName: "ch1",
			MsgID:       []byte{1, 2, 3},
			MsgGroup:    "",
			Timestamp:   1,
		},
		NumOfRows: 100,
	}
	err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg1))
	assert.NoError(t, err)
	seg2 := &datapb.SegmentInfo{
		ID:            2,
		CollectionID:  0,
		PartitionID:   0,
		InsertChannel: "ch1",
		State:         commonpb.SegmentState_Flushed,
		DmlPosition: &msgpb.MsgPosition{
			ChannelName: "ch1",
			MsgID:       []byte{1, 2, 3},
			MsgGroup:    "",
			Timestamp:   1,
		},
		NumOfRows:      100,
		CompactionFrom: []int64{1},
	}
	err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg2))
	assert.NoError(t, err)
	seg3 := &datapb.SegmentInfo{
		ID:            3,
		CollectionID:  0,
		PartitionID:   0,
		InsertChannel: "ch1",
		State:         commonpb.SegmentState_Flushed,
		DmlPosition: &msgpb.MsgPosition{
			ChannelName: "ch1",
			MsgID:       []byte{1, 2, 3},
			MsgGroup:    "",
			Timestamp:   1,
		},
		NumOfRows: 100,
	}
	err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg3))
	assert.NoError(t, err)
	seg4 := &datapb.SegmentInfo{
		ID:            4,
		CollectionID:  0,
		PartitionID:   0,
		InsertChannel: "ch1",
		State:         commonpb.SegmentState_Flushed,
		DmlPosition: &msgpb.MsgPosition{
			ChannelName: "ch1",
			MsgID:       []byte{1, 2, 3},
			MsgGroup:    "",
			Timestamp:   1,
		},
		NumOfRows: 100,
	}
	err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg4))
	assert.NoError(t, err)
	seg5 := &datapb.SegmentInfo{
		ID:            5,
		CollectionID:  0,
		PartitionID:   0,
		InsertChannel: "ch1",
		State:         commonpb.SegmentState_Flushed,
		DmlPosition: &msgpb.MsgPosition{
			ChannelName: "ch1",
			MsgID:       []byte{1, 2, 3},
			MsgGroup:    "",
			Timestamp:   1,
		},
		NumOfRows:      100,
		CompactionFrom: []int64{3, 4},
	}
	err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg5))
	assert.NoError(t, err)
	seg6 := &datapb.SegmentInfo{
		ID:            6,
		CollectionID:  0,
		PartitionID:   0,
		InsertChannel: "ch1",
		State:         commonpb.SegmentState_Flushed,
		DmlPosition: &msgpb.MsgPosition{
			ChannelName: "ch1",
			MsgID:       []byte{1, 2, 3},
			MsgGroup:    "",
			Timestamp:   1,
		},
		NumOfRows:      100,
		CompactionFrom: []int64{3, 4},
	}
	err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg6))
	assert.NoError(t, err)
	seg7 := &datapb.SegmentInfo{
		ID:            7,
		CollectionID:  0,
		PartitionID:   0,
		InsertChannel: "ch1",
		State:         commonpb.SegmentState_Flushed,
		Level:         datapb.SegmentLevel_L0,
		DmlPosition: &msgpb.MsgPosition{
			ChannelName: "ch1",
			MsgID:       []byte{1, 2, 3},
			MsgGroup:    "",
			Timestamp:   1,
		},
	}
	err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg7))
	assert.NoError(t, err)
	seg8 := &datapb.SegmentInfo{
		ID:            8,
		CollectionID:  0,
		PartitionID:   0,
		InsertChannel: "ch1",
		State:         commonpb.SegmentState_Growing,
		DmlPosition: &msgpb.MsgPosition{
			ChannelName: "ch1",
			MsgID:       []byte{1, 2, 3},
			MsgGroup:    "",
			Timestamp:   1,
		},
		NumOfRows: 100,
	}
	err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg8))
	assert.NoError(t, err)
	seg9 := &datapb.SegmentInfo{
		ID:            9,
		CollectionID:  0,
		PartitionID:   0,
		InsertChannel: "ch1",
		State:         commonpb.SegmentState_Importing,
		DmlPosition: &msgpb.MsgPosition{
			ChannelName: "ch1",
			MsgID:       []byte{1, 2, 3},
			MsgGroup:    "",
			Timestamp:   1,
		},
		NumOfRows: 100,
	}
	err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg9))
	assert.NoError(t, err)

	view := svr.handler.GetCurrentSegmentsView(context.Background(), &meta.ChannelMeta{Name: "ch1", CollectionID: 0})
	assert.ElementsMatch(t, []int64{2, 3, 4}, view.FlushedSegmentIDs)
	assert.ElementsMatch(t, []int64{8}, view.GrowingSegmentIDs)
	assert.ElementsMatch(t, []int64{1}, view.DroppedSegmentIDs)
	assert.ElementsMatch(t, []int64{7}, view.L0SegmentIDs)
	assert.ElementsMatch(t, []int64{9}, view.ImportingSegmentIDs)
}

func TestGetCurrentSegmentsViewExternalCollection(t *testing.T) {
	svr := newTestServer(t)
	defer closeTestServer(t, svr)
	schema := meta.NewTestSchema()
	svr.meta.AddCollection(&meta.CollectionInfo{
		ID:         0,
		Partitions: []int64{0},
		Schema:     schema,
	})

	// External collection segments are produced by refresh, not the WAL, so they
	// carry neither start nor dml position. A committed manifest or fake binlogs
	// must still admit them, otherwise GetPersistentSegmentInfo returns nothing
	// for external collections while GetQuerySegmentInfo does report them.
	manifestSeg := &datapb.SegmentInfo{
		ID:             100,
		CollectionID:   0,
		PartitionID:    0,
		InsertChannel:  "ch1",
		State:          commonpb.SegmentState_Flushed,
		StorageVersion: storage.StorageV3,
		ManifestPath:   packed.MarshalManifestPath("/data/segments/100", 1),
		NumOfRows:      100,
	}
	err := svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(manifestSeg))
	assert.NoError(t, err)

	// Fake binlogs are stripped on persistence, but before a restart they are the
	// only marker a freshly refreshed external segment carries.
	binlogSeg := &datapb.SegmentInfo{
		ID:            101,
		CollectionID:  0,
		PartitionID:   0,
		InsertChannel: "ch1",
		State:         commonpb.SegmentState_Flushed,
		Binlogs: []*datapb.FieldBinlog{
			{FieldID: 1, Binlogs: []*datapb.Binlog{{LogID: 1, EntriesNum: 100}}},
		},
		NumOfRows: 100,
	}
	err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(binlogSeg))
	assert.NoError(t, err)

	// A segment with no position, no manifest and no binlogs is still dropped.
	emptySeg := &datapb.SegmentInfo{
		ID:            102,
		CollectionID:  0,
		PartitionID:   0,
		InsertChannel: "ch1",
		State:         commonpb.SegmentState_Flushed,
		NumOfRows:     100,
	}
	err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(emptySeg))
	assert.NoError(t, err)

	view := svr.handler.GetCurrentSegmentsView(context.Background(), &meta.ChannelMeta{Name: "ch1", CollectionID: 0})
	assert.ElementsMatch(t, []int64{100, 101}, view.FlushedSegmentIDs)
}

func TestGetDataVChanPositions(t *testing.T) {
	svr := newTestServer(t)
	defer closeTestServer(t, svr)
	schema := meta.NewTestSchema()
	svr.meta.AddCollection(&meta.CollectionInfo{
		ID:     0,
		Schema: schema,
		StartPositions: []*commonpb.KeyDataPair{
			{
				Key:  "ch1",
				Data: []byte{8, 9, 10},
			},
		},
	})
	svr.meta.AddCollection(&meta.CollectionInfo{
		ID:     1,
		Schema: schema,
		StartPositions: []*commonpb.KeyDataPair{
			{
				Key:  "ch0",
				Data: []byte{8, 9, 10},
			},
		},
	})

	s1 := &datapb.SegmentInfo{
		ID:            1,
		CollectionID:  0,
		PartitionID:   0,
		InsertChannel: "ch1",
		State:         commonpb.SegmentState_Flushed,
		DmlPosition: &msgpb.MsgPosition{
			ChannelName: "ch1",
			MsgID:       []byte{1, 2, 3},
		},
	}
	err := svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(s1))
	require.Nil(t, err)
	s2 := &datapb.SegmentInfo{
		ID:            2,
		CollectionID:  0,
		PartitionID:   0,
		InsertChannel: "ch1",
		State:         commonpb.SegmentState_Growing,
		StartPosition: &msgpb.MsgPosition{
			ChannelName: "ch1",
			MsgID:       []byte{8, 9, 10},
		},
		DmlPosition: &msgpb.MsgPosition{
			ChannelName: "ch1",
			MsgID:       []byte{1, 2, 3},
			Timestamp:   1,
		},
	}
	err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(s2))
	require.Nil(t, err)
	s3 := &datapb.SegmentInfo{
		ID:            3,
		CollectionID:  0,
		PartitionID:   1,
		InsertChannel: "ch1",
		State:         commonpb.SegmentState_Growing,
		StartPosition: &msgpb.MsgPosition{
			ChannelName: "ch1",
			MsgID:       []byte{8, 9, 10},
		},
		DmlPosition: &msgpb.MsgPosition{
			ChannelName: "ch1",
			MsgID:       []byte{11, 12, 13},
			Timestamp:   2,
		},
	}
	err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(s3))
	require.Nil(t, err)
	l0Segment := &datapb.SegmentInfo{
		ID:            4,
		CollectionID:  0,
		PartitionID:   1,
		InsertChannel: "ch1",
		State:         commonpb.SegmentState_Flushed,
		StartPosition: &msgpb.MsgPosition{
			ChannelName: "ch1",
			MsgID:       []byte{8, 9, 10},
		},
		DmlPosition: &msgpb.MsgPosition{
			ChannelName: "ch1",
			MsgID:       []byte{11, 12, 13},
			Timestamp:   2,
		},
		Level: datapb.SegmentLevel_L0,
	}
	err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(l0Segment))
	require.Nil(t, err)

	t.Run("get unexisted channel", func(t *testing.T) {
		vchan := svr.handler.GetDataVChanPositions(&meta.ChannelMeta{Name: "chx1", CollectionID: 0}, allPartitionID)
		assert.Empty(t, vchan.UnflushedSegmentIds)
		assert.Empty(t, vchan.FlushedSegmentIds)
	})

	t.Run("get existed channel", func(t *testing.T) {
		vchan := svr.handler.GetDataVChanPositions(&meta.ChannelMeta{Name: "ch1", CollectionID: 0}, allPartitionID)
		assert.EqualValues(t, 1, len(vchan.FlushedSegmentIds))
		assert.EqualValues(t, 1, vchan.FlushedSegmentIds[0])
		assert.EqualValues(t, 2, len(vchan.UnflushedSegmentIds))
		assert.ElementsMatch(t, []int64{s2.ID, s3.ID}, vchan.UnflushedSegmentIds)
		assert.EqualValues(t, 1, len(vchan.LevelZeroSegmentIds))
		assert.ElementsMatch(t, []int64{l0Segment.ID}, vchan.LevelZeroSegmentIds)
	})

	t.Run("empty collection", func(t *testing.T) {
		infos := svr.handler.GetDataVChanPositions(&meta.ChannelMeta{Name: "ch0_suffix", CollectionID: 1}, allPartitionID)
		assert.EqualValues(t, 1, infos.CollectionID)
		assert.EqualValues(t, 0, len(infos.FlushedSegmentIds))
		assert.EqualValues(t, 0, len(infos.UnflushedSegmentIds))
	})

	t.Run("filter partition", func(t *testing.T) {
		infos := svr.handler.GetDataVChanPositions(&meta.ChannelMeta{Name: "ch1", CollectionID: 0}, 1)
		assert.EqualValues(t, 0, infos.CollectionID)
		assert.EqualValues(t, 0, len(infos.FlushedSegmentIds))
		assert.EqualValues(t, 1, len(infos.UnflushedSegmentIds))
	})

	t.Run("empty collection with passed positions", func(t *testing.T) {
		vchannel := "ch_no_segment_1"
		pchannel := funcutil.ToPhysicalChannel(vchannel)
		infos := svr.handler.GetDataVChanPositions(&meta.ChannelMeta{
			Name:         vchannel,
			CollectionID: 0,
			StartPosition: &msgpb.MsgPosition{
				ChannelName: pchannel,
				MsgID:       []byte{14, 15, 16},
			},
		}, allPartitionID)
		assert.EqualValues(t, 0, infos.CollectionID)
		assert.EqualValues(t, vchannel, infos.ChannelName)
	})
}

func TestGetDeltaLogFromCompactTo(t *testing.T) {
	t.Run("no compaction children", func(t *testing.T) {
		svr := newTestServer(t)
		defer closeTestServer(t, svr)

		// Add a segment with no compaction children
		seg := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:           1001,
			CollectionID: 100,
			PartitionID:  10,
			State:        commonpb.SegmentState_Flushed,
		})
		err := svr.meta.AddSegment(context.TODO(), seg)
		require.NoError(t, err)

		// Should return empty delta logs
		deltaLogs, err := svr.handler.GetDeltaLogFromCompactTo(context.Background(), 1001)
		assert.NoError(t, err)
		assert.Empty(t, deltaLogs)
	})

	t.Run("segment not found", func(t *testing.T) {
		svr := newTestServer(t)
		defer closeTestServer(t, svr)

		// Query non-existent segment
		_, err := svr.handler.GetDeltaLogFromCompactTo(context.Background(), 9999)
		assert.Error(t, err)
	})

	t.Run("single level compaction", func(t *testing.T) {
		svr := newTestServer(t)
		defer closeTestServer(t, svr)

		// Create parent segment
		parent := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:           1000,
			CollectionID: 100,
			PartitionID:  10,
			State:        commonpb.SegmentState_Dropped,
		})
		err := svr.meta.AddSegment(context.TODO(), parent)
		require.NoError(t, err)

		// Create child segment with delta logs
		child := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:             1001,
			CollectionID:   100,
			PartitionID:    10,
			State:          commonpb.SegmentState_Flushed,
			CompactionFrom: []int64{1000},
			Deltalogs: []*datapb.FieldBinlog{
				{
					FieldID: 0,
					Binlogs: []*datapb.Binlog{
						{LogID: 1, LogSize: 100},
					},
				},
			},
		})
		err = svr.meta.AddSegment(context.TODO(), child)
		require.NoError(t, err)

		// Should return child's delta logs
		deltaLogs, err := svr.handler.GetDeltaLogFromCompactTo(context.Background(), 1000)
		assert.NoError(t, err)
		assert.Len(t, deltaLogs, 1)
		assert.Equal(t, int64(0), deltaLogs[0].FieldID)
	})

	t.Run("multi-level compaction", func(t *testing.T) {
		svr := newTestServer(t)
		defer closeTestServer(t, svr)

		// Create compaction chain: seg1 -> seg2 -> seg3
		seg1 := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:           1001,
			CollectionID: 100,
			PartitionID:  10,
			State:        commonpb.SegmentState_Dropped,
		})
		err := svr.meta.AddSegment(context.TODO(), seg1)
		require.NoError(t, err)

		seg2 := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:             1002,
			CollectionID:   100,
			PartitionID:    10,
			State:          commonpb.SegmentState_Dropped,
			CompactionFrom: []int64{1001},
			Deltalogs: []*datapb.FieldBinlog{
				{
					FieldID: 0,
					Binlogs: []*datapb.Binlog{
						{LogID: 2, LogSize: 100},
					},
				},
			},
		})
		err = svr.meta.AddSegment(context.TODO(), seg2)
		require.NoError(t, err)

		seg3 := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:             1003,
			CollectionID:   100,
			PartitionID:    10,
			State:          commonpb.SegmentState_Flushed,
			CompactionFrom: []int64{1002},
			Deltalogs: []*datapb.FieldBinlog{
				{
					FieldID: 0,
					Binlogs: []*datapb.Binlog{
						{LogID: 3, LogSize: 100},
					},
				},
			},
		})
		err = svr.meta.AddSegment(context.TODO(), seg3)
		require.NoError(t, err)

		// Should return all delta logs from the compaction chain
		deltaLogs, err := svr.handler.GetDeltaLogFromCompactTo(context.Background(), 1001)
		assert.NoError(t, err)
		assert.Len(t, deltaLogs, 2) // seg2 and seg3 delta logs
	})

	t.Run("multi-child compaction", func(t *testing.T) {
		svr := newTestServer(t)
		defer closeTestServer(t, svr)

		// Create parent segment
		parent := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:           1000,
			CollectionID: 100,
			PartitionID:  10,
			State:        commonpb.SegmentState_Dropped,
		})
		err := svr.meta.AddSegment(context.TODO(), parent)
		require.NoError(t, err)

		// Create multiple children from the same parent
		child1 := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:             1001,
			CollectionID:   100,
			PartitionID:    10,
			State:          commonpb.SegmentState_Flushed,
			CompactionFrom: []int64{1000},
			Deltalogs: []*datapb.FieldBinlog{
				{
					FieldID: 0,
					Binlogs: []*datapb.Binlog{
						{LogID: 1, LogSize: 100},
					},
				},
			},
		})
		err = svr.meta.AddSegment(context.TODO(), child1)
		require.NoError(t, err)

		child2 := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:             1002,
			CollectionID:   100,
			PartitionID:    10,
			State:          commonpb.SegmentState_Flushed,
			CompactionFrom: []int64{1000},
			Deltalogs: []*datapb.FieldBinlog{
				{
					FieldID: 0,
					Binlogs: []*datapb.Binlog{
						{LogID: 2, LogSize: 100},
					},
				},
			},
		})
		err = svr.meta.AddSegment(context.TODO(), child2)
		require.NoError(t, err)

		// Should return delta logs from both children
		deltaLogs, err := svr.handler.GetDeltaLogFromCompactTo(context.Background(), 1000)
		assert.NoError(t, err)
		assert.Len(t, deltaLogs, 2)
	})
}

func TestGenSnapshot(t *testing.T) {
	schema := meta.NewTestSchema()

	// Create minimal components for testing
	mockIndexMeta := &index.IndexMeta{}
	mockMeta := &meta.Meta{
		IndexCatalog: mockIndexMeta,
	}

	// Create mock mixCoord
	mockMixCoord := mocks2.NewMixCoord(t)
	// Create handler with mock broker
	mockBroker := broker.NewCoordinatorBroker(mockMixCoord)
	handler := &ServerHandler{
		s: &Server{
			broker:      mockBroker,
			meta:        mockMeta,
			domainMetas: domainMetas{indexMeta: mockIndexMeta},
		},
	}
	seedCollections(handler.s, &meta.CollectionInfo{
		ID: 200, Schema: schema, ShardsNum: 2, ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
		VChannelNames: []string{"dml_0_200v0", "dml_1_200v1"},
		Partitions:    []int64{0, 1}, PartitionIDsByName: map[string]int64{"_default": 0, "partition1": 1},
	})

	// Setup mocks for other methods
	positions := []*msgpb.MsgPosition{
		{ChannelName: "dml_0_200v0", Timestamp: 12345, MsgID: []byte{1}},
	}

	mock4 := mockey.Mock((*index.IndexMeta).GetIndexesForCollection).To(func(im *index.IndexMeta, collectionID UniqueID, fieldName string) []*model.Index {
		return []*model.Index{
			{
				IndexID:      1,
				CollectionID: 200,
				FieldID:      2,
				IndexName:    "test_index",
				CreateTime:   10000, // Earlier than snapshot timestamp
			},
		}
	}).Build()
	defer mock4.UnPatch()

	segment := meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:               1001,
		CollectionID:     200,
		PartitionID:      0,
		InsertChannel:    "dml_0_200v0",
		State:            commonpb.SegmentState_Flushed,
		ManifestHasIndex: true,
		StartPosition:    &msgpb.MsgPosition{Timestamp: 10000},
		Binlogs: []*datapb.FieldBinlog{
			{FieldID: 1, Binlogs: []*datapb.Binlog{{LogID: 1, LogSize: 100}}},
		},
	})
	mock5 := mockey.Mock((*meta.Meta).SnapshotCandidateSegments).Return([]*meta.SegmentInfo{segment}).Build()
	defer mock5.UnPatch()
	mock6 := mockey.Mock((*meta.Meta).GetSegment).Return(segment).Build()
	defer mock6.UnPatch()

	mock8 := mockey.Mock((*meta.Meta).GetCompactionTo).To(func(m *meta.Meta, segmentID int64) ([]*meta.SegmentInfo, bool) {
		return nil, false // No compaction children
	}).Build()
	defer mock8.UnPatch()

	// Test GenSnapshot
	snapshotData, err := handler.GenSnapshot(context.Background(), 200, positions)
	assert.NoError(t, err)
	assert.NotNil(t, snapshotData)
	assert.Equal(t, int64(200), snapshotData.SnapshotInfo.CollectionId)
	assert.Equal(t, int64(12345), snapshotData.SnapshotInfo.CreateTs)
	assert.NotNil(t, snapshotData.Collection)
	assert.Equal(t, int64(2), snapshotData.Collection.NumShards)
	assert.Equal(t, 1, len(snapshotData.Indexes))
	assert.Equal(t, 1, len(snapshotData.Segments))
	assert.Equal(t, int64(1001), snapshotData.Segments[0].SegmentId)
	assert.NotNil(t, snapshotData.Segments[0].ManifestHasIndex)
	assert.True(t, snapshotData.Segments[0].GetManifestHasIndex())
	// Verify VirtualChannelNames is populated from the collection view
	assert.Equal(t, []string{"dml_0_200v0", "dml_1_200v1"}, snapshotData.Collection.VirtualChannelNames)
}

func TestGenSnapshot_PreservesCollectionMetadata(t *testing.T) {
	properties := []*commonpb.KeyValuePair{
		{Key: common.CollectionTTLConfigKey, Value: "360"},
		{Key: common.CollectionAutoCompactionKey, Value: "false"},
		{Key: common.MmapEnabledKey, Value: "false"},
		{Key: common.AllowInsertAutoIDKey, Value: "false"},
	}
	schema := meta.NewTestSchema()
	schema.Properties = common.CloneKeyValuePairs(properties)

	mixCoord := meta.NewMockMixCoord()
	mockMeta := &meta.Meta{}
	handler := &ServerHandler{
		s: &Server{
			broker:      broker.NewCoordinatorBroker(mixCoord),
			meta:        mockMeta,
			domainMetas: domainMetas{indexMeta: &index.IndexMeta{}},
		},
	}

	seedCollections(handler.s, &meta.CollectionInfo{
		ID:                 200,
		Schema:             schema,
		ShardsNum:          1,
		ConsistencyLevel:   commonpb.ConsistencyLevel_Bounded,
		VChannelNames:      []string{"ch-1"},
		Partitions:         []int64{0},
		PartitionIDsByName: map[string]int64{"_default": 0},
		Properties:         properties,
	})

	positions := []*msgpb.MsgPosition{
		{ChannelName: "ch-1", Timestamp: 100, MsgID: []byte{1}},
	}

	mockIndexes := mockey.Mock((*index.IndexMeta).GetIndexesForCollection).
		Return([]*model.Index{}).
		Build()
	defer mockIndexes.UnPatch()

	mockSelectSegments := mockey.Mock((*meta.Meta).SnapshotCandidateSegments).
		Return([]*meta.SegmentInfo{}).
		Build()
	defer mockSelectSegments.UnPatch()

	snapshotData, err := handler.GenSnapshot(context.Background(), 200, positions)
	require.NoError(t, err)
	require.NotNil(t, snapshotData.Collection)
	assert.Equal(t, commonpb.ConsistencyLevel_Bounded, snapshotData.Collection.GetConsistencyLevel())
	assert.Equal(t, properties, snapshotData.Collection.GetProperties())
	require.NotEmpty(t, snapshotData.Collection.GetProperties())
	assert.NotSame(t, properties[0], snapshotData.Collection.GetProperties()[0])
}

func TestGenSnapshot_UsesPerChannelSeekPositions(t *testing.T) {
	schema := meta.NewTestSchema()
	segCh1 := meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:            1001,
		CollectionID:  200,
		PartitionID:   0,
		InsertChannel: "ch-1",
		State:         commonpb.SegmentState_Flushed,
		StartPosition: &msgpb.MsgPosition{ChannelName: "ch-1", Timestamp: 500},
		DmlPosition:   &msgpb.MsgPosition{ChannelName: "ch-1", Timestamp: 600},
		Binlogs: []*datapb.FieldBinlog{
			{FieldID: 1, Binlogs: []*datapb.Binlog{{LogID: 1, LogSize: 100}}},
		},
	})
	segCh2 := meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:            1002,
		CollectionID:  200,
		PartitionID:   0,
		InsertChannel: "ch-2",
		State:         commonpb.SegmentState_Flushed,
		StartPosition: &msgpb.MsgPosition{ChannelName: "ch-2", Timestamp: 500},
		DmlPosition:   &msgpb.MsgPosition{ChannelName: "ch-2", Timestamp: 600},
		Binlogs: []*datapb.FieldBinlog{
			{FieldID: 1, Binlogs: []*datapb.Binlog{{LogID: 2, LogSize: 100}}},
		},
	})

	mockMeta := &meta.Meta{}
	handler := &ServerHandler{
		s: &Server{
			broker:      broker.NewCoordinatorBroker(meta.NewMockMixCoord()),
			meta:        mockMeta,
			domainMetas: domainMetas{indexMeta: &index.IndexMeta{}},
		},
	}

	seedCollections(handler.s, &meta.CollectionInfo{
		ID:                 200,
		Schema:             schema,
		ShardsNum:          2,
		ConsistencyLevel:   commonpb.ConsistencyLevel_Strong,
		VChannelNames:      []string{"ch-1", "ch-2"},
		Partitions:         []int64{0},
		PartitionIDsByName: map[string]int64{"_default": 0},
	})

	positions := []*msgpb.MsgPosition{
		{ChannelName: "ch-1", Timestamp: 100, MsgID: []byte{1}},
		{ChannelName: "ch-2", Timestamp: 1000, MsgID: []byte{2}},
	}

	mockIndexes := mockey.Mock((*index.IndexMeta).GetIndexesForCollection).To(
		func(im *index.IndexMeta, collectionID UniqueID, fieldName string) []*model.Index {
			return []*model.Index{}
		}).Build()
	defer mockIndexes.UnPatch()

	mockSelectSegments := mockey.Mock((*meta.Meta).SnapshotCandidateSegments).Return([]*meta.SegmentInfo{segCh1, segCh2}).Build()
	defer mockSelectSegments.UnPatch()

	mockCompactionTo := mockey.Mock((*meta.Meta).GetCompactionTo).To(func(m *meta.Meta, segmentID int64) ([]*meta.SegmentInfo, bool) {
		return nil, false
	}).Build()
	defer mockCompactionTo.UnPatch()

	current := mockey.Mock((*meta.Meta).GetSegment).To(func(_ *meta.Meta, _ context.Context, id int64) *meta.SegmentInfo {
		if id == segCh1.GetID() {
			return segCh1
		}
		return segCh2
	}).Build()
	defer current.UnPatch()

	snapshotData, err := handler.GenSnapshot(context.Background(), 200, positions)
	require.NoError(t, err)
	require.NotNil(t, snapshotData)
	require.NotNil(t, snapshotData.SnapshotInfo)
	assert.Equal(t, int64(100), snapshotData.SnapshotInfo.CreateTs)
	require.Len(t, snapshotData.SnapshotInfo.GetChannelSeekPositions(), 2)
	assert.Equal(t, "ch-1", snapshotData.SnapshotInfo.GetChannelSeekPositions()[0].GetChannelName())
	assert.Equal(t, uint64(100), snapshotData.SnapshotInfo.GetChannelSeekPositions()[0].GetTimestamp())
	assert.Equal(t, "ch-2", snapshotData.SnapshotInfo.GetChannelSeekPositions()[1].GetChannelName())
	assert.Equal(t, uint64(1000), snapshotData.SnapshotInfo.GetChannelSeekPositions()[1].GetTimestamp())
	require.Len(t, snapshotData.Segments, 1)
	assert.Equal(t, int64(1002), snapshotData.Segments[0].GetSegmentId())
	assert.Equal(t, "ch-2", snapshotData.Segments[0].GetChannelName())
}

func TestHasCommittedManifest(t *testing.T) {
	tests := []struct {
		name        string
		segment     *meta.SegmentInfo
		expected    bool
		expectedErr error
	}{
		{
			name: "empty manifest path",
			segment: meta.NewSegmentInfo(&datapb.SegmentInfo{
				StorageVersion: storage.StorageV3,
			}),
		},
		{
			name: "non-v3 manifest path",
			segment: meta.NewSegmentInfo(&datapb.SegmentInfo{
				ManifestPath: packed.MarshalManifestPath("/data/segments/2000", 1),
			}),
		},
		{
			name: "earliest manifest",
			segment: meta.NewSegmentInfo(&datapb.SegmentInfo{
				StorageVersion: storage.StorageV3,
				ManifestPath:   packed.MarshalManifestPath("/data/segments/2001", packed.ManifestEarliest),
			}),
		},
		{
			name: "committed manifest version one",
			segment: meta.NewSegmentInfo(&datapb.SegmentInfo{
				StorageVersion: storage.StorageV3,
				ManifestPath:   packed.MarshalManifestPath("/data/segments/2002", 1),
			}),
			expected: true,
		},
		{
			name: "committed manifest version three",
			segment: meta.NewSegmentInfo(&datapb.SegmentInfo{
				StorageVersion: storage.StorageV3,
				ManifestPath:   packed.MarshalManifestPath("/data/segments/2003", 3),
			}),
			expected: true,
		},
		{
			name: "invalid manifest path",
			segment: meta.NewSegmentInfo(&datapb.SegmentInfo{
				ID:             2004,
				StorageVersion: storage.StorageV3,
				ManifestPath:   "invalid",
			}),
			expectedErr: merr.ErrDataIntegrity,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			actual, err := meta.HasCommittedManifest(test.segment)
			if test.expectedErr != nil {
				require.ErrorIs(t, err, test.expectedErr)
				assert.Contains(t, err.Error(), "invalid manifest path for segment 2004")
				return
			}
			require.NoError(t, err)
			assert.Equal(t, test.expected, actual)
		})
	}
}

// TestGenSnapshot_IncludesV3ManifestOnlySegment guards the snapshot filter: a
// V3 segment that reloaded from etcd with empty Binlogs/Deltalogs (per-field
// KVs are not persisted for V3) must be retained only after its manifest is
// committed. A growing segment's earliest manifest is only a placeholder.
func TestGenSnapshot_IncludesV3ManifestOnlySegment(t *testing.T) {
	schema := meta.NewTestSchema()
	fieldID := schema.GetFields()[0].GetFieldID()
	sizes := &datapb.FieldLogicalSizes{Version: 1, RowCount: 3, Fields: map[int64]*datapb.FieldLogicalSize{fieldID: {}}}
	// Committed V3 manifest with empty legacy arrays must be kept.
	manifestSeg := meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:              2001,
		CollectionID:    200,
		PartitionID:     0,
		InsertChannel:   "ch-1",
		State:           commonpb.SegmentState_Flushed,
		StartPosition:   &msgpb.MsgPosition{ChannelName: "ch-1", Timestamp: 500},
		DmlPosition:     &msgpb.MsgPosition{ChannelName: "ch-1", Timestamp: 600},
		StorageVersion:  storage.StorageV3,
		ManifestPath:    packed.MarshalManifestPath("/data/segments/2001", 3),
		CommitTimestamp: 700,
		NumOfRows:       sizes.RowCount,
		Stats:           &datapb.Statistics{FieldLogicalSizes: sizes},
	})
	manifestSeg.FieldLogicalSizesManifest = manifestSeg.ManifestPath
	// A growing V3 segment only has an allocation placeholder and must be dropped.
	growingSeg := meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:             2002,
		CollectionID:   200,
		PartitionID:    0,
		InsertChannel:  "ch-1",
		State:          commonpb.SegmentState_Growing,
		StartPosition:  &msgpb.MsgPosition{ChannelName: "ch-1", Timestamp: 500},
		DmlPosition:    &msgpb.MsgPosition{ChannelName: "ch-1", Timestamp: 600},
		StorageVersion: storage.StorageV3,
		ManifestPath:   packed.MarshalManifestPath("/data/segments/2002", packed.ManifestEarliest),
	})
	// Empty segment with no manifest — must be dropped.
	emptySeg := meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:            2003,
		CollectionID:  200,
		PartitionID:   0,
		InsertChannel: "ch-1",
		State:         commonpb.SegmentState_Flushed,
		StartPosition: &msgpb.MsgPosition{ChannelName: "ch-1", Timestamp: 500},
		DmlPosition:   &msgpb.MsgPosition{ChannelName: "ch-1", Timestamp: 600},
	})
	stagedSeg := meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 2004, CollectionID: 200, PartitionID: 0, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Flushed, StorageVersion: storage.StorageV3,
		ManifestPath:  packed.MarshalManifestPath("/data/segments/2004", 3),
		StartPosition: &msgpb.MsgPosition{ChannelName: "ch-1", Timestamp: 500},
		DmlPosition:   &msgpb.MsgPosition{ChannelName: "ch-1", Timestamp: 600},
	})
	candidates := []*meta.SegmentInfo{manifestSeg, growingSeg, emptySeg, stagedSeg}
	mockMeta := &meta.Meta{}
	staged := mockey.Mock((*meta.Meta).UnpublishedSegmentMembers).Return(typeutil.NewUniqueSet(2004)).Build()
	defer staged.UnPatch()
	handler := &ServerHandler{
		s: &Server{
			broker:      broker.NewCoordinatorBroker(meta.NewMockMixCoord()),
			meta:        mockMeta,
			domainMetas: domainMetas{indexMeta: &index.IndexMeta{}},
		},
	}

	seedCollections(handler.s, &meta.CollectionInfo{
		ID:                 200,
		Schema:             schema,
		ShardsNum:          1,
		ConsistencyLevel:   commonpb.ConsistencyLevel_Strong,
		VChannelNames:      []string{"ch-1"},
		Partitions:         []int64{0},
		PartitionIDsByName: map[string]int64{"_default": 0},
	})

	positions := []*msgpb.MsgPosition{
		{ChannelName: "ch-1", Timestamp: 1000, MsgID: []byte{1}},
	}

	mockIndexes := mockey.Mock((*index.IndexMeta).GetIndexesForCollection).To(
		func(im *index.IndexMeta, collectionID UniqueID, fieldName string) []*model.Index {
			return []*model.Index{}
		}).Build()
	defer mockIndexes.UnPatch()

	mockSelectSegments := mockey.Mock((*meta.Meta).SnapshotCandidateSegments).To(
		func(m *meta.Meta, collectionID int64) []*meta.SegmentInfo {
			unpublished := m.UnpublishedSegmentMembers(context.Background(), collectionID)
			var selected []*meta.SegmentInfo
			for _, segment := range candidates {
				if segment.GetCollectionID() == collectionID && segment.GetState() != commonpb.SegmentState_Dropped &&
					!segment.GetIsImporting() && !unpublished.Contain(segment.GetID()) {
					selected = append(selected, segment)
				}
			}
			return selected
		}).Build()
	defer mockSelectSegments.UnPatch()

	mockCompactionTo := mockey.Mock((*meta.Meta).GetCompactionTo).To(func(m *meta.Meta, segmentID int64) ([]*meta.SegmentInfo, bool) {
		return nil, false
	}).Build()
	defer mockCompactionTo.UnPatch()

	current := mockey.Mock((*meta.Meta).GetSegment).To(func(_ *meta.Meta, _ context.Context, id int64) *meta.SegmentInfo {
		for _, segment := range candidates {
			if id == segment.GetID() {
				return segment
			}
		}
		return nil
	}).Build()
	defer current.UnPatch()

	snapshotData, err := handler.GenSnapshot(context.Background(), 200, positions)
	require.NoError(t, err)
	require.NotNil(t, snapshotData)
	require.Len(t, snapshotData.Segments, 1)
	assert.Equal(t, int64(2001), snapshotData.Segments[0].GetSegmentId())
	assert.NotEmpty(t, snapshotData.Segments[0].GetManifestPath())
	assert.EqualValues(t, 700, snapshotData.Segments[0].GetCommitTimestamp())
	require.Nil(t, snapshotData.Segments[0].GetFieldLogicalSizes()) //nolint:staticcheck
	staged.UnPatch()

	candidates = []*meta.SegmentInfo{meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:             2004,
		CollectionID:   200,
		PartitionID:    0,
		InsertChannel:  "ch-1",
		State:          commonpb.SegmentState_Flushed,
		StartPosition:  &msgpb.MsgPosition{ChannelName: "ch-1", Timestamp: 500},
		DmlPosition:    &msgpb.MsgPosition{ChannelName: "ch-1", Timestamp: 600},
		StorageVersion: storage.StorageV3,
		ManifestPath:   "invalid",
	})}
	snapshotData, err = handler.GenSnapshot(context.Background(), 200, positions)
	assert.Nil(t, snapshotData)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	assert.Contains(t, err.Error(), "invalid manifest path for segment 2004")
}

func TestMergeSnapshotDeltaStatsCapsCombinedCount(t *testing.T) {
	stats := &datapb.Statistics{DeleteNumRows: 1, UpdateNumRows: math.MaxInt64 - 2}
	mergeSnapshotDeltaStats(stats, []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{EntriesNum: 1, UpdateKeys: 10}}}})
	require.EqualValues(t, math.MaxInt64-1, stats.UpdateNumRows)
	mergeSnapshotDeltaStats(stats, []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{EntriesNum: 2}}}})
	require.EqualValues(t, 3, stats.DeleteNumRows)
	require.EqualValues(t, math.MaxInt64-3, stats.UpdateNumRows)
}

func TestGenSnapshot_CapturesV3StatsAndMergesCompactToDeltalogs(t *testing.T) {
	ctx := context.Background()
	handler := &ServerHandler{
		s: &Server{
			broker:      broker.NewCoordinatorBroker(meta.NewMockMixCoord()),
			meta:        &meta.Meta{},
			domainMetas: domainMetas{indexMeta: &index.IndexMeta{}},
		},
	}
	seedCollections(handler.s, &meta.CollectionInfo{
		ID: 200,
		Schema: &schemapb.CollectionSchema{
			Name: "v3_snap",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector},
			},
		},
		ShardsNum:          1,
		ConsistencyLevel:   commonpb.ConsistencyLevel_Strong,
		VChannelNames:      []string{"ch-1"},
		Partitions:         []int64{10},
		PartitionIDsByName: map[string]int64{"_default": 10},
	})

	mockIndexes := mockey.Mock((*index.IndexMeta).GetIndexesForCollection).To(func(_ *index.IndexMeta, _ UniqueID, _ string) []*model.Index {
		return nil
	}).Build()
	defer mockIndexes.UnPatch()

	manifestPath := packed.MarshalManifestPath("files/insert_log/200/10/3001", 2)
	srcStats := &datapb.Statistics{
		InsertBinlogSize:   256 * 1024 * 1024,
		StatsBinlogSize:    8192,
		DeltaBinlogSize:    1024,
		DeleteNumRows:      10,
		UpdateNumRows:      7,
		InsertBinlogCount:  2,
		DeltaBinlogCount:   1,
		TimestampQuantiles: []int64{10, 20, 30, 40, 50},
		TimestampFrom:      10,
		TimestampTo:        50,
		DeltaTimestampFrom: 60,
		DeltaTimestampTo:   70,
		NullCounts:         map[int64]int64{101: 3},
		LoadResource: &datapb.LoadResourceStatistics{
			ColumnGroups: []*datapb.ColumnGroupStatistics{{GroupId: 0, FieldIds: []int64{0, 1, 100}, MemorySize: 256 * 1024 * 1024}},
		},
		Formats:            []string{"parquet"},
		ValidElementCounts: map[int64]int64{102: 50},
		FieldLogicalSizes: &datapb.FieldLogicalSizes{
			Version:  storage.FieldLogicalSizeVersion,
			RowCount: 10000,
			Fields:   map[int64]*datapb.FieldLogicalSize{100: {PayloadBytes: 80000}},
		},
	}

	v3WithStats := meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:                        3001,
		CollectionID:              200,
		PartitionID:               10,
		InsertChannel:             "ch-1",
		NumOfRows:                 10000,
		Level:                     datapb.SegmentLevel_L1,
		State:                     commonpb.SegmentState_Flushed,
		StartPosition:             &msgpb.MsgPosition{ChannelName: "ch-1", Timestamp: 100},
		DmlPosition:               &msgpb.MsgPosition{ChannelName: "ch-1", Timestamp: 200},
		StorageVersion:            storage.StorageV3,
		ManifestPath:              manifestPath,
		FieldLogicalSizesManifest: manifestPath,
		Stats:                     proto.Clone(srcStats).(*datapb.Statistics),
	})
	v3ZeroStats := meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:             3002,
		CollectionID:   200,
		PartitionID:    10,
		InsertChannel:  "ch-1",
		NumOfRows:      500,
		Level:          datapb.SegmentLevel_L1,
		State:          commonpb.SegmentState_Flushed,
		StartPosition:  &msgpb.MsgPosition{ChannelName: "ch-1", Timestamp: 100},
		DmlPosition:    &msgpb.MsgPosition{ChannelName: "ch-1", Timestamp: 200},
		StorageVersion: storage.StorageV3,
		ManifestPath:   packed.MarshalManifestPath("files/insert_log/200/10/3002", 2),
	})
	// Catalog-recovered V3 segment with nil Stats and complete Binlogs derives full Stats in GenSnapshot.
	v3BinlogDerived := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             3003,
			CollectionID:   200,
			PartitionID:    10,
			InsertChannel:  "ch-1",
			NumOfRows:      100,
			Level:          datapb.SegmentLevel_L1,
			State:          commonpb.SegmentState_Flushed,
			StartPosition:  &msgpb.MsgPosition{ChannelName: "ch-1", Timestamp: 100},
			DmlPosition:    &msgpb.MsgPosition{ChannelName: "ch-1", Timestamp: 200},
			StorageVersion: storage.StorageV3,
			ManifestPath:   packed.MarshalManifestPath("files/insert_log/200/10/3003", 2),
			Binlogs: []*datapb.FieldBinlog{
				{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 1, EntriesNum: 100, MemorySize: 800}}},
				{FieldID: 101, Binlogs: []*datapb.Binlog{{LogID: 2, EntriesNum: 100, MemorySize: 3296}}},
			},
		},
	}

	v3PartialBinlogs := meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:             3004,
		CollectionID:   200,
		PartitionID:    10,
		InsertChannel:  "ch-1",
		NumOfRows:      1000,
		Level:          datapb.SegmentLevel_L1,
		State:          commonpb.SegmentState_Flushed,
		StartPosition:  &msgpb.MsgPosition{ChannelName: "ch-1", Timestamp: 100},
		DmlPosition:    &msgpb.MsgPosition{ChannelName: "ch-1", Timestamp: 200},
		StorageVersion: storage.StorageV3,
		ManifestPath:   packed.MarshalManifestPath("files/insert_log/200/10/3004", 2),
		Binlogs: []*datapb.FieldBinlog{{
			FieldID: 999,
			Binlogs: []*datapb.Binlog{{LogID: 1, EntriesNum: 100, MemorySize: 512}},
		}},
		Stats: &datapb.Statistics{},
	})

	// Reloaded V3 segment restored by pre-fix code: InsertBinlogSize == 0, empty
	// protobuf Deltalogs, but valid delete counters stored in Stats.
	v3ReloadedDeleteOnly := meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:             3005,
		CollectionID:   200,
		PartitionID:    10,
		InsertChannel:  "ch-1",
		NumOfRows:      1000,
		Level:          datapb.SegmentLevel_L1,
		State:          commonpb.SegmentState_Flushed,
		StartPosition:  &msgpb.MsgPosition{ChannelName: "ch-1", Timestamp: 100},
		DmlPosition:    &msgpb.MsgPosition{ChannelName: "ch-1", Timestamp: 200},
		StorageVersion: storage.StorageV3,
		ManifestPath:   packed.MarshalManifestPath("files/insert_log/200/10/3005", 2),
		Stats: &datapb.Statistics{
			DeltaBinlogSize:    2048,
			DeleteNumRows:      50,
			DeltaBinlogCount:   1,
			DeltaTimestampFrom: 110,
			DeltaTimestampTo:   120,
		},
	})

	// Catalog-recovered V3 segment with nil Stats and partial Binlogs must not
	// freeze partial InsertBinlogSize/LoadResource via raw EnsureStats().
	v3NilStatsPartialBinlogs := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             3006,
			CollectionID:   200,
			PartitionID:    10,
			InsertChannel:  "ch-1",
			NumOfRows:      1000,
			Level:          datapb.SegmentLevel_L1,
			State:          commonpb.SegmentState_Flushed,
			StartPosition:  &msgpb.MsgPosition{ChannelName: "ch-1", Timestamp: 100},
			DmlPosition:    &msgpb.MsgPosition{ChannelName: "ch-1", Timestamp: 200},
			StorageVersion: storage.StorageV3,
			ManifestPath:   packed.MarshalManifestPath("files/insert_log/200/10/3006", 2),
			Binlogs: []*datapb.FieldBinlog{{
				FieldID: 999,
				Binlogs: []*datapb.Binlog{{LogID: 1, EntriesNum: 100, MemorySize: 512}},
			}},
		},
	}

	v2Segment := meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:             3007,
		CollectionID:   200,
		PartitionID:    10,
		InsertChannel:  "ch-1",
		NumOfRows:      100,
		Level:          datapb.SegmentLevel_L1,
		State:          commonpb.SegmentState_Flushed,
		StartPosition:  &msgpb.MsgPosition{ChannelName: "ch-1", Timestamp: 100},
		DmlPosition:    &msgpb.MsgPosition{ChannelName: "ch-1", Timestamp: 200},
		StorageVersion: storage.StorageV2,
		Binlogs: []*datapb.FieldBinlog{{
			FieldID: 100,
			Binlogs: []*datapb.Binlog{{LogID: 1, EntriesNum: 100, MemorySize: 4096}},
		}},
	})

	candidates := []*meta.SegmentInfo{v3WithStats, v3ZeroStats, v3BinlogDerived, v3PartialBinlogs, v3ReloadedDeleteOnly, v3NilStatsPartialBinlogs, v2Segment}
	mockCandidates := mockey.Mock((*meta.Meta).SnapshotCandidateSegments).To(func(_ *meta.Meta, _ int64) []*meta.SegmentInfo {
		return candidates
	}).Build()
	defer mockCandidates.UnPatch()

	mockGetSegment := mockey.Mock((*meta.Meta).GetSegment).To(func(_ *meta.Meta, _ context.Context, segID int64) *meta.SegmentInfo {
		for _, seg := range candidates {
			if seg.GetID() == segID {
				return seg
			}
		}
		return nil
	}).Build()
	defer mockGetSegment.UnPatch()

	mockCompactDelta := mockey.Mock((*ServerHandler).GetDeltaLogFromCompactTo).To(func(_ *ServerHandler, _ context.Context, segID UniqueID) ([]*datapb.FieldBinlog, error) {
		if segID == 3001 {
			return []*datapb.FieldBinlog{{
				Binlogs: []*datapb.Binlog{{
					LogPath:       "files/delta_log/200/10/3000/99",
					EntriesNum:    5,
					MemorySize:    512,
					TimestampFrom: 55,
					TimestampTo:   95,
				}, {
					LogPath:    "files/delta_log/200/10/3000/100",
					EntriesNum: 2, UpdateKeys: 100, MemorySize: 256, TimestampFrom: 60, TimestampTo: 90,
				}},
			}}, nil
		}
		return nil, nil
	}).Build()
	defer mockCompactDelta.UnPatch()

	positions := []*msgpb.MsgPosition{{ChannelName: "ch-1", Timestamp: 1000, MsgID: []byte{1}}}
	snap, err := handler.GenSnapshot(ctx, 200, positions)
	require.NoError(t, err)
	require.Len(t, snap.Segments, 7)

	// 3001: full insert/resource stats preserved + compactTo delta incrementally merged;
	// FieldLogicalSizes stays on SegmentDescription.FieldLogicalSizes and is stripped from Stats.
	got3001 := snap.Segments[0].GetStats()
	require.NotNil(t, got3001)
	assert.Equal(t, int64(256*1024*1024), got3001.GetInsertBinlogSize())
	assert.Equal(t, int64(8192), got3001.GetStatsBinlogSize())
	assert.Equal(t, int64(1024+512+256), got3001.GetDeltaBinlogSize())
	assert.Equal(t, int64(10+5), got3001.GetDeleteNumRows())
	assert.Equal(t, int64(7+100), got3001.GetUpdateNumRows())
	assert.Equal(t, int64(3), got3001.GetDeltaBinlogCount())
	assert.Equal(t, uint64(55), got3001.GetDeltaTimestampFrom())
	assert.Equal(t, uint64(95), got3001.GetDeltaTimestampTo())
	assert.Equal(t, []string{"parquet"}, got3001.GetFormats())
	assert.Len(t, got3001.GetLoadResource().GetColumnGroups(), 1)
	assert.Nil(t, got3001.GetFieldLogicalSizes())          //nolint:staticcheck
	assert.Nil(t, snap.Segments[0].GetFieldLogicalSizes()) //nolint:staticcheck

	// 3002: nonempty non-L0 V3 with all-zero stats emits nil Stats.
	assert.Nil(t, snap.Segments[1].GetStats())

	// 3003: nil Stats on a live V3 segment stays nil rather than deriving from potentially stale PB Binlogs
	// (restore recomputes exact stats directly from the copied manifest data).
	assert.Nil(t, snap.Segments[2].GetStats())

	// 3004: empty Stats with partial V3 Binlogs stays nil (not frozen as authoritative Stats).
	assert.Nil(t, snap.Segments[3].GetStats())

	// 3005: reloaded V3 segment with zero insert bytes retains known delete counters.
	got3005 := snap.Segments[4].GetStats()
	require.NotNil(t, got3005)
	assert.Equal(t, int64(0), got3005.GetInsertBinlogSize())
	assert.Equal(t, int64(50), got3005.GetDeleteNumRows())
	assert.Equal(t, int64(2048), got3005.GetDeltaBinlogSize())
	assert.Equal(t, int64(1), got3005.GetDeltaBinlogCount())
	assert.Equal(t, uint64(110), got3005.GetDeltaTimestampFrom())
	assert.Equal(t, uint64(120), got3005.GetDeltaTimestampTo())

	// 3006: catalog-recovered V3 segment with nil Stats and partial Binlogs stays nil.
	assert.Nil(t, snap.Segments[5].GetStats())

	// 3007: Storage V2 segment leaves SegmentDescription.Stats nil (recomputed from Binlogs).
	assert.Nil(t, snap.Segments[6].GetStats())
}

func TestGenSnapshotDependencyErrors(t *testing.T) {
	type snapshotBroker struct{ broker.Broker }
	for _, stage := range []string{"collection_missing", "empty_positions", "empty_channel", "decompress", "compact_delta", "index_files", "success"} {
		t.Run(stage, func(t *testing.T) {
			wantErr := merr.ErrServiceNotReady
			if stage == "collection_missing" {
				wantErr = merr.ErrCollectionNotFound
			}
			errFor := func(name string) error {
				if stage == name {
					return wantErr
				}
				return nil
			}
			handler := &ServerHandler{s: &Server{broker: &snapshotBroker{}, meta: &meta.Meta{
				ChunkManager: storage.NewLocalChunkManager(),
			}, domainMetas: domainMetas{indexMeta: &index.IndexMeta{}}}}
			seedCollections(handler.s)
			if stage != "collection_missing" {
				handler.s.meta.AddCollection(&meta.CollectionInfo{
					ID: 2, Schema: meta.NewTestSchema(), Partitions: []int64{10}, PartitionIDsByName: map[string]int64{"_default": 10},
				})
			}
			position := &msgpb.MsgPosition{ChannelName: "v1", Timestamp: 100}
			if stage == "empty_channel" {
				position.ChannelName = ""
			}
			positions := []*msgpb.MsgPosition{position}
			if stage == "empty_positions" {
				positions = nil
			}
			indexes := mockey.Mock((*index.IndexMeta).GetIndexesForCollection).Return([]*model.Index(nil)).Build()
			defer indexes.UnPatch()
			segment := meta.NewSegmentInfo(&datapb.SegmentInfo{
				ID: 1, CollectionID: 2, PartitionID: 10, InsertChannel: "v1", State: commonpb.SegmentState_Flushed,
				Binlogs:      []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 1}}}},
				JsonKeyStats: map[int64]*datapb.JsonKeyStats{101: {FieldID: 101}},
			})
			segments := mockey.Mock((*meta.Meta).SnapshotCandidateSegments).Return([]*meta.SegmentInfo{segment}).Build()
			defer segments.UnPatch()
			current := mockey.Mock((*meta.Meta).GetSegment).Return(segment).Build()
			defer current.UnPatch()
			decompress := mockey.Mock(binlog.DecompressMultiBinLogs).Return(errFor("decompress")).Build()
			defer decompress.UnPatch()
			deltas := mockey.Mock((*ServerHandler).GetDeltaLogFromCompactTo).Return([]*datapb.FieldBinlog(nil), errFor("compact_delta")).Build()
			defer deltas.UnPatch()
			indexFiles := mockey.Mock(collectSnapshotIndexSummaries).Return([]*indexpb.IndexFilePathInfo(nil), []int64(nil), errFor("index_files")).Build()
			defer indexFiles.UnPatch()

			snapshot, err := handler.GenSnapshot(context.Background(), 2, positions)
			switch stage {
			case "compact_delta", "success":
				// Preserve the existing best-effort compact-to lookup behavior.
				require.NoError(t, err)
				require.Len(t, snapshot.Segments, 1)
				require.Contains(t, snapshot.Segments[0].JsonKeyIndexFiles, int64(101))
			case "empty_positions", "empty_channel":
				require.ErrorIs(t, err, merr.ErrServiceInternal)
				require.Nil(t, snapshot)
			default:
				require.ErrorIs(t, err, wantErr)
				require.Nil(t, snapshot)
			}
		})
	}
}

func TestGenSnapshot_RejectsSegmentWithoutChannelSeekPosition(t *testing.T) {
	schema := meta.NewTestSchema()
	var seg *meta.SegmentInfo

	mockMeta := &meta.Meta{}
	handler := &ServerHandler{
		s: &Server{
			broker:      broker.NewCoordinatorBroker(meta.NewMockMixCoord()),
			meta:        mockMeta,
			domainMetas: domainMetas{indexMeta: &index.IndexMeta{}},
		},
	}

	seedCollections(handler.s, &meta.CollectionInfo{
		ID:                 200,
		Schema:             schema,
		ShardsNum:          1,
		ConsistencyLevel:   commonpb.ConsistencyLevel_Strong,
		VChannelNames:      []string{"ch-1"},
		Partitions:         []int64{0},
		PartitionIDsByName: map[string]int64{"_default": 0},
	})

	positions := []*msgpb.MsgPosition{
		{ChannelName: "ch-1", Timestamp: 1000, MsgID: []byte{1}},
	}

	mockIndexes := mockey.Mock((*index.IndexMeta).GetIndexesForCollection).To(
		func(im *index.IndexMeta, collectionID UniqueID, fieldName string) []*model.Index {
			return []*model.Index{}
		}).Build()
	defer mockIndexes.UnPatch()

	mockSelectSegments := mockey.Mock((*meta.Meta).SnapshotCandidateSegments).To(
		func(m *meta.Meta, collectionID int64) []*meta.SegmentInfo { return []*meta.SegmentInfo{seg} }).Build()
	defer mockSelectSegments.UnPatch()
	current := mockey.Mock((*meta.Meta).GetSegment).To(func(_ *meta.Meta, _ context.Context, _ int64) *meta.SegmentInfo {
		return seg
	}).Build()
	defer current.UnPatch()

	for _, test := range []struct {
		name          string
		insertChannel string
	}{
		{name: "unknown channel", insertChannel: "ch-missing"},
		{name: "empty channel", insertChannel: ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			seg = meta.NewSegmentInfo(&datapb.SegmentInfo{
				ID:            1001,
				CollectionID:  200,
				PartitionID:   0,
				InsertChannel: test.insertChannel,
				State:         commonpb.SegmentState_Flushed,
				StartPosition: &msgpb.MsgPosition{ChannelName: test.insertChannel, Timestamp: 500},
				DmlPosition:   &msgpb.MsgPosition{ChannelName: test.insertChannel, Timestamp: 600},
				Binlogs: []*datapb.FieldBinlog{
					{FieldID: 1, Binlogs: []*datapb.Binlog{{LogID: 1, LogSize: 100}}},
				},
			})

			snapshotData, err := handler.GenSnapshot(context.Background(), 200, positions)
			require.Error(t, err)
			assert.Nil(t, snapshotData)
			assert.Contains(t, err.Error(), "missing snapshot channel seek position")
		})
	}
}

func TestSnapshotExplicitIndexFilesPreserveStorePathVersion(t *testing.T) {
	record := &model.SegmentIndex{
		CollectionID:          1,
		PartitionID:           20,
		SegmentID:             2,
		IndexID:               10,
		IndexType:             "HNSW_SQ",
		BuildID:               30,
		IndexVersion:          40,
		IndexState:            commonpb.IndexState_Finished,
		IndexFileKeys:         []string{"index_data"},
		IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_COLLECTION_ROOTED,
	}
	definitions := map[int64]*indexpb.IndexInfo{10: {
		FieldID: 100, IndexName: "vec_idx", IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "HNSW"}},
	}}
	records := map[int64]*model.SegmentIndex{10: record}
	indexFiles, _, err := collectSnapshotIndexSummaries(&datapb.SegmentInfo{CollectionID: 1, ID: 2}, definitions, records, "files")
	require.NoError(t, err)

	require.Len(t, indexFiles, 1)
	assert.Equal(t, "HNSW_SQ", indexFiles[0].GetIndexType())
	assert.Equal(t, "vec_idx", indexFiles[0].GetIndexName())
	assert.Equal(t, "HNSW_SQ", meta.GetIndexType(indexFiles[0].GetIndexParams()))
	assert.Equal(t, int64(2), indexFiles[0].GetSegmentID())
	assert.Equal(t, indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_COLLECTION_ROOTED, indexFiles[0].GetIndexStorePathVersion())
	assert.Equal(t, []string{"files/index_v1/1/20/2/30/40/index_data"}, indexFiles[0].GetIndexFilePaths())

	// There is no segment store in this handler. The selected snapshot segment
	// must be sufficient, including when its base differs from the current root.
	version := indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED
	record.IndexStorePathVersion = version
	segment := &datapb.SegmentInfo{
		CollectionID: 1, ID: 2,
		ManifestPath: packed.MarshalManifestPath("/data/legacy/insert_log/1/20/2", 1),
	}
	indexFiles, _, err = collectSnapshotIndexSummaries(segment, definitions, records, "files")
	require.NoError(t, err)
	require.Len(t, indexFiles, 1)
	assert.Equal(t, "HNSW_SQ", indexFiles[0].GetIndexType())
	assert.Equal(t, "vec_idx", indexFiles[0].GetIndexName())
	assert.Equal(t, "HNSW_SQ", meta.GetIndexType(indexFiles[0].GetIndexParams()))
	assert.Equal(t, segment.GetID(), indexFiles[0].GetSegmentID())
	assert.Equal(t, version, indexFiles[0].GetIndexStorePathVersion())
	assert.Equal(t, []string{"/data/legacy/insert_log/1/20/2/_index/30/40/index_data"}, indexFiles[0].GetIndexFilePaths())

	record.IndexType = ""
	indexFiles, _, err = collectSnapshotIndexSummaries(segment, definitions, records, "files")
	require.NoError(t, err)
	require.Len(t, indexFiles, 1)
	assert.Empty(t, indexFiles[0].GetIndexType())
	assert.Equal(t, "HNSW", meta.GetIndexType(indexFiles[0].GetIndexParams()))

	segment.ManifestPath = ""
	indexFiles, _, err = collectSnapshotIndexSummaries(segment, definitions, records, "files")
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	assert.Empty(t, indexFiles)
}

func TestSnapshotExplicitIndexFilesPreserveLegacyRowDomain(t *testing.T) {
	definitions := map[int64]*indexpb.IndexInfo{10: {
		FieldID: 100, IndexName: "sub_idx",
		IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "BITMAP"}},
	}}
	records := map[int64]*model.SegmentIndex{10: {
		CollectionID: 1, PartitionID: 20, SegmentID: 2, IndexID: 10, BuildID: 30,
		IndexType: "BITMAP", IndexVersion: 40, IndexState: commonpb.IndexState_Finished,
		IndexFileKeys: []string{"index_data"}, LegacyRowDomain: true,
	}}
	indexFiles, buildIDs, err := collectSnapshotIndexSummaries(
		&datapb.SegmentInfo{CollectionID: 1, ID: 2}, definitions, records, "files")
	require.NoError(t, err)
	require.Empty(t, buildIDs)
	require.Len(t, indexFiles, 1)
	assert.Contains(t, indexFiles[0].GetIndexParams(), &commonpb.KeyValuePair{Key: common.LegacyRowDomainKey, Value: "true"})
	assert.Len(t, definitions[10].GetIndexParams(), 1)
}

func TestUncompressJsonStatsForSnapshotPaths(t *testing.T) {
	handler := &ServerHandler{
		s: &Server{
			meta: &meta.Meta{
				ChunkManager: storage.NewLocalChunkManager(objectstorage.RootPath("files")),
			},
		},
	}

	t.Run("storage v2 path", func(t *testing.T) {
		segInfo := &datapb.SegmentInfo{
			CollectionID: 1,
			PartitionID:  2,
			ID:           3,
		}
		stats := &datapb.JsonKeyStats{
			FieldID:                100,
			BuildID:                10,
			Version:                2,
			JsonKeyStatsDataFormat: 3,
			Files:                  []string{"meta.json", "shared_key_index/.managed.json_0"},
		}

		got := uncompressJSONStats(handler, segInfo, stats)

		assert.Equal(t, []string{
			"files/json_stats/3/10/2/1/2/3/100/meta.json",
			"files/json_stats/3/10/2/1/2/3/100/shared_key_index/.managed.json_0",
		}, got.GetFiles())
		assert.Equal(t, []string{"meta.json", "shared_key_index/.managed.json_0"}, stats.GetFiles())
	})

	t.Run("storage v3 manifest path", func(t *testing.T) {
		segInfo := &datapb.SegmentInfo{
			CollectionID: 1,
			PartitionID:  2,
			ID:           3,
			ManifestPath: `{"ver":7,"base_path":"files/insert_log/1/2/3"}`,
		}
		stats := &datapb.JsonKeyStats{
			FieldID: 100,
			Files:   []string{"meta.json", "shredding_data/data.parquet"},
		}

		got := uncompressJSONStats(handler, segInfo, stats)

		assert.Equal(t, []string{
			"files/insert_log/1/2/3/_stats/json_stats.100/meta.json",
			"files/insert_log/1/2/3/_stats/json_stats.100/shredding_data/data.parquet",
		}, got.GetFiles())
		assert.Equal(t, []string{"meta.json", "shredding_data/data.parquet"}, stats.GetFiles())
	})
}

// TestGenSnapshot_CommitTimestamp verifies that import segments with a
// commit_timestamp are correctly included/excluded based on snapshotTs.
func TestGenSnapshot_CommitTimestamp(t *testing.T) {
	schema := meta.NewTestSchema()

	// importSeg has start_position.ts=1000 and commit_timestamp=5000.
	// Its effective timestamp is 5000.
	importSeg := meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:              999,
		CollectionID:    200,
		PartitionID:     0,
		InsertChannel:   "dml_0_200v0",
		State:           commonpb.SegmentState_Flushed,
		CommitTimestamp: 5000,
		StartPosition:   &msgpb.MsgPosition{Timestamp: 1000},
		Binlogs: []*datapb.FieldBinlog{
			{FieldID: 1, Binlogs: []*datapb.Binlog{{LogID: 1, LogSize: 100}}},
		},
	})

	setupHandlerMocks := func(t *testing.T) (*ServerHandler, []*mockey.Mocker) {
		mockIndexMeta := &index.IndexMeta{}
		mockMeta := &meta.Meta{IndexCatalog: mockIndexMeta}

		mockMixCoord := mocks2.NewMixCoord(t)
		mockBroker := broker.NewCoordinatorBroker(mockMixCoord)
		handler := &ServerHandler{
			s: &Server{broker: mockBroker, meta: mockMeta, domainMetas: domainMetas{indexMeta: mockIndexMeta}},
		}
		seedCollections(handler.s, &meta.CollectionInfo{
			ID: 200, Schema: schema, ShardsNum: 2, ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
			VChannelNames: []string{"dml_0_200v0"},
			Partitions:    []int64{0}, PartitionIDsByName: map[string]int64{"_default": 0},
		})

		var mockers []*mockey.Mocker

		m2 := mockey.Mock((*index.IndexMeta).GetIndexesForCollection).To(func(im *index.IndexMeta, collectionID UniqueID, fieldName string) []*model.Index {
			return []*model.Index{}
		}).Build()
		mockers = append(mockers, m2)

		m3 := mockey.Mock((*meta.Meta).SnapshotCandidateSegments).To(func(m *meta.Meta, collectionID int64) []*meta.SegmentInfo {
			if importSeg.GetIsImporting() {
				return nil
			}
			return []*meta.SegmentInfo{importSeg}
		}).Build()
		mockers = append(mockers, m3)

		m4 := mockey.Mock((*meta.Meta).GetCompactionTo).To(func(m *meta.Meta, segmentID int64) ([]*meta.SegmentInfo, bool) {
			return nil, false
		}).Build()
		mockers = append(mockers, m4)

		m5 := mockey.Mock((*meta.Meta).GetSegment).Return(importSeg).Build()
		mockers = append(mockers, m5)

		return handler, mockers
	}

	t.Run("import segment excluded when snapshotTs < commit_timestamp", func(t *testing.T) {
		// snapshotTs=3000 < commit_ts=5000 → segment must NOT appear
		positions := []*msgpb.MsgPosition{{ChannelName: "dml_0_200v0", Timestamp: 3000}}
		handler, mockers := setupHandlerMocks(t)
		for _, m := range mockers {
			defer m.UnPatch()
		}

		snapshotData, err := handler.GenSnapshot(context.Background(), 200, positions)
		assert.NoError(t, err)
		assert.NotNil(t, snapshotData)
		assert.Equal(t, 0, len(snapshotData.Segments), "segment with commit_ts=5000 must not appear at snapshotTs=3000")
	})

	t.Run("import segment included when snapshotTs >= commit_timestamp", func(t *testing.T) {
		// snapshotTs=6000 >= commit_ts=5000 → segment must appear
		positions := []*msgpb.MsgPosition{{ChannelName: "dml_0_200v0", Timestamp: 6000}}
		handler, mockers := setupHandlerMocks(t)
		for _, m := range mockers {
			defer m.UnPatch()
		}

		snapshotData, err := handler.GenSnapshot(context.Background(), 200, positions)
		assert.NoError(t, err)
		assert.NotNil(t, snapshotData)
		assert.Equal(t, 1, len(snapshotData.Segments), "segment with commit_ts=5000 must appear at snapshotTs=6000")
		assert.Equal(t, int64(999), snapshotData.Segments[0].SegmentId)
		assert.Equal(t, uint64(5000), snapshotData.Segments[0].GetCommitTimestamp())
	})
}

func TestServerHandler_GetCollectionWaitsForApply(t *testing.T) {
	s := seedCollections(&Server{})
	h := newServerHandler(s)

	// RootCoord applies the collection while the lookup waits.
	go func() {
		time.Sleep(300 * time.Millisecond)
		s.meta.AddCollection(&meta.CollectionInfo{ID: 1})
	}()
	coll, err := h.GetCollection(context.Background(), 1)
	require.NoError(t, err)
	assert.Equal(t, int64(1), coll.ID)

	_, err = h.GetCollection(context.Background(), 2)
	assert.ErrorIs(t, err, merr.ErrCollectionNotFound)
}

func testSchemaWithExtraFields(fieldIDs ...int64) *schemapb.CollectionSchema {
	schema := meta.NewTestSchema()
	for _, id := range fieldIDs {
		schema.Fields = append(schema.Fields, &schemapb.FieldSchema{
			FieldID:  id,
			Name:     fmt.Sprintf("field_%d", id),
			DataType: schemapb.DataType_Int64,
		})
	}
	return schema
}

func TestGenSnapshot_MixedIndexesNeedNoManifestRead(t *testing.T) {
	ctx := t.Context()
	mt, dm, err := index.NewMemoryMetaWithIndex(t)
	require.NoError(t, err)
	mt.ChunkManager = storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	handler := &ServerHandler{s: &Server{ctx: ctx, meta: mt, domainMetas: domainMetas{indexMeta: dm.IndexMeta}}}
	seedCollections(handler.s, &meta.CollectionInfo{ID: 1, Schema: testSchemaWithExtraFields(100, 101, 103), Partitions: []int64{2}})
	require.NoError(t, dm.IndexMeta.CreateIndex(ctx, &model.Index{CollectionID: 1, IndexID: 4, FieldID: 100, IndexName: "vector"}))
	require.NoError(t, dm.IndexMeta.CreateIndex(ctx, &model.Index{CollectionID: 1, IndexID: 6, FieldID: 101, IndexName: "empty"}))
	require.NoError(t, dm.IndexMeta.CreateIndex(ctx, &model.Index{CollectionID: 1, IndexID: 10, FieldID: 103, IndexName: "legacy"}))
	require.NoError(t, dm.IndexMeta.AddSegmentIndex(ctx, &model.SegmentIndex{
		SegmentID: 3, CollectionID: 1, PartitionID: 2, IndexID: 10, BuildID: 11, IndexVersion: 1,
		IndexState: commonpb.IndexState_Finished, IndexFileKeys: []string{"legacy.bin"},
	}))

	pinned := packed.MarshalManifestPath(t.TempDir(), 1)
	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 3, CollectionID: 1, PartitionID: 2, InsertChannel: "ch-1", StorageVersion: storage.StorageV3,
		State: commonpb.SegmentState_Flushed, ManifestPath: pinned, ManifestHasIndex: true, CommitTimestamp: 10,
		IndexSummaries: []*datapb.SegmentIndexSummary{
			{IndexId: 4, BuildId: 5, FieldId: 100, HasArtifact: true},
			{IndexId: 6, BuildId: 7, FieldId: 101},
			{IndexId: 8, BuildId: 9, FieldId: 102, HasArtifact: true},
		},
	})))
	read := mockey.Mock(packed.GetManifestIndexInfosAsync).Return(nil, merr.ErrServiceUnavailable).Build()
	defer read.UnPatch()
	tasks := mockey.Mock((*index.IndexMeta).GetSegmentIndexTasks).Return(nil).Build()
	defer tasks.UnPatch()

	snapshot, err := handler.GenSnapshot(ctx, 1, []*msgpb.MsgPosition{{ChannelName: "ch-1", Timestamp: 20}})
	require.NoError(t, err)
	require.Zero(t, read.Times())
	require.Zero(t, tasks.Times())
	require.True(t, snapshot.IndexFilesFromManifest)
	require.Equal(t, []int64{5}, snapshot.BuildIDs)
	require.Len(t, snapshot.Segments, 1)
	require.Equal(t, pinned, snapshot.Segments[0].GetManifestPath())
	files := snapshot.Segments[0].GetIndexFiles()
	require.Len(t, files, 1)
	require.EqualValues(t, 11, files[0].GetBuildID())
	require.Equal(t, "legacy", files[0].GetIndexName())
	require.Equal(t, []string{path.Join(mt.ChunkManager.RootPath(), "index_files/11/1/2/3/legacy.bin")}, files[0].GetIndexFilePaths())
	require.False(t, snapshotformat.CanInlineV3Segment(snapshot.Segments[0]))
}

func TestGenSnapshot_OmitsIndexesWithoutArtifacts(t *testing.T) {
	for _, tc := range []struct {
		name         string
		legacy       bool
		withArtifact bool
		wantBuildIDs []int64
	}{
		{name: "summary without files"},
		{name: "finished catalog row without files", legacy: true},
		{name: "summary alongside manifest artifact", withArtifact: true, wantBuildIDs: []int64{5}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			mt, dm, err := index.NewMemoryMetaWithIndex(t)
			require.NoError(t, err)
			cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
			mt.ChunkManager = cm
			handler := &ServerHandler{s: &Server{ctx: ctx, meta: mt, domainMetas: domainMetas{indexMeta: dm.IndexMeta}}}
			seedCollections(handler.s, &meta.CollectionInfo{
				ID: 1, Schema: testSchemaWithExtraFields(100, 101), Partitions: []int64{2}, VChannelNames: []string{"ch-1"},
			})
			require.NoError(t, dm.IndexMeta.CreateIndex(ctx, &model.Index{CollectionID: 1, IndexID: 6, FieldID: 101, IndexName: "empty"}))
			cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: cm.RootPath()}
			base := path.Join(cm.RootPath(), "insert_log/1/2/3")
			segment := &datapb.SegmentInfo{
				ID: 3, CollectionID: 1, PartitionID: 2, InsertChannel: "ch-1", StorageVersion: storage.StorageV3,
				State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, CommitTimestamp: 10,
				ManifestPath: packed.MarshalManifestPath(base, 1), ManifestHasIndex: tc.withArtifact,
			}
			if tc.legacy {
				require.NoError(t, dm.IndexMeta.AddSegmentIndex(ctx, &model.SegmentIndex{
					SegmentID: 3, CollectionID: 1, PartitionID: 2, IndexID: 6, BuildID: 7, IndexState: commonpb.IndexState_Finished,
				}))
			} else {
				segment.IndexSummaries = []*datapb.SegmentIndexSummary{{IndexId: 6, BuildId: 7, FieldId: 101}}
			}
			if tc.withArtifact {
				require.NoError(t, dm.IndexMeta.CreateIndex(ctx, &model.Index{CollectionID: 1, IndexID: 4, FieldID: 100, IndexName: "real"}))
				segment.ManifestPath, err = packed.CommitManifestUpdates(packed.MarshalManifestPath(base, packed.ManifestEarliest), cfg,
					&packed.ManifestUpdates{Indexes: []packed.ManifestIndexInfo{{
						ColumnName: "100", FieldID: 100, IndexID: 4, BuildID: 5, IndexName: "real", IndexType: "INVERTED",
						IndexVersion: 1, Path: "5/1", IndexFileKeys: []string{"index.bin"},
						IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED,
					}}})
				require.NoError(t, err)
				segment.IndexSummaries = append(segment.IndexSummaries, &datapb.SegmentIndexSummary{IndexId: 4, BuildId: 5, FieldId: 100, HasArtifact: true})
			}
			require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(segment)))

			data, err := handler.GenSnapshot(ctx, 1, []*msgpb.MsgPosition{{ChannelName: "ch-1", Timestamp: 20}})
			require.NoError(t, err)
			require.Len(t, data.Segments, 1)
			require.True(t, data.IndexFilesFromManifest)
			require.Equal(t, tc.withArtifact, data.Segments[0].GetManifestHasIndex())
			require.ElementsMatch(t, tc.wantBuildIDs, data.BuildIDs)
			require.True(t, lo.ContainsBy(data.Indexes, func(idx *indexpb.IndexInfo) bool {
				return idx.GetIndexID() == 6 && idx.GetFieldID() == 101 && idx.GetIndexName() == "empty"
			}))
			require.Empty(t, data.Segments[0].GetIndexFiles())
			require.True(t, snapshotformat.CanInlineV3Segment(data.Segments[0]))

			data.SnapshotInfo.Id = 1
			writer := snapshotstorage.NewSnapshotWriter(cm, snapshotstorage.WithInlineV3Metadata(true))
			location, err := writer.Save(ctx, data)
			require.NoError(t, err)
			stored, err := snapshotstorage.NewSnapshotReader(cm).ReadSnapshot(ctx, location, true)
			require.NoError(t, err)
			require.Empty(t, stored.ManifestPaths)
			require.Len(t, stored.Segments, 1)
			require.Empty(t, stored.Segments[0].GetIndexFiles())
			require.ElementsMatch(t, tc.wantBuildIDs, stored.BuildIDs)
			definitions := snapshotformat.LiveSnapshotIndexes(stored.Collection.GetSchema(), stored.Indexes)
			require.Equal(t, "empty", definitions[6].GetIndexName())
			require.NoError(t, snapshotstorage.ResolveSnapshotIndexFilesWithStats(ctx, stored, cfg, mt.ReadManifestIndexesWithIO, mt.ReadManifestSnapshotMetaWithIO))
			files := stored.Segments[0].GetIndexFiles()
			require.Len(t, files, len(tc.wantBuildIDs))
			if tc.withArtifact {
				require.EqualValues(t, 5, files[0].GetBuildID())
				require.Equal(t, []string{path.Join(base, "_index/5/1/index.bin")}, files[0].GetIndexFilePaths())
			}
		})
	}
}

func TestCreateSnapshotKeepsRetiredV0IndexFiles(t *testing.T) {
	const collectionID, buildID = 1, 51
	ctx := t.Context()
	root := t.TempDir()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	mt, dm, err := index.NewMemoryMetaWithIndex(t)
	require.NoError(t, err)
	mt.ChunkManager = cm
	sm, err := snapshot.NewSnapshotMeta(ctx, mt.Catalog, cm)
	require.NoError(t, err)
	t.Cleanup(sm.LoaderCancel)
	collector := gc.NewGarbageCollector(mt, nil, gc.GcOption{Cli: cm, IndexMeta: dm.IndexMeta, SnapshotMeta: sm})
	t.Cleanup(collector.Close)
	handler := &ServerHandler{s: &Server{ctx: ctx, meta: mt, domainMetas: domainMetas{indexMeta: dm.IndexMeta}}}
	seedCollections(handler.s, &meta.CollectionInfo{ID: collectionID, Schema: testSchemaWithExtraFields(100), Partitions: []int64{2}})
	require.NoError(t, dm.IndexMeta.CreateIndex(ctx, &model.Index{CollectionID: collectionID, IndexID: 4, FieldID: 100, IndexName: "legacy"}))
	require.NoError(t, dm.IndexMeta.AddSegmentIndex(ctx, &model.SegmentIndex{
		CollectionID: collectionID, PartitionID: 2, SegmentID: 3, IndexID: 4, BuildID: buildID, IndexVersion: 1,
		IndexState: commonpb.IndexState_Finished, IndexFileKeys: []string{"legacy.bin"},
	}))
	base := path.Join(root, "insert_log", "1", "2", "3")
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root}
	manifest, err := packed.CreateManifestForSegment(base, []string{"100"}, "parquet",
		[]packed.Fragment{{FilePath: path.Join(base, "_data", "old.parquet"), EndRow: 10}}, cfg)
	require.NoError(t, err)
	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 3, CollectionID: collectionID, PartitionID: 2, InsertChannel: "ch-1", StorageVersion: storage.StorageV3,
		State: commonpb.SegmentState_Flushed, ManifestPath: manifest, CommitTimestamp: 10, NumOfRows: 10,
	})))
	legacy := path.Join(root, "index_files", "51", "1", "2", "3", "legacy.bin")
	// A build with a shorter, overlapping prefix can be collected while build 51 is pinned.
	orphan := path.Join(root, "index_files", "5", "1", "2", "3", "orphan.bin")
	for _, file := range []string{legacy, orphan} {
		require.NoError(t, cm.Write(ctx, file, []byte("artifact")))
	}

	var origGenSnapshot func(*ServerHandler, context.Context, int64, []*msgpb.MsgPosition) (*snapshotstorage.SnapshotData, error)
	genCalls := 0
	genPatch := mockey.Mock((*ServerHandler).GenSnapshot).Origin(&origGenSnapshot).To(
		func(h *ServerHandler, callCtx context.Context, id int64, positions []*msgpb.MsgPosition) (*snapshotstorage.SnapshotData, error) {
			genCalls++
			require.EqualValues(t, collectionID, id)
			data, err := origGenSnapshot(h, callCtx, id, positions)
			require.NoError(t, err)
			require.Len(t, data.Segments, 1)
			files := data.Segments[0].GetIndexFiles()
			require.Len(t, files, 1)
			require.EqualValues(t, buildID, files[0].GetBuildID())
			require.Equal(t, []string{legacy}, files[0].GetIndexFilePaths())

			require.NoError(t, mt.CommitSegmentManifest(callCtx, meta.SegmentManifestCommit{
				SegmentID: 3, StorageConfig: cfg, InspectedManifest: manifest,
				Mutation: meta.ManifestMutation{Type: meta.ManifestMutationCommitUpdates, Updates: &packed.ManifestUpdates{
					DropColumns: []string{"100"},
					ColumnGroups: []packed.ColumnGroupEntry{{Columns: []string{"100"}, Format: "parquet", Files: []packed.ColumnGroupFileEntry{{
						Path: path.Join(base, "_data", "replacement.parquet"), StartIndex: 0, EndIndex: 10,
					}}}},
				}},
			}))
			require.False(t, dm.IndexMeta.HasBuildInfo(buildID))
			rows, err := metastore.ListSegmentIndexes(callCtx, mt.Catalog, collectionID)
			require.NoError(t, err)
			require.Empty(t, rows)
			require.False(t, sm.IsBuildIDGCBlocked(collectionID+1, buildID), "the build is not pinned until SaveSnapshot")
			require.True(t, sm.IsBuildIDGCBlocked(-1, buildID), "orphan GC checks fail closed while a snapshot is pending")

			collector.RecycleUnusedIndexFilesV0(callCtx)
			require.FileExists(t, legacy, "GC must keep the captured file while the snapshot is pending")
			require.FileExists(t, orphan, "an orphan prefix has no collection identity")
			return data, nil
		}).Build()
	defer genPatch.UnPatch()
	manager := snapshot.NewSnapshotManager(mt, sm, nil, newMockeyCounterAllocator(t), handler, nil, nil, nil)
	_, err = manager.CreateSnapshot(ctx, collectionID, "v0-index", "", 0, []*msgpb.MsgPosition{{ChannelName: "ch-1", Timestamp: 20}})
	require.NoError(t, err)
	require.Equal(t, 1, genCalls)
	require.False(t, sm.IsCollectionCompactionBlocked(collectionID))
	require.True(t, sm.IsBuildIDGCBlocked(-1, buildID))
	collector.RecycleUnusedIndexFilesV0(ctx)
	require.FileExists(t, legacy, "the committed build pin protects the captured file")
	require.NoFileExists(t, orphan)

	require.NoError(t, manager.DropSnapshot(ctx, collectionID, "v0-index"))
	collector.RecycleUnusedIndexFilesV0(ctx)
	require.NoFileExists(t, legacy, "the retired build is reclaimable once its last snapshot is dropped")
}

const (
	replacedColumnCollectionID = 1
	replacedColumnSegmentID    = 3
	replacedColumnIndexID      = 4
	replacedColumnBuildID      = 51
)

func newIndexedColumnReplacement(t *testing.T) (*Server, *indexpb.StorageConfig, string, string, func()) {
	t.Helper()
	const collectionID, segmentID, indexID, buildID = replacedColumnCollectionID, replacedColumnSegmentID, replacedColumnIndexID, replacedColumnBuildID
	ctx := t.Context()
	root := t.TempDir()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	mt, dm, err := index.NewMemoryMetaWithIndex(t)
	require.NoError(t, err)
	mt.ChunkManager = cm
	server := &Server{ctx: ctx, meta: mt, domainMetas: domainMetas{indexMeta: dm.IndexMeta}}
	server.UpdateStateCode(commonpb.StateCode_Healthy)
	seedCollections(server, &meta.CollectionInfo{ID: collectionID, Schema: testSchemaWithExtraFields(100), Partitions: []int64{2}})
	require.NoError(t, dm.IndexMeta.CreateIndex(ctx, &model.Index{CollectionID: collectionID, IndexID: indexID, FieldID: 100, IndexName: "scalar"}))
	require.NoError(t, dm.IndexMeta.AddSegmentIndex(ctx, &model.SegmentIndex{
		CollectionID: collectionID, PartitionID: 2, SegmentID: segmentID, IndexID: indexID, BuildID: buildID, IndexVersion: 1,
		IndexState: commonpb.IndexState_Finished, IndexFileKeys: []string{"old-values.idx"},
	}))
	base := path.Join(root, "insert_log", "1", "2", "3")
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root}
	oldManifest, err := packed.CreateManifestForSegment(base, []string{"100"}, "parquet",
		[]packed.Fragment{{FilePath: path.Join(base, "_data", "old-values.parquet"), EndRow: 10}}, cfg)
	require.NoError(t, err)
	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: segmentID, CollectionID: collectionID, PartitionID: 2, InsertChannel: "ch-1", StorageVersion: storage.StorageV3,
		State: commonpb.SegmentState_Flushed, ManifestPath: oldManifest, CommitTimestamp: 10, NumOfRows: 10, TransformStartAfterTimetick: 10,
	})))

	replacement := path.Join(base, "_data", "new-values.parquet")
	replace := func() {
		require.NoError(t, mt.CommitSegmentManifest(ctx, meta.SegmentManifestCommit{
			SegmentID: segmentID, StorageConfig: cfg, InspectedManifest: oldManifest,
			Mutation: meta.ManifestMutation{Type: meta.ManifestMutationCommitUpdates, Updates: &packed.ManifestUpdates{
				DropColumns: []string{"100"},
				ColumnGroups: []packed.ColumnGroupEntry{{
					Columns: []string{"100"}, Format: "parquet", Files: []packed.ColumnGroupFileEntry{{Path: replacement, EndIndex: 10}},
				}},
			}},
		}))
	}
	return server, cfg, oldManifest, replacement, replace
}

func TestSnapshotRestoreSourceKeepsManifestAndIndexInventoryTogether(t *testing.T) {
	const collectionID, segmentID, buildID = replacedColumnCollectionID, replacedColumnSegmentID, replacedColumnBuildID
	ctx := t.Context()
	server, cfg, oldManifest, replacement, replace := newIndexedColumnReplacement(t)
	mt := server.meta
	sm, err := snapshot.NewSnapshotMeta(ctx, mt.Catalog, mt.ChunkManager)
	require.NoError(t, err)
	t.Cleanup(sm.LoaderCancel)
	handler := &ServerHandler{s: server}
	// Force the same commit after the collection-level index read on both
	// implementations. The old read also returns the now-retired task.
	var readDefinitions func(*index.IndexMeta, int64, string) []*model.Index
	definitions := mockey.Mock((*index.IndexMeta).GetIndexesForCollection).Origin(&readDefinitions).
		To(func(im *index.IndexMeta, id int64, name string) []*model.Index {
			indexes := readDefinitions(im, id, name)
			replace()
			return indexes
		}).Build()
	defer definitions.UnPatch()
	var readTasks func(*index.IndexMeta, int64, []int64, func(int64, func())) ([]*model.Index, map[int64]map[int64]*model.SegmentIndex)
	tasks := mockey.Mock((*index.IndexMeta).GetQueryViewIndexSnapshot).Origin(&readTasks).
		To(func(im *index.IndexMeta, id int64, segments []int64, capture func(int64, func())) ([]*model.Index, map[int64]map[int64]*model.SegmentIndex) {
			indexes, records := readTasks(im, id, segments, capture)
			replace()
			return indexes, records
		}).Build()
	defer tasks.UnPatch()

	data, err := handler.GenSnapshot(ctx, collectionID, []*msgpb.MsgPosition{{ChannelName: "ch-1", Timestamp: 20}})
	require.NoError(t, err)
	require.False(t, server.indexMeta.HasBuildInfo(buildID))
	require.Len(t, data.Segments, 1)
	data.SnapshotInfo.Id = 9
	data.SnapshotInfo.Name = "replaced-column"
	require.NoError(t, sm.SaveSnapshot(ctx, data))

	task := copysegment.CreateTestCopyTask(collectionID, 30).(*copysegment.Task)
	task.Task.Load().IdMappings[0].SourceSegmentId = segmentID
	task.Ctx, task.Meta, task.SnapshotMeta = ctx, mt, sm
	alloc := meta.NewMockAllocator(t)
	task.Alloc = alloc
	job := copysegment.NewTestCopyJob(task.GetJobId(), datapb.CopySegmentJobState_CopySegmentJobExecuting).(*copysegment.Job)
	job.SourceCollectionId, job.SnapshotName = collectionID, data.SnapshotInfo.GetName()
	job.SnapshotCache = &copysegment.CopySegmentSnapshotCache{}
	req, err := copysegment.AssembleCopySegmentRequest(task, job)
	require.NoError(t, err)
	require.Len(t, req.GetSources(), 1)
	source := req.GetSources()[0]
	require.NotEqual(t, oldManifest, source.GetManifestPath())
	groups, err := packed.ReadManifestColumnGroups(source.GetManifestPath(), cfg)
	require.NoError(t, err)
	require.Len(t, groups, 1)
	require.Len(t, groups[0].Files, 1)
	require.Equal(t, replacement, groups[0].Files[0].Path)
	require.Empty(t, source.GetIndexFiles(), "restore must not install the retired index over the replacement column")
}

func TestIndexLoadCaptureAcrossColumnReplacement(t *testing.T) {
	const collectionID, segmentID, indexID, buildID = replacedColumnCollectionID, replacedColumnSegmentID, replacedColumnIndexID, replacedColumnBuildID
	for _, name := range []string{"local QueryView", "full QueryView", "GetIndexInfos"} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			server, _, oldManifest, _, replace := newIndexedColumnReplacement(t)
			var readTasks func(*index.IndexMeta, int64, []int64, func(int64, func())) ([]*model.Index, map[int64]map[int64]*model.SegmentIndex)
			tasks := mockey.Mock((*index.IndexMeta).GetQueryViewIndexSnapshot).Origin(&readTasks).
				To(func(im *index.IndexMeta, id int64, segments []int64, capture func(int64, func())) ([]*model.Index, map[int64]map[int64]*model.SegmentIndex) {
					definitions, records := readTasks(im, id, segments, capture)
					// Commit after collecting the old tasks. Their revision must
					// already be captured, and no reader locks can remain held.
					replace()
					return definitions, records
				}).Build()
			defer tasks.UnPatch()

			if name == "GetIndexInfos" {
				var captured *datapb.SegmentInfo
				var resolve func(*meta.Meta, context.Context, *datapb.SegmentInfo, map[int64]*model.SegmentIndex, map[int64]*indexpb.IndexInfo) (map[int64]*model.SegmentIndex, error)
				defer mockey.Mock((*meta.Meta).ResolveSegmentIndexes).Origin(&resolve).
					To(func(m *meta.Meta, ctx context.Context, segment *datapb.SegmentInfo, records map[int64]*model.SegmentIndex, defs map[int64]*indexpb.IndexInfo) (map[int64]*model.SegmentIndex, error) {
						captured = segment
						return resolve(m, ctx, segment, records, defs)
					}).Build().UnPatch()
				req := &indexpb.GetIndexInfoRequest{CollectionID: collectionID, SegmentIDs: []int64{segmentID}}
				resp, err := server.GetIndexInfos(ctx, req)
				require.NoError(t, merr.CheckRPCCall(resp, err))
				require.Equal(t, oldManifest, captured.GetManifestPath())
				require.Len(t, resp.GetSegmentInfo()[segmentID].GetIndexInfos(), 1)
				require.EqualValues(t, buildID, resp.GetSegmentInfo()[segmentID].GetIndexInfos()[0].GetBuildID())
				tasks.UnPatch()
				resp, err = server.GetIndexInfos(ctx, req)
				require.NoError(t, merr.CheckRPCCall(resp, err))
				require.NotEqual(t, oldManifest, captured.GetManifestPath())
				require.Empty(t, resp.GetSegmentInfo()[segmentID].GetIndexInfos())
				return
			}

			mode := types.QueryViewIndexFull
			if name == "local QueryView" {
				mode = types.QueryViewIndexResolveLocally
			}
			results, defs, err := server.GetQueryViewSegmentLoadInfos(ctx, collectionID, []int64{segmentID}, mode)
			require.NoError(t, err)
			require.NoError(t, merr.Error(results[0].GetStatus()))
			require.EqualValues(t, indexID, defs[0].GetIndexID())
			require.Equal(t, oldManifest, results[0].GetLoadInfo().GetManifestPath())
			if mode == types.QueryViewIndexResolveLocally {
				require.Len(t, results[0].GetManifestIndexes().GetFinishedTasks(), 1)
				require.EqualValues(t, buildID, results[0].GetManifestIndexes().GetFinishedTasks()[0].GetBuildID())
			} else {
				require.Len(t, results[0].GetLoadInfo().GetIndexInfos(), 1)
				require.EqualValues(t, buildID, results[0].GetLoadInfo().GetIndexInfos()[0].GetBuildID())
			}
			tasks.UnPatch()
			results, _, err = server.GetQueryViewSegmentLoadInfos(ctx, collectionID, []int64{segmentID}, mode)
			require.NoError(t, err)
			require.NoError(t, merr.Error(results[0].GetStatus()))
			require.NotEqual(t, oldManifest, results[0].GetLoadInfo().GetManifestPath())
			require.Empty(t, results[0].GetManifestIndexes().GetFinishedTasks())
			require.Empty(t, results[0].GetLoadInfo().GetIndexInfos())
		})
	}
}

func TestGenSnapshot_RejectsKVPKIndex(t *testing.T) {
	for _, tc := range []struct {
		name   string
		params []*commonpb.KeyValuePair
	}{
		{
			name: "unique_kv_pk_index",
			params: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: common.KVIndexType},
				{Key: common.IndexUniqueKey, Value: "true"},
			},
		},
		{
			name: "kv_index_type",
			params: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: common.KVIndexType},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			schema := meta.NewTestSchema()
			indexMeta := &index.IndexMeta{}
			mt := &meta.Meta{IndexCatalog: indexMeta}
			handler := &ServerHandler{
				s: &Server{
					meta:        mt,
					domainMetas: domainMetas{indexMeta: indexMeta},
				},
			}
			seedCollections(handler.s, &meta.CollectionInfo{
				ID: 201, Schema: schema, ShardsNum: 1,
				VChannelNames:      []string{"dml_0_201v0"},
				Partitions:         []int64{1},
				PartitionIDsByName: map[string]int64{"_default": 1},
			})

			idxPatch := mockey.Mock((*index.IndexMeta).GetIndexesForCollection).To(
				func(_ *index.IndexMeta, _ UniqueID, _ string) []*model.Index {
					return []*model.Index{
						{
							IndexID:      11,
							CollectionID: 201,
							FieldID:      schema.GetFields()[0].GetFieldID(),
							IndexName:    "pk_idx",
							IndexParams:  tc.params,
						},
					}
				}).Build()
			defer idxPatch.UnPatch()

			segPatch := mockey.Mock((*meta.Meta).SnapshotCandidateSegments).Return([]*meta.SegmentInfo(nil)).Build()
			defer segPatch.UnPatch()

			data, err := handler.GenSnapshot(t.Context(), 201, []*msgpb.MsgPosition{
				{ChannelName: "dml_0_201v0", Timestamp: 100, MsgID: []byte{1}},
			})
			require.Nil(t, data)
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.True(t, index.IsPKIndexRejection(err))
			require.False(t, index.IsPKIndexRejection(merr.WrapErrParameterInvalidMsg("unrelated parameter error")))
		})
	}
}
