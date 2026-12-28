package datacoord

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/broker"
	"github.com/milvus-io/milvus/internal/datacoord/externalrefresh"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/partitionstats"
	"github.com/milvus-io/milvus/internal/metastore/model"
	mocks2 "github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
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
		flushed, dropped := retrieveSegment(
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
		flushed, dropped := retrieveSegment(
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
		flushed, dropped := retrieveSegment(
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
		flushed, dropped := retrieveSegment(
			segments,
			typeutil.NewUniqueSet(2),
			typeutil.NewUniqueSet(1),
			func(segmentID UniqueID) bool { return indexed.Contain(segmentID) },
			func(segmentID UniqueID) bool { return indexed.Contain(segmentID) },
		)

		assert.Equal(t, []int64{2}, flushed.Collect())
		assert.Equal(t, []int64{1}, dropped.Collect())
	})

	t.Run("cycle preserves the original view", func(t *testing.T) {
		segments := map[int64]*meta.SegmentInfo{
			1: segment(1, commonpb.SegmentState_Dropped, 2),
			2: segment(2, commonpb.SegmentState_Flushed, 1),
		}
		flushed, dropped := retrieveQuerySegments(segments, typeutil.NewUniqueSet(2),
			typeutil.NewUniqueSet(1), typeutil.NewUniqueSet(1))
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
		flushed, dropped := retrieveSegment(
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
		flushed, dropped := retrieveSegment(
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
		flushed, _ := retrieveSegment(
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
		flushed, dropped := retrieveSegment(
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
		flushed, dropped := retrieveSegment(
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
		flushed, dropped := retrieveSegment(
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
		flushed, dropped := retrieveSegment(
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

func TestFrozenRefreshServingGeneration(t *testing.T) {
	ctx := t.Context()
	svr := &Server{ctx: ctx, meta: noRawDataMeta(t)}
	svr.meta.ChannelCPs = meta.NewChannelCps()
	handler := newServerHandler(svr)
	svr.handler = handler
	svr.partitionStatsMeta = &partitionstats.PartitionStatsMeta{}
	const collectionID = 81
	svr.indexMeta = newReadinessIndexMeta(collectionID, nil, nil)
	ch := &meta.ChannelMeta{Name: "frozen-ch", CollectionID: collectionID}
	svr.meta.AddCollection(&meta.CollectionInfo{ID: collectionID, Partitions: []int64{1}, Schema: meta.NewTestSchema()})
	put := func(id int64, owner int64, invisible bool, state commonpb.SegmentState) {
		svr.meta.Segments.SetSegment(id, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: id, CollectionID: collectionID, PartitionID: 1, InsertChannel: ch.Name, State: state, NumOfRows: id,
			DmlPosition: &msgpb.MsgPosition{ChannelName: ch.Name, Timestamp: uint64(id)},
			IsInvisible: invisible, PendingFrozenRefreshJobId: owner,
		}))
	}
	check := func(flushed, ordinaryInvisible []int64, rows int64) {
		t.Helper()
		recovery := svr.handler.GetQueryVChanPositions(ch, 1)
		require.ElementsMatch(t, flushed, recovery.GetFlushedSegmentIds())
		require.ElementsMatch(t, ordinaryInvisible, recovery.GetUnflushedSegmentIds())
		current := svr.handler.GetCurrentSegmentsView(ctx, ch, 1)
		require.ElementsMatch(t, append(append([]int64(nil), flushed...), ordinaryInvisible...), current.FlushedSegmentIDs)
		require.Empty(t, current.GrowingSegmentIDs)
		require.Equal(t, rows, svr.meta.GetNumRowsOfCollection(ctx, collectionID))
		require.Equal(t, rows, svr.meta.GetNumRowsOfPartition(ctx, collectionID, 1))
		require.Equal(t, rows, svr.meta.GetAllCollectionNumRows()[collectionID])
	}
	put(10, 0, false, commonpb.SegmentState_Flushed) // K
	put(20, 0, false, commonpb.SegmentState_Flushed) // R before prepare batch reaches it
	put(1, 99, true, commonpb.SegmentState_Flushed)  // N already persisted
	put(30, 0, true, commonpb.SegmentState_Flushed)  // ordinary invisible sort input
	check([]int64{10, 20}, []int64{30}, 60)
	put(20, 99, false, commonpb.SegmentState_Flushed)
	check([]int64{10, 20}, []int64{30}, 60)
	require.Equal(t, uint64(10), handler.getEarliestSegmentDMLPos(ch.Name, 1).GetTimestamp())
	jobs, err := externalrefresh.NewExternalCollectionRefreshMeta(ctx, svr.meta.Catalog)
	require.NoError(t, err)
	require.NoError(t, jobs.AddJob(&datapb.ExternalCollectionRefreshJob{
		JobId: 99, CollectionId: collectionID, State: indexpb.JobState_JobStateInProgress,
		FrozenRefreshPhase: datapb.FrozenRefreshPhase_FrozenRefreshPhaseCommitting,
	}))
	// On reload the first KV batch has revealed one N, but R and the
	// second N still carry their prepare markers. Startup must finish both.
	put(1, 0, false, commonpb.SegmentState_Flushed)
	put(2, 99, true, commonpb.SegmentState_Flushed)
	require.NoError(t, externalrefresh.ReconcileFrozenRefreshJobs(ctx, svr.meta, jobs))
	check([]int64{10, 1, 2}, []int64{30}, 43)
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

func TestGetSnapshotSeekPositions_ReturnsSortedPositionsAndMinTs(t *testing.T) {
	handler := &ServerHandler{s: &Server{}}

	mockChannels := mockey.Mock((*Server).getChannelsByCollectionID).To(func(s *Server, ctx context.Context, collectionID int64) ([]meta.RWChannel, error) {
		assert.Equal(t, UniqueID(100), collectionID)
		return []meta.RWChannel{
			&meta.ChannelMeta{Name: "ch-b", CollectionID: 100},
			&meta.ChannelMeta{Name: "ch-a", CollectionID: 100},
		}, nil
	}).Build()
	defer mockChannels.UnPatch()

	chAPosition := &msgpb.MsgPosition{
		Timestamp: 100,
		MsgID:     []byte{1},
	}
	chBPosition := &msgpb.MsgPosition{
		ChannelName: "ch-b",
		Timestamp:   1000,
		MsgID:       []byte{2},
	}
	mockSeekPosition := mockey.Mock((*ServerHandler).GetChannelSeekPosition).To(func(h *ServerHandler, channel meta.RWChannel, partitionIDs ...UniqueID) *msgpb.MsgPosition {
		assert.Equal(t, []UniqueID{10, 20}, partitionIDs)
		switch channel.GetName() {
		case "ch-a":
			return chAPosition
		case "ch-b":
			return chBPosition
		default:
			t.Fatalf("unexpected channel: %s", channel.GetName())
			return nil
		}
	}).Build()
	defer mockSeekPosition.UnPatch()

	positions, minTs, err := handler.GetSnapshotSeekPositions(context.Background(), 100, 10, 20)
	require.NoError(t, err)
	assert.Equal(t, uint64(100), minTs)
	require.Len(t, positions, 2)
	assert.Equal(t, "ch-a", positions[0].GetChannelName())
	assert.Equal(t, uint64(100), positions[0].GetTimestamp())
	assert.Equal(t, []byte{1}, positions[0].GetMsgID())
	assert.Equal(t, "ch-b", positions[1].GetChannelName())
	assert.Equal(t, uint64(1000), positions[1].GetTimestamp())
	assert.Equal(t, []byte{2}, positions[1].GetMsgID())

	positions[0].Timestamp = 9999

	positions, minTs, err = handler.GetSnapshotSeekPositions(context.Background(), 100, 10, 20)
	require.NoError(t, err)
	assert.Equal(t, uint64(100), minTs)
	require.Len(t, positions, 2)
	assert.Equal(t, "ch-a", positions[0].GetChannelName())
	assert.Equal(t, uint64(100), positions[0].GetTimestamp())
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
	mockMixCoord.EXPECT().DescribeCollectionInternal(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		Status:              merr.Success(),
		Schema:              schema,
		ShardsNum:           2,
		NumPartitions:       1,
		ConsistencyLevel:    commonpb.ConsistencyLevel_Strong,
		Properties:          []*commonpb.KeyValuePair{},
		CollectionID:        200,
		VirtualChannelNames: []string{"dml_0_200v0", "dml_1_200v1"},
	}, nil).Maybe()

	mockMixCoord.EXPECT().ShowPartitionsInternal(mock.Anything, mock.Anything).Return(&milvuspb.ShowPartitionsResponse{
		Status:         merr.Success(),
		PartitionIDs:   []int64{0, 1},
		PartitionNames: []string{"_default", "partition1"},
	}, nil).Maybe()

	// Create handler with mock broker
	mockBroker := broker.NewCoordinatorBroker(mockMixCoord)
	handler := &ServerHandler{
		s: &Server{
			broker:      mockBroker,
			meta:        mockMeta,
			domainMetas: domainMetas{indexMeta: mockIndexMeta},
		},
	}

	// Setup mocks for other methods
	mock1 := mockey.Mock((*ServerHandler).GetSnapshotSeekPositions).To(func(h *ServerHandler, ctx context.Context, collectionID UniqueID, partitionIDs ...UniqueID) ([]*msgpb.MsgPosition, uint64, error) {
		return []*msgpb.MsgPosition{
			{ChannelName: "dml_0_200v0", Timestamp: 12345, MsgID: []byte{1}},
		}, uint64(12345), nil
	}).Build()
	defer mock1.UnPatch()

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

	mock5 := mockey.Mock((*meta.Meta).SelectSegments).To(func(m *meta.Meta, ctx context.Context, filters ...meta.SegmentFilter) []*meta.SegmentInfo {
		seg := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:            1001,
			CollectionID:  200,
			PartitionID:   0,
			InsertChannel: "dml_0_200v0",
			State:         commonpb.SegmentState_Flushed,
			StartPosition: &msgpb.MsgPosition{Timestamp: 10000},
			Binlogs: []*datapb.FieldBinlog{
				{
					FieldID: 1,
					Binlogs: []*datapb.Binlog{
						{LogID: 1, LogSize: 100},
					},
				},
			},
		})
		return []*meta.SegmentInfo{seg}
	}).Build()
	defer mock5.UnPatch()

	mock6 := mockey.Mock((*meta.Meta).GetSegment).To(func(m *meta.Meta, ctx context.Context, segmentID int64) *meta.SegmentInfo {
		if segmentID == 1001 {
			return meta.NewSegmentInfo(&datapb.SegmentInfo{
				ID:           1001,
				CollectionID: 200,
				PartitionID:  0,
				State:        commonpb.SegmentState_Flushed,
				Binlogs: []*datapb.FieldBinlog{
					{
						FieldID: 1,
						Binlogs: []*datapb.Binlog{
							{LogID: 1, LogSize: 100},
						},
					},
				},
				Deltalogs: []*datapb.FieldBinlog{},
			})
		}
		return nil
	}).Build()
	defer mock6.UnPatch()

	mock7 := mockey.Mock((*index.IndexMeta).GetSegmentIndexes).To(func(im *index.IndexMeta, collectionID, segmentID int64) map[int64]*model.SegmentIndex {
		return map[int64]*model.SegmentIndex{}
	}).Build()
	defer mock7.UnPatch()

	mock8 := mockey.Mock((*meta.Meta).GetCompactionTo).To(func(m *meta.Meta, segmentID int64) ([]*meta.SegmentInfo, bool) {
		return nil, false // No compaction children
	}).Build()
	defer mock8.UnPatch()

	// Test GenSnapshot
	snapshotData, err := handler.GenSnapshot(context.Background(), 200)
	assert.NoError(t, err)
	assert.NotNil(t, snapshotData)
	assert.Equal(t, int64(200), snapshotData.SnapshotInfo.CollectionId)
	assert.Equal(t, int64(12345), snapshotData.SnapshotInfo.CreateTs)
	assert.NotNil(t, snapshotData.Collection)
	assert.Equal(t, int64(2), snapshotData.Collection.NumShards)
	assert.Equal(t, 1, len(snapshotData.Indexes))
	assert.Equal(t, 1, len(snapshotData.Segments))
	assert.Equal(t, int64(1001), snapshotData.Segments[0].SegmentId)
	// Verify VirtualChannelNames is populated from DescribeCollectionInternal response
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

	mockDescribe := mockey.Mock((*meta.MockMixCoord).DescribeCollectionInternal).To(
		func(_ *meta.MockMixCoord, _ context.Context, _ *milvuspb.DescribeCollectionRequest) (*milvuspb.DescribeCollectionResponse, error) {
			return &milvuspb.DescribeCollectionResponse{
				Status:              merr.Success(),
				Schema:              schema,
				ShardsNum:           1,
				NumPartitions:       1,
				ConsistencyLevel:    commonpb.ConsistencyLevel_Bounded,
				Properties:          properties,
				CollectionID:        200,
				VirtualChannelNames: []string{"ch-1"},
			}, nil
		}).Build()
	defer mockDescribe.UnPatch()

	mockShowPartitions := mockey.Mock((*meta.MockMixCoord).ShowPartitionsInternal).To(
		func(_ *meta.MockMixCoord, _ context.Context, _ *milvuspb.ShowPartitionsRequest) (*milvuspb.ShowPartitionsResponse, error) {
			return &milvuspb.ShowPartitionsResponse{
				Status:         merr.Success(),
				PartitionIDs:   []int64{0},
				PartitionNames: []string{"_default"},
			}, nil
		}).Build()
	defer mockShowPartitions.UnPatch()

	mockSeekPositions := mockey.Mock((*ServerHandler).GetSnapshotSeekPositions).To(
		func(_ *ServerHandler, _ context.Context, _ UniqueID, _ ...UniqueID) ([]*msgpb.MsgPosition, uint64, error) {
			return []*msgpb.MsgPosition{
				{ChannelName: "ch-1", Timestamp: 100, MsgID: []byte{1}},
			}, uint64(100), nil
		}).Build()
	defer mockSeekPositions.UnPatch()

	mockIndexes := mockey.Mock((*index.IndexMeta).GetIndexesForCollection).
		Return([]*model.Index{}).
		Build()
	defer mockIndexes.UnPatch()

	mockSelectSegments := mockey.Mock((*meta.Meta).SelectSegments).
		Return([]*meta.SegmentInfo{}).
		Build()
	defer mockSelectSegments.UnPatch()

	snapshotData, err := handler.GenSnapshot(context.Background(), 200)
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

	mockDescribe := mockey.Mock((*meta.MockMixCoord).DescribeCollectionInternal).To(
		func(m *meta.MockMixCoord, ctx context.Context, req *milvuspb.DescribeCollectionRequest) (*milvuspb.DescribeCollectionResponse, error) {
			return &milvuspb.DescribeCollectionResponse{
				Status:              merr.Success(),
				Schema:              schema,
				ShardsNum:           2,
				NumPartitions:       1,
				ConsistencyLevel:    commonpb.ConsistencyLevel_Strong,
				CollectionID:        200,
				VirtualChannelNames: []string{"ch-1", "ch-2"},
			}, nil
		}).Build()
	defer mockDescribe.UnPatch()

	mockShowPartitions := mockey.Mock((*meta.MockMixCoord).ShowPartitionsInternal).To(
		func(m *meta.MockMixCoord, ctx context.Context, req *milvuspb.ShowPartitionsRequest) (*milvuspb.ShowPartitionsResponse, error) {
			return &milvuspb.ShowPartitionsResponse{
				Status:         merr.Success(),
				PartitionIDs:   []int64{0},
				PartitionNames: []string{"_default"},
			}, nil
		}).Build()
	defer mockShowPartitions.UnPatch()

	mockSeekPositions := mockey.Mock((*ServerHandler).GetSnapshotSeekPositions).To(
		func(h *ServerHandler, ctx context.Context, collectionID UniqueID, partitionIDs ...UniqueID) ([]*msgpb.MsgPosition, uint64, error) {
			return []*msgpb.MsgPosition{
				{ChannelName: "ch-1", Timestamp: 100, MsgID: []byte{1}},
				{ChannelName: "ch-2", Timestamp: 1000, MsgID: []byte{2}},
			}, uint64(100), nil
		}).Build()
	defer mockSeekPositions.UnPatch()

	mockIndexes := mockey.Mock((*index.IndexMeta).GetIndexesForCollection).To(
		func(im *index.IndexMeta, collectionID UniqueID, fieldName string) []*model.Index {
			return []*model.Index{}
		}).Build()
	defer mockIndexes.UnPatch()

	mockSelectSegments := mockey.Mock((*meta.Meta).SelectSegments).To(
		func(m *meta.Meta, ctx context.Context, filters ...meta.SegmentFilter) []*meta.SegmentInfo {
			candidates := []*meta.SegmentInfo{segCh1, segCh2}
			var result []*meta.SegmentInfo
			for _, seg := range candidates {
				pass := true
				for _, filter := range filters {
					if !filter.Match(seg) {
						pass = false
						break
					}
				}
				if pass {
					result = append(result, seg)
				}
			}
			return result
		}).Build()
	defer mockSelectSegments.UnPatch()

	mockCompactionTo := mockey.Mock((*meta.Meta).GetCompactionTo).To(func(m *meta.Meta, segmentID int64) ([]*meta.SegmentInfo, bool) {
		return nil, false
	}).Build()
	defer mockCompactionTo.UnPatch()

	mockSegmentIndexes := mockey.Mock((*index.IndexMeta).GetSegmentIndexes).To(
		func(im *index.IndexMeta, collectionID, segmentID int64) map[int64]*model.SegmentIndex {
			return map[int64]*model.SegmentIndex{}
		}).Build()
	defer mockSegmentIndexes.UnPatch()

	snapshotData, err := handler.GenSnapshot(context.Background(), 200)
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
			actual, err := hasCommittedManifest(test.segment)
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
	})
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
	candidates := []*meta.SegmentInfo{manifestSeg, growingSeg, emptySeg}

	mockMeta := &meta.Meta{}
	handler := &ServerHandler{
		s: &Server{
			broker:      broker.NewCoordinatorBroker(meta.NewMockMixCoord()),
			meta:        mockMeta,
			domainMetas: domainMetas{indexMeta: &index.IndexMeta{}},
		},
	}

	mockDescribe := mockey.Mock((*meta.MockMixCoord).DescribeCollectionInternal).To(
		func(m *meta.MockMixCoord, ctx context.Context, req *milvuspb.DescribeCollectionRequest) (*milvuspb.DescribeCollectionResponse, error) {
			return &milvuspb.DescribeCollectionResponse{
				Status:              merr.Success(),
				Schema:              schema,
				ShardsNum:           1,
				NumPartitions:       1,
				ConsistencyLevel:    commonpb.ConsistencyLevel_Strong,
				CollectionID:        200,
				VirtualChannelNames: []string{"ch-1"},
			}, nil
		}).Build()
	defer mockDescribe.UnPatch()

	mockShowPartitions := mockey.Mock((*meta.MockMixCoord).ShowPartitionsInternal).To(
		func(m *meta.MockMixCoord, ctx context.Context, req *milvuspb.ShowPartitionsRequest) (*milvuspb.ShowPartitionsResponse, error) {
			return &milvuspb.ShowPartitionsResponse{
				Status:         merr.Success(),
				PartitionIDs:   []int64{0},
				PartitionNames: []string{"_default"},
			}, nil
		}).Build()
	defer mockShowPartitions.UnPatch()

	mockSeekPositions := mockey.Mock((*ServerHandler).GetSnapshotSeekPositions).To(
		func(h *ServerHandler, ctx context.Context, collectionID UniqueID, partitionIDs ...UniqueID) ([]*msgpb.MsgPosition, uint64, error) {
			return []*msgpb.MsgPosition{
				{ChannelName: "ch-1", Timestamp: 1000, MsgID: []byte{1}},
			}, uint64(1000), nil
		}).Build()
	defer mockSeekPositions.UnPatch()

	mockIndexes := mockey.Mock((*index.IndexMeta).GetIndexesForCollection).To(
		func(im *index.IndexMeta, collectionID UniqueID, fieldName string) []*model.Index {
			return []*model.Index{}
		}).Build()
	defer mockIndexes.UnPatch()

	mockSelectSegments := mockey.Mock((*meta.Meta).SelectSegments).To(
		func(m *meta.Meta, ctx context.Context, filters ...meta.SegmentFilter) []*meta.SegmentInfo {
			var result []*meta.SegmentInfo
			for _, seg := range candidates {
				pass := true
				for _, filter := range filters {
					if !filter.Match(seg) {
						pass = false
						break
					}
				}
				if pass {
					result = append(result, seg)
				}
			}
			return result
		}).Build()
	defer mockSelectSegments.UnPatch()

	mockCompactionTo := mockey.Mock((*meta.Meta).GetCompactionTo).To(func(m *meta.Meta, segmentID int64) ([]*meta.SegmentInfo, bool) {
		return nil, false
	}).Build()
	defer mockCompactionTo.UnPatch()

	mockSegmentIndexes := mockey.Mock((*index.IndexMeta).GetSegmentIndexes).To(
		func(im *index.IndexMeta, collectionID, segmentID int64) map[int64]*model.SegmentIndex {
			return map[int64]*model.SegmentIndex{}
		}).Build()
	defer mockSegmentIndexes.UnPatch()

	snapshotData, err := handler.GenSnapshot(context.Background(), 200)
	require.NoError(t, err)
	require.NotNil(t, snapshotData)
	require.Len(t, snapshotData.Segments, 1)
	assert.Equal(t, int64(2001), snapshotData.Segments[0].GetSegmentId())
	assert.NotEmpty(t, snapshotData.Segments[0].GetManifestPath())
	assert.EqualValues(t, 700, snapshotData.Segments[0].GetCommitTimestamp())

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
	snapshotData, err = handler.GenSnapshot(context.Background(), 200)
	assert.Nil(t, snapshotData)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	assert.Contains(t, err.Error(), "invalid manifest path for segment 2004")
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

	mockDescribe := mockey.Mock((*meta.MockMixCoord).DescribeCollectionInternal).To(
		func(m *meta.MockMixCoord, ctx context.Context, req *milvuspb.DescribeCollectionRequest) (*milvuspb.DescribeCollectionResponse, error) {
			return &milvuspb.DescribeCollectionResponse{
				Status:              merr.Success(),
				Schema:              schema,
				ShardsNum:           1,
				NumPartitions:       1,
				ConsistencyLevel:    commonpb.ConsistencyLevel_Strong,
				CollectionID:        200,
				VirtualChannelNames: []string{"ch-1"},
			}, nil
		}).Build()
	defer mockDescribe.UnPatch()

	mockShowPartitions := mockey.Mock((*meta.MockMixCoord).ShowPartitionsInternal).To(
		func(m *meta.MockMixCoord, ctx context.Context, req *milvuspb.ShowPartitionsRequest) (*milvuspb.ShowPartitionsResponse, error) {
			return &milvuspb.ShowPartitionsResponse{
				Status:         merr.Success(),
				PartitionIDs:   []int64{0},
				PartitionNames: []string{"_default"},
			}, nil
		}).Build()
	defer mockShowPartitions.UnPatch()

	mockSeekPositions := mockey.Mock((*ServerHandler).GetSnapshotSeekPositions).To(
		func(h *ServerHandler, ctx context.Context, collectionID UniqueID, partitionIDs ...UniqueID) ([]*msgpb.MsgPosition, uint64, error) {
			return []*msgpb.MsgPosition{
				{ChannelName: "ch-1", Timestamp: 1000, MsgID: []byte{1}},
			}, uint64(1000), nil
		}).Build()
	defer mockSeekPositions.UnPatch()

	mockIndexes := mockey.Mock((*index.IndexMeta).GetIndexesForCollection).To(
		func(im *index.IndexMeta, collectionID UniqueID, fieldName string) []*model.Index {
			return []*model.Index{}
		}).Build()
	defer mockIndexes.UnPatch()

	mockSelectSegments := mockey.Mock((*meta.Meta).SelectSegments).To(
		func(m *meta.Meta, ctx context.Context, filters ...meta.SegmentFilter) []*meta.SegmentInfo {
			for _, filter := range filters {
				if !filter.Match(seg) {
					return nil
				}
			}
			return []*meta.SegmentInfo{seg}
		}).Build()
	defer mockSelectSegments.UnPatch()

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

			snapshotData, err := handler.GenSnapshot(context.Background(), 200)
			require.Error(t, err)
			assert.Nil(t, snapshotData)
			assert.Contains(t, err.Error(), "missing snapshot channel seek position")
		})
	}
}

func TestUncompressIndexFilesPreservesIndexStorePathVersion(t *testing.T) {
	indexType := "HNSW_SQ"
	handler := &ServerHandler{
		s: &Server{
			meta: &meta.Meta{
				ChunkManager: storage.NewLocalChunkManager(objectstorage.RootPath("files")),
			},
			domainMetas: domainMetas{indexMeta: &index.IndexMeta{}},
		},
	}

	mockGetSegmentIndexes := mockey.Mock((*index.IndexMeta).GetSegmentIndexes).To(func(im *index.IndexMeta, collectionID, segmentID int64) map[int64]*model.SegmentIndex {
		return map[int64]*model.SegmentIndex{
			10: {
				CollectionID:          collectionID,
				PartitionID:           20,
				SegmentID:             segmentID,
				IndexID:               10,
				IndexType:             indexType,
				BuildID:               30,
				IndexVersion:          40,
				IndexState:            commonpb.IndexState_Finished,
				IndexFileKeys:         []string{"index_data"},
				IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_COLLECTION_ROOTED,
			},
		}
	}).Build()
	defer mockGetSegmentIndexes.UnPatch()

	mockFieldID := mockey.Mock((*index.IndexMeta).GetFieldIDByIndexID).Return(int64(100)).Build()
	defer mockFieldID.UnPatch()

	mockIndexName := mockey.Mock((*index.IndexMeta).GetIndexNameByID).Return("vec_idx").Build()
	defer mockIndexName.UnPatch()

	mockIndexParams := mockey.Mock((*index.IndexMeta).GetIndexParams).To(func(*index.IndexMeta, UniqueID, UniqueID) []*commonpb.KeyValuePair {
		return []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "HNSW"}}
	}).Build()
	defer mockIndexParams.UnPatch()

	mockTypeParams := mockey.Mock((*index.IndexMeta).GetTypeParams).Return(nil).Build()
	defer mockTypeParams.UnPatch()

	indexFiles := uncompressIndexFiles(handler, 1, 2)

	require.Len(t, indexFiles, 1)
	assert.Equal(t, indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_COLLECTION_ROOTED, indexFiles[0].GetIndexStorePathVersion())
	assert.Equal(t, []string{"files/index_v1/1/20/2/30/40/index_data"}, indexFiles[0].GetIndexFilePaths())
	assert.Equal(t, "HNSW_SQ", indexFiles[0].GetIndexType())
	assert.Equal(t, "vec_idx", indexFiles[0].GetIndexName())
	assert.Equal(t, "HNSW_SQ", meta.GetIndexType(indexFiles[0].GetIndexParams()))

	indexType = ""
	indexFiles = uncompressIndexFiles(handler, 1, 2)
	require.Len(t, indexFiles, 1)
	assert.Empty(t, indexFiles[0].GetIndexType())
	assert.Equal(t, "HNSW", meta.GetIndexType(indexFiles[0].GetIndexParams()))
}

func TestUncompressIndexFilesLegacyRowDomain(t *testing.T) {
	handler := &ServerHandler{
		s: &Server{
			meta: &meta.Meta{
				ChunkManager: storage.NewLocalChunkManager(objectstorage.RootPath("files")),
			},
			domainMetas: domainMetas{indexMeta: &index.IndexMeta{}},
		},
	}

	mockGetSegmentIndexes := mockey.Mock((*index.IndexMeta).GetSegmentIndexes).To(func(im *index.IndexMeta, collectionID, segmentID int64) map[int64]*model.SegmentIndex {
		return map[int64]*model.SegmentIndex{
			10: {
				CollectionID:          collectionID,
				PartitionID:           20,
				SegmentID:             segmentID,
				IndexID:               10,
				IndexType:             "BITMAP",
				BuildID:               30,
				IndexVersion:          40,
				IndexState:            commonpb.IndexState_Finished,
				IndexFileKeys:         []string{"index_data"},
				IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_BUILD_ROOTED,
				LegacyRowDomain:       true,
			},
		}
	}).Build()
	defer mockGetSegmentIndexes.UnPatch()

	mockFieldID := mockey.Mock((*index.IndexMeta).GetFieldIDByIndexID).Return(int64(100)).Build()
	defer mockFieldID.UnPatch()

	mockIndexName := mockey.Mock((*index.IndexMeta).GetIndexNameByID).Return("sub_idx").Build()
	defer mockIndexName.UnPatch()

	mockIndexParams := mockey.Mock((*index.IndexMeta).GetIndexParams).To(func(*index.IndexMeta, UniqueID, UniqueID) []*commonpb.KeyValuePair {
		return []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "BITMAP"}}
	}).Build()
	defer mockIndexParams.UnPatch()

	mockTypeParams := mockey.Mock((*index.IndexMeta).GetTypeParams).Return(nil).Build()
	defer mockTypeParams.UnPatch()

	indexFiles := uncompressIndexFiles(handler, 1, 2)
	require.Len(t, indexFiles, 1)
	assert.Contains(t, indexFiles[0].GetIndexParams(), &commonpb.KeyValuePair{Key: common.LegacyRowDomainKey, Value: "true"})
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

	setupHandlerMocks := func(t *testing.T, snapshotTs uint64) (*ServerHandler, []*mockey.Mocker) {
		mockIndexMeta := &index.IndexMeta{}
		mockMeta := &meta.Meta{IndexCatalog: mockIndexMeta}

		mockMixCoord := mocks2.NewMixCoord(t)
		mockMixCoord.EXPECT().DescribeCollectionInternal(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
			Status:              merr.Success(),
			Schema:              schema,
			ShardsNum:           2,
			NumPartitions:       1,
			ConsistencyLevel:    commonpb.ConsistencyLevel_Strong,
			Properties:          []*commonpb.KeyValuePair{},
			CollectionID:        200,
			VirtualChannelNames: []string{"dml_0_200v0"},
		}, nil).Maybe()
		mockMixCoord.EXPECT().ShowPartitionsInternal(mock.Anything, mock.Anything).Return(&milvuspb.ShowPartitionsResponse{
			Status:         merr.Success(),
			PartitionIDs:   []int64{0},
			PartitionNames: []string{"_default"},
		}, nil).Maybe()

		mockBroker := broker.NewCoordinatorBroker(mockMixCoord)
		handler := &ServerHandler{
			s: &Server{broker: mockBroker, meta: mockMeta, domainMetas: domainMetas{indexMeta: mockIndexMeta}},
		}

		var mockers []*mockey.Mocker

		m1 := mockey.Mock((*ServerHandler).GetSnapshotSeekPositions).To(func(h *ServerHandler, ctx context.Context, collectionID UniqueID, partitionIDs ...UniqueID) ([]*msgpb.MsgPosition, uint64, error) {
			return []*msgpb.MsgPosition{
				{ChannelName: "dml_0_200v0", Timestamp: snapshotTs, MsgID: []byte{1}},
			}, snapshotTs, nil
		}).Build()
		mockers = append(mockers, m1)

		m2 := mockey.Mock((*index.IndexMeta).GetIndexesForCollection).To(func(im *index.IndexMeta, collectionID UniqueID, fieldName string) []*model.Index {
			return []*model.Index{}
		}).Build()
		mockers = append(mockers, m2)

		m3 := mockey.Mock((*meta.Meta).SelectSegments).To(func(m *meta.Meta, ctx context.Context, filters ...meta.SegmentFilter) []*meta.SegmentInfo {
			// Apply each filter to the candidate segment list.
			candidates := []*meta.SegmentInfo{importSeg}
			var result []*meta.SegmentInfo
			for _, seg := range candidates {
				pass := true
				for _, f := range filters {
					if !f.Match(seg) {
						pass = false
						break
					}
				}
				if pass {
					result = append(result, seg)
				}
			}
			return result
		}).Build()
		mockers = append(mockers, m3)

		m4 := mockey.Mock((*meta.Meta).GetCompactionTo).To(func(m *meta.Meta, segmentID int64) ([]*meta.SegmentInfo, bool) {
			return nil, false
		}).Build()
		mockers = append(mockers, m4)

		m5 := mockey.Mock((*index.IndexMeta).GetSegmentIndexes).To(func(im *index.IndexMeta, collectionID, segmentID int64) map[int64]*model.SegmentIndex {
			return map[int64]*model.SegmentIndex{}
		}).Build()
		mockers = append(mockers, m5)

		m6 := mockey.Mock((*meta.Meta).GetSegment).To(func(m *meta.Meta, ctx context.Context, segmentID int64) *meta.SegmentInfo {
			return nil
		}).Build()
		mockers = append(mockers, m6)

		return handler, mockers
	}

	t.Run("import segment excluded when snapshotTs < commit_timestamp", func(t *testing.T) {
		// snapshotTs=3000 < commit_ts=5000 → segment must NOT appear
		handler, mockers := setupHandlerMocks(t, 3000)
		for _, m := range mockers {
			defer m.UnPatch()
		}

		snapshotData, err := handler.GenSnapshot(context.Background(), 200)
		assert.NoError(t, err)
		assert.NotNil(t, snapshotData)
		assert.Equal(t, 0, len(snapshotData.Segments), "segment with commit_ts=5000 must not appear at snapshotTs=3000")
	})

	t.Run("import segment included when snapshotTs >= commit_timestamp", func(t *testing.T) {
		// snapshotTs=6000 >= commit_ts=5000 → segment must appear
		handler, mockers := setupHandlerMocks(t, 6000)
		for _, m := range mockers {
			defer m.UnPatch()
		}

		snapshotData, err := handler.GenSnapshot(context.Background(), 200)
		assert.NoError(t, err)
		assert.NotNil(t, snapshotData)
		assert.Equal(t, 1, len(snapshotData.Segments), "segment with commit_ts=5000 must appear at snapshotTs=6000")
		assert.Equal(t, int64(999), snapshotData.Segments[0].SegmentId)
	})
}

func TestServerHandler_GetCollectionRetry(t *testing.T) {
	newHandler := func(b broker.Broker) *ServerHandler {
		s := &Server{
			broker: b,
			meta:   &meta.Meta{Collections: typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo]()},
		}
		return newServerHandler(s)
	}

	t.Run("dropped collection is not retried", func(t *testing.T) {
		b := broker.NewMockBroker(t)
		b.EXPECT().HasCollection(mock.Anything, int64(1)).Return(false, nil).Once()

		coll, err := newHandler(b).GetCollection(context.TODO(), 1)
		assert.ErrorIs(t, err, merr.ErrCollectionNotFound)
		assert.Nil(t, coll)
	})

	t.Run("transient error is retried", func(t *testing.T) {
		b := broker.NewMockBroker(t)
		b.EXPECT().HasCollection(mock.Anything, int64(1)).Return(false, merr.ErrServiceUnavailable).Once()
		b.EXPECT().HasCollection(mock.Anything, int64(1)).Return(true, nil).Once()
		b.EXPECT().DescribeCollectionInternal(mock.Anything, int64(1)).Return(&milvuspb.DescribeCollectionResponse{
			Status:       merr.Success(),
			CollectionID: 1,
		}, nil).Once()
		b.EXPECT().ShowPartitionsInternal(mock.Anything, int64(1)).Return([]int64{10}, nil).Once()

		coll, err := newHandler(b).GetCollection(context.TODO(), 1)
		assert.NoError(t, err)
		assert.Equal(t, int64(1), coll.ID)
	})

	t.Run("collection gone from the cache after load", func(t *testing.T) {
		b := broker.NewMockBroker(t)
		b.EXPECT().HasCollection(mock.Anything, int64(1)).Return(true, nil).Once()
		b.EXPECT().DescribeCollectionInternal(mock.Anything, int64(1)).Return(&milvuspb.DescribeCollectionResponse{
			Status:       merr.Success(),
			CollectionID: 1,
		}, nil).Once()
		b.EXPECT().ShowPartitionsInternal(mock.Anything, int64(1)).Return([]int64{10}, nil).Once()
		// GC drops the collection between the load and the read.
		dropAfterAdd := mockey.Mock((*meta.Meta).AddCollection).Return().Build()
		defer dropAfterAdd.UnPatch()

		coll, err := newHandler(b).GetCollection(context.TODO(), 1)
		assert.ErrorIs(t, err, merr.ErrCollectionNotFound)
		assert.Nil(t, coll)
	})
}

func TestGenSnapshotDuringActiveRestore(t *testing.T) {
	h := newServerHandler(&Server{meta: &meta.Meta{HasActiveCopySegmentJob: func(id int64) bool { return id == 100 }}})
	data, err := h.GenSnapshot(t.Context(), 100)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	require.Nil(t, data)
}

func TestGenSnapshot_CapturesV3StatsAndMergesCompactToDeltalogs(t *testing.T) {
	ctx := context.Background()
	schema := &schemapb.CollectionSchema{
		Name: "v3_snap",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector},
		},
	}
	handler := &ServerHandler{
		s: &Server{
			broker:      broker.NewCoordinatorBroker(meta.NewMockMixCoord()),
			meta:        &meta.Meta{},
			domainMetas: domainMetas{indexMeta: &index.IndexMeta{}},
		},
	}

	mockDescribe := mockey.Mock((*meta.MockMixCoord).DescribeCollectionInternal).To(
		func(_ *meta.MockMixCoord, _ context.Context, _ *milvuspb.DescribeCollectionRequest) (*milvuspb.DescribeCollectionResponse, error) {
			return &milvuspb.DescribeCollectionResponse{
				Status:              merr.Success(),
				Schema:              schema,
				ShardsNum:           1,
				NumPartitions:       1,
				ConsistencyLevel:    commonpb.ConsistencyLevel_Strong,
				CollectionID:        200,
				VirtualChannelNames: []string{"ch-1"},
			}, nil
		}).Build()
	defer mockDescribe.UnPatch()

	mockShowPartitions := mockey.Mock((*meta.MockMixCoord).ShowPartitionsInternal).To(
		func(_ *meta.MockMixCoord, _ context.Context, _ *milvuspb.ShowPartitionsRequest) (*milvuspb.ShowPartitionsResponse, error) {
			return &milvuspb.ShowPartitionsResponse{
				Status:         merr.Success(),
				PartitionIDs:   []int64{10},
				PartitionNames: []string{"_default"},
			}, nil
		}).Build()
	defer mockShowPartitions.UnPatch()

	mockSeekPositions := mockey.Mock((*ServerHandler).GetSnapshotSeekPositions).To(
		func(_ *ServerHandler, _ context.Context, _ UniqueID, _ ...UniqueID) ([]*msgpb.MsgPosition, uint64, error) {
			return []*msgpb.MsgPosition{
				{ChannelName: "ch-1", Timestamp: 1000, MsgID: []byte{1}},
			}, uint64(1000), nil
		}).Build()
	defer mockSeekPositions.UnPatch()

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
	}

	v3WithStats := meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:             3001,
		CollectionID:   200,
		PartitionID:    10,
		InsertChannel:  "ch-1",
		NumOfRows:      10000,
		Level:          datapb.SegmentLevel_L1,
		State:          commonpb.SegmentState_Flushed,
		StartPosition:  &msgpb.MsgPosition{ChannelName: "ch-1", Timestamp: 100},
		DmlPosition:    &msgpb.MsgPosition{ChannelName: "ch-1", Timestamp: 200},
		StorageVersion: storage.StorageV3,
		ManifestPath:   manifestPath,
		Stats:          proto.Clone(srcStats).(*datapb.Statistics),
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
	mockSelect := mockey.Mock((*meta.Meta).SelectSegments).To(func(_ *meta.Meta, _ context.Context, _ ...meta.SegmentFilter) []*meta.SegmentInfo {
		return candidates
	}).Build()
	defer mockSelect.UnPatch()

	mockIndexFiles := mockey.Mock(uncompressIndexFiles).Return(nil).Build()
	defer mockIndexFiles.UnPatch()

	mockCompactDelta := mockey.Mock((*ServerHandler).GetDeltaLogFromCompactTo).To(func(_ *ServerHandler, _ context.Context, segID UniqueID) ([]*datapb.FieldBinlog, error) {
		if segID == 3001 {
			return []*datapb.FieldBinlog{{
				Binlogs: []*datapb.Binlog{{
					LogPath:       "files/delta_log/200/10/3000/99",
					EntriesNum:    5,
					MemorySize:    512,
					TimestampFrom: 55,
					TimestampTo:   95,
				}},
			}}, nil
		}
		return nil, nil
	}).Build()
	defer mockCompactDelta.UnPatch()

	snap, err := handler.GenSnapshot(ctx, 200)
	require.NoError(t, err)
	require.Len(t, snap.Segments, 7)

	// Live metadata must remain unmodified by GenSnapshot.
	assert.Nil(t, v3BinlogDerived.Stats)
	assert.Nil(t, v3NilStatsPartialBinlogs.Stats)

	// 3001: full insert/resource stats preserved + compactTo delta incrementally merged.
	got3001 := snap.Segments[0].GetStats()
	require.NotNil(t, got3001)
	assert.Equal(t, int64(256*1024*1024), got3001.GetInsertBinlogSize())
	assert.Equal(t, int64(8192), got3001.GetStatsBinlogSize())
	assert.Equal(t, int64(1024+512), got3001.GetDeltaBinlogSize())
	assert.Equal(t, int64(10+5), got3001.GetDeleteNumRows())
	assert.Equal(t, int64(2), got3001.GetDeltaBinlogCount())
	assert.Equal(t, uint64(55), got3001.GetDeltaTimestampFrom())
	assert.Equal(t, uint64(95), got3001.GetDeltaTimestampTo())
	assert.Equal(t, []string{"parquet"}, got3001.GetFormats())
	assert.Len(t, got3001.GetLoadResource().GetColumnGroups(), 1)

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
