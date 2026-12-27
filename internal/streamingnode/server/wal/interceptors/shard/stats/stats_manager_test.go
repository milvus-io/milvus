package stats

import (
	"fmt"
	"math"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"

	"github.com/milvus-io/milvus/internal/mocks/streamingnode/server/wal/interceptors/shard/mock_utils"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard/policy"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestStatsManager(t *testing.T) {
	paramtable.Init()
	m := NewStatsManager()

	sealOperator1 := mock_utils.NewMockSealOperator(t)
	sealOperator1.EXPECT().Channel().Return(types.PChannelInfo{Name: "pchannel"})
	sealOperator1.EXPECT().AsyncFlushSegment(mock.Anything).Return().Maybe()
	m.RegisterSealOperator(sealOperator1, nil, nil)
	assert.NotEmpty(t, m.sealOperators)

	m.RegisterNewGrowingSegment(SegmentBelongs{PChannel: "pchannel", VChannel: "vchannel", CollectionID: 1, PartitionID: 2, SegmentID: 3}, createSegmentStats(100, 100, 300))
	assert.Len(t, m.segmentStats, 1)
	assert.Len(t, m.vchannelStats, 1)
	assert.Len(t, m.pchannelStats, 1)
	assert.Len(t, m.segmentIndex, 1)
	assert.NotEmpty(t, m.sealOperators)

	m.RegisterNewGrowingSegment(SegmentBelongs{PChannel: "pchannel", VChannel: "vchannel", CollectionID: 1, PartitionID: 3, SegmentID: 4}, createSegmentStats(100, 100, 300))
	assert.Len(t, m.segmentStats, 2)
	assert.Len(t, m.segmentIndex, 2)
	assert.Len(t, m.vchannelStats, 1)
	assert.Len(t, m.pchannelStats, 1)
	assert.NotEmpty(t, m.sealOperators)

	m.RegisterNewGrowingSegment(SegmentBelongs{PChannel: "pchannel", VChannel: "vchannel2", CollectionID: 2, PartitionID: 4, SegmentID: 5}, createSegmentStats(100, 100, 300))
	assert.Len(t, m.segmentStats, 3)
	assert.Len(t, m.segmentIndex, 3)
	assert.Len(t, m.vchannelStats, 2)
	assert.Len(t, m.pchannelStats, 1)
	assert.NotEmpty(t, m.sealOperators)

	assert.Panics(t, func() {
		// register a growing segment that sealOperator is not registered should panic
		m.RegisterNewGrowingSegment(SegmentBelongs{PChannel: "pchannel2", VChannel: "vchannel3", CollectionID: 2, PartitionID: 5, SegmentID: 6}, createSegmentStats(100, 100, 300))
	})

	sealOperator2 := mock_utils.NewMockSealOperator(t)
	sealOperator2.EXPECT().Channel().Return(types.PChannelInfo{Name: "pchannel2"})
	sealOperator2.EXPECT().AsyncFlushSegment(mock.Anything).Return().Maybe()
	m.RegisterSealOperator(
		sealOperator2,
		[]SegmentBelongs{{PChannel: "pchannel2", VChannel: "vchannel3", CollectionID: 2, PartitionID: 5, SegmentID: 6}},
		[]*SegmentStats{createSegmentStats(100, 100, 300)},
	)
	assert.Len(t, m.segmentStats, 4)
	assert.Len(t, m.segmentIndex, 4)
	assert.Len(t, m.vchannelStats, 3)
	assert.Len(t, m.pchannelStats, 2)
	assert.NotEmpty(t, m.sealOperators)

	m.RegisterNewGrowingSegment(SegmentBelongs{PChannel: "pchannel2", VChannel: "vchannel3", CollectionID: 2, PartitionID: 5, SegmentID: 7}, createSegmentStats(0, 0, 300))
	assert.Len(t, m.segmentStats, 5)
	assert.Len(t, m.segmentIndex, 5)
	assert.Len(t, m.vchannelStats, 3)
	assert.Len(t, m.pchannelStats, 2)
	assert.NotEmpty(t, m.sealOperators)

	assert.Panics(t, func() {
		// register a growing segment that that already exists should panic.
		m.RegisterNewGrowingSegment(SegmentBelongs{PChannel: "pchannel", VChannel: "vchannel", CollectionID: 1, PartitionID: 2, SegmentID: 3}, createSegmentStats(100, 100, 300))
	})

	err := m.AllocRows(3, ModifiedMetrics{Rows: 50, BinarySize: 50})
	assert.NoError(t, err)
	stat := m.GetStatsOfSegment(3)
	assert.Equal(t, uint64(150), stat.Modified.BinarySize)

	err = m.AllocRows(5, ModifiedMetrics{Rows: 250, BinarySize: 250})
	assert.NoError(t, err)

	err = m.AllocRows(6, ModifiedMetrics{Rows: 150, BinarySize: 150})
	assert.NoError(t, err)

	assert.Equal(t, uint64(250), m.vchannelStats["vchannel3"].Insert.BinarySize)
	assert.Equal(t, uint64(350), m.vchannelStats["vchannel2"].Insert.BinarySize)
	assert.Equal(t, uint64(250), m.vchannelStats["vchannel"].Insert.BinarySize)

	assert.Equal(t, uint64(600), m.pchannelStats["pchannel"].Insert.BinarySize)
	assert.Equal(t, uint64(250), m.pchannelStats["pchannel2"].Insert.BinarySize)

	err = m.AllocRows(3, ModifiedMetrics{Rows: 400, BinarySize: 400})
	assert.NoError(t, err)
	stat = m.GetStatsOfSegment(3)
	assert.Equal(t, ModifiedMetrics{Rows: 550, BinarySize: 550}, stat.Modified)
	assert.True(t, stat.ShouldBeSealed())
	err = m.AllocRows(3, ModifiedMetrics{Rows: 1, BinarySize: 1})
	assert.ErrorIs(t, err, ErrNotEnoughSpace)
	err = m.AllocRows(5, ModifiedMetrics{Rows: 250, BinarySize: 250})
	assert.ErrorIs(t, err, ErrNotEnoughSpace)
	err = m.AllocRows(6, ModifiedMetrics{Rows: 400, BinarySize: 400})
	assert.NoError(t, err)
	stat = m.GetStatsOfSegment(6)
	assert.Equal(t, ModifiedMetrics{Rows: 650, BinarySize: 650}, stat.Modified)
	assert.True(t, stat.ShouldBeSealed())

	err = m.AllocRows(7, ModifiedMetrics{Rows: 400, BinarySize: 400})
	assert.NoError(t, err)
	stat = m.GetStatsOfSegment(7)
	assert.Equal(t, ModifiedMetrics{Rows: 400, BinarySize: 400}, stat.Modified)
	assert.True(t, stat.ShouldBeSealed())

	assert.Panics(t, func() {
		// alloc rows on a sealed segment should panic
		m.AllocRows(1000, ModifiedMetrics{Rows: 0, BinarySize: 0})
	})

	m.UnregisterSealedSegment(3)
	m.UnregisterSealedSegment(4)
	m.UnregisterSealedSegment(5)
	m.UnregisterSealedSegment(6)
	m.UnregisterSealedSegment(7)
	assert.Empty(t, m.segmentStats)
	assert.Empty(t, m.vchannelStats)
	assert.Empty(t, m.pchannelStats)
	assert.Empty(t, m.segmentIndex)
	assert.NotEmpty(t, m.sealOperators)

	assert.Panics(t, func() {
		m.AllocRows(100, ModifiedMetrics{Rows: 100, BinarySize: 100})
	})

	assert.Panics(t, func() {
		m.UnregisterSealedSegment(1)
	})

	m.RegisterNewGrowingSegment(SegmentBelongs{PChannel: "pchannel", VChannel: "vchannel2", CollectionID: 2, PartitionID: 4, SegmentID: 5}, createSegmentStats(100, 100, 300))
	m.UnregisterSealOperator(sealOperator1)
	m.UnregisterSealOperator(sealOperator2)
	assert.Empty(t, m.segmentStats)
	assert.Empty(t, m.vchannelStats)
	assert.Empty(t, m.pchannelStats)
	assert.Empty(t, m.segmentIndex)
	assert.Empty(t, m.sealOperators)
}

func TestRegisterSealOperatorImmediatelySealsRecoveredOverTargetSegment(t *testing.T) {
	paramtable.Init()
	m := NewStatsManager()

	sealed := make(chan utils.SealSegmentSignal, 1)
	sealOperator := mock_utils.NewMockSealOperator(t)
	sealOperator.EXPECT().Channel().Return(types.PChannelInfo{Name: "pchannel"})
	sealOperator.EXPECT().AsyncFlushSegment(mock.MatchedBy(func(signal utils.SealSegmentSignal) bool {
		return signal.SegmentBelongs.SegmentID == 10 && signal.SealPolicy.Policy == policy.PolicyNameCapacity
	})).Run(func(signal utils.SealSegmentSignal) {
		select {
		case sealed <- signal:
		default:
		}
	}).Maybe()

	recovered := createSegmentStats(101, 401, 400)
	recovered.MaxRows = 100
	assert.False(t, recovered.ReachLimit)
	m.RegisterSealOperator(sealOperator, []SegmentBelongs{{
		PChannel:     "pchannel",
		VChannel:     "vchannel",
		CollectionID: 1,
		PartitionID:  2,
		SegmentID:    10,
	}}, []*SegmentStats{recovered})

	select {
	case signal := <-sealed:
		assert.Equal(t, int64(10), signal.SegmentBelongs.SegmentID)
	case <-time.After(time.Second):
		t.Fatal("recovered over-target segment was not sealed during registration")
	}
	m.UnregisterSealOperator(sealOperator)
}

func TestCapacityScanRecoversDroppedSealNotification(t *testing.T) {
	stat := createSegmentStats(110, 410, 400)
	belongs := SegmentBelongs{
		PChannel:     "pchannel",
		VChannel:     "vchannel",
		CollectionID: 1,
		PartitionID:  2,
		SegmentID:    11,
	}
	m := &StatsManager{
		segmentStats:  map[int64]*SegmentStats{11: stat},
		segmentIndex:  map[int64]SegmentBelongs{11: belongs},
		sealOperators: make(map[string]SealOperator),
	}
	worker := &sealWorker{
		statsManager: m,
		sealNotifier: make(chan sealSegmentIDWithPolicy, 1),
	}
	m.worker = worker

	sealed := make(chan utils.SealSegmentSignal, 1)
	sealOperator := mock_utils.NewMockSealOperator(t)
	sealOperator.EXPECT().AsyncFlushSegment(mock.MatchedBy(func(signal utils.SealSegmentSignal) bool {
		return signal.SegmentBelongs.SegmentID == 11 && signal.SealPolicy.Policy == policy.PolicyNameCapacity
	})).Run(func(signal utils.SealSegmentSignal) {
		sealed <- signal
	}).Once()
	m.sealOperators[belongs.PChannel] = sealOperator

	// Saturate the best-effort notifier so the capacity hint is dropped.
	worker.sealNotifier <- sealSegmentIDWithPolicy{segmentID: 999, sealPolicy: policy.PolicyCapacity()}
	worker.NotifySealSegment(11, policy.PolicyCapacity())
	select {
	case signal := <-sealed:
		t.Fatalf("capacity seal unexpectedly bypassed the saturated notifier for segment %d", signal.SegmentBelongs.SegmentID)
	default:
	}

	// This is the same scan invoked by the worker timer.
	worker.notifyToSealSegmentWithCapacityPolicy()
	select {
	case signal := <-sealed:
		assert.Equal(t, int64(11), signal.SegmentBelongs.SegmentID)
	case <-time.After(time.Second):
		t.Fatal("periodic capacity scan did not recover the dropped notification")
	}
}

func TestStatsManagerRuntimeFlushSizeForMemoryPressure(t *testing.T) {
	paramtable.Init()
	m := NewStatsManager()
	m.mu.Lock()
	m.cfg.growingBytesHWM = 10_000
	m.cfg.growingBytesLWM = 250
	m.mu.Unlock()

	sealOperator := mock_utils.NewMockSealOperator(t)
	sealOperator.EXPECT().Channel().Return(types.PChannelInfo{Name: "pchannel"})
	sealOperator.EXPECT().AsyncFlushSegment(mock.Anything).Return().Maybe()
	m.RegisterSealOperator(sealOperator, nil, nil)

	m.RegisterNewGrowingSegment(SegmentBelongs{PChannel: "pchannel", VChannel: "vchannel", CollectionID: 1, PartitionID: 1, SegmentID: 1}, createSegmentStats(10, 100, 1_000))
	m.RegisterNewGrowingSegment(SegmentBelongs{PChannel: "pchannel", VChannel: "vchannel", CollectionID: 1, PartitionID: 1, SegmentID: 2}, createSegmentStats(10, 100, 1_000))

	require.NoError(t, m.AllocRows(1, ModifiedMetrics{Rows: 5, BinarySize: 50}, 300))
	require.NoError(t, m.AllocRows(2, ModifiedMetrics{Rows: 5, BinarySize: 50}, 20))

	stat1 := m.GetStatsOfSegment(1)
	assert.Equal(t, uint64(150), stat1.Modified.BinarySize)
	assert.Equal(t, uint64(400), stat1.FlushSize())

	stat2 := m.GetStatsOfSegment(2)
	assert.Equal(t, uint64(150), stat2.Modified.BinarySize)
	assert.Equal(t, uint64(150), stat2.FlushSize())

	assert.Equal(t, uint64(300), m.totalStats.Total().BinarySize)
	assert.Equal(t, uint64(550), m.totalFlushSize)
	assert.Equal(t, []int64{1}, m.selectSegmentsUntilLessThanLWM())
}

func TestStatsManagerRuntimeFlushSizeUnregister(t *testing.T) {
	paramtable.Init()
	m := NewStatsManager()

	sealOperator := mock_utils.NewMockSealOperator(t)
	sealOperator.EXPECT().Channel().Return(types.PChannelInfo{Name: "pchannel"})
	sealOperator.EXPECT().AsyncFlushSegment(mock.Anything).Return().Maybe()
	m.RegisterSealOperator(sealOperator, nil, nil)

	stat := createSegmentStats(10, 100, 1_000)
	stat.RuntimeFlushSize = 500
	m.RegisterNewGrowingSegment(SegmentBelongs{
		PChannel:     "pchannel",
		VChannel:     "vchannel",
		CollectionID: 1,
		PartitionID:  1,
		SegmentID:    10,
	}, stat)
	assert.Equal(t, uint64(500), m.totalFlushSize)

	m.UnregisterSealedSegment(10)
	assert.Equal(t, uint64(0), m.totalFlushSize)
}

func TestConcurrentStasManager(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	params.Save(params.StreamingCfg.FlushMemoryThreshold.Key, "0.000003")
	params.Save(params.StreamingCfg.FlushGrowingSegmentBytesHwmThreshold.Key, "0.000002")
	params.Save(params.StreamingCfg.FlushGrowingSegmentBytesLwmThreshold.Key, "0.000001")
	params.Save(params.DataCoordCfg.SegmentMaxLifetime.Key, "0.3")
	params.Save(params.DataCoordCfg.SegmentMaxIdleTime.Key, "0.1")
	params.Save(params.DataCoordCfg.SegmentMinSizeFromIdleToSealed.Key, "1024")
	defaultSealWorkerTimerInterval = 10 * time.Millisecond

	m := NewStatsManager()

	pchannelCount := 100
	segments := typeutil.NewConcurrentSet[SegmentBelongs]()
	counter := atomic.NewInt64(0)
	for i := 0; i < pchannelCount; i++ {
		sealOperator := mock_utils.NewMockSealOperator(t)
		sealOperator.EXPECT().Channel().Return(types.PChannelInfo{Name: fmt.Sprintf("pchannel-%d", i)})
		sealOperator.EXPECT().AsyncFlushSegment(mock.Anything).Run(func(info utils.SealSegmentSignal) {
			segments.Remove(info.SegmentBelongs)
			m.UnregisterSealedSegment(info.SegmentBelongs.SegmentID)
			counter.Dec()
		})
		m.RegisterSealOperator(sealOperator, nil, nil)
	}

	allocRows := func(segment SegmentBelongs) bool {
		defer func() {
			// because the alloc rows may panic, so we need to recover it.
			// we don't handle it in the test case, because we don't want to ignore the panic.
			recover()
		}()
		rows := 100 + rand.Int63n(100)
		binarySize := 100 + rand.Int63n(100)
		_ = m.AllocRows(segment.SegmentID, ModifiedMetrics{Rows: uint64(rows), BinarySize: uint64(binarySize)})

		return true
	}

	wg := sync.WaitGroup{}
	wg.Add(4)
	go func() {
		defer wg.Done()
		segmentID := int64(0)
		for i := int64(0); i < int64(pchannelCount); i++ {
			for j := 0; j < 10; j++ {
				segmentID++
				segment := SegmentBelongs{
					PChannel:     fmt.Sprintf("pchannel-%d", i),
					VChannel:     fmt.Sprintf("vchannel-%d", i),
					CollectionID: i,
					PartitionID:  i + 1,
					SegmentID:    segmentID,
				}
				rows := 1000 + rand.Int63n(1000)
				binarySize := 1000 + rand.Int63n(1000)
				maxBinarySize := 4000 + rand.Int63n(10000)
				stats := createSegmentStats(uint64(rows), uint64(binarySize), uint64(maxBinarySize))
				m.RegisterNewGrowingSegment(segment, stats)
				counter.Inc()
				segments.Insert(segment)
			}
		}
	}()
	for i := 0; i < 3; i++ {
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				time.Sleep(5 * time.Millisecond)
				segments.Range(allocRows)
			}
		}()
	}
	wg.Wait()

	// execute until there's no segment left
	for {
		segments.Range(allocRows)
		if counter.Load() == 0 {
			break
		}
	}
	assert.Equal(t, m.totalStats.Insert.Rows, uint64(0))
	assert.Equal(t, m.totalStats.Insert.BinarySize, uint64(0))
	assert.Empty(t, m.segmentStats)
	assert.Empty(t, m.vchannelStats)
	assert.Empty(t, m.pchannelStats)
	assert.Empty(t, m.segmentIndex)
	assert.NotEmpty(t, m.sealOperators)
}

func TestStatsManagerSelectSegmentsWithBlockingL0PolicyRows(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	params.Save(params.DataCoordCfg.BlockingL0EntryNum.Key, "100")
	defer params.Reset(params.DataCoordCfg.BlockingL0EntryNum.Key)
	params.Save(params.DataCoordCfg.BlockingL0SizeInMB.Key, "-1")
	defer params.Reset(params.DataCoordCfg.BlockingL0SizeInMB.Key)

	m := NewStatsManager()

	sealOperator := mock_utils.NewMockSealOperator(t)
	sealOperator.EXPECT().Channel().Return(types.PChannelInfo{Name: "pchannel"}).Maybe()
	sealOperator.EXPECT().AsyncFlushSegment(mock.Anything).Return().Maybe()
	m.RegisterSealOperator(sealOperator, nil, nil)

	segment10 := createSegmentStats(100, 100, 300)
	segment10.CreateSegmentTimeTick = 100
	m.RegisterNewGrowingSegment(SegmentBelongs{PChannel: "pchannel", VChannel: "vchannel", CollectionID: 1, PartitionID: 2, SegmentID: 10}, segment10)

	segment11 := createSegmentStats(100, 100, 300)
	segment11.CreateSegmentTimeTick = 200
	m.RegisterNewGrowingSegment(SegmentBelongs{PChannel: "pchannel", VChannel: "vchannel", CollectionID: 1, PartitionID: 2, SegmentID: 11}, segment11)

	m.RecordDelete("pchannel", "vchannel", 50, 1000, 10)
	m.RecordDelete("pchannel", "vchannel", 120, 60, 10)
	m.RecordDelete("pchannel", "vchannel", 140, 30, 10)

	selected := m.selectSegmentsWithBlockingL0Policy()
	require.Empty(t, selected)

	m.RecordDelete("pchannel", "vchannel", 160, 10, 10)
	selected = m.selectSegmentsWithBlockingL0Policy()

	require.Len(t, selected, 1)
	assert.Contains(t, selected, int64(10))
	assert.Equal(t, policy.PolicyNameBlockingL0, selected[10].Policy)
}

func TestStatsManagerSelectSegmentsWithBlockingL0PolicySizeOnly(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	params.Save(params.DataCoordCfg.BlockingL0EntryNum.Key, "-1")
	defer params.Reset(params.DataCoordCfg.BlockingL0EntryNum.Key)
	params.Save(params.DataCoordCfg.BlockingL0SizeInMB.Key, "1")
	defer params.Reset(params.DataCoordCfg.BlockingL0SizeInMB.Key)

	m := NewStatsManager()

	sealOperator := mock_utils.NewMockSealOperator(t)
	sealOperator.EXPECT().Channel().Return(types.PChannelInfo{Name: "pchannel"}).Maybe()
	sealOperator.EXPECT().AsyncFlushSegment(mock.Anything).Return().Maybe()
	m.RegisterSealOperator(sealOperator, nil, nil)

	segment10 := createSegmentStats(100, 100, 300)
	segment10.CreateSegmentTimeTick = 100
	m.RegisterNewGrowingSegment(SegmentBelongs{PChannel: "pchannel", VChannel: "vchannel", CollectionID: 1, PartitionID: 2, SegmentID: 10}, segment10)

	m.RecordDelete("pchannel", "vchannel", 120, 0, 1024*1024)

	selected := m.selectSegmentsWithBlockingL0Policy()

	require.Len(t, selected, 1)
	assert.Contains(t, selected, int64(10))
	assert.Equal(t, policy.PolicyNameBlockingL0, selected[10].Policy)
}

func TestStatsManagerSelectSegmentsWithBlockingL0PolicyDisabled(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	params.Save(params.DataCoordCfg.BlockingL0EntryNum.Key, "-1")
	defer params.Reset(params.DataCoordCfg.BlockingL0EntryNum.Key)
	params.Save(params.DataCoordCfg.BlockingL0SizeInMB.Key, "-1")
	defer params.Reset(params.DataCoordCfg.BlockingL0SizeInMB.Key)

	m := NewStatsManager()

	sealOperator := mock_utils.NewMockSealOperator(t)
	sealOperator.EXPECT().Channel().Return(types.PChannelInfo{Name: "pchannel"}).Maybe()
	sealOperator.EXPECT().AsyncFlushSegment(mock.Anything).Return().Maybe()
	m.RegisterSealOperator(sealOperator, nil, nil)

	segment10 := createSegmentStats(100, 100, 300)
	segment10.CreateSegmentTimeTick = 100
	m.RegisterNewGrowingSegment(SegmentBelongs{PChannel: "pchannel", VChannel: "vchannel", CollectionID: 1, PartitionID: 2, SegmentID: 10}, segment10)

	m.RecordDelete("pchannel", "vchannel", 120, 1024*1024, 1024*1024*1024)

	selected := m.selectSegmentsWithBlockingL0Policy()

	require.Empty(t, selected)
}

func TestStatsManagerSelectSegmentsWithBlockingL0PolicySkipsUnknownCreateTimeTick(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	params.Save(params.DataCoordCfg.BlockingL0EntryNum.Key, "100")
	defer params.Reset(params.DataCoordCfg.BlockingL0EntryNum.Key)
	params.Save(params.DataCoordCfg.BlockingL0SizeInMB.Key, "-1")
	defer params.Reset(params.DataCoordCfg.BlockingL0SizeInMB.Key)

	m := NewStatsManager()

	sealOperator := mock_utils.NewMockSealOperator(t)
	sealOperator.EXPECT().Channel().Return(types.PChannelInfo{Name: "pchannel"}).Maybe()
	sealOperator.EXPECT().AsyncFlushSegment(mock.Anything).Return().Maybe()
	m.RegisterSealOperator(sealOperator, nil, nil)

	segment10 := createSegmentStats(100, 100, 300)
	segment10.CreateSegmentTimeTick = 0
	m.RegisterNewGrowingSegment(SegmentBelongs{PChannel: "pchannel", VChannel: "vchannel", CollectionID: 1, PartitionID: 2, SegmentID: 10}, segment10)

	segment11 := createSegmentStats(100, 100, 300)
	segment11.CreateSegmentTimeTick = 100
	m.RegisterNewGrowingSegment(SegmentBelongs{PChannel: "pchannel", VChannel: "vchannel", CollectionID: 1, PartitionID: 2, SegmentID: 11}, segment11)

	m.RecordDelete("pchannel", "vchannel", 50, 1000, 1)
	m.RecordDelete("pchannel", "vchannel", 120, 100, 1)

	selected := m.selectSegmentsWithBlockingL0Policy()

	require.Len(t, selected, 1)
	assert.NotContains(t, selected, int64(10))
	assert.Contains(t, selected, int64(11))
	assert.Equal(t, policy.PolicyNameBlockingL0, selected[11].Policy)
}

func TestStatsManagerAdvanceDeleteWindowOnUnregister(t *testing.T) {
	paramtable.Init()

	m := NewStatsManager()

	sealOperator := mock_utils.NewMockSealOperator(t)
	sealOperator.EXPECT().Channel().Return(types.PChannelInfo{Name: "pchannel"}).Maybe()
	sealOperator.EXPECT().AsyncFlushSegment(mock.Anything).Return().Maybe()
	m.RegisterSealOperator(sealOperator, nil, nil)

	segment10 := createSegmentStats(100, 100, 300)
	segment10.CreateSegmentTimeTick = 100
	m.RegisterNewGrowingSegment(SegmentBelongs{PChannel: "pchannel", VChannel: "vchannel", CollectionID: 1, PartitionID: 2, SegmentID: 10}, segment10)

	segment11 := createSegmentStats(100, 100, 300)
	segment11.CreateSegmentTimeTick = 200
	m.RegisterNewGrowingSegment(SegmentBelongs{PChannel: "pchannel", VChannel: "vchannel", CollectionID: 1, PartitionID: 2, SegmentID: 11}, segment11)

	m.RecordDelete("pchannel", "vchannel", 120, 1, 10)
	m.RecordDelete("pchannel", "vchannel", 220, 1, 10)

	m.UnregisterSealedSegment(10)

	assert.NotContains(t, m.segmentDeletePressures, int64(10))
	require.Contains(t, m.segmentDeletePressures, int64(11))
	assert.Equal(t, deletePressure{rows: 1, bytes: 10}, m.segmentDeletePressures[11])
}

func TestStatsManagerClearDeleteWindowWhenNoGrowingL1(t *testing.T) {
	paramtable.Init()

	m := NewStatsManager()

	sealOperator := mock_utils.NewMockSealOperator(t)
	sealOperator.EXPECT().Channel().Return(types.PChannelInfo{Name: "pchannel"}).Maybe()
	sealOperator.EXPECT().AsyncFlushSegment(mock.Anything).Return().Maybe()
	m.RegisterSealOperator(sealOperator, nil, nil)

	segment10 := createSegmentStats(100, 100, 300)
	segment10.CreateSegmentTimeTick = 100
	m.RegisterNewGrowingSegment(SegmentBelongs{PChannel: "pchannel", VChannel: "vchannel", CollectionID: 1, PartitionID: 2, SegmentID: 10}, segment10)

	m.RecordDelete("pchannel", "vchannel", 120, 1, 10)

	m.UnregisterSealedSegment(10)

	assert.Empty(t, m.segmentDeletePressures)
}

func TestStatsManagerClearDeleteWindowOnUnregisterSealOperatorWithoutL1(t *testing.T) {
	paramtable.Init()

	m := NewStatsManager()

	sealOperator := mock_utils.NewMockSealOperator(t)
	sealOperator.EXPECT().Channel().Return(types.PChannelInfo{Name: "pchannel"}).Maybe()
	sealOperator.EXPECT().AsyncFlushSegment(mock.Anything).Return().Maybe()
	m.RegisterSealOperator(sealOperator, nil, nil)

	segment10 := createSegmentStats(100, 100, 300)
	segment10.Level = datapb.SegmentLevel_L0
	m.RegisterNewGrowingSegment(SegmentBelongs{PChannel: "pchannel", VChannel: "vchannel", CollectionID: 1, PartitionID: 2, SegmentID: 10}, segment10)

	m.RecordDelete("pchannel", "vchannel", 120, 1, 10)

	m.UnregisterSealOperator(sealOperator)

	assert.Empty(t, m.segmentDeletePressures)
}

func TestStatsManagerBlockingL0PolicyScopesDeletePressureByPChannel(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	params.Save(params.DataCoordCfg.BlockingL0EntryNum.Key, "100")
	defer params.Reset(params.DataCoordCfg.BlockingL0EntryNum.Key)
	params.Save(params.DataCoordCfg.BlockingL0SizeInMB.Key, "-1")
	defer params.Reset(params.DataCoordCfg.BlockingL0SizeInMB.Key)

	m := NewStatsManager()

	sealOperator1 := mock_utils.NewMockSealOperator(t)
	sealOperator1.EXPECT().Channel().Return(types.PChannelInfo{Name: "pchannel1"}).Maybe()
	sealOperator1.EXPECT().AsyncFlushSegment(mock.Anything).Return().Maybe()
	m.RegisterSealOperator(sealOperator1, nil, nil)

	sealOperator2 := mock_utils.NewMockSealOperator(t)
	sealOperator2.EXPECT().Channel().Return(types.PChannelInfo{Name: "pchannel2"}).Maybe()
	sealOperator2.EXPECT().AsyncFlushSegment(mock.Anything).Return().Maybe()
	m.RegisterSealOperator(sealOperator2, nil, nil)

	segment10 := createSegmentStats(100, 100, 300)
	segment10.CreateSegmentTimeTick = 100
	m.RegisterNewGrowingSegment(SegmentBelongs{PChannel: "pchannel1", VChannel: "vchannel", CollectionID: 1, PartitionID: 2, SegmentID: 10}, segment10)

	segment20 := createSegmentStats(100, 100, 300)
	segment20.CreateSegmentTimeTick = 100
	m.RegisterNewGrowingSegment(SegmentBelongs{PChannel: "pchannel2", VChannel: "vchannel", CollectionID: 1, PartitionID: 2, SegmentID: 20}, segment20)

	m.RecordDelete("pchannel1", "vchannel", 120, 100, 1)
	selected := m.selectSegmentsWithBlockingL0Policy()

	require.Len(t, selected, 1)
	assert.Contains(t, selected, int64(10))
	assert.NotContains(t, selected, int64(20))
}

func TestStatsManagerRecordDeleteWithoutGrowingL1DoesNotCreateOrphanPressure(t *testing.T) {
	paramtable.Init()

	m := NewStatsManager()

	sealOperator := mock_utils.NewMockSealOperator(t)
	sealOperator.EXPECT().Channel().Return(types.PChannelInfo{Name: "pchannel"}).Maybe()
	sealOperator.EXPECT().AsyncFlushSegment(mock.Anything).Return().Maybe()
	m.RegisterSealOperator(sealOperator, nil, nil)

	m.RecordDelete("pchannel", "vchannel", 120, 1, 10)
	assert.Empty(t, m.segmentDeletePressures)

	m.UnregisterSealOperator(sealOperator)
	assert.Empty(t, m.segmentDeletePressures)
}

func TestStatsManagerIndexesGrowingL1SegmentsByChannel(t *testing.T) {
	paramtable.Init()

	m := NewStatsManager()

	sealOperator := mock_utils.NewMockSealOperator(t)
	sealOperator.EXPECT().Channel().Return(types.PChannelInfo{Name: "pchannel"}).Maybe()
	sealOperator.EXPECT().AsyncFlushSegment(mock.Anything).Return().Maybe()
	m.RegisterSealOperator(sealOperator, nil, nil)

	segment10 := createSegmentStats(100, 100, 300)
	segment10.CreateSegmentTimeTick = 100
	m.RegisterNewGrowingSegment(SegmentBelongs{PChannel: "pchannel", VChannel: "vchannel", CollectionID: 1, PartitionID: 2, SegmentID: 10}, segment10)

	segment11 := createSegmentStats(100, 100, 300)
	segment11.CreateSegmentTimeTick = 100
	m.RegisterNewGrowingSegment(SegmentBelongs{PChannel: "pchannel", VChannel: "vchannel2", CollectionID: 1, PartitionID: 2, SegmentID: 11}, segment11)

	segment12 := createSegmentStats(100, 100, 300)
	segment12.Level = datapb.SegmentLevel_L0
	m.RegisterNewGrowingSegment(SegmentBelongs{PChannel: "pchannel", VChannel: "vchannel", CollectionID: 1, PartitionID: 2, SegmentID: 12}, segment12)

	key := channelKey{pchannel: "pchannel", vchannel: "vchannel"}
	require.Contains(t, m.growingL1SegmentsByChannel, key)
	assert.Contains(t, m.growingL1SegmentsByChannel[key], int64(10))
	assert.NotContains(t, m.growingL1SegmentsByChannel[key], int64(12))

	m.RecordDelete("pchannel", "vchannel", 120, 1, 10)
	assert.Equal(t, deletePressure{rows: 1, bytes: 10}, m.segmentDeletePressures[10])
	assert.NotContains(t, m.segmentDeletePressures, int64(11))
	assert.NotContains(t, m.segmentDeletePressures, int64(12))

	m.UnregisterSealedSegment(10)
	assert.NotContains(t, m.growingL1SegmentsByChannel, key)
}

func createSegmentStats(row uint64, binarySize uint64, maxBinarSize uint64) *SegmentStats {
	return &SegmentStats{
		Modified: ModifiedMetrics{
			Rows:       row,
			BinarySize: binarySize,
		},
		MaxRows:          math.MaxUint64,
		MaxBinarySize:    maxBinarSize,
		CreateTime:       time.Now(),
		LastModifiedTime: time.Now(),
		BinLogCounter:    0,
		Level:            datapb.SegmentLevel_L1,
	}
}

func TestBatchAllocationDoesNotChargeSuccessfulPrefixOnRetry(t *testing.T) {
	paramtable.Init()
	manager := NewStatsManager()
	operator := mock_utils.NewMockSealOperator(t)
	operator.EXPECT().Channel().Return(types.PChannelInfo{Name: "batch"}).Maybe()
	operator.EXPECT().AsyncFlushSegment(mock.Anything).Return().Maybe()
	manager.RegisterSealOperator(operator, nil, nil)
	for _, id := range []int64{10, 20} {
		manager.RegisterNewGrowingSegment(SegmentBelongs{PChannel: "batch", VChannel: "v1", CollectionID: 1, PartitionID: id, SegmentID: id}, createSegmentStats(0, 0, 1000))
	}
	first := Allocation{SegmentID: 10, Modified: ModifiedMetrics{Rows: 2, BinarySize: 40}}
	require.ErrorIs(t, manager.AllocRowsBatch([]Allocation{first, {SegmentID: 30, Modified: ModifiedMetrics{Rows: 1, BinarySize: 20}}}), ErrNotEnoughSpace)
	require.Zero(t, manager.GetStatsOfSegment(10).Modified.Rows)
	require.Zero(t, manager.GetStatsOfSegment(10).Modified.BinarySize)
	require.NoError(t, manager.AllocRowsBatch([]Allocation{first, {SegmentID: 20, Modified: ModifiedMetrics{Rows: 1, BinarySize: 15}}}))
	require.Equal(t, ModifiedMetrics{Rows: 2, BinarySize: 40}, manager.GetStatsOfSegment(10).Modified)
	require.Equal(t, ModifiedMetrics{Rows: 1, BinarySize: 15}, manager.GetStatsOfSegment(20).Modified)
	require.Equal(t, uint64(55), manager.vchannelStats["v1"].Insert.BinarySize)
}

func TestAssignmentCapacityCheckDoesNotAccount(t *testing.T) {
	stat := createSegmentStats(1, 10, 100)
	manager := &StatsManager{segmentStats: map[int64]*SegmentStats{1: stat}}
	manager.worker = newSealWorker(manager)
	before := *stat
	require.True(t, manager.CanAllocRows(1))
	require.Equal(t, before, *stat)
	stat.ReachLimit = true
	before = *stat
	require.False(t, manager.CanAllocRows(1))
	require.Equal(t, before, *stat)
	select {
	case signal := <-manager.worker.sealNotifier:
		require.EqualValues(t, 1, signal.segmentID)
		require.Equal(t, policy.PolicyNameCapacity, signal.sealPolicy.Policy)
	default:
		t.Fatal("full segment lost its immediate capacity hint")
	}
	require.False(t, manager.CanAllocRows(999))
	select {
	case <-manager.worker.sealNotifier:
		t.Fatal("missing segment generated a capacity hint")
	default:
	}
}

func TestAllocRowsBatchDeferredCommitAndRollback(t *testing.T) {
	paramtable.Init()

	newIsolatedStatsManager := func(t *testing.T, hwm int64) *StatsManager {
		t.Helper()
		m := &StatsManager{
			cfg:                        statsConfig{growingBytesHWM: hwm, growingBytesLWM: hwm / 2},
			totalStats:                 newAggregatedMetrics(),
			pchannelStats:              make(map[string]*aggregatedMetrics),
			vchannelStats:              make(map[string]*aggregatedMetrics),
			segmentStats:               make(map[int64]*SegmentStats),
			segmentIndex:               make(map[int64]SegmentBelongs),
			pchannelIndex:              make(map[string]map[int64]struct{}),
			growingL1SegmentsByChannel: make(map[channelKey]map[int64]struct{}),
			segmentDeletePressures:     make(map[int64]deletePressure),
			sealOperators:              make(map[string]SealOperator),
			metricHelper:               newMetricsHelper(),
		}
		m.worker = newSealWorker(m)
		op := mock_utils.NewMockSealOperator(t)
		op.EXPECT().Channel().Return(types.PChannelInfo{Name: "p1"}).Maybe()
		op.EXPECT().AsyncFlushSegment(mock.Anything).Return().Maybe()
		m.registerSealOperator(op, nil, nil)
		return m
	}

	t.Run("rollback reverts all counters and emits zero capacity or HWM notifications", func(t *testing.T) {
		m := newIsolatedStatsManager(t, 100)
		seg := createSegmentStats(0, 0, 50)
		m.registerNewGrowingSegmentWithMutex(SegmentBelongs{
			PChannel: "p1", VChannel: "v1", CollectionID: 1, PartitionID: 10, SegmentID: 100,
		}, seg)

		pending, err := m.AllocRowsBatchDeferred([]Allocation{
			{SegmentID: 100, Modified: ModifiedMetrics{Rows: 10, BinarySize: 200}, RuntimeFlushSize: 300},
		})
		require.NoError(t, err)

		// No notifications before Commit.
		select {
		case <-m.worker.sealNotifier:
			t.Fatal("unexpected capacity seal notification before Commit")
		default:
		}
		select {
		case <-m.worker.growingBytesNotifier.Chan():
			t.Fatal("unexpected HWM notification before Commit")
		default:
		}

		// Rollback reverts segment, total, flush, pchannel, and vchannel stats cleanly.
		pending.Rollback()
		pending.Rollback() // idempotent
		pending.Commit()   // no-op after rollback

		stat := m.GetStatsOfSegment(100)
		require.Zero(t, stat.Modified.Rows)
		require.Zero(t, stat.Modified.BinarySize)
		require.Zero(t, stat.RuntimeFlushSize)
		require.False(t, stat.ReachLimit)
		require.False(t, stat.ShouldBeSealed())
		require.Zero(t, m.totalStats.Total().Rows)
		require.Zero(t, m.totalStats.Total().BinarySize)
		require.Zero(t, m.totalFlushSize)
		require.NotContains(t, m.pchannelStats, "p1")
		require.NotContains(t, m.vchannelStats, "v1")

		// Still zero notifications after Rollback + Commit.
		select {
		case <-m.worker.sealNotifier:
			t.Fatal("unexpected capacity seal notification after Rollback")
		default:
		}
		select {
		case <-m.worker.growingBytesNotifier.Chan():
			t.Fatal("unexpected HWM notification after Rollback")
		default:
		}

		// Segment can accept subsequent allocations and Commit fires both notifications.
		pending2, err := m.AllocRowsBatchDeferred([]Allocation{
			{SegmentID: 100, Modified: ModifiedMetrics{Rows: 10, BinarySize: 200}, RuntimeFlushSize: 300},
		})
		require.NoError(t, err)
		pending2.Commit()
		pending2.Commit()   // idempotent
		pending2.Rollback() // no-op after commit

		select {
		case sig := <-m.worker.sealNotifier:
			require.EqualValues(t, 100, sig.segmentID)
			require.Equal(t, policy.PolicyNameCapacity, sig.sealPolicy.Policy)
		default:
			t.Fatal("expected capacity seal notification on Commit")
		}
		select {
		case totalBytes := <-m.worker.growingBytesNotifier.Chan():
			require.EqualValues(t, 300, totalBytes)
		default:
			t.Fatal("expected HWM notification on Commit")
		}
	})

	t.Run("rollback after concurrent UnregisterSealedSegment is a safe no-op", func(t *testing.T) {
		m := newIsolatedStatsManager(t, 1000)
		m.registerNewGrowingSegmentWithMutex(SegmentBelongs{
			PChannel: "p1", VChannel: "v1", CollectionID: 1, PartitionID: 10, SegmentID: 101,
		}, createSegmentStats(0, 0, 100))

		pending, err := m.AllocRowsBatchDeferred([]Allocation{
			{SegmentID: 101, Modified: ModifiedMetrics{Rows: 5, BinarySize: 40}, RuntimeFlushSize: 40},
		})
		require.NoError(t, err)

		m.UnregisterSealedSegment(101)
		require.Zero(t, m.totalFlushSize)
		require.Zero(t, m.totalStats.Total().Rows)

		// Must not panic or underflow.
		require.NotPanics(t, func() {
			pending.Rollback()
		})
		require.Zero(t, m.totalFlushSize)
		require.Zero(t, m.totalStats.Total().Rows)
		require.Empty(t, m.pchannelStats)
		require.Empty(t, m.vchannelStats)
	})

	t.Run("partial rollback preserves concurrent allocation on same segment and resets ReachLimit", func(t *testing.T) {
		m := newIsolatedStatsManager(t, 1000)
		m.registerNewGrowingSegmentWithMutex(SegmentBelongs{
			PChannel: "p1", VChannel: "v1", CollectionID: 1, PartitionID: 10, SegmentID: 102,
		}, createSegmentStats(0, 0, 100))

		p1, err := m.AllocRowsBatchDeferred([]Allocation{
			{SegmentID: 102, Modified: ModifiedMetrics{Rows: 4, BinarySize: 60}, RuntimeFlushSize: 60},
		})
		require.NoError(t, err)
		p2, err := m.AllocRowsBatchDeferred([]Allocation{
			{SegmentID: 102, Modified: ModifiedMetrics{Rows: 4, BinarySize: 60}, RuntimeFlushSize: 60},
		})
		require.NoError(t, err)
		require.True(t, m.GetStatsOfSegment(102).ShouldBeSealed())

		// p2 crossed target and rolls back; p1 commits.
		p2.Rollback()
		p1.Commit()

		stat := m.GetStatsOfSegment(102)
		require.Equal(t, ModifiedMetrics{Rows: 4, BinarySize: 60}, stat.Modified)
		require.EqualValues(t, 60, stat.RuntimeFlushSize)
		require.False(t, stat.ReachLimit)
		require.False(t, stat.ShouldBeSealed())
		require.EqualValues(t, 60, m.totalFlushSize)
		require.Equal(t, ModifiedMetrics{Rows: 4, BinarySize: 60}, m.pchannelStats["p1"].Insert)
		require.Equal(t, ModifiedMetrics{Rows: 4, BinarySize: 60}, m.vchannelStats["v1"].Insert)
	})
}

func TestRecordDeleteWithRollback(t *testing.T) {
	paramtable.Init()
	m := NewStatsManager()

	sealOperator := mock_utils.NewMockSealOperator(t)
	sealOperator.EXPECT().Channel().Return(types.PChannelInfo{Name: "pchannel"}).Maybe()
	sealOperator.EXPECT().AsyncFlushSegment(mock.Anything).Return().Maybe()
	m.RegisterSealOperator(sealOperator, nil, nil)
	defer m.UnregisterSealOperator(sealOperator)

	seg10 := createSegmentStats(0, 0, 300)
	seg10.CreateSegmentTimeTick = 100
	m.RegisterNewGrowingSegment(SegmentBelongs{PChannel: "pchannel", VChannel: "vchannel", CollectionID: 1, PartitionID: 2, SegmentID: 10}, seg10)

	// Record a real delete, then a second delete that rolls back.
	m.RecordDelete("pchannel", "vchannel", 120, 3, 30)
	rollback := m.RecordDeleteWithRollback("pchannel", "vchannel", 130, 5, 50)
	require.Equal(t, deletePressure{rows: 8, bytes: 80}, m.segmentDeletePressures[10])

	// Register a concurrent segment after RecordDeleteWithRollback; rollback must not affect it.
	seg11 := createSegmentStats(0, 0, 300)
	seg11.CreateSegmentTimeTick = 110
	m.RegisterNewGrowingSegment(SegmentBelongs{PChannel: "pchannel", VChannel: "vchannel", CollectionID: 1, PartitionID: 2, SegmentID: 11}, seg11)
	m.RecordDelete("pchannel", "vchannel", 140, 2, 20)
	require.Equal(t, deletePressure{rows: 2, bytes: 20}, m.segmentDeletePressures[11])

	rollback()
	rollback() // idempotent
	require.Equal(t, deletePressure{rows: 5, bytes: 50}, m.segmentDeletePressures[10])
	require.Equal(t, deletePressure{rows: 2, bytes: 20}, m.segmentDeletePressures[11])

	// Rolling back the only delete on a segment cleans up the map entry.
	seg12 := createSegmentStats(0, 0, 300)
	seg12.CreateSegmentTimeTick = 100
	m.RegisterNewGrowingSegment(SegmentBelongs{PChannel: "pchannel", VChannel: "vchannel2", CollectionID: 2, PartitionID: 2, SegmentID: 12}, seg12)
	rb12 := m.RecordDeleteWithRollback("pchannel", "vchannel2", 150, 4, 40)
	require.Equal(t, deletePressure{rows: 4, bytes: 40}, m.segmentDeletePressures[12])
	rb12()
	require.NotContains(t, m.segmentDeletePressures, int64(12))

	// Rolling back after UnregisterSealedSegment is a safe no-op.
	rbUnreg := m.RecordDeleteWithRollback("pchannel", "vchannel2", 160, 4, 40)
	m.UnregisterSealedSegment(12)
	require.NotPanics(t, func() {
		rbUnreg()
	})
	require.NotContains(t, m.segmentDeletePressures, int64(12))
}
