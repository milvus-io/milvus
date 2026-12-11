package segments

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/samber/lo"
	"github.com/stretchr/testify/suite"
	"go.uber.org/atomic"

	"github.com/milvus-io/milvus-proto/go-api/v2/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v2/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/util/mock_segcore"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/pkg/v2/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v2/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v2/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v2/util/typeutil"
)

type ManagerSuite struct {
	suite.Suite

	// Data
	segmentIDs    []int64
	collectionIDs []int64
	partitionIDs  []int64
	channels      []string
	types         []SegmentType
	segments      []Segment
	levels        []datapb.SegmentLevel

	mgr *segmentManager
}

func (s *ManagerSuite) SetupSuite() {
	paramtable.Init()
	s.segmentIDs = []int64{1, 2, 3, 4}
	s.collectionIDs = []int64{100, 200, 300, 400}
	s.partitionIDs = []int64{10, 11, 12, 13}
	s.channels = []string{"by-dev-rootcoord-dml_0_100v0", "by-dev-rootcoord-dml_1_200v0", "by-dev-rootcoord-dml_2_300v0", "by-dev-rootcoord-dml_3_400v0"}
	s.types = []SegmentType{SegmentTypeSealed, SegmentTypeGrowing, SegmentTypeSealed, SegmentTypeSealed}
	s.levels = []datapb.SegmentLevel{datapb.SegmentLevel_Legacy, datapb.SegmentLevel_Legacy, datapb.SegmentLevel_L1, datapb.SegmentLevel_L0}
	localDataRootPath := filepath.Join(paramtable.Get().LocalStorageCfg.Path.GetValue(), typeutil.QueryNodeRole)
	initcore.InitLocalChunkManager(localDataRootPath)
	initcore.InitMmapManager(paramtable.Get(), 1)
	initcore.InitTieredStorage(paramtable.Get())
}

func (s *ManagerSuite) SetupTest() {
	s.mgr = NewSegmentManager()
	s.segments = nil

	for i, id := range s.segmentIDs {
		schema := mock_segcore.GenTestCollectionSchema("manager-suite", schemapb.DataType_Int64, true)
		collection, err := NewCollection(s.collectionIDs[i], schema, mock_segcore.GenTestIndexMeta(s.collectionIDs[i], schema), &querypb.LoadMetaInfo{
			LoadType: querypb.LoadType_LoadCollection,
		})
		s.Require().NoError(err)
		segment, err := NewSegment(
			context.Background(),
			collection,
			s.mgr,
			s.types[i],
			0,
			&querypb.SegmentLoadInfo{
				SegmentID:     id,
				PartitionID:   s.partitionIDs[i],
				CollectionID:  s.collectionIDs[i],
				InsertChannel: s.channels[i],
				Level:         s.levels[i],
			},
		)
		s.Require().NoError(err)
		s.segments = append(s.segments, segment)

		s.mgr.Put(context.Background(), s.types[i], segment)
	}
}

func (s *ManagerSuite) TestExist() {
	for _, segment := range s.segments {
		s.True(s.mgr.Exist(segment.ID(), segment.Type()))
		s.mgr.removeSegmentWithType(segment.Type(), segment.ID())
		s.True(s.mgr.Exist(segment.ID(), segment.Type()))
		s.mgr.release(context.Background(), segment)
		s.False(s.mgr.Exist(segment.ID(), segment.Type()))
	}

	s.False(s.mgr.Exist(10086, SegmentTypeGrowing))
	s.False(s.mgr.Exist(10086, SegmentTypeSealed))
}

func (s *ManagerSuite) TestGetBy() {
	for i, partitionID := range s.partitionIDs {
		segments := s.mgr.GetBy(WithPartition(partitionID))
		s.Contains(
			lo.Map(segments, func(segment Segment, _ int) int64 { return segment.ID() }), s.segmentIDs[i])
	}

	for i, channel := range s.channels {
		segments := s.mgr.GetBy(WithChannel(channel))
		s.Contains(lo.Map(segments, func(segment Segment, _ int) int64 { return segment.ID() }), s.segmentIDs[i])
	}

	for i, typ := range s.types {
		segments := s.mgr.GetBy(WithType(typ))
		s.Contains(lo.Map(segments, func(segment Segment, _ int) int64 { return segment.ID() }), s.segmentIDs[i])
	}
	s.mgr.Clear(context.Background())

	for _, typ := range s.types {
		segments := s.mgr.GetBy(WithType(typ))
		s.Len(segments, 0)
	}
}

func (s *ManagerSuite) TestGetAndPin() {
	// get and pin will ignore L0 segment
	segments, err := s.mgr.GetAndPin(lo.Filter(s.segmentIDs, func(_ int64, id int) bool { return s.levels[id] == datapb.SegmentLevel_L0 }))
	s.NoError(err)
	s.Equal(len(segments), 0)
}

func (s *ManagerSuite) TestRemoveGrowing() {
	for i, id := range s.segmentIDs {
		isGrowing := s.types[i] == SegmentTypeGrowing

		s.mgr.Remove(context.Background(), id, querypb.DataScope_Streaming)
		s.Equal(s.mgr.Get(id) == nil, isGrowing)
	}
}

func (s *ManagerSuite) TestRemoveSealed() {
	for i, id := range s.segmentIDs {
		isSealed := s.types[i] == SegmentTypeSealed

		s.mgr.Remove(context.Background(), id, querypb.DataScope_Historical)
		s.Equal(s.mgr.Get(id) == nil, isSealed)
	}
}

func (s *ManagerSuite) TestRemoveAll() {
	for _, id := range s.segmentIDs {
		s.mgr.Remove(context.Background(), id, querypb.DataScope_All)
		s.Nil(s.mgr.Get(id))
	}
}

func (s *ManagerSuite) TestRemoveBy() {
	for _, id := range s.segmentIDs {
		s.mgr.RemoveBy(context.Background(), WithID(id))
		s.Nil(s.mgr.Get(id))
	}
}

func (s *ManagerSuite) TestUpdateBy() {
	action := IncreaseVersion(1)

	s.Equal(lo.Count(s.types, SegmentTypeSealed), s.mgr.UpdateBy(action, WithType(SegmentTypeSealed)))
	s.Equal(lo.Count(s.types, SegmentTypeGrowing), s.mgr.UpdateBy(action, WithType(SegmentTypeGrowing)))

	segments := s.mgr.GetBy()
	for _, segment := range segments {
		s.Equal(int64(1), segment.Version())
	}
}

func (s *ManagerSuite) TestRangeBy() {
	var segmentIDs []int64
	s.mgr.RangeBy(func(segment Segment) bool {
		segmentIDs = append(segmentIDs, segment.ID())
		return true
	}, WithType(SegmentTypeSealed))
	s.ElementsMatch([]int64{1, 3, 4}, segmentIDs)

	segmentIDs = nil
	s.mgr.RangeBy(func(segment Segment) bool {
		segmentIDs = append(segmentIDs, segment.ID())
		return false
	}, WithType(SegmentTypeSealed))
	s.Len(segmentIDs, 1)

	count := 0
	s.mgr.RangeBy(func(segment Segment) bool {
		count++
		return false
	})
	s.Equal(1, count)
}

func (s *ManagerSuite) TestCountBy() {
	s.Equal(3, s.mgr.CountBy(WithType(SegmentTypeSealed)))
	s.Equal(1, s.mgr.CountBy(WithType(SegmentTypeGrowing)))
	s.Equal(0, s.mgr.CountBy(WithID(1000)))
}

func (s *ManagerSuite) TestIncreaseVersion() {
	action := IncreaseVersion(1)

	alreadyGTE := &versionCASStubSegment{
		t:           s.T(),
		id:          100,
		segType:     commonpb.SegmentState_Sealed,
		version:     atomic.NewInt64(1),
		maxCASCalls: 0,
	}
	s.False(action(alreadyGTE), "version already gte version")
	s.EqualValues(0, alreadyGTE.casCalls.Load())

	uncontended := &versionCASStubSegment{
		t:           s.T(),
		id:          100,
		segType:     commonpb.SegmentState_Sealed,
		version:     atomic.NewInt64(0),
		maxCASCalls: 1,
	}
	s.True(action(uncontended), "version lt execute CAS")
	s.EqualValues(1, uncontended.casCalls.Load())
	s.EqualValues(1, uncontended.Version())

	// Another updater moves the version past the target between the first
	// read and the CAS. The action must reload the version and stop instead
	// of retrying the stale CAS forever.
	stub := &versionCASStubSegment{
		t:           s.T(),
		id:          100,
		segType:     commonpb.SegmentState_Sealed,
		version:     atomic.NewInt64(0),
		hasAdvance:  true,
		advanceTo:   2,
		maxCASCalls: 1,
	}
	s.False(action(stub), "version advanced concurrently, skip update")
	s.EqualValues(1, stub.casCalls.Load())
	s.EqualValues(2, stub.Version())

	// Another updater moves the version to an intermediate value still below
	// the target; the action must reload the new version and succeed on retry.
	retryStub := &versionCASStubSegment{
		t:           s.T(),
		id:          100,
		segType:     commonpb.SegmentState_Sealed,
		version:     atomic.NewInt64(0),
		hasAdvance:  true,
		advanceTo:   1,
		maxCASCalls: 2,
	}
	s.True(IncreaseVersion(2)(retryStub), "version advanced below target, retry and succeed")
	s.EqualValues(2, retryStub.casCalls.Load())
	s.EqualValues(2, retryStub.Version())
}

type versionCASStubSegment struct {
	Segment
	t           *testing.T
	id          int64
	segType     SegmentType
	version     *atomic.Int64
	hasAdvance  bool
	advanceTo   int64
	maxCASCalls int32
	casCalls    atomic.Int32
}

func (s *versionCASStubSegment) ID() int64         { return s.id }
func (s *versionCASStubSegment) Type() SegmentType { return s.segType }
func (s *versionCASStubSegment) Version() int64    { return s.version.Load() }
func (s *versionCASStubSegment) CASVersion(oldVersion, newVersion int64) bool {
	calls := s.casCalls.Inc()
	if calls > s.maxCASCalls {
		s.t.Fatalf("CASVersion called %d times (limit %d): possible infinite CAS retry loop", calls, s.maxCASCalls)
	}
	if s.hasAdvance && calls == 1 {
		s.version.Store(s.advanceTo)
	}
	return s.version.CompareAndSwap(oldVersion, newVersion)
}

func TestManager(t *testing.T) {
	suite.Run(t, new(ManagerSuite))
}

func TestLoadedBinlogSizeAccounting(t *testing.T) {
	m := NewSegmentManager()
	if got := m.GetLoadedBinlogSize(); got != 0 {
		t.Fatalf("expected initial 0, got %d", got)
	}

	m.AddLoadedBinlogSize(100)
	if got := m.GetLoadedBinlogSize(); got != 100 {
		t.Fatalf("expected 100 after add, got %d", got)
	}

	m.AddLoadedBinlogSize(50)
	if got := m.GetLoadedBinlogSize(); got != 150 {
		t.Fatalf("expected 150 after add, got %d", got)
	}

	m.SubLoadedBinlogSize(20)
	if got := m.GetLoadedBinlogSize(); got != 130 {
		t.Fatalf("expected 130 after sub, got %d", got)
	}

	m.SubLoadedBinlogSize(1000)
	if got := m.GetLoadedBinlogSize(); got != 0 {
		t.Fatalf("expected clamp to 0, got %d", got)
	}
}
