package compaction

import (
	"context"
	"math"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/blang/semver/v4"
	"github.com/cockroachdb/errors"
	"github.com/samber/lo"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/policy"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/targets"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/view"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/snapshot"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestCompactionTriggerManagerSuite(t *testing.T) {
	suite.Run(t, new(CompactionTriggerManagerSuite))
}

func TestEstimateResultSegmentCount(t *testing.T) {
	tests := []struct {
		name       string
		totalSize  float64
		targetSize float64
		want       int64
	}{
		{name: "exact multiple", totalSize: 300, targetSize: 100, want: 3},
		{name: "fractional rounds up", totalSize: 301, targetSize: 100, want: 4},
		{name: "zero total size", totalSize: 0, targetSize: 100, want: 1},
		{name: "zero target size", totalSize: 100, targetSize: 0, want: 1},
		{name: "large ratio", totalSize: 10_000, targetSize: 64, want: 157},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := estimateResultSegmentCount(test.totalSize, test.targetSize)
			if got != test.want {
				t.Fatalf("estimateResultSegmentCount(%v, %v) = %d, want %d", test.totalSize, test.targetSize, got, test.want)
			}
		})
	}
}

func TestCompactionIDBlockTakeFromMetadataTail(t *testing.T) {
	t.Run("returns fixed segment ID range", func(t *testing.T) {
		block := &compactionIDBlock{
			segments: &datapb.IDRange{Begin: 100, End: 103},
			next:     103,
			end:      104,
		}

		planID, err := block.take()
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		segmentIDRange := block.segmentIDRange()

		if planID != 103 {
			t.Fatalf("planID = %d, want 103", planID)
		}
		if segmentIDRange.GetBegin() != 100 || segmentIDRange.GetEnd() != 103 {
			t.Fatalf("segment ID range = [%d, %d), want [100, 103)", segmentIDRange.GetBegin(), segmentIDRange.GetEnd())
		}
	})

	t.Run("rejects future metadata over-consumption", func(t *testing.T) {
		block := &compactionIDBlock{
			segments: &datapb.IDRange{Begin: 100, End: 103},
			next:     103,
			end:      104,
		}

		_, err := block.take()
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		_, err = block.take()
		if err == nil {
			t.Fatal("expected metadata ID exhaustion error")
		}
		segmentIDRange := block.segmentIDRange()
		if segmentIDRange.GetBegin() != 100 || segmentIDRange.GetEnd() != 103 {
			t.Fatalf("segment ID range = [%d, %d), want [100, 103)", segmentIDRange.GetBegin(), segmentIDRange.GetEnd())
		}
	})
}

func TestCreateCompactionIDBlockRejectsTooLargeBatch(t *testing.T) {
	pt := paramtable.Get()
	pt.Save(pt.DataCoordCfg.CompactionPreAllocateIDExpansionFactor.Key, "10")
	defer pt.Reset(pt.DataCoordCfg.CompactionPreAllocateIDExpansionFactor.Key)

	mockAlloc := allocator.NewMockAllocator(t)
	_, err := createCompactionIDBlock(context.Background(), mockAlloc, math.MaxUint32/10+1, 1)
	if err == nil {
		t.Fatal("expected too-large allocation error")
	}
	if !strings.Contains(err.Error(), "compaction too large to allocate IDs in a single batch") {
		t.Fatalf("error = %q, want too-large allocation message", err.Error())
	}
}

func TestCreateCompactionIDBlockUsesIDExpansionFactor(t *testing.T) {
	pt := paramtable.Get()
	pt.Save(pt.DataCoordCfg.CompactionPreAllocateIDExpansionFactor.Key, "2")
	defer pt.Reset(pt.DataCoordCfg.CompactionPreAllocateIDExpansionFactor.Key)

	mockAlloc := allocator.NewMockAllocator(t)
	mockAlloc.EXPECT().AllocN(int64(7)).Return(int64(100), int64(107), nil).Once()

	block, err := createCompactionIDBlock(context.Background(), mockAlloc, 3, 1)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	segmentIDRange := block.segmentIDRange()
	if segmentIDRange.GetBegin() != 100 || segmentIDRange.GetEnd() != 106 {
		t.Fatalf("segment ID range = [%d, %d), want [100, 106)", segmentIDRange.GetBegin(), segmentIDRange.GetEnd())
	}
}

func TestCompactionViewsExposeTotalSizeAndCollectionTTL(t *testing.T) {
	ttl := 3 * time.Hour
	segments := []*view.SegmentView{{ID: 1, Size: 10}, {ID: 2, Size: 2.5}}
	forceMergeSegments := view.NewForceMergePlanningSegments(10, 2)
	tests := []struct {
		name     string
		view     view.CompactionView
		wantSize float64
		wantTTL  time.Duration
	}{
		{name: "single", view: &policy.MixSegmentView{Segments: segments, CollectionTTL: ttl}, wantSize: 12.5, wantTTL: ttl},
		{name: "clustering", view: &policy.ClusteringSegmentsView{Segments: segments, CollectionTTL: ttl}, wantSize: 12.5, wantTTL: ttl},
		{name: "force merge", view: &view.ForceMergeSegmentView{Segments: forceMergeSegments, CollectionTTL: ttl}, wantSize: 12, wantTTL: ttl},
		{name: "level zero", view: &view.LevelZeroCompactionView{L0Segments: segments}, wantSize: 12.5},
		{name: "bump schema version", view: &policy.BumpSchemaVersionView{Segments: segments}, wantSize: 12.5},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := test.view.GetTotalSize(); got != test.wantSize {
				t.Fatalf("GetTotalSize() = %v, want %v", got, test.wantSize)
			}
			if got := test.view.GetCollectionTTL(); got != test.wantTTL {
				t.Fatalf("GetCollectionTTL() = %v, want %v", got, test.wantTTL)
			}
		})
	}
}

// testCompactionPolicy is a minimal CompactionPolicy stub for handleTicker tests.
type testCompactionPolicy struct {
	enabled       bool
	triggerResult map[policy.CompactionTriggerType][]view.CompactionView
	triggerErr    error
	policyName    string
}

func (p *testCompactionPolicy) Enable() bool { return p.enabled }
func (p *testCompactionPolicy) Trigger(_ context.Context) (map[policy.CompactionTriggerType][]view.CompactionView, error) {
	return p.triggerResult, p.triggerErr
}
func (p *testCompactionPolicy) Name() string { return p.policyName }

// stubDispatchableView is a CompactionView stub for handleTicker tests that need
// a view to reach the dispatch / isFull branch.
type stubDispatchableView struct{}

func (stubDispatchableView) GetGroupLabel() *view.CompactionGroupLabel {
	return &view.CompactionGroupLabel{}
}
func (stubDispatchableView) GetSegmentsView() []*view.SegmentView { return nil }
func (stubDispatchableView) Append(_ ...*view.SegmentView)        {}
func (stubDispatchableView) String() string                       { return "stubDispatchableView" }

// Trigger returns (nil, "") so that notify()'s `if outView != nil` short-circuits
// before invoking the real Submit*ViewToScheduler path. Tests using this stub care
// only about the dispatch decision (isFull check), not the downstream submit.
func (stubDispatchableView) Trigger() (view.CompactionView, string)           { return nil, "" }
func (stubDispatchableView) ForceTrigger() (view.CompactionView, string)      { return nil, "" }
func (stubDispatchableView) ForceTriggerAll() ([]view.CompactionView, string) { return nil, "" }
func (stubDispatchableView) GetTriggerID() int64                              { return 0 }
func (stubDispatchableView) GetTotalSize() float64                            { return 0 }
func (stubDispatchableView) GetCollectionTTL() time.Duration                  { return 0 }

type CompactionTriggerManagerSuite struct {
	suite.Suite

	mockAlloc      *allocator.MockAllocator
	handler        meta.Handler
	inspector      *MockCompactionInspector
	testLabel      *view.CompactionGroupLabel
	meta           *meta.Meta
	versionManager *index.MockVersionManager

	triggerManager *CompactionTriggerManager
}

func (s *CompactionTriggerManagerSuite) SetupTest() {
	s.mockAlloc = allocator.NewMockAllocator(s.T())
	s.handler = meta.NewNMockHandler(s.T())
	s.inspector = NewMockCompactionInspector(s.T())

	s.testLabel = &view.CompactionGroupLabel{
		CollectionID: 1,
		PartitionID:  10,
		Channel:      "ch-1",
	}
	segments := policy.GenSegmentsForMeta(s.testLabel)
	store := metacache.NewMetaStore(nil)
	s.meta = &meta.Meta{Segments: meta.NewSegmentsInfo(store), MetaStore: store}
	for id, segment := range segments {
		s.meta.Segments.SetSegment(id, segment)
	}
	s.meta.AddCollection(&meta.CollectionInfo{
		ID:     s.testLabel.CollectionID,
		Schema: &schemapb.CollectionSchema{},
	})
	versionManager := index.NewMockVersionManager(s.T())
	versionManager.EXPECT().GetMinimalSessionVer().Return(semver.MustParse("2.7.0")).Maybe()
	s.versionManager = versionManager
	s.triggerManager = NewCompactionTriggerManager(s.mockAlloc, s.handler, s.inspector, s.meta, nil, nil, nil, nil, s.versionManager)
}

// setIndexMeta installs im on the trigger manager and on every policy it built that reads the index meta.
func (s *CompactionTriggerManagerSuite) setIndexMeta(im *index.IndexMeta) {
	s.triggerManager.indexMeta = im
	s.triggerManager.singlePolicy.IndexMeta = im
	s.triggerManager.forceMergePolicy.IndexMeta = im
	if s.triggerManager.targetReconciler != nil {
		s.triggerManager.targetReconciler.IndexMeta = im
	}
}

// setCompactionTargetMeta installs targetMeta on the trigger manager and on its target reconciler.
func (s *CompactionTriggerManagerSuite) setCompactionTargetMeta(targetMeta *targets.CompactionTargetMeta) {
	s.triggerManager.compactionTargetMeta = targetMeta
	if s.triggerManager.targetReconciler != nil {
		s.triggerManager.targetReconciler.CompactionTargetMeta = targetMeta
	}
}

func (s *CompactionTriggerManagerSuite) TestNotifyByViewIDLE() {
	handler := meta.NewNMockHandler(s.T())
	handler.EXPECT().GetCollection(mock.Anything, mock.Anything).Return(&meta.CollectionInfo{}, nil)
	s.triggerManager.handler = handler

	collSegs := s.meta.GetCompactableSegmentGroupByCollection()

	segments, found := collSegs[1]
	s.Require().True(found)

	seg1, found := lo.Find(segments, func(info *meta.SegmentInfo) bool {
		return info.ID == int64(100) && info.GetLevel() == datapb.SegmentLevel_L0
	})
	s.Require().True(found)

	// Prepare only 1 l0 segment that doesn't meet the Trigger minimum condition
	// but ViewIDLE Trigger will still forceTrigger the plan
	latestL0Segments := view.GetViewsByInfo(seg1)
	expectedSegID := seg1.ID

	s.Require().Equal(1, len(latestL0Segments))
	levelZeroViews := s.triggerManager.l0Policy.GroupL0ViewsByPartChan(1, latestL0Segments, 10000)
	s.Require().Equal(1, len(levelZeroViews))
	cView, ok := levelZeroViews[0].(*view.LevelZeroCompactionView)
	s.True(ok)
	s.NotNil(cView)
	mlog.Info(context.TODO(), "view", mlog.Any("cView", cView))

	s.mockAlloc.EXPECT().AllocID(mock.Anything).Return(1, nil)
	s.inspector.EXPECT().EnqueueCompaction(mock.Anything).
		RunAndReturn(func(task *datapb.CompactionTask) error {
			s.EqualValues(19530, task.GetTriggerID())
			// s.True(signal.isGlobal)
			// s.False(signal.isForce)
			s.EqualValues(30000, task.GetPos().GetTimestamp())
			s.Equal(s.testLabel.CollectionID, task.GetCollectionID())
			s.Equal(s.testLabel.PartitionID, task.GetPartitionID())

			s.Equal(s.testLabel.Channel, task.GetChannel())
			s.Equal(datapb.CompactionType_Level0DeleteCompaction, task.GetType())

			expectedSegs := []int64{expectedSegID}
			s.ElementsMatch(expectedSegs, task.GetInputSegments())
			return nil
		}).Return(nil).Once()
	s.mockAlloc.EXPECT().AllocID(mock.Anything).Return(19530, nil).Maybe()
	s.triggerManager.notify(context.Background(), policy.TriggerTypeLevelZeroViewIDLE, levelZeroViews, false)
}

func (s *CompactionTriggerManagerSuite) TestNotifyByViewChange() {
	handler := meta.NewNMockHandler(s.T())
	handler.EXPECT().GetCollection(mock.Anything, mock.Anything).Return(&meta.CollectionInfo{}, nil)
	s.triggerManager.handler = handler
	collSegs := s.meta.GetCompactableSegmentGroupByCollection()

	segments, found := collSegs[1]
	s.Require().True(found)

	levelZeroSegments := lo.Filter(segments, func(info *meta.SegmentInfo, _ int) bool {
		return info.GetLevel() == datapb.SegmentLevel_L0
	})

	latestL0Segments := view.GetViewsByInfo(levelZeroSegments...)
	s.Require().NotEmpty(latestL0Segments)
	levelZeroViews := s.triggerManager.l0Policy.GroupL0ViewsByPartChan(1, latestL0Segments, 10000)
	s.Require().Equal(1, len(levelZeroViews))
	cView, ok := levelZeroViews[0].(*view.LevelZeroCompactionView)
	s.True(ok)
	s.NotNil(cView)
	mlog.Info(context.TODO(), "view", mlog.Any("cView", cView))

	s.mockAlloc.EXPECT().AllocID(mock.Anything).Return(1, nil)
	s.inspector.EXPECT().EnqueueCompaction(mock.Anything).
		RunAndReturn(func(task *datapb.CompactionTask) error {
			s.EqualValues(19530, task.GetTriggerID())
			s.EqualValues(30000, task.GetPos().GetTimestamp())
			s.Equal(s.testLabel.CollectionID, task.GetCollectionID())
			s.Equal(s.testLabel.PartitionID, task.GetPartitionID())
			s.Equal(s.testLabel.Channel, task.GetChannel())
			s.Equal(datapb.CompactionType_Level0DeleteCompaction, task.GetType())

			expectedSegs := []int64{100, 101, 102}
			s.ElementsMatch(expectedSegs, task.GetInputSegments())
			return nil
		}).Return(nil).Once()
	s.mockAlloc.EXPECT().AllocID(mock.Anything).Return(19530, nil).Maybe()
	s.triggerManager.notify(context.Background(), policy.TriggerTypeLevelZeroViewChange, levelZeroViews, false)
}

// TestHandleTickerSubmitsSortsFirstUntilFull checks that an automatic run
// submits its sort views before the others and stops once the inspector is full.
func (s *CompactionTriggerManagerSuite) TestHandleTickerSubmitsSortsFirstUntilFull() {
	views := func(segmentIDs ...int64) []view.CompactionView {
		return lo.Map(segmentIDs, func(segmentID int64, _ int) view.CompactionView {
			return &policy.MixSegmentView{Label: s.testLabel, Segments: []*view.SegmentView{{ID: segmentID, Label: s.testLabel, Size: 1}}, TriggerID: 1000}
		})
	}
	s.setIndexMeta(&index.IndexMeta{Indexes: make(map[UniqueID]map[UniqueID]*model.Index)})
	handler := meta.NewNMockHandler(s.T())
	handler.EXPECT().GetCollection(mock.Anything, s.testLabel.CollectionID).
		Return(&meta.CollectionInfo{ID: s.testLabel.CollectionID, Schema: &schemapb.CollectionSchema{}}, nil)
	s.triggerManager.handler = handler
	s.triggerManager.allocator = meta.NewMockAllocator(s.T())
	s.triggerManager.policies[SingleTicker] = &testCompactionPolicy{enabled: true, policyName: "test", triggerResult: map[policy.CompactionTriggerType][]view.CompactionView{
		policy.TriggerTypeSingle: views(901, 902),
		policy.TriggerTypeSort:   views(905, 906),
	}}
	var submitted []int64
	// The inspector is full once one task is submitted.
	s.inspector.EXPECT().isFull().RunAndReturn(func() bool { return len(submitted) >= 1 })
	s.inspector.EXPECT().EnqueueCompaction(mock.Anything).RunAndReturn(func(task *datapb.CompactionTask) error {
		submitted = append(submitted, task.GetInputSegments()...)
		return nil
	})

	s.triggerManager.handleTicker(context.Background(), SingleTicker)
	s.Equal([]int64{905}, submitted)
}

// TestHandleSortSignal checks that the sort of a flushed segment is capped,
// while the sort of a clustering output is not. Both are invisible until sorted.
func (s *CompactionTriggerManagerSuite) TestHandleSortSignal() {
	const segmentID = 900
	setup := func(createdByCompaction bool) {
		// Rebuild the fixture so the mocks verify their calls when the subtest ends.
		s.SetupTest()
		segment := policy.GenTestSegmentInfo(s.testLabel, segmentID, datapb.SegmentLevel_L1, commonpb.SegmentState_Flushed)
		segment.IsInvisible = true
		segment.CreatedByCompaction = createdByCompaction
		s.meta.Segments.SetSegment(segmentID, segment)
		s.handler.(*meta.NMockHandler).EXPECT().GetCollection(mock.Anything, s.testLabel.CollectionID).
			Return(&meta.CollectionInfo{ID: s.testLabel.CollectionID, Schema: &schemapb.CollectionSchema{}}, nil)
		s.triggerManager = NewCompactionTriggerManager(meta.NewMockAllocator(s.T()), s.handler, s.inspector, s.meta, nil, nil, nil, nil, s.versionManager)
		s.setIndexMeta(&index.IndexMeta{Indexes: make(map[UniqueID]map[UniqueID]*model.Index)})
	}

	s.Run("sort of a flushed segment stops when full", func() {
		setup(false)
		s.inspector.EXPECT().isFull().Return(true).Once()
		// No enqueueCompaction expectation is set, so a submission would fail the test.
		s.triggerManager.handleSortSignal(context.Background(), segmentID)
	})

	s.Run("sort of a flushed segment is not capped without the sort sweep", func() {
		paramtable.Get().Save(Params.DataCoordCfg.EnableAutoCompaction.Key, "false")
		defer paramtable.Get().Reset(Params.DataCoordCfg.EnableAutoCompaction.Key)
		setup(false)
		// No isFull expectation is set, so a check would fail the test.
		s.inspector.EXPECT().EnqueueCompaction(mock.Anything).Return(nil).Once()
		s.triggerManager.handleSortSignal(context.Background(), segmentID)
	})

	s.Run("sort of a clustering output is not capped", func() {
		setup(true)
		// No isFull expectation is set, so a check would fail the test.
		s.inspector.EXPECT().EnqueueCompaction(mock.Anything).Return(nil).Once()
		s.triggerManager.handleSortSignal(context.Background(), segmentID)
	})
}

func (s *CompactionTriggerManagerSuite) TestRequiredGroupSortBypassesTaskBudget() {
	for _, auto := range []bool{false, true} {
		s.Run(strconv.FormatBool(auto), func() {
			s.SetupTest()
			pt := paramtable.Get()
			s.Require().NoError(pt.Save(Params.DataCoordCfg.EnableAutoCompaction.Key, strconv.FormatBool(auto)))
			s.T().Cleanup(func() { pt.Reset(Params.DataCoordCfg.EnableAutoCompaction.Key) })
			s.Require().NoError(pt.Save(Params.DataCoordCfg.EnableSortCompaction.Key, "true"))
			s.T().Cleanup(func() { pt.Reset(Params.DataCoordCfg.EnableSortCompaction.Key) })
			m, err := meta.NewMemoryMeta(s.T())
			s.Require().NoError(err)
			segment := policy.GenTestSegmentInfo(s.testLabel, 900, datapb.SegmentLevel_L1, commonpb.SegmentState_Flushed)
			segment.IsInvisible = true
			segment.NumOfRows = 10
			s.Require().NoError(m.AddSegment(context.Background(), segment))
			group := meta.NewTestGroup()
			group.CollectionID, group.NewSegmentIDs, group.SupersededSegmentIDs = s.testLabel.CollectionID, []int64{900}, nil
			s.Require().NoError(m.AddSegmentChangeGroup(context.Background(), group))
			s.handler.(*meta.NMockHandler).EXPECT().GetCollection(mock.Anything, s.testLabel.CollectionID).
				Return(&meta.CollectionInfo{ID: s.testLabel.CollectionID, Schema: &schemapb.CollectionSchema{}}, nil)
			s.triggerManager = NewCompactionTriggerManager(meta.NewMockAllocator(s.T()), s.handler, s.inspector, m, nil, nil, nil, nil, s.versionManager)
			s.setIndexMeta(&index.IndexMeta{Indexes: make(map[UniqueID]map[UniqueID]*model.Index)})
			s.inspector.EXPECT().getCompactionTasksNum(mock.Anything).Return(0).Once()
			s.inspector.EXPECT().EnqueueCompaction(mock.MatchedBy(func(task *datapb.CompactionTask) bool {
				return task.GetType() == datapb.CompactionType_SortCompaction && len(task.GetInputSegments()) == 1 && task.GetInputSegments()[0] == 900
			})).Return(nil).Once()
			if auto {
				s.inspector.EXPECT().isFull().Return(true).Once()
			}
			s.triggerManager.handleTicker(context.Background(), SingleTicker)
		})
	}
}

func (s *CompactionTriggerManagerSuite) TestRequiredStreamingSchemaBypassesDisabledCleanup() {
	pt := paramtable.Get()
	key := Params.DataCoordCfg.BumpSchemaVersionCompactionEnabled.Key
	previous := Params.DataCoordCfg.BumpSchemaVersionCompactionEnabled.GetValue()
	s.Require().NoError(pt.Save(key, "false"))
	s.T().Cleanup(func() { pt.Save(key, previous) })
	m, err := meta.NewMemoryMeta(s.T())
	s.Require().NoError(err)
	collection := &meta.CollectionInfo{ID: 1, Schema: &schemapb.CollectionSchema{Version: 1}}
	m.AddCollection(collection)
	for _, id := range []int64{900, 901} {
		segment := policy.GenTestSegmentInfo(s.testLabel, id, datapb.SegmentLevel_L1, commonpb.SegmentState_Flushed)
		segment.NumOfRows, segment.StorageVersion, segment.IsSorted = 10, storage.StorageV3, true
		segment.ManifestPath = packed.MarshalManifestPath("/tmp/required-schema/insert_log/1/10", 1)
		segment.IsInvisible = id == 900
		s.Require().NoError(m.AddSegment(s.T().Context(), segment))
	}
	group := meta.NewTestGroup()
	group.CollectionID, group.NewSegmentIDs, group.SupersededSegmentIDs = 1, []int64{900}, nil
	group.Source, group.StreamingSegmentID = model.SegmentChangeSourceStreamingFlush, 900
	group.GroupID, group.SourceJobID, group.VChannel = 900, 900, s.testLabel.Channel
	s.Require().NoError(m.AddSegmentChangeGroup(s.T().Context(), group))
	s.handler.(*meta.NMockHandler).EXPECT().GetCollection(mock.Anything, int64(1)).Return(collection, nil)
	s.triggerManager = NewCompactionTriggerManager(meta.NewMockAllocator(s.T()), s.handler, s.inspector, m, nil, nil, nil, nil, s.versionManager)
	s.setIndexMeta(&index.IndexMeta{Indexes: make(map[UniqueID]map[UniqueID]*model.Index)})
	// No isFull expectation: mandatory preparation cannot depend on the
	// ordinary budget. The visible stale segment must remain opt-in cleanup.
	s.inspector.EXPECT().EnqueueCompaction(mock.MatchedBy(func(task *datapb.CompactionTask) bool {
		return task.GetType() == datapb.CompactionType_BumpSchemaVersionCompaction &&
			len(task.GetInputSegments()) == 1 && task.GetInputSegments()[0] == 900 && task.GetSchema().GetVersion() == 1
	})).Return(nil).Once()
	s.triggerManager.handleTicker(s.T().Context(), BumpSchemaVersionTicker)
}

func (s *CompactionTriggerManagerSuite) TestRequiredSchemaTargetBypassesDisabledCleanup() {
	pt := paramtable.Get()
	key := Params.DataCoordCfg.BumpSchemaVersionCompactionEnabled.Key
	previous := Params.DataCoordCfg.BumpSchemaVersionCompactionEnabled.GetValue()
	s.Require().NoError(pt.Save(key, "false"))
	s.T().Cleanup(func() { pt.Save(key, previous) })
	m, err := meta.NewMemoryMeta(s.T())
	s.Require().NoError(err)
	collection := &meta.CollectionInfo{ID: 1, Schema: &schemapb.CollectionSchema{Version: 1}}
	m.AddCollection(collection)
	m.PreparationSchema = func(context.Context, int64, *schemapb.CollectionSchema) (*schemapb.CollectionSchema, error) {
		return &schemapb.CollectionSchema{Version: 2}, nil
	}
	segment := policy.GenTestSegmentInfo(s.testLabel, 901, datapb.SegmentLevel_L1, commonpb.SegmentState_Flushed)
	segment.NumOfRows, segment.StorageVersion, segment.IsSorted = 10, storage.StorageV3, true
	segment.ManifestPath = packed.MarshalManifestPath("/tmp/required-schema/insert_log/1/10", 1)
	s.Require().NoError(m.AddSegment(s.T().Context(), segment))
	s.handler.(*meta.NMockHandler).EXPECT().GetCollection(mock.Anything, int64(1)).Return(collection, nil)
	s.triggerManager = NewCompactionTriggerManager(meta.NewMockAllocator(s.T()), s.handler, s.inspector, m, nil, nil, nil, nil, s.versionManager)
	s.setIndexMeta(&index.IndexMeta{Indexes: make(map[UniqueID]map[UniqueID]*model.Index)})
	s.inspector.EXPECT().EnqueueCompaction(mock.MatchedBy(func(task *datapb.CompactionTask) bool {
		return task.GetType() == datapb.CompactionType_BumpSchemaVersionCompaction &&
			len(task.GetInputSegments()) == 1 && task.GetInputSegments()[0] == 901 && task.GetSchema().GetVersion() == 2
	})).Return(nil).Once()
	s.triggerManager.handleTicker(s.T().Context(), BumpSchemaVersionTicker)
}

// Manual compaction is not capped: it never checks whether the inspector is full.
func (s *CompactionTriggerManagerSuite) TestManualTriggerIsNotCapped() {
	// One L0 segment per view, so the request yields three views.
	paramtable.Get().Save(Params.DataCoordCfg.LevelZeroCompactionTriggerDeltalogMaxNum.Key, "1")
	defer paramtable.Get().Reset(Params.DataCoordCfg.LevelZeroCompactionTriggerDeltalogMaxNum.Key)
	handler := meta.NewNMockHandler(s.T())
	handler.EXPECT().GetCollection(mock.Anything, mock.Anything).Return(&meta.CollectionInfo{}, nil)
	s.triggerManager.handler = handler
	s.mockAlloc.EXPECT().AllocID(mock.Anything).Return(19530, nil)
	// No isFull expectation is set, so a call would fail the test.
	s.inspector.EXPECT().EnqueueCompaction(mock.Anything).Return(nil).Times(3)

	_, err := s.triggerManager.ManualTrigger(context.Background(), &milvuspb.ManualCompactionRequest{
		CollectionID: s.testLabel.CollectionID,
		L0Compaction: true,
	})
	s.NoError(err)
}

func (s *CompactionTriggerManagerSuite) TestManualTriggerSkipExternal() {
	paramtable.Get().Save(paramtable.Get().DataCoordCfg.EnableTargetBasedCompaction.Key, "true")
	defer paramtable.Get().Reset(paramtable.Get().DataCoordCfg.EnableTargetBasedCompaction.Key)

	catalog, records, _, _ := targets.NewCompactionTargetTestCatalog(s.T())
	targetMeta, err := targets.NewCompactionTargetMeta(context.Background(), catalog)
	s.Require().NoError(err)
	s.setCompactionTargetMeta(targetMeta)

	handler := meta.NewNMockHandler(s.T())
	handler.EXPECT().GetCollection(mock.Anything, int64(1)).Return(&meta.CollectionInfo{
		ID: 1,
		Schema: &schemapb.CollectionSchema{
			ExternalSource: "s3://external",
			Fields: []*schemapb.FieldSchema{
				{
					FieldID:       1,
					Name:          "external_pk",
					DataType:      schemapb.DataType_Int64,
					ExternalField: "pk_col",
				},
			},
		},
	}, nil)
	s.triggerManager.handler = handler

	targetID, err := s.triggerManager.ManualTrigger(context.Background(), &milvuspb.ManualCompactionRequest{
		CollectionID: 1,
	})

	s.Error(err)
	s.Contains(err.Error(), "external collection")
	s.Zero(targetID)
	s.Empty(records)
}

func (s *CompactionTriggerManagerSuite) TestManualTriggerRecordsRewriteTargetWhenGuardEnabled() {
	paramtable.Get().Save(paramtable.Get().DataCoordCfg.EnableTargetBasedCompaction.Key, "true")
	defer paramtable.Get().Reset(paramtable.Get().DataCoordCfg.EnableTargetBasedCompaction.Key)

	catalog, records, _, _ := targets.NewCompactionTargetTestCatalog(s.T())
	targetMeta, err := targets.NewCompactionTargetMeta(context.Background(), catalog)
	s.Require().NoError(err)
	s.setCompactionTargetMeta(targetMeta)

	handler := meta.NewNMockHandler(s.T())
	handler.EXPECT().GetCollection(mock.Anything, s.testLabel.CollectionID).Return(&meta.CollectionInfo{}, nil)
	s.triggerManager.handler = handler
	s.mockAlloc.EXPECT().AllocID(mock.Anything).Return(int64(100), nil).Once()
	s.mockAlloc.EXPECT().AllocTimestamp(mock.Anything).Return(uint64(200), nil).Once()

	targetID, err := s.triggerManager.ManualTrigger(context.Background(), &milvuspb.ManualCompactionRequest{
		CollectionID: s.testLabel.CollectionID,
		SegmentIds:   []int64{20, 10},
	})

	s.Require().NoError(err)
	s.Equal(int64(100), targetID)
	record := records[100]
	s.Require().NotNil(record)
	s.Equal(datapb.TargetIntent_INTENT_REWRITE, record.GetIntent())
	s.Equal(datapb.TargetState_TARGET_STATE_ACTIVE, record.GetState())
	s.Equal(uint64(200), record.GetExpectedTS())
	s.Equal(uint64(200), record.GetActivatedAtTS())
	segmentIDs, ok := targets.CompactionTargetSegmentIDs(record)
	s.True(ok)
	s.Equal([]int64{10, 20}, segmentIDs)
}

func (s *CompactionTriggerManagerSuite) TestManualTriggerRejectsRewriteTargetWhenSnapshotBlocksCollection() {
	paramtable.Get().Save(paramtable.Get().DataCoordCfg.EnableTargetBasedCompaction.Key, "true")
	defer paramtable.Get().Reset(paramtable.Get().DataCoordCfg.EnableTargetBasedCompaction.Key)

	catalog, records, _, _ := targets.NewCompactionTargetTestCatalog(s.T())
	targetMeta, err := targets.NewCompactionTargetMeta(context.Background(), catalog)
	s.Require().NoError(err)
	s.setCompactionTargetMeta(targetMeta)
	snapshotMeta := snapshot.CreateTestSnapshotMetaLoaded(s.T())
	s.meta.CompactionProtection = snapshotMeta
	snapshotMeta.SetSnapshotPending(s.testLabel.CollectionID)

	handler := meta.NewNMockHandler(s.T())
	handler.EXPECT().GetCollection(mock.Anything, s.testLabel.CollectionID).Return(&meta.CollectionInfo{}, nil)
	s.triggerManager.handler = handler

	targetID, err := s.triggerManager.ManualTrigger(context.Background(), &milvuspb.ManualCompactionRequest{
		CollectionID: s.testLabel.CollectionID,
	})

	s.ErrorIs(err, merr.ErrCompactionBlocked)
	s.Zero(targetID)
	s.Empty(records)
}

func (s *CompactionTriggerManagerSuite) TestGetExpectedSegmentSize() {
	var (
		collectionID = int64(1000)
		fieldID      = int64(2000)
		indexID      = int64(3000)
	)
	paramtable.Get().Save(paramtable.Get().DataCoordCfg.SegmentMaxSize.Key, strconv.Itoa(100))
	defer paramtable.Get().Reset(paramtable.Get().DataCoordCfg.SegmentMaxSize.Key)

	paramtable.Get().Save(paramtable.Get().DataCoordCfg.DiskSegmentMaxSize.Key, strconv.Itoa(200))
	defer paramtable.Get().Reset(paramtable.Get().DataCoordCfg.DiskSegmentMaxSize.Key)

	s.triggerManager.meta = &meta.Meta{}
	s.setIndexMeta(&index.IndexMeta{
		Indexes: map[UniqueID]map[UniqueID]*model.Index{
			collectionID: {
				indexID + 1: &model.Index{
					CollectionID: collectionID,
					FieldID:      fieldID + 1,
					IndexID:      indexID + 1,
					IndexName:    "",
					IsDeleted:    false,
					CreateTime:   0,
					TypeParams:   nil,
					IndexParams: []*commonpb.KeyValuePair{
						{Key: common.IndexTypeKey, Value: "DISKANN"},
					},
					IsAutoIndex:     false,
					UserIndexParams: nil,
				},
				indexID + 2: &model.Index{
					CollectionID: collectionID,
					FieldID:      fieldID + 2,
					IndexID:      indexID + 2,
					IndexName:    "",
					IsDeleted:    false,
					CreateTime:   0,
					TypeParams:   nil,
					IndexParams: []*commonpb.KeyValuePair{
						{Key: common.IndexTypeKey, Value: "DISKANN"},
					},
					IsAutoIndex:     false,
					UserIndexParams: nil,
				},
			},
		},
	})

	s.Run("all DISKANN", func() {
		collection := &meta.CollectionInfo{
			ID: collectionID,
			Schema: &schemapb.CollectionSchema{
				Name:        "coll1",
				Description: "",
				Fields: []*schemapb.FieldSchema{
					{FieldID: fieldID, Name: "field0", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
					{FieldID: fieldID + 1, Name: "field1", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "8"}}},
					{FieldID: fieldID + 2, Name: "field2", DataType: schemapb.DataType_Float16Vector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "8"}}},
				},
				EnableDynamicField: false,
				Properties:         nil,
			},
		}

		s.Equal(int64(200*1024*1024), policy.GetExpectedSegmentSize(s.triggerManager.indexMeta, collection.ID, collection.Schema))
	})

	s.Run("HNSW & DISKANN", func() {
		s.triggerManager.meta = &meta.Meta{}
		s.setIndexMeta(&index.IndexMeta{
			Indexes: map[UniqueID]map[UniqueID]*model.Index{
				collectionID: {
					indexID + 1: &model.Index{
						CollectionID: collectionID,
						FieldID:      fieldID + 1,
						IndexID:      indexID + 1,
						IndexName:    "",
						IsDeleted:    false,
						CreateTime:   0,
						TypeParams:   nil,
						IndexParams: []*commonpb.KeyValuePair{
							{Key: common.IndexTypeKey, Value: "HNSW"},
						},
						IsAutoIndex:     false,
						UserIndexParams: nil,
					},
					indexID + 2: &model.Index{
						CollectionID: collectionID,
						FieldID:      fieldID + 2,
						IndexID:      indexID + 2,
						IndexName:    "",
						IsDeleted:    false,
						CreateTime:   0,
						TypeParams:   nil,
						IndexParams: []*commonpb.KeyValuePair{
							{Key: common.IndexTypeKey, Value: "DISKANN"},
						},
						IsAutoIndex:     false,
						UserIndexParams: nil,
					},
				},
			},
		})
		collection := &meta.CollectionInfo{
			ID: collectionID,
			Schema: &schemapb.CollectionSchema{
				Name:        "coll1",
				Description: "",
				Fields: []*schemapb.FieldSchema{
					{FieldID: fieldID, Name: "field0", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
					{FieldID: fieldID + 1, Name: "field1", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "8"}}},
					{FieldID: fieldID + 2, Name: "field2", DataType: schemapb.DataType_Float16Vector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "8"}}},
				},
				EnableDynamicField: false,
				Properties:         nil,
			},
		}

		s.Equal(int64(100*1024*1024), policy.GetExpectedSegmentSize(s.triggerManager.indexMeta, collection.ID, collection.Schema))
	})

	s.Run("some vector has no index", func() {
		s.triggerManager.meta = &meta.Meta{}
		s.setIndexMeta(&index.IndexMeta{
			Indexes: map[UniqueID]map[UniqueID]*model.Index{
				collectionID: {
					indexID + 1: &model.Index{
						CollectionID: collectionID,
						FieldID:      fieldID + 1,
						IndexID:      indexID + 1,
						IndexName:    "",
						IsDeleted:    false,
						CreateTime:   0,
						TypeParams:   nil,
						IndexParams: []*commonpb.KeyValuePair{
							{Key: common.IndexTypeKey, Value: "HNSW"},
						},
						IsAutoIndex:     false,
						UserIndexParams: nil,
					},
				},
			},
		})
		collection := &meta.CollectionInfo{
			ID: collectionID,
			Schema: &schemapb.CollectionSchema{
				Name:        "coll1",
				Description: "",
				Fields: []*schemapb.FieldSchema{
					{FieldID: fieldID, Name: "field0", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
					{FieldID: fieldID + 1, Name: "field1", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "8"}}},
					{FieldID: fieldID + 2, Name: "field2", DataType: schemapb.DataType_Float16Vector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "8"}}},
				},
				EnableDynamicField: false,
				Properties:         nil,
			},
		}

		s.Equal(int64(100*1024*1024), policy.GetExpectedSegmentSize(s.triggerManager.indexMeta, collection.ID, collection.Schema))
	})
}

func (s *CompactionTriggerManagerSuite) TestManualTriggerL0Compaction() {
	handler := meta.NewNMockHandler(s.T())
	handler.EXPECT().GetCollection(mock.Anything, mock.Anything).Return(&meta.CollectionInfo{}, nil)
	s.triggerManager.handler = handler

	collSegs := s.meta.GetCompactableSegmentGroupByCollection()
	segments, found := collSegs[1]
	s.Require().True(found)

	levelZeroSegments := lo.Filter(segments, func(info *meta.SegmentInfo, _ int) bool {
		return info.GetLevel() == datapb.SegmentLevel_L0
	})
	s.Require().NotEmpty(levelZeroSegments)

	// Mock allocator for trigger ID
	s.mockAlloc.EXPECT().AllocID(mock.Anything).Return(int64(12345), nil)
	s.mockAlloc.EXPECT().AllocID(mock.Anything).Return(int64(19530), nil).Maybe()

	// Mock inspector to expect compaction enqueue
	s.inspector.EXPECT().EnqueueCompaction(mock.Anything).
		RunAndReturn(func(task *datapb.CompactionTask) error {
			s.EqualValues(19530, task.GetTriggerID())
			s.Equal(s.testLabel.CollectionID, task.GetCollectionID())
			s.Equal(s.testLabel.PartitionID, task.GetPartitionID())
			s.Equal(s.testLabel.Channel, task.GetChannel())
			s.Equal(datapb.CompactionType_Level0DeleteCompaction, task.GetType())

			expectedSegs := []int64{100, 101, 102}
			s.ElementsMatch(expectedSegs, task.GetInputSegments())
			return nil
		}).Return(nil).Once()

	// Test L0 manual trigger
	triggerID, err := s.triggerManager.ManualTrigger(context.Background(), &milvuspb.ManualCompactionRequest{
		CollectionID: s.testLabel.CollectionID,
		L0Compaction: true,
	})
	s.NoError(err)
	s.Equal(int64(12345), triggerID)
}

func (s *CompactionTriggerManagerSuite) TestManualTriggerInvalidParams() {
	// Test with both clustering and L0 compaction false
	handler := meta.NewNMockHandler(s.T())
	handler.EXPECT().GetCollection(mock.Anything, mock.Anything).Return(&meta.CollectionInfo{}, nil)
	s.triggerManager.handler = handler
	triggerID, err := s.triggerManager.ManualTrigger(context.Background(), &milvuspb.ManualCompactionRequest{
		CollectionID: s.testLabel.CollectionID,
	})
	s.NoError(err)
	s.Equal(int64(0), triggerID)
}

func (s *CompactionTriggerManagerSuite) TestSubmitSingleViewToScheduler() {
	makeMixView := func(segments []*view.SegmentView) *policy.MixSegmentView {
		return &policy.MixSegmentView{
			Label:         s.testLabel,
			Segments:      segments,
			CollectionTTL: 100,
			TriggerID:     1001,
		}
	}

	s.Run("mix compaction allocates estimated result segments", func() {
		s.SetupTest()
		pt := paramtable.Get()
		pt.Save(pt.DataCoordCfg.CompactionPreAllocateIDExpansionFactor.Key, "1")
		defer pt.Reset(pt.DataCoordCfg.CompactionPreAllocateIDExpansionFactor.Key)
		pt.Save(pt.DataCoordCfg.SegmentMaxSize.Key, "100")
		defer pt.Reset(pt.DataCoordCfg.SegmentMaxSize.Key)

		s.setIndexMeta(&index.IndexMeta{Indexes: make(map[UniqueID]map[UniqueID]*model.Index)})
		collectionSchema := &schemapb.CollectionSchema{
			Name: "test_coll",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 1, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 100, Name: "vec", DataType: schemapb.DataType_FloatVector},
			},
		}
		handler := meta.NewNMockHandler(s.T())
		handler.EXPECT().GetCollection(mock.Anything, s.testLabel.CollectionID).
			Return(&meta.CollectionInfo{ID: s.testLabel.CollectionID, Schema: collectionSchema}, nil).Once()
		s.triggerManager.handler = handler

		const (
			startID = int64(500)
			endID   = int64(504)
			planID  = int64(503)
		)
		s.mockAlloc.EXPECT().AllocN(int64(4)).Return(startID, endID, nil).Once()
		s.inspector.EXPECT().EnqueueCompaction(mock.Anything).
			RunAndReturn(func(task *datapb.CompactionTask) error {
				s.EqualValues(planID, task.GetPlanID())
				s.EqualValues(1001, task.GetTriggerID())
				s.Equal(datapb.CompactionType_MixCompaction, task.GetType())
				s.Equal(s.testLabel.CollectionID, task.GetCollectionID())
				s.Equal(s.testLabel.PartitionID, task.GetPartitionID())
				s.Equal(s.testLabel.Channel, task.GetChannel())
				s.Equal(collectionSchema, task.GetSchema())
				s.ElementsMatch([]int64{200, 201}, task.GetInputSegments())
				s.EqualValues(300, task.GetTotalRows())
				s.Equal(&datapb.IDRange{Begin: startID, End: planID}, task.GetPreAllocatedSegmentIDs())
				s.Equal(task.GetStartTime(), task.GetLastStateStartTime())
				return nil
			}).Return(nil).Once()

		cv := makeMixView([]*view.SegmentView{
			{ID: 200, Label: s.testLabel, NumOfRows: 100, Size: 150 * 1024 * 1024},
			{ID: 201, Label: s.testLabel, NumOfRows: 200, Size: 150 * 1024 * 1024},
		})
		s.triggerManager.SubmitSingleViewToScheduler(context.Background(), cv, policy.TriggerTypeSingle)
	})

	s.Run("sort compaction allocates estimated result segments", func() {
		s.SetupTest()
		pt := paramtable.Get()
		pt.Save(pt.DataCoordCfg.CompactionPreAllocateIDExpansionFactor.Key, "1")
		defer pt.Reset(pt.DataCoordCfg.CompactionPreAllocateIDExpansionFactor.Key)
		pt.Save(pt.DataCoordCfg.SegmentMaxSize.Key, "100")
		defer pt.Reset(pt.DataCoordCfg.SegmentMaxSize.Key)

		s.setIndexMeta(&index.IndexMeta{Indexes: make(map[UniqueID]map[UniqueID]*model.Index)})
		collectionSchema := &schemapb.CollectionSchema{
			Name: "test_coll",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 1, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 100, Name: "vec", DataType: schemapb.DataType_FloatVector},
			},
		}
		handler := meta.NewNMockHandler(s.T())
		handler.EXPECT().GetCollection(mock.Anything, s.testLabel.CollectionID).
			Return(&meta.CollectionInfo{ID: s.testLabel.CollectionID, Schema: collectionSchema}, nil).Once()
		s.triggerManager.handler = handler

		const (
			startID = int64(600)
			endID   = int64(604)
			planID  = int64(603)
		)
		s.mockAlloc.EXPECT().AllocN(int64(4)).Return(startID, endID, nil).Once()
		s.inspector.EXPECT().EnqueueCompaction(mock.Anything).
			RunAndReturn(func(task *datapb.CompactionTask) error {
				s.Equal(datapb.CompactionType_SortCompaction, task.GetType())
				s.Equal(&datapb.IDRange{Begin: startID, End: planID}, task.GetPreAllocatedSegmentIDs())
				return nil
			}).Return(nil).Once()

		cv := makeMixView([]*view.SegmentView{
			{ID: 200, Label: s.testLabel, NumOfRows: 100, Size: 300 * 1024 * 1024},
		})
		s.triggerManager.SubmitSingleViewToScheduler(context.Background(), cv, policy.TriggerTypeSort)
	})

	s.Run("storage version upgrade keeps size based estimation", func() {
		s.SetupTest()
		pt := paramtable.Get()
		pt.Save(pt.DataCoordCfg.CompactionPreAllocateIDExpansionFactor.Key, "1")
		defer pt.Reset(pt.DataCoordCfg.CompactionPreAllocateIDExpansionFactor.Key)
		pt.Save(pt.DataCoordCfg.SegmentMaxSize.Key, "100")
		defer pt.Reset(pt.DataCoordCfg.SegmentMaxSize.Key)

		s.setIndexMeta(&index.IndexMeta{Indexes: make(map[UniqueID]map[UniqueID]*model.Index)})
		collectionSchema := &schemapb.CollectionSchema{
			Name: "test_coll",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 1, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 100, Name: "vec", DataType: schemapb.DataType_FloatVector},
			},
		}
		handler := meta.NewNMockHandler(s.T())
		handler.EXPECT().GetCollection(mock.Anything, s.testLabel.CollectionID).
			Return(&meta.CollectionInfo{ID: s.testLabel.CollectionID, Schema: collectionSchema}, nil).Once()
		s.triggerManager.handler = handler

		const (
			startID = int64(700)
			endID   = int64(704)
			planID  = int64(703)
		)
		s.mockAlloc.EXPECT().AllocN(int64(4)).Return(startID, endID, nil).Once()
		s.inspector.EXPECT().EnqueueCompaction(mock.Anything).
			RunAndReturn(func(task *datapb.CompactionTask) error {
				s.Equal(datapb.CompactionType_MixCompaction, task.GetType())
				s.Equal(&datapb.IDRange{Begin: startID, End: planID}, task.GetPreAllocatedSegmentIDs())
				return nil
			}).Return(nil).Once()

		cv := makeMixView([]*view.SegmentView{
			{ID: 200, Label: s.testLabel, NumOfRows: 100, Size: 300 * 1024 * 1024},
		})
		s.triggerManager.SubmitSingleViewToScheduler(context.Background(), cv, policy.TriggerTypeStorageVersionUpgrade)
	})
}

func (s *CompactionTriggerManagerSuite) TestSubmitClusteringViewToScheduler() {
	s.SetupTest()
	pt := paramtable.Get()
	pt.Save(pt.DataCoordCfg.CompactionPreAllocateIDExpansionFactor.Key, "2")
	defer pt.Reset(pt.DataCoordCfg.CompactionPreAllocateIDExpansionFactor.Key)
	pt.Save(pt.DataCoordCfg.SegmentMaxSize.Key, "100")
	defer pt.Reset(pt.DataCoordCfg.SegmentMaxSize.Key)
	pt.Save(pt.DataCoordCfg.ClusteringCompactionPreferSegmentSizeRatio.Key, "1")
	defer pt.Reset(pt.DataCoordCfg.ClusteringCompactionPreferSegmentSizeRatio.Key)

	s.setIndexMeta(&index.IndexMeta{Indexes: make(map[UniqueID]map[UniqueID]*model.Index)})
	clusteringKey := &schemapb.FieldSchema{FieldID: 2, Name: "cluster_key", DataType: schemapb.DataType_Int64, IsClusteringKey: true}
	collectionSchema := &schemapb.CollectionSchema{
		Name: "test_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 1, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			clusteringKey,
			{FieldID: 100, Name: "vec", DataType: schemapb.DataType_FloatVector},
		},
	}
	handler := meta.NewNMockHandler(s.T())
	handler.EXPECT().GetCollection(mock.Anything, s.testLabel.CollectionID).
		Return(&meta.CollectionInfo{ID: s.testLabel.CollectionID, Schema: collectionSchema}, nil).Once()
	s.triggerManager.handler = handler

	const (
		startID       = int64(800)
		segmentIDEnd  = int64(806)
		planID        = int64(806)
		analyzeTaskID = int64(807)
		endID         = int64(808)
	)
	s.mockAlloc.EXPECT().AllocN(int64(8)).Return(startID, endID, nil).Once()
	s.inspector.EXPECT().EnqueueCompaction(mock.Anything).
		RunAndReturn(func(task *datapb.CompactionTask) error {
			s.Equal(datapb.CompactionType_ClusteringCompaction, task.GetType())
			s.EqualValues(planID, task.GetPlanID())
			s.EqualValues(analyzeTaskID, task.GetAnalyzeTaskID())
			s.Equal(&datapb.IDRange{Begin: startID, End: segmentIDEnd}, task.GetPreAllocatedSegmentIDs())
			s.Equal(task.GetStartTime(), task.GetLastStateStartTime())
			return nil
		}).Return(nil).Once()

	cv := &policy.ClusteringSegmentsView{
		Label:              s.testLabel,
		Segments:           []*view.SegmentView{{ID: 200, Label: s.testLabel, NumOfRows: 100, Size: 150 * 1024 * 1024}, {ID: 201, Label: s.testLabel, NumOfRows: 200, Size: 150 * 1024 * 1024}},
		ClusteringKeyField: clusteringKey,
		CollectionTTL:      100,
		TriggerID:          1001,
	}
	s.triggerManager.SubmitClusteringViewToScheduler(context.Background(), cv)
}

func (s *CompactionTriggerManagerSuite) TestSubmitForceMergeViewToScheduler() {
	s.SetupTest()
	pt := paramtable.Get()
	pt.Save(pt.DataCoordCfg.CompactionPreAllocateIDExpansionFactor.Key, "1")
	defer pt.Reset(pt.DataCoordCfg.CompactionPreAllocateIDExpansionFactor.Key)

	collectionSchema := &schemapb.CollectionSchema{
		Name: "test_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 1, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		},
	}
	handler := meta.NewNMockHandler(s.T())
	handler.EXPECT().GetCollection(mock.Anything, s.testLabel.CollectionID).
		Return(&meta.CollectionInfo{ID: s.testLabel.CollectionID, Schema: collectionSchema}, nil).Once()
	s.triggerManager.handler = handler

	const (
		startID      = int64(500)
		segmentIDEnd = int64(502)
		planID       = int64(502)
		endID        = int64(503)
	)
	s.mockAlloc.EXPECT().AllocN(int64(3)).Return(startID, endID, nil).Once()
	s.inspector.EXPECT().EnqueueCompaction(mock.Anything).
		RunAndReturn(func(task *datapb.CompactionTask) error {
			s.EqualValues(planID, task.GetPlanID())
			s.Equal(datapb.CompactionType_MixCompaction, task.GetType())
			s.Equal(&datapb.IDRange{Begin: startID, End: segmentIDEnd}, task.GetPreAllocatedSegmentIDs())
			return nil
		}).Return(nil).Once()

	segment := view.NewForceMergePlanningSegment(200, 150*1024*1024)
	segment.NumOfRows = 100
	cv := &view.ForceMergeSegmentView{
		Label:              s.testLabel,
		Segments:           []*meta.SegmentInfo{segment},
		TriggerID:          1001,
		TargetSegmentSize:  100 * 1024 * 1024,
		TargetSegmentCount: 999,
	}
	s.triggerManager.SubmitForceMergeViewToScheduler(context.Background(), cv)
}

func (s *CompactionTriggerManagerSuite) TestSubmitViewToSchedulerDefensiveReturns() {
	makeCollectionSchema := func(external bool) *schemapb.CollectionSchema {
		field := &schemapb.FieldSchema{FieldID: 1, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}
		if external {
			field.ExternalField = "pk_col"
		}
		return &schemapb.CollectionSchema{
			Name:   "test_coll",
			Fields: []*schemapb.FieldSchema{field},
		}
	}

	makeMixView := func() *policy.MixSegmentView {
		return &policy.MixSegmentView{
			Label:         s.testLabel,
			Segments:      []*view.SegmentView{{ID: 200, Label: s.testLabel, NumOfRows: 100, Size: 150 * 1024 * 1024}},
			CollectionTTL: 100,
			TriggerID:     1001,
		}
	}

	makeClusteringView := func(clusteringKey *schemapb.FieldSchema) *policy.ClusteringSegmentsView {
		return &policy.ClusteringSegmentsView{
			Label:              s.testLabel,
			Segments:           []*view.SegmentView{{ID: 200, Label: s.testLabel, NumOfRows: 100, Size: 150 * 1024 * 1024}},
			ClusteringKeyField: clusteringKey,
			CollectionTTL:      100,
			TriggerID:          1001,
		}
	}

	makeForceMergeView := func() *view.ForceMergeSegmentView {
		segment := view.NewForceMergePlanningSegment(200, 150*1024*1024)
		segment.NumOfRows = 100
		return &view.ForceMergeSegmentView{
			Label:              s.testLabel,
			Segments:           []*meta.SegmentInfo{segment},
			TriggerID:          1001,
			TargetSegmentSize:  100 * 1024 * 1024,
			TargetSegmentCount: 999,
		}
	}

	s.Run("single GetCollection error returns before allocation", func() {
		s.SetupTest()
		handler := meta.NewNMockHandler(s.T())
		handler.EXPECT().GetCollection(mock.Anything, s.testLabel.CollectionID).
			Return(nil, errors.New("get collection error")).Once()
		s.triggerManager.handler = handler

		s.triggerManager.SubmitSingleViewToScheduler(context.Background(), makeMixView(), policy.TriggerTypeSingle)
	})

	s.Run("single AllocN error returns before enqueue", func() {
		s.SetupTest()
		s.setIndexMeta(&index.IndexMeta{Indexes: make(map[UniqueID]map[UniqueID]*model.Index)})
		handler := meta.NewNMockHandler(s.T())
		handler.EXPECT().GetCollection(mock.Anything, s.testLabel.CollectionID).
			Return(&meta.CollectionInfo{ID: s.testLabel.CollectionID, Schema: makeCollectionSchema(false)}, nil).Once()
		s.triggerManager.handler = handler
		s.mockAlloc.EXPECT().AllocN(mock.Anything).Return(int64(0), int64(0), errors.New("alloc error")).Once()

		s.triggerManager.SubmitSingleViewToScheduler(context.Background(), makeMixView(), policy.TriggerTypeSingle)
	})

	s.Run("clustering GetCollection error returns before allocation", func() {
		s.SetupTest()
		clusteringKey := &schemapb.FieldSchema{FieldID: 2, Name: "cluster_key", DataType: schemapb.DataType_Int64, IsClusteringKey: true}
		handler := meta.NewNMockHandler(s.T())
		handler.EXPECT().GetCollection(mock.Anything, s.testLabel.CollectionID).
			Return(nil, errors.New("get collection error")).Once()
		s.triggerManager.handler = handler

		s.triggerManager.SubmitClusteringViewToScheduler(context.Background(), makeClusteringView(clusteringKey))
	})

	s.Run("clustering AllocN error returns before enqueue", func() {
		s.SetupTest()
		s.setIndexMeta(&index.IndexMeta{Indexes: make(map[UniqueID]map[UniqueID]*model.Index)})
		clusteringKey := &schemapb.FieldSchema{FieldID: 2, Name: "cluster_key", DataType: schemapb.DataType_Int64, IsClusteringKey: true}
		collectionSchema := makeCollectionSchema(false)
		collectionSchema.Fields = append(collectionSchema.Fields, clusteringKey)
		handler := meta.NewNMockHandler(s.T())
		handler.EXPECT().GetCollection(mock.Anything, s.testLabel.CollectionID).
			Return(&meta.CollectionInfo{ID: s.testLabel.CollectionID, Schema: collectionSchema}, nil).Once()
		s.triggerManager.handler = handler
		s.mockAlloc.EXPECT().AllocN(mock.Anything).Return(int64(0), int64(0), errors.New("alloc error")).Once()

		s.triggerManager.SubmitClusteringViewToScheduler(context.Background(), makeClusteringView(clusteringKey))
	})

	s.Run("force merge GetCollection error returns before allocation", func() {
		s.SetupTest()
		handler := meta.NewNMockHandler(s.T())
		handler.EXPECT().GetCollection(mock.Anything, s.testLabel.CollectionID).
			Return(nil, errors.New("get collection error")).Once()
		s.triggerManager.handler = handler

		s.triggerManager.SubmitForceMergeViewToScheduler(context.Background(), makeForceMergeView())
	})

	s.Run("force merge nil collection returns before allocation", func() {
		s.SetupTest()
		handler := meta.NewNMockHandler(s.T())
		handler.EXPECT().GetCollection(mock.Anything, s.testLabel.CollectionID).Return(nil, nil).Once()
		s.triggerManager.handler = handler

		s.triggerManager.SubmitForceMergeViewToScheduler(context.Background(), makeForceMergeView())
	})

	s.Run("force merge external collection returns before allocation", func() {
		s.SetupTest()
		handler := meta.NewNMockHandler(s.T())
		handler.EXPECT().GetCollection(mock.Anything, s.testLabel.CollectionID).
			Return(&meta.CollectionInfo{ID: s.testLabel.CollectionID, Schema: makeCollectionSchema(true)}, nil).Once()
		s.triggerManager.handler = handler

		s.triggerManager.SubmitForceMergeViewToScheduler(context.Background(), makeForceMergeView())
	})

	s.Run("force merge AllocN error returns before enqueue", func() {
		s.SetupTest()
		handler := meta.NewNMockHandler(s.T())
		handler.EXPECT().GetCollection(mock.Anything, s.testLabel.CollectionID).
			Return(&meta.CollectionInfo{ID: s.testLabel.CollectionID, Schema: makeCollectionSchema(false)}, nil).Once()
		s.triggerManager.handler = handler
		s.mockAlloc.EXPECT().AllocN(mock.Anything).Return(int64(0), int64(0), errors.New("alloc error")).Once()

		s.triggerManager.SubmitForceMergeViewToScheduler(context.Background(), makeForceMergeView())
	})
}

func (s *CompactionTriggerManagerSuite) TestSubmitBumpSchemaVersionViewToScheduler() {
	Params.Save(Params.DataCoordCfg.CompactionPreAllocateIDExpansionFactor.Key, "1")
	defer Params.Reset(Params.DataCoordCfg.CompactionPreAllocateIDExpansionFactor.Key)
	Params.Save(Params.DataCoordCfg.SegmentMaxSize.Key, "100")
	defer Params.Reset(Params.DataCoordCfg.SegmentMaxSize.Key)
	Params.Save(Params.DataCoordCfg.DiskSegmentMaxSize.Key, "100")
	defer Params.Reset(Params.DataCoordCfg.DiskSegmentMaxSize.Key)

	collectionSchema := &schemapb.CollectionSchema{
		Name: "test_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 1, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		},
		Functions: []*schemapb.FunctionSchema{
			{Name: "bm25_fn", Type: schemapb.FunctionType_BM25, OutputFieldIds: []int64{100}},
		},
	}
	makeBumpSchemaVersionView := func(triggerID int64) *policy.BumpSchemaVersionView {
		segView := &view.SegmentView{
			ID:        200,
			Label:     s.testLabel,
			NumOfRows: 1000,
			Size:      300 * 1024 * 1024,
		}
		return &policy.BumpSchemaVersionView{
			Label:     s.testLabel,
			Segments:  []*view.SegmentView{segView},
			TriggerID: triggerID,
			Schema:    collectionSchema,
		}
	}

	s.Run("AllocN fails", func() {
		s.SetupTest()
		s.setIndexMeta(&index.IndexMeta{Indexes: make(map[UniqueID]map[UniqueID]*model.Index)})
		handler := meta.NewNMockHandler(s.T())
		handler.EXPECT().GetCollection(mock.Anything, s.testLabel.CollectionID).
			Return(&meta.CollectionInfo{ID: s.testLabel.CollectionID, Schema: collectionSchema}, nil).Once()
		s.triggerManager.handler = handler
		s.mockAlloc.EXPECT().AllocN(int64(4)).Return(int64(0), int64(0), errors.New("alloc error")).Once()
		cv := makeBumpSchemaVersionView(111)
		s.triggerManager.SubmitBumpSchemaVersionViewToScheduler(context.Background(), cv)
	})

	s.Run("GetCollection fails", func() {
		s.SetupTest()
		handler := meta.NewNMockHandler(s.T())
		handler.EXPECT().GetCollection(mock.Anything, s.testLabel.CollectionID).
			Return(nil, errors.New("get collection error")).Once()
		s.triggerManager.handler = handler

		cv := makeBumpSchemaVersionView(111)
		s.triggerManager.SubmitBumpSchemaVersionViewToScheduler(context.Background(), cv)
	})

	s.Run("collection is nil", func() {
		s.SetupTest()
		handler := meta.NewNMockHandler(s.T())
		handler.EXPECT().GetCollection(mock.Anything, s.testLabel.CollectionID).
			Return(nil, nil).Once()
		s.triggerManager.handler = handler

		cv := makeBumpSchemaVersionView(111)
		s.triggerManager.SubmitBumpSchemaVersionViewToScheduler(context.Background(), cv)
	})

	s.Run("collection is external", func() {
		s.SetupTest()
		handler := meta.NewNMockHandler(s.T())
		handler.EXPECT().GetCollection(mock.Anything, s.testLabel.CollectionID).
			Return(&meta.CollectionInfo{
				ID: s.testLabel.CollectionID,
				// IsExternal() checks for fields with ExternalField set, not Schema.ExternalSource.
				Schema: &schemapb.CollectionSchema{
					Fields: []*schemapb.FieldSchema{
						{FieldID: 1, Name: "ext_field", ExternalField: "s3://bucket/external"},
					},
				},
			}, nil).Once()
		s.triggerManager.handler = handler

		cv := makeBumpSchemaVersionView(111)
		s.triggerManager.SubmitBumpSchemaVersionViewToScheduler(context.Background(), cv)
	})

	s.Run("view is not BumpSchemaVersionView", func() {
		s.SetupTest()

		// Use LevelZeroCompactionView which is NOT a *BumpSchemaVersionView.
		nonBumpSchemaVersionView := &view.LevelZeroCompactionView{
			Label:      s.testLabel,
			L0Segments: []*view.SegmentView{},
		}
		s.triggerManager.SubmitBumpSchemaVersionViewToScheduler(context.Background(), nonBumpSchemaVersionView)
	})

	s.Run("enqueueCompaction fails", func() {
		s.SetupTest()
		s.setIndexMeta(&index.IndexMeta{Indexes: make(map[UniqueID]map[UniqueID]*model.Index)})
		const (
			startID   = int64(504)
			endID     = int64(508)
			triggerID = int64(999)
		)
		s.mockAlloc.EXPECT().AllocN(int64(4)).Return(startID, endID, nil).Once()
		handler := meta.NewNMockHandler(s.T())
		handler.EXPECT().GetCollection(mock.Anything, s.testLabel.CollectionID).
			Return(&meta.CollectionInfo{
				ID:     s.testLabel.CollectionID,
				Schema: collectionSchema,
			}, nil).Once()
		s.triggerManager.handler = handler
		s.inspector.EXPECT().EnqueueCompaction(mock.Anything).Return(errors.New("enqueue error")).Once()

		cv := makeBumpSchemaVersionView(triggerID)
		s.triggerManager.SubmitBumpSchemaVersionViewToScheduler(context.Background(), cv)
	})

	s.Run("success", func() {
		s.SetupTest()
		s.setIndexMeta(&index.IndexMeta{Indexes: make(map[UniqueID]map[UniqueID]*model.Index)})
		const (
			startID   = int64(600)
			endID     = int64(604)
			planID    = int64(603)
			triggerID = int64(1001)
		)
		s.mockAlloc.EXPECT().AllocN(int64(4)).Return(startID, endID, nil).Once()
		handler := meta.NewNMockHandler(s.T())
		handler.EXPECT().GetCollection(mock.Anything, s.testLabel.CollectionID).
			Return(&meta.CollectionInfo{
				ID:     s.testLabel.CollectionID,
				Schema: collectionSchema,
				Properties: []*commonpb.KeyValuePair{
					{Key: common.CollectionTTLConfigKey, Value: "3600"},
				},
			}, nil).Once()
		s.triggerManager.handler = handler
		s.inspector.EXPECT().EnqueueCompaction(mock.Anything).
			RunAndReturn(func(task *datapb.CompactionTask) error {
				s.EqualValues(planID, task.GetPlanID())
				s.EqualValues(triggerID, task.GetTriggerID())
				s.Equal(datapb.CompactionType_BumpSchemaVersionCompaction, task.GetType())
				s.Equal(s.testLabel.CollectionID, task.GetCollectionID())
				s.Equal(s.testLabel.PartitionID, task.GetPartitionID())
				s.Equal(s.testLabel.Channel, task.GetChannel())
				s.Equal(collectionSchema, task.GetSchema())
				s.ElementsMatch([]int64{200}, task.GetInputSegments())
				s.Empty(task.GetResultSegments())
				s.NotZero(task.GetStartTime())
				s.NotZero(task.GetLastStateStartTime())
				s.NotNil(task.GetPreAllocatedSegmentIDs())
				s.EqualValues(startID, task.GetPreAllocatedSegmentIDs().GetBegin())
				s.EqualValues(planID, task.GetPreAllocatedSegmentIDs().GetEnd())
				s.EqualValues(time.Hour.Nanoseconds(), task.GetCollectionTtl())
				return nil
			}).Once()

		cv := makeBumpSchemaVersionView(triggerID)
		s.triggerManager.SubmitBumpSchemaVersionViewToScheduler(context.Background(), cv)
	})

	s.Run("policy to submit keeps frozen schema", func() {
		s.SetupTest()
		s.setIndexMeta(&index.IndexMeta{Indexes: make(map[UniqueID]map[UniqueID]*model.Index)})
		const (
			startID   = int64(601)
			endID     = int64(605)
			planID    = int64(604)
			triggerID = int64(1002)
		)
		frozenSchema := &schemapb.CollectionSchema{
			Name:    "test_coll",
			Version: 2,
			Fields:  []*schemapb.FieldSchema{{FieldID: 1, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}},
		}
		liveSchema := &schemapb.CollectionSchema{
			Name:    "test_coll",
			Version: 3,
			Fields:  []*schemapb.FieldSchema{{FieldID: 1, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}},
		}
		s.mockAlloc.EXPECT().AllocN(int64(4)).Return(startID, endID, nil).Once()
		handler := meta.NewNMockHandler(s.T())
		handler.EXPECT().GetCollection(mock.Anything, s.testLabel.CollectionID).
			Return(&meta.CollectionInfo{ID: s.testLabel.CollectionID, Schema: liveSchema}, nil).Once()
		s.triggerManager.handler = handler
		s.inspector.EXPECT().EnqueueCompaction(mock.Anything).
			RunAndReturn(func(task *datapb.CompactionTask) error {
				s.Equal(datapb.CompactionType_BumpSchemaVersionCompaction, task.GetType())
				s.EqualValues(2, task.GetSchema().GetVersion())
				s.Equal(frozenSchema, task.GetSchema())
				s.NotNil(task.GetPreAllocatedSegmentIDs())
				s.EqualValues(startID, task.GetPreAllocatedSegmentIDs().GetBegin())
				s.EqualValues(planID, task.GetPreAllocatedSegmentIDs().GetEnd())
				return nil
			}).Once()

		cv := makeBumpSchemaVersionView(triggerID)
		cv.Schema = frozenSchema
		s.triggerManager.SubmitBumpSchemaVersionViewToScheduler(context.Background(), cv)
	})
}

func (s *CompactionTriggerManagerSuite) TestHandleTicker() {
	s.Run("policy not found for ticker type", func() {
		s.SetupTest()
		// TickerType 99 is not registered in policies map
		s.triggerManager.handleTicker(context.Background(), TickerType(99))
		// Should return without panic
	})

	s.Run("policy disabled", func() {
		s.SetupTest()
		mockPolicy := &testCompactionPolicy{enabled: false, policyName: "test-disabled"}
		s.triggerManager.policies[BumpSchemaVersionTicker] = mockPolicy
		s.triggerManager.handleTicker(context.Background(), BumpSchemaVersionTicker)
		// Returns early — no inspector or trigger calls
	})

	s.Run("inspector full skips Trigger dispatch", func() {
		// When isFull() returns true, Trigger() is not called and no schema-bump task is submitted.
		s.SetupTest()
		mockPolicy := &testCompactionPolicy{
			enabled:    true,
			policyName: "test-full",
			// Views in Trigger() result are NOT dispatched because isFull() returns true.
			triggerResult: map[policy.CompactionTriggerType][]view.CompactionView{
				policy.TriggerTypeBumpSchemaVersion: {stubDispatchableView{}},
			},
		}
		s.triggerManager.policies[BumpSchemaVersionTicker] = mockPolicy
		s.inspector.EXPECT().isFull().Return(true).Once()
		s.triggerManager.handleTicker(context.Background(), BumpSchemaVersionTicker)
	})

	s.Run("policy trigger error returns before isFull check", func() {
		s.SetupTest()
		mockPolicy := &testCompactionPolicy{
			enabled:    true,
			policyName: "test-err",
			triggerErr: errors.New("trigger error"),
		}
		s.triggerManager.policies[BumpSchemaVersionTicker] = mockPolicy
		// isFull() IS called now (step 2, before Trigger). Trigger() errors → no notify().
		s.inspector.EXPECT().isFull().Return(false).Once()
		s.triggerManager.handleTicker(context.Background(), BumpSchemaVersionTicker)
	})

	s.Run("policy trigger returns no events skips isFull check", func() {
		s.SetupTest()
		mockPolicy := &testCompactionPolicy{
			enabled:    true,
			policyName: "test-empty",
			// Nil result — Trigger() returns nothing, notify() is never called.
			triggerResult: nil,
		}
		s.triggerManager.policies[BumpSchemaVersionTicker] = mockPolicy
		// isFull() IS called now (step 2 gate before Trigger). Trigger returns nil → no notify.
		s.inspector.EXPECT().isFull().Return(false).Once()
		s.triggerManager.handleTicker(context.Background(), BumpSchemaVersionTicker)
	})

	s.Run("policy trigger returns events dispatched when inspector not full", func() {
		s.SetupTest()
		mockPolicy := &testCompactionPolicy{
			enabled:    true,
			policyName: "test-events",
			triggerResult: map[policy.CompactionTriggerType][]view.CompactionView{
				policy.TriggerTypeBumpSchemaVersion: {stubDispatchableView{}},
			},
		}
		s.triggerManager.policies[BumpSchemaVersionTicker] = mockPolicy
		s.inspector.EXPECT().isFull().Return(false).Once()
		// stubDispatchableView.Trigger() returns nil, so notify() short-circuits
		// before reaching SubmitBumpSchemaVersionViewToScheduler. We only care here that
		// isFull was consulted and the dispatch path was entered.
		s.triggerManager.handleTicker(context.Background(), BumpSchemaVersionTicker)
	})
}
