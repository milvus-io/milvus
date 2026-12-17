//go:build test && dynamic

package qvresource

import (
	"context"
	"sync"

	"github.com/stretchr/testify/assert"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

type fakeQVCollectionManager struct {
	collection      *segments.Collection
	getCount        int
	putCollectionID int64
	putSchema       *schemapb.CollectionSchema
	putIndexMeta    *segcorepb.CollectionIndexMeta
	putLoadMeta     *querypb.LoadMetaInfo
	putCount        int
	refCollection   int64
	refCount        uint32
	unrefCollection int64
	unrefCount      uint32
	err             error
}

func (m *fakeQVCollectionManager) Get(int64) *segments.Collection {
	m.getCount++
	return m.collection
}

func (m *fakeQVCollectionManager) PutOrRef(collectionID int64, schema *schemapb.CollectionSchema, indexMeta *segcorepb.CollectionIndexMeta, loadMeta *querypb.LoadMetaInfo) error {
	m.putCollectionID = collectionID
	m.putSchema = schema
	m.putIndexMeta = indexMeta
	m.putLoadMeta = loadMeta
	m.putCount++
	return m.err
}

func (m *fakeQVCollectionManager) Ref(collectionID int64, count uint32) bool {
	m.refCollection = collectionID
	m.refCount = count
	return true
}

func (m *fakeQVCollectionManager) Unref(collectionID int64, count uint32) bool {
	m.unrefCollection = collectionID
	m.unrefCount = count
	return true
}

type fakeQVSegmentManager struct {
	removed []int64
}

func (m *fakeQVSegmentManager) Remove(_ context.Context, segmentID int64, scope querypb.DataScope) (int, int) {
	if scope == querypb.DataScope_All {
		m.removed = append(m.removed, segmentID)
	}
	return 0, 1
}

type fakeQVLoader struct {
	// mu guards the recorded calls: the PK candidate load runs concurrently
	// with the segment load.
	mu           sync.Mutex
	collectionID int64
	version      int64
	infos        []*querypb.SegmentLoadInfo
	segment      qvLoadedSegment
	newCalled    bool
	loadCalled   bool
	reopenCalled bool
	deltaCalled  bool
	pkCalled     bool
	finalized    bool
	err          error
	// Optional hooks that replace err for their call; invoked without mu held.
	admission       segments.LoadResourceReservation
	loadSegmentHook func(context.Context) error
	pkCandidateHook func(context.Context) error
}

type fakeQVLoadMetadataProvider struct {
	partitionIDs []int64
	loadFields   []int64
	err          error
}

func (p *fakeQVLoadMetadataProvider) GetQueryViewLoadInfo(_ context.Context, collectionID int64, version qnview.QueryViewLoadInfoVersion) (qnview.QueryViewLoadInfo, error) {
	fields := make([]*viewpb.LoadFieldConfig, 0, len(p.loadFields))
	for _, fieldID := range p.loadFields {
		fields = append(fields, &viewpb.LoadFieldConfig{FieldId: fieldID})
	}
	requiredFields := fields
	if len(requiredFields) == 0 {
		requiredFields = []*viewpb.LoadFieldConfig{{FieldId: 100}}
	}
	return qnview.QueryViewLoadInfo{
		CollectionID: collectionID, Version: version,
		PartitionIDs:   append([]int64(nil), p.partitionIDs...),
		LoadFields:     fields,
		RequiredFields: requiredFields,
	}, p.err
}

func (l *fakeQVLoader) NewSegment(_ context.Context, _ qnview.CollectionRuntime, info *querypb.SegmentLoadInfo) (qvLoadedSegment, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.newCalled = true
	l.collectionID = info.GetCollectionID()
	l.infos = []*querypb.SegmentLoadInfo{info}
	return l.segment, l.err
}

func (l *fakeQVLoader) LoadSegment(ctx context.Context, segment qvLoadedSegment, info *querypb.SegmentLoadInfo, startPK func(lazy bool)) (segments.LoadResourceReservation, error) {
	l.mu.Lock()
	startPK(false)
	l.loadCalled = true
	l.infos = append(l.infos, info)
	hook, err := l.loadSegmentHook, l.err
	l.mu.Unlock()
	if hook != nil {
		return l.admission, hook(ctx)
	}
	return l.admission, err
}

func (l *fakeQVLoader) LoadDeltaLogs(_ context.Context, segment qvLoadedSegment, info *querypb.SegmentLoadInfo) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.deltaCalled = true
	l.infos = append(l.infos, info)
	return l.err
}

func (l *fakeQVLoader) LoadPKCandidate(ctx context.Context, segment qvLoadedSegment, info *querypb.SegmentLoadInfo, lazy bool) error {
	l.mu.Lock()
	l.pkCalled = true
	l.infos = append(l.infos, info)
	hook, err := l.pkCandidateHook, l.err
	l.mu.Unlock()
	if hook != nil {
		return hook(ctx)
	}
	return err
}

func (l *fakeQVLoader) FinalizeLoad(qvLoadedSegment) error {
	l.finalized = true
	return l.err
}

func (l *fakeQVLoader) Load(_ context.Context, collectionID int64, version int64, infos ...*querypb.SegmentLoadInfo) ([]qvLoadedSegment, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.collectionID = collectionID
	l.version = version
	l.infos = infos
	return nil, assert.AnError
}

type fakeQVSegment struct {
	updatedBodies []*messagespb.UpdateMessageBody
	updatedTS     []uint64
	id            int64
	partitionID   int64
	deletedPKs    storage.PrimaryKeys
	deletedTS     []uint64
	candidateOK   bool
	hits          []bool
	released      bool
	releaseCount  int
	onRelease     func()
	err           error
}

type fakeQVCollectionRuntime struct {
	collection    *segments.Collection
	collectionID  int64
	databaseName  string
	schema        *schemapb.CollectionSchema
	schemaVersion int64
}

func (r fakeQVCollectionRuntime) CollectionID() int64 {
	return r.collectionID
}

func (r fakeQVCollectionRuntime) DatabaseName() string {
	return r.databaseName
}

func (r fakeQVCollectionRuntime) Schema() *schemapb.CollectionSchema {
	return r.schema
}

func (r fakeQVCollectionRuntime) SchemaVersion() int64 {
	return r.schemaVersion
}

func (r fakeQVCollectionRuntime) CCollection() *segcore.CCollection {
	return nil
}

func (r fakeQVCollectionRuntime) Collection() *segments.Collection {
	return r.collection
}

func (s *fakeQVSegment) ID() int64 {
	return s.id
}

func (s *fakeQVSegment) Partition() int64 {
	return s.partitionID
}

func (s *fakeQVSegment) Delete(_ context.Context, pks storage.PrimaryKeys, timestamps []uint64) error {
	s.deletedPKs = pks
	s.deletedTS = timestamps
	return s.err
}

func (s *fakeQVSegment) ApplyUpdates(_ context.Context, ts uint64, body *messagespb.UpdateMessageBody) error {
	s.updatedTS = append(s.updatedTS, ts)
	s.updatedBodies = append(s.updatedBodies, body)
	return s.err
}

func (s *fakeQVSegment) GCUpdates(context.Context, uint64) error {
	return s.err
}

func (s *fakeQVSegment) Release(context.Context) error {
	if s.onRelease != nil {
		s.onRelease()
	}
	s.released = true
	s.releaseCount++
	return s.err
}

func (s *fakeQVSegment) PkCandidateExist() bool {
	return s.candidateOK
}

func (s *fakeQVSegment) BatchPkExist(*storage.BatchLocationsCache) []bool {
	return append([]bool(nil), s.hits...)
}

func (r fakeQVCollectionRuntime) IndexInfos() []*indexpb.IndexInfo { return nil }

func (l *fakeQVLoader) PinInitialReadState(context.Context, qvLoadedSegment, *querypb.SegmentLoadInfo, *segments.Collection) (segments.ReadState, error) {
	return nil, l.err
}

func (l *fakeQVLoader) PrepareReadState(ctx context.Context, segment qvLoadedSegment, reuse segments.ReadState, info *querypb.SegmentLoadInfo, collection *segments.Collection, loadPK func(lazy bool) error) (segments.ReadState, error) {
	if loadPK != nil {
		if err := loadPK(false); err != nil {
			return nil, err
		}
	}
	return nil, l.err
}
