package segments

import (
	"context"
	"sync/atomic"

	"github.com/apache/arrow/go/v17/arrow"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/pkoracle"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// ReadState owns one immutable set of sealed columns/indexes and shares the
// physical segment's continuously applied deletes. A view owns the initial
// reference; each query retains another reference until result reduction ends.
type ReadState interface {
	Segment
	PKCandidate() pkoracle.Candidate
	RetainReadState() func()
	ReleaseReadState()
}

type sealedReadState struct {
	Segment
	parent             *LocalSegment
	native             segcore.CSegment
	fieldSizes         map[int64]uint64
	indexes            []*IndexedFieldInfo
	relatedDataSize    int64
	hasRelatedDataSize bool
	binlogSize         int64
	hasBinlogSize      bool
	refs               atomic.Int64
}

func (s *sealedReadState) PKCandidate() pkoracle.Candidate {
	return s.parent.pkCandidate
}

func (s *sealedReadState) RetainReadState() func() {
	s.refs.Add(1)
	return s.ReleaseReadState
}

func (s *sealedReadState) ReleaseReadState() {
	if s.refs.Add(-1) == 0 {
		s.native.Release()
		s.parent.Unpin()
	}
}

func (s *sealedReadState) Search(ctx context.Context, req *segcore.SearchRequest) (*segcore.SearchResult, error) {
	return s.parent.searchWithSegment(ctx, req, s.native)
}

func (s *sealedReadState) Retrieve(ctx context.Context, plan *segcore.RetrievePlan) (*segcorepb.RetrieveResults, error) {
	return s.parent.retrieveWithSegment(ctx, plan, s.native)
}

func (s *sealedReadState) RetrieveArrow(ctx context.Context, plan *segcore.RetrievePlan) (*segcorepb.RetrieveResults, arrow.Record, error) {
	return s.parent.retrieveArrowWithSegment(ctx, plan, s.native)
}

func (s *sealedReadState) RetrieveByOffsets(ctx context.Context, plan *segcore.RetrievePlanWithOffsets) (*segcorepb.RetrieveResults, error) {
	return s.parent.retrieveByOffsetsWithSegment(ctx, plan, s.native)
}

func (s *sealedReadState) HasRawData(fieldID int64) bool {
	return s.native.HasRawData(fieldID)
}

func (s *sealedReadState) RowNum() int64 {
	return s.native.RowNum()
}

func (s *sealedReadState) MemSize() int64 {
	return s.native.MemSize()
}

func (s *sealedReadState) GetIndexByID(indexID int64) *IndexedFieldInfo {
	if s.indexes == nil {
		return s.parent.GetIndexByID(indexID)
	}
	for _, info := range s.indexes {
		if info.IndexInfo.GetIndexID() == indexID {
			return cloneIndexedFieldInfo(info)
		}
	}
	return nil
}

func (s *sealedReadState) GetIndex(fieldID int64) []*IndexedFieldInfo {
	if s.indexes == nil {
		return s.parent.GetIndex(fieldID)
	}
	var result []*IndexedFieldInfo
	for _, info := range s.indexes {
		if info.IndexInfo.GetFieldID() == fieldID {
			result = append(result, cloneIndexedFieldInfo(info))
		}
	}
	return result
}

func (s *sealedReadState) ExistIndex(fieldID int64) bool {
	if s.indexes == nil {
		return s.parent.ExistIndex(fieldID)
	}
	for _, info := range s.indexes {
		if info.IndexInfo.GetFieldID() == fieldID {
			return true
		}
	}
	return false
}

func (s *sealedReadState) Indexes() []*IndexedFieldInfo {
	if s.indexes == nil {
		return s.parent.Indexes()
	}
	result := make([]*IndexedFieldInfo, 0, len(s.indexes))
	for _, info := range s.indexes {
		result = append(result, cloneIndexedFieldInfo(info))
	}
	return result
}

func (s *sealedReadState) IsLazyLoad() bool {
	if s.indexes == nil {
		return s.parent.IsLazyLoad()
	}
	return false
}

func (s *sealedReadState) ResetIndexesLazyLoad(bool) {}

func buildLoadedFieldIndexes(info *querypb.SegmentLoadInfo, collection *Collection) []*IndexedFieldInfo {
	indexInfos := info.GetIndexInfos()
	result := make([]*IndexedFieldInfo, 0, len(indexInfos))
	if len(indexInfos) == 0 {
		return result
	}
	var schema *schemapb.CollectionSchema
	if collection != nil {
		schema = collection.Schema()
	}
	for _, indexInfo := range indexInfos {
		if indexInfo == nil || len(indexInfo.GetIndexFilePaths()) == 0 {
			continue
		}
		if schema != nil && typeutil.FindFieldSchemaByID(schema, indexInfo.GetFieldID()) == nil {
			continue
		}
		cloned := proto.Clone(indexInfo).(*querypb.FieldIndexInfo)
		result = append(result, &IndexedFieldInfo{
			FieldBinlog: &datapb.FieldBinlog{
				FieldID: cloned.GetFieldID(),
			},
			IndexInfo: cloned,
			IsLoaded:  true,
		})
	}
	return result
}

// PinInitialReadState forks a freshly loaded base with the same schema and load scope.
func (s *LocalSegment) PinInitialReadState(ctx context.Context, info *querypb.SegmentLoadInfo, collection *Collection) (ReadState, error) {
	read, err := s.pinReadState(nil)
	if err != nil {
		return nil, err
	}
	transferred := false
	defer func() {
		if !transferred {
			read.ReleaseReadState()
		}
	}()
	if err := read.validateLoad(ctx, info, collection); err != nil {
		return nil, err
	}
	transferred = true
	return read, nil
}

func (s *LocalSegment) pinReadState(reuse ReadState) (*sealedReadState, error) {
	if err := s.PinIfNotReleased(); err != nil {
		return nil, err
	}
	transferred := false
	defer func() {
		if !transferred {
			s.Unpin()
		}
	}()
	source := s.csegment
	if reuse != nil {
		read, ok := reuse.(*sealedReadState)
		if !ok || read.parent != s {
			return nil, merr.WrapErrServiceInternalMsg("read state belongs to another physical segment")
		}
		source = read.native
	}
	native, err := segcore.PinSealedReadState(source)
	if err != nil {
		return nil, err
	}
	read := &sealedReadState{Segment: s, parent: s, native: native}
	read.refs.Store(1)
	transferred = true
	return read, nil
}

func (read *sealedReadState) validateLoad(ctx context.Context, info *querypb.SegmentLoadInfo, collection *Collection) error {
	err := read.parent.validateQueryViewFields(collection, read.native.HasFieldData, func(id int64) bool {
		for _, index := range info.GetIndexInfos() {
			if queryViewHasIndexFiles(index, id) {
				return true
			}
		}
		return false
	})
	if err != nil {
		return err
	}
	manifest := packed.LoadManifestFromContext(ctx, info.GetManifestPath())
	read.fieldSizes, _ = manifest.FieldUncompressedSizes(collection.Schema(), info.GetNumOfRows())
	read.indexes = buildLoadedFieldIndexes(info, collection)
	read.relatedDataSize = calculateSegmentLogSizeWithManifest(info, manifest)
	read.hasRelatedDataSize = true
	read.binlogSize = calculateSegmentMemorySize(info)
	read.hasBinlogSize = true
	return nil
}

func (s *sealedReadState) HasFieldData(fieldID int64) bool {
	return s.native.HasFieldData(fieldID)
}

// AdoptReadState releases the base's references to columns no live view needs
// and updates the base's index metadata to match the adopted read state.
// Existing query forks retain their own immutable published state.
func (s *LocalSegment) AdoptReadState(state ReadState) error {
	read, ok := state.(*sealedReadState)
	if !ok || read == nil || read.parent != s {
		return merr.WrapErrServiceInternalMsg("read state belongs to another physical segment")
	}
	s.adoptMu.Lock()
	defer s.adoptMu.Unlock()
	if err := segcore.AdoptSealedReadState(s.csegment, read.native); err != nil {
		return err
	}
	if read.indexes != nil {
		s.replaceFieldIndexes(read.indexes)
	}
	if read.hasRelatedDataSize && s.relatedDataSize != nil {
		s.relatedDataSize.Store(read.relatedDataSize)
	}
	if read.hasBinlogSize {
		s.updateLoadedBinlogSize(read.binlogSize)
	}
	return nil
}
