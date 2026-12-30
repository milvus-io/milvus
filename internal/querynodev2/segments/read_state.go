package segments

import (
	"context"
	"sync/atomic"

	"github.com/apache/arrow/go/v17/arrow"

	"github.com/milvus-io/milvus/internal/querynodev2/pkoracle"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type loadedBinlogAccount struct {
	refs atomic.Int32
	size int64
	mgr  SegmentManager
}

func newLoadedBinlogAccount(mgr SegmentManager, size int64) *loadedBinlogAccount {
	acc := &loadedBinlogAccount{size: size, mgr: mgr}
	acc.refs.Store(1)
	if mgr != nil {
		mgr.AddLoadedBinlogSize(size)
	}
	return acc
}

func (a *loadedBinlogAccount) retain() *loadedBinlogAccount {
	if a == nil {
		return nil
	}
	for {
		cur := a.refs.Load()
		if cur <= 0 {
			return nil
		}
		if a.refs.CompareAndSwap(cur, cur+1) {
			return a
		}
	}
}

func (a *loadedBinlogAccount) release() {
	if a == nil {
		return
	}
	if a.refs.Add(-1) == 0 && a.size > 0 && a.mgr != nil {
		a.mgr.SubLoadedBinlogSize(a.size)
	}
}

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
	parent     *LocalSegment
	native     segcore.CSegment
	fieldSizes map[int64]uint64
	refs       atomic.Int64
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
	return nil
}

func (s *sealedReadState) HasFieldData(fieldID int64) bool {
	return s.native.HasFieldData(fieldID)
}

// AdoptReadState releases the base's references to columns no live view needs.
// Existing query forks retain their own immutable published state.
func (s *LocalSegment) AdoptReadState(state ReadState) error {
	read := state.(*sealedReadState)
	if read.parent != s {
		return merr.WrapErrServiceInternalMsg("read state belongs to another physical segment")
	}
	return segcore.AdoptSealedReadState(s.csegment, read.native)
}

// LoadReadState initializes a newly constructed sealed segment from a compatible
// segment in another vchannel. Native columns and indexes stay shared. The new
// segment starts with its own empty delete record for delta and stream replay.
func (s *LocalSegment) LoadReadState(state ReadState) error {
	guard, err := s.StartLoadData()
	if err != nil {
		return err
	}
	read := state.(*sealedReadState)
	err = segcore.AdoptSealedReadState(s.csegment, read.native)
	if err == nil {
		for _, indexInfo := range s.LoadInfo().GetIndexInfos() {
			s.fieldIndexes.Insert(indexInfo.GetIndexID(), &IndexedFieldInfo{
				FieldBinlog: &datapb.FieldBinlog{
					FieldID: indexInfo.GetFieldID(),
				},
				IndexInfo: indexInfo,
				IsLoaded:  true,
			})
		}
		s.relatedDataSize.Store(calculateSegmentLogSize(s.LoadInfo()))
		if read.parent != nil && read.parent.binlogAccount != nil {
			if retained := read.parent.binlogAccount.retain(); retained != nil {
				s.binlogAccount = retained
				s.binlogSize.Store(retained.size)
			}
		}
		if s.binlogAccount == nil {
			recordLoadedSegmentSize(s)
		}
	}
	guard.Done(err)
	return err
}
