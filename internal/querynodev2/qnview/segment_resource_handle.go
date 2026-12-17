package qnview

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/milvus-io/milvus/internal/querynodev2/pkoracle"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

type resourceSegmentHandle struct {
	readID       SegmentReadIdentity
	resource     *segmentResource
	segment      TransformSegment
	registration TransformRegistration
	once         sync.Once
	borrowers    atomic.Int64
	release      func()
}

func (h *resourceSegmentHandle) ID() int64                 { return h.segment.ID() }
func (h *resourceSegmentHandle) PartitionID() int64        { return h.segment.PartitionID() }
func (h *resourceSegmentHandle) Segment() TransformSegment { return h.segment }
func (h *resourceSegmentHandle) Release()                  { h.once.Do(h.dropRef) }

func (h *resourceSegmentHandle) dropRef() {
	if h.borrowers.Add(-1) == 0 {
		h.release()
	}
}

// BorrowSearchHandle retains the representative's exact physical resources
// for a merged search. The caller already holds a nonzero SearchReadIdentity.
func BorrowSearchHandle(handle SealedSegmentHandle) func() {
	h := handle.(*resourceSegmentHandle)
	h.borrowers.Add(1)
	return sync.OnceFunc(h.dropRef)
}

func (m *SegmentResourceManager) SealedPKCandidates(key qviews.QueryViewKey, partitions []*viewpb.QueryViewOfPartition) []pkoracle.PKFilterTarget {
	m.mu.Lock()
	defer m.mu.Unlock()
	v := m.views[key]
	if v == nil {
		return nil
	}
	var candidates []pkoracle.PKFilterTarget
	for _, part := range partitions {
		for _, id := range part.GetSegmentIds() {
			if b := v.bindings[id]; b != nil && b.prepared != nil {
				if c := b.prepared.read.PKCandidate(); c != nil && c.PkCandidateExist() {
					candidates = append(candidates, c)
				}
			}
		}
	}
	return candidates
}

func (m *SegmentResourceManager) AcquireSealedSegmentHandles(ctx context.Context, key qviews.QueryViewKey, view *viewpb.QueryViewOfQueryNode, timetick uint64) ([]SealedSegmentHandle, error) {
	return m.acquireSealedSegmentHandles(ctx, key, view, timetick, false)
}

func (m *SegmentResourceManager) acquireSealedSegmentHandles(ctx context.Context, key qviews.QueryViewKey, view *viewpb.QueryViewOfQueryNode, timetick uint64, isWarm bool) ([]SealedSegmentHandle, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	v := m.views[key]
	if v == nil {
		m.mu.Unlock()
		return nil, viewerror.NewViewNotFound("query view %s is not found", key.String())
	}
	if v.failed {
		m.mu.Unlock()
		return nil, viewerror.NewViewInvalidated("query view %s resource preparation failed", key.String())
	}
	ids := segmentPartitionMap(view)
	for id := range ids {
		if b := v.bindings[id]; b == nil || b.prepared == nil {
			m.mu.Unlock()
			return nil, viewerror.NewViewInvalidated("query view %s segment %d is not ready", key.String(), id)
		}
	}
	handles := make([]SealedSegmentHandle, 0, len(ids))
	for id := range ids {
		b := v.bindings[id]
		r, read := b.resource, b.prepared
		unpinRead := read.read.RetainReadState()
		r.operations.Add(1)
		read.base.operationRefs++
		if isWarm {
			read.base.warmHandles++
		}
		v.operationRefs++
		segment := &viewSchemaSegment{TransformSegment: read.base.segment, collection: v.collection.Collection(), read: read.read}
		handle := &resourceSegmentHandle{
			readID:       SegmentReadIdentity{read: read, Collection: segment.collection},
			resource:     r,
			segment:      segment,
			registration: read.base.registration,
			release: func() {
				defer r.operations.Done()
				unpinRead()
				m.mu.Lock()
				read.base.operationRefs--
				if isWarm {
					read.base.warmHandles--
				}
				v.operationRefs--
				r.wakeLocked()
				m.mu.Unlock()
				// These are the exact objects acquired above, even after the View
				// has disappeared or the same logical Segment has been recreated.
				m.cleanupView(v)
			},
		}
		handle.borrowers.Store(1)
		handles = append(handles, handle)
	}
	m.mu.Unlock()
	// Wait on the same physical instances queries will execute against. A
	// concurrent binding refresh cannot substitute an unchecked registration.
	for _, handle := range handles {
		if err := handle.(*resourceSegmentHandle).registration.WaitTransformVisible(ctx, timetick); err != nil {
			for _, pinned := range handles {
				pinned.Release()
			}
			return nil, err
		}
	}
	return handles, nil
}
