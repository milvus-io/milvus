package qnview

import (
	"context"

	"github.com/milvus-io/milvus/internal/querynodev2/loadscheduler"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
)

// PhysicalSegmentLoader prepares an executable plan without loading payloads.
// The caller retains collection, manifest and source references through Close.
// PrepareBase includes the initial read. PrepareRead updates an existing base.
type PhysicalSegmentLoader interface {
	PrepareBase(context.Context, *querypb.SegmentLoadInfo, CollectionRuntime) (PreparedBaseLoad, error)
	PrepareRead(context.Context, TransformSegment, segments.ReadState, CollectionRuntime, SegmentLoadInfoSnapshot) (PreparedReadLoad, error)
	AdoptReadState(TransformSegment, segments.ReadState) error
}

// PreparedBaseLoad is single-use and not concurrent-safe. Execute joins all
// companion work. The caller owns a successful result and keeps it alive through
// Close; on failure Close destroys the unpublished segment before admission is released.
type PreparedBaseLoad interface {
	Admit(context.Context) (loadscheduler.Admission, bool, error)
	Execute(context.Context) (TransformSegment, segments.ReadState, error)
	Close()
}

// PreparedReadLoad transfers a validated private read only on success. The
// caller keeps the returned read alive through Close before publishing or
// discarding it. Close destroys an untransferred read.
type PreparedReadLoad interface {
	Admit(context.Context) (segments.LoadResourceReservation, bool, error)
	Execute(context.Context) (segments.ReadState, error)
	Close()
}
