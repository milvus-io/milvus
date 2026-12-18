package qnview

import (
	"context"

	"github.com/milvus-io/milvus/internal/querynodev2/loadscheduler"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
)

// LoadRequest uses the resolved load info for one attempt. A nil Base requests
// a new segment and its first read. An existing Base can have a nil Reuse.
type LoadRequest struct {
	Collection CollectionRuntime
	LoadInfo   *querypb.SegmentLoadInfo
	Base       TransformSegment
	Reuse      segments.ReadState
}

// LoadResult receives a new Base only on initial load. Execute transfers the
// successful result to the caller, which may publish or discard it after Close.
type LoadResult struct {
	Base TransformSegment
	Read segments.ReadState
}

// PhysicalSegmentLoader prepares a task without loading payloads. The caller
// retains the collection, manifest and source references through task cleanup.
type PhysicalSegmentLoader interface {
	PrepareLoad(context.Context, LoadRequest, *LoadResult) (loadscheduler.Prepared, error)
	AdoptReadState(TransformSegment, segments.ReadState) error
}
