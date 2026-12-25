// Package hitlocation carries worker row identity through Search reductions.
package hitlocation

import (
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Validate checks the entire sidecar before selection indexes any of its rows.
// A missing sidecar is valid for workers predating offset materialization.
func Validate(loc *internalpb.SearchHitLocations, rows int) error {
	if loc == nil {
		return nil
	}
	if len(loc.SegmentIds) != rows || len(loc.SegmentOffsets) != rows {
		return merr.WrapErrServiceInternalMsg("Search hit location count differs from row count")
	}
	for _, offset := range loc.SegmentOffsets {
		if offset < 0 {
			return merr.WrapErrServiceInternalMsg("negative Search hit offset")
		}
	}
	if len(loc.SourceIndices) != 0 && len(loc.SourceIndices) != rows {
		return merr.WrapErrServiceInternalMsg("misaligned Search hit sources")
	}
	return nil
}

// Builder consumes selected rows in output order. All winners must have
// locations and agree on whether the proxy has assigned source indices.
type Builder struct {
	out        *internalpb.SearchHitLocations
	hasSources bool
	incomplete bool
}

func (b *Builder) Append(loc *internalpb.SearchHitLocations, row int64) {
	if b.incomplete {
		return
	}
	hasSources := len(loc.GetSourceIndices()) != 0
	// Source zero is valid, so missing sources cannot be padded.
	if loc == nil || (b.out != nil && b.hasSources != hasSources) {
		b.incomplete = true
		b.out = nil
		return
	}
	if b.out == nil {
		b.out = &internalpb.SearchHitLocations{}
		b.hasSources = hasSources
	}
	out := b.out
	if hasSources {
		out.SourceIndices = append(out.SourceIndices, loc.SourceIndices[row])
	}
	out.SegmentIds = append(out.SegmentIds, loc.SegmentIds[row])
	out.SegmentOffsets = append(out.SegmentOffsets, loc.SegmentOffsets[row])
}

func (b *Builder) Locations() *internalpb.SearchHitLocations { return b.out }
