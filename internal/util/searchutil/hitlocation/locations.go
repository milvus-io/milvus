// Package hitlocation carries worker row identity through Search reductions.
package hitlocation

import (
	"bytes"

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
	if len(loc.PinTokens) == 0 {
		if len(loc.PinIndices) != 0 || (rows > 0 && len(loc.PinToken) == 0) {
			return merr.WrapErrServiceInternalMsg("missing Search hit pin")
		}
		return nil
	}
	if len(loc.PinToken) != 0 || len(loc.PinIndices) != rows {
		return merr.WrapErrServiceInternalMsg("misaligned Search hit pin dictionary")
	}
	for _, token := range loc.PinTokens {
		if len(token) == 0 {
			return merr.WrapErrServiceInternalMsg("empty Search hit pin")
		}
	}
	for _, index := range loc.PinIndices {
		if uint64(index) >= uint64(len(loc.PinTokens)) {
			return merr.WrapErrServiceInternalMsg("invalid Search hit pin index")
		}
	}
	return nil
}

func TokenAt(loc *internalpb.SearchHitLocations, row int64) []byte {
	if len(loc.PinTokens) == 0 {
		return loc.PinToken
	}
	return loc.PinTokens[loc.PinIndices[row]]
}

// Builder consumes selected rows in output order. Mixed-version winners make
// the result ineligible for physical materialization.
type Builder struct {
	out        *internalpb.SearchHitLocations
	indices    map[string]uint32
	incomplete bool
}

func (b *Builder) Append(loc *internalpb.SearchHitLocations, row int64) {
	if b.incomplete {
		return
	}
	if loc == nil {
		b.incomplete = true
		b.out = nil
		return
	}
	token := TokenAt(loc, row)
	if b.out == nil {
		b.out = &internalpb.SearchHitLocations{PinToken: token}
	}
	out := b.out
	if b.indices == nil && !bytes.Equal(token, out.PinToken) {
		b.indices = map[string]uint32{string(out.PinToken): 0}
		out.PinTokens = [][]byte{out.PinToken}
		out.PinToken = nil
		out.PinIndices = make([]uint32, len(out.SegmentIds))
	}
	if b.indices != nil {
		idx, ok := b.indices[string(token)]
		if !ok {
			idx = uint32(len(out.PinTokens))
			b.indices[string(token)] = idx
			out.PinTokens = append(out.PinTokens, token)
		}
		out.PinIndices = append(out.PinIndices, idx)
	}
	out.SegmentIds = append(out.SegmentIds, loc.SegmentIds[row])
	out.SegmentOffsets = append(out.SegmentOffsets, loc.SegmentOffsets[row])
}

func (b *Builder) Locations() *internalpb.SearchHitLocations { return b.out }
