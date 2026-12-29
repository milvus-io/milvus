package replica

import (
	"context"
	"encoding/binary"
	"hash/crc32"
	"slices"
	"sync"

	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// WindowFilter selects records in a cursor window. The zero value selects all.
type WindowFilter struct {
	VChannel      string
	ExactVChannel bool         // exclude global records when VChannel is set
	Classes       MessageClass // match any requested effect, or all records when zero
}

type diskRead struct {
	seg *diskSegment
	blockIndex
	held        []message.ImmutableMessage
	heldClasses []MessageClass
	filter      WindowFilter
	targetFound bool
	target      uint32
}

func snapshotSegments(reads []diskRead, segments []*diskSegment, after, through uint64, filter WindowFilter) []diskRead {
	for _, s := range segments {
		if s.through <= after || s.blocks[0].after >= through {
			continue
		}
		// Resolve the dictionary once per segment. Missing names cannot match
		// any record except the global control messages at index zero.
		target := slices.Index(s.vchannels, filter.VChannel)
		for _, idx := range s.blocks {
			if idx.through <= after || idx.after >= through {
				continue
			}
			idx.after = max(after, idx.after)
			if through < idx.through {
				idx.through = through
				idx.endConfirmed = nil
			}
			s.refs.Add(1)
			reads = append(reads, diskRead{
				seg: s, blockIndex: idx, held: s.held, heldClasses: s.heldClasses,
				filter: filter, target: uint32(target), targetFound: target >= 0,
			})
		}
	}
	return reads
}

var readBuffers = sync.Pool{New: func() any { return new([]byte) }}

func vcSetHas(mask uint64, extra map[uint32]struct{}, vc uint32) bool {
	if vc <= 64 {
		return mask&(1<<(vc-1)) != 0
	}
	_, ok := extra[vc]
	return ok
}

func (r *diskRead) canSkip() bool {
	want := r.filter.Classes
	if want != 0 && r.classes&want == 0 {
		return true
	}
	if r.filter.VChannel == "" || (!r.filter.ExactVChannel && r.hasGlobal) {
		return false
	}
	if !r.targetFound || !vcSetHas(r.vcMask, r.extraVC, r.target) {
		return true
	}
	if !r.filter.ExactVChannel || want == 0 || want&^(MessageClassVChannelDDL|MessageClassCreateSegment) != 0 {
		return false
	}
	ddl := want&MessageClassVChannelDDL != 0 && vcSetHas(r.ddlMask, r.extraDDL, r.target)
	create := want&MessageClassCreateSegment != 0 && vcSetHas(r.createSegMask, r.extraCreateSeg, r.target)
	return !ddl && !create
}

func (r diskRead) read(ctx context.Context) ([]message.ImmutableMessage, error) {
	if r.held != nil {
		return filterMessagesWithClasses(r.held, r.heldClasses, r.after, r.through, r.filter), nil
	}
	if r.canSkip() {
		return nil, nil
	}
	var data []byte
	if r.length <= 2*blockSize {
		buf := readBuffers.Get().(*[]byte)
		defer readBuffers.Put(buf)
		if cap(*buf) < int(r.length) {
			*buf = make([]byte, r.length)
		}
		data = (*buf)[:r.length]
	} else {
		data = make([]byte, r.length)
	}
	if _, err := r.seg.file.ReadAt(data, r.offset); err != nil {
		return nil, err
	}
	if crc32.Checksum(data, spillCRC) != r.crc32c {
		return nil, merr.WrapErrDataIntegrityMsg("invalid replica spill block CRC")
	}
	var result []message.ImmutableMessage
	for len(data) > 0 {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if len(data) < prefixSize {
			return nil, merr.WrapErrDataIntegrityMsg("truncated replica spill prefix")
		}
		tick := binary.LittleEndian.Uint64(data)
		vc := binary.LittleEndian.Uint32(data[8:])
		n := binary.LittleEndian.Uint32(data[12:])
		class := MessageClass(data[16])
		data = data[prefixSize:]
		if int(n) > len(data) {
			return nil, merr.WrapErrDataIntegrityMsg("invalid replica spill length")
		}
		matchVC := r.filter.VChannel == "" || (vc == 0 && !r.filter.ExactVChannel) || (r.targetFound && vc == r.target)
		if tick > r.after && tick <= r.through && matchVC && (r.filter.Classes == 0 || class&r.filter.Classes != 0) {
			msg, err := decodeFrame(data[:n])
			if err != nil {
				return nil, err
			}
			result = append(result, msg)
		}
		data = data[n:]
	}
	return result, nil
}

func filterMessages(msgs []message.ImmutableMessage, after, through uint64, vc string) []message.ImmutableMessage {
	return filterMessagesWithFilter(msgs, after, through, WindowFilter{VChannel: vc})
}

func filterMessagesWithFilter(msgs []message.ImmutableMessage, after, through uint64, filter WindowFilter) []message.ImmutableMessage {
	return filterMessagesWithClasses(msgs, nil, after, through, filter)
}

func filterMessagesWithClasses(msgs []message.ImmutableMessage, classes []MessageClass, after, through uint64, filter WindowFilter) []message.ImmutableMessage {
	var result []message.ImmutableMessage
	for i, m := range msgs {
		if tick := m.TimeTick(); tick <= after || tick > through {
			continue
		}
		if filter.VChannel != "" && m.VChannel() != filter.VChannel && (filter.ExactVChannel || m.VChannel() != "") {
			continue
		}
		if filter.Classes == 0 || messageClassAt(msgs, classes, i)&filter.Classes != 0 {
			result = append(result, m)
		}
	}
	return result
}
