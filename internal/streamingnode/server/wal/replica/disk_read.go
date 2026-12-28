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

type diskRead struct {
	seg *diskSegment
	blockIndex
	held     []message.ImmutableMessage
	vchannel string
	target   uint32
}

func snapshotSegments(reads []diskRead, segments []*diskSegment, after, through uint64, vc string) []diskRead {
	for _, s := range segments {
		if s.through <= after || s.blocks[0].after >= through {
			continue
		}
		// Resolve the dictionary once per segment. Missing names cannot match
		// any record except the global control messages at index zero.
		target := uint32(slices.Index(s.vchannels, vc))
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
			reads = append(reads, diskRead{seg: s, blockIndex: idx, held: s.held, vchannel: vc, target: target})
		}
	}
	return reads
}

var readBuffers = sync.Pool{New: func() any { return new([]byte) }}

func (r diskRead) read(ctx context.Context) ([]message.ImmutableMessage, error) {
	if r.held != nil {
		return filterMessages(r.held, r.after, r.through, r.vchannel), nil
	}
	if r.vchannel != "" && !r.hasGlobal {
		_, extra := r.extraVC[r.target]
		if !extra && r.vcMask&(uint64(1)<<(r.target-1)) == 0 {
			return nil, nil
		}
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
		data = data[prefixSize:]
		if int(n) > len(data) {
			return nil, merr.WrapErrDataIntegrityMsg("invalid replica spill length")
		}
		if tick > r.after && tick <= r.through && (r.vchannel == "" || vc == 0 || vc == r.target) {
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
	var result []message.ImmutableMessage
	for _, m := range msgs {
		if m.TimeTick() > after && m.TimeTick() <= through && (vc == "" || m.VChannel() == "" || m.VChannel() == vc) {
			result = append(result, m)
		}
	}
	return result
}
