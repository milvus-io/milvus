package replica

import (
	"container/list"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

const blockSize = 4 << 20

type spillBatch struct {
	after    uint64
	messages []message.ImmutableMessage
	classes  []MessageClass
	size     int64
}

func (s spillBatch) through() uint64 { return s.messages[len(s.messages)-1].TimeTick() }

type blockIndex struct {
	after, through           uint64
	offset                   int64
	length, crc32c           uint32
	hasGlobal                bool
	classes                  MessageClass
	ddlMask, createSegMask   uint64
	extraDDL, extraCreateSeg map[uint32]struct{}
	vcMask                   uint64
	extraVC                  map[uint32]struct{}
	endConfirmed             message.MessageID
}

type diskSegment struct {
	owner     *Buffer
	budget    *DiskBudget
	entry     *list.Element
	file      *os.File
	through   uint64
	size      int64
	charged   int64
	blocks    []blockIndex
	vchannels []string
	// Only the single flush worker writes the dictionary. Readers snapshot
	// the published vchannels slice header under Buffer.mu.
	dict        map[string]uint32
	newVC       []string
	refs        atomic.Int32
	held        []message.ImmutableMessage // pinned records without a safe WAL fallback
	heldClasses []MessageClass
	heldBytes   int64
}

func (s *diskSegment) after() uint64 { return s.blocks[0].after }

func endConfirmedID(msgs []message.ImmutableMessage) message.MessageID {
	if len(msgs) == 0 {
		return nil
	}
	through := msgs[len(msgs)-1].TimeTick()
	var best message.MessageID
	for i := len(msgs) - 1; i >= 0 && msgs[i].TimeTick() == through; i-- {
		id := msgs[i].LastConfirmedMessageID()
		if id == nil {
			continue
		}
		if best == nil || (best.WALName() == id.WALName() && best.LT(id)) {
			best = id
		}
	}
	return best
}

func (s *diskSegment) release() {
	if s.refs.Add(-1) == 0 {
		if s.file != nil {
			_ = s.file.Close()
		}
		if s.budget != nil && s.charged > 0 {
			s.budget.release(s.charged)
		}
	}
}

func (s *diskSegment) remove() {
	if s.file != nil {
		if err := os.Remove(s.file.Name()); err != nil && !os.IsNotExist(err) {
			mlog.Warn(context.TODO(), "could not remove replica spill file", mlog.Err(err))
		}
	}
	s.release()
}

type diskSpillStore struct {
	dir              string
	target, size     int64
	budget           *DiskBudget
	evictionDeferred bool
	next             uint64
	segments         []*diskSegment
	active           *diskSegment
	queue            chan spillBatch
	flushing         []spillBatch
	pending          sync.WaitGroup
}

func (b *Buffer) startSpill() {
	d := &b.disk
	if d.budget == nil {
		return
	}
	d.queue = make(chan spillBatch, 2)
	go b.flushLoop(d.queue)
}

// writerMu fences Observe while the worker finishes its last publication.
func (b *Buffer) stopSpillLocked() {
	d := &b.disk
	if d.queue != nil {
		queue := d.queue
		d.queue = nil
		close(queue)
		b.mu.Unlock()
		d.pending.Wait()
		b.mu.Lock()
	}
}

func (b *Buffer) protectLocked(batch spillBatch) {
	end := min(batch.through(), b.checkpoint)
	if end <= b.floor || end <= batch.after {
		return
	}
	held := make([]message.ImmutableMessage, 0)
	var heldBytes int64
	var heldClasses []MessageClass
	for i, m := range batch.messages {
		if m.TimeTick() > b.checkpoint {
			break
		}
		if m.TimeTick() > b.floor {
			held = append(held, m)
			heldClasses = append(heldClasses, messageClassAt(batch.messages, batch.classes, i))
			heldBytes += messageBytes(m)
		}
	}
	var confirmed message.MessageID
	if len(held) > 0 && held[len(held)-1].TimeTick() == end {
		confirmed = endConfirmedID(held)
	}
	s := &diskSegment{
		owner: b, held: held, heldClasses: heldClasses, heldBytes: heldBytes, through: end,
		blocks: []blockIndex{{after: batch.after, through: end, endConfirmed: confirmed}},
	}
	s.refs.Store(1)
	b.disk.segments = append(b.disk.segments, s)
	b.memoryBytes += heldBytes
}

func (b *Buffer) flushLoop(queue <-chan spillBatch) {
	d := &b.disk
	var scratch []byte
	for batch := range queue {
		b.mu.Lock()
		active := d.active
		if active != nil {
			active.refs.Add(1)
		}
		b.mu.Unlock()
		seg, idx, data, err := d.writeBlock(active, batch, scratch)
		if cap(data) <= 2*blockSize {
			scratch = data[:0]
		}
		b.mu.Lock()
		d.flushing[0] = spillBatch{}
		d.flushing = d.flushing[1:]
		if err != nil || seg == active && active != d.active {
			// The active file can be truncated or evicted during Write.
			d.active = nil
			b.protectLocked(batch)
		} else {
			if seg != active {
				seg.owner = b
				d.segments = append(d.segments, seg)
			}
			seg.vchannels = append(seg.vchannels, seg.newVC...)
			seg.newVC = nil
			seg.blocks = append(seg.blocks, idx)
			seg.through = idx.through
			seg.size += int64(idx.length)
			d.size += int64(idx.length)
			d.budget.add(seg, int64(idx.length))
			d.active = seg
			if seg.size >= d.target {
				d.active = nil
			}
		}
		b.pruneAndUnlock()
		if active != nil {
			active.release()
		}
		if err != nil {
			mlog.Warn(context.TODO(), "replica spill failed, falling back to durable WAL", mlog.Err(err))
		}
		d.budget.evict()
		d.pending.Done()
	}
}

// writeBlock runs only on the worker. File rotation and encoding happen
// without Buffer.mu. Oversized records get a file of their own if needed.
func (d *diskSpillStore) writeBlock(s *diskSegment, batch spillBatch, scratch []byte) (*diskSegment, blockIndex, []byte, error) {
	if s != nil && s.size+batch.size > d.target {
		releasePages(s.file, s.size)
		s = nil
	}
	for {
		if s == nil {
			s = &diskSegment{vchannels: []string{""}, dict: map[string]uint32{"": 0}}
		}
		data, idx, err := s.encodeBlock(batch, scratch)
		if err != nil {
			return nil, idx, data, err
		}
		if s.size > 0 && s.size+int64(len(data)) > d.target {
			releasePages(s.file, s.size)
			s = nil
			scratch = data[:0]
			continue
		}
		if s.file == nil {
			d.next++
			path := filepath.Join(d.dir, fmt.Sprintf("seg_%020d.wal", d.next))
			if err = os.MkdirAll(d.dir, 0o700); err == nil {
				s.file, err = os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
			}
			if err != nil {
				return nil, idx, data, err
			}
			s.refs.Store(1)
		}
		if _, err = s.file.Write(data); err != nil {
			if s.size == 0 {
				s.remove()
			}
			return nil, idx, data, err
		}
		if end := s.size + int64(len(data)); end >= d.target {
			releasePages(s.file, end)
		}
		return s, idx, data, nil
	}
}

func (d *diskSpillStore) detach(s *diskSegment) {
	i := slices.Index(d.segments, s)
	d.segments = slices.Delete(d.segments, i, i+1)
	d.retire(s)
}

func (d *diskSpillStore) retire(s *diskSegment) {
	if s == d.active {
		d.active = nil
	}
	if s.file != nil {
		d.size -= s.size
		d.budget.detach(s)
	}
	if s.heldBytes > 0 {
		s.owner.memoryBytes -= s.heldBytes
		s.heldBytes = 0
	}
}

func (d *diskSpillStore) pruneLocked(floor uint64, discardFiles, closed bool) []*diskSegment {
	var retired []*diskSegment
	keep := d.segments[:0]
	for _, s := range d.segments {
		if !closed && s.through > floor && (!discardFiles || s.file == nil) {
			keep = append(keep, s)
		} else {
			d.retire(s)
			retired = append(retired, s)
		}
	}
	clear(d.segments[len(keep):])
	d.segments = keep
	return retired
}

func releasePins(segments []*diskSegment) {
	for _, s := range segments {
		s.release()
	}
	clear(segments)
}
