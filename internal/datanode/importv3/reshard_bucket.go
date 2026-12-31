// Licensed to the LF AI & Data foundation under one or more contributor
// license agreements. See the NOTICE file distributed with this work for
// additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

package importv3

import (
	"context"
	"time"

	"github.com/milvus-io/milvus/internal/datanode/importv2"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type fragmentInput struct {
	readers            []storage.RecordReader
	rows, logicalBytes int64
}

func (in *fragmentInput) close() {
	for _, reader := range in.readers {
		_ = reader.Close()
	}
}

// The index tracks logical bytes for layout and expansion for replay
// concurrency. It never causes a buffer flush or opens a writer.
type fragmentSize struct {
	rows, bytes, expansion int64
}

type bucket struct {
	storage.OutputBuffer
	fragments []fragmentSize
}

// indexRow adds one row of width bytes to the bucket's last fragment, or to a
// new one when the row would take the last fragment past target bytes or past
// maxRows rows. maxRows is 0 for no row limit. The rows are counted, so a
// fragment holds at most maxRows rows whatever the row sizes are.
func (b *bucket) indexRow(size importv2.RowSize, target, maxRows int64) {
	width := size.Logical
	n := len(b.fragments)
	if n == 0 || width > target-b.fragments[n-1].bytes || (maxRows > 0 && b.fragments[n-1].rows >= maxRows) {
		b.fragments = append(b.fragments, fragmentSize{})
	}
	last := &b.fragments[len(b.fragments)-1]
	last.rows++
	last.bytes += width
	last.expansion += size.Buffered - width
}

func (b *bucket) append(w *fragmentWriter, src *importv2.RowBatch, rows []int) error {
	target, maxRows := w.spec.plan.GetFragmentSize(), w.spec.plan.GetFragmentMaxRows()
	for len(rows) > 0 {
		if err := w.ctx.Err(); err != nil {
			return err
		}
		selected, size := src.Select(rows, w.spill.Share-b.BufferedBytes, func(size importv2.RowSize) {
			b.indexRow(size, target, maxRows)
		})
		if err := b.Append(&w.spill, size.Buffered, func() (storage.Record, error) {
			return src.Record(selected, false)
		}, nil); err != nil {
			return err
		}
		rows = rows[len(selected):]
	}
	return nil
}

func (w *fragmentWriter) replay() error {
	var largest int64
	var count int
	for i := range w.buckets {
		for _, f := range w.buckets[i].fragments {
			largest = max(largest, f.bytes+f.expansion)
			count++
		}
	}
	w.flushed = make([]*fragmentOutcome, count)
	start := time.Now()
	defer func() { w.flushWall = time.Since(start) }()
	return w.spill.ReplayWriters(w.ctx, w.spec.writers.ReplayConcurrency(largest), func(replay *storage.OutputReplay) error {
		seq := 0
		for i := range w.buckets {
			if err := w.replayBucket(replay, i, seq); err != nil {
				return err
			}
			seq += len(w.buckets[i].fragments)
		}
		return nil
	})
}

// Read each staged record once. A sort can span many buffers, and adjacent
// sorts can share a single buffer through independently owned Arrow slices.
func (w *fragmentWriter) replayBucket(replay *storage.OutputReplay, i, base int) error {
	b := &w.buckets[i]
	partitions := len(w.spec.plan.GetPartitionIds())
	index := 0
	var input fragmentInput
	defer func() { input.close() }()
	err := replay.ForEach(&b.OutputBuffer, func(batch storage.OutputBatch) error {
		for _, record := range batch.Records {
			for offset := int64(0); offset < int64(record.Len()); {
				if index >= len(b.fragments) {
					return merr.WrapErrDataIntegrityMsg("unexpected rows in staged bucket %d", i)
				}
				f := b.fragments[index]
				n := min(f.rows-input.rows, int64(record.Len())-offset)
				slice, err := storage.SliceRecord(record, offset, offset+n)
				if err != nil {
					return err
				}
				input.readers = append(input.readers, storage.NewSingleRecordReader(slice))
				offset += n
				input.rows += n
				if input.rows < f.rows {
					continue
				}
				input.logicalBytes = f.bytes
				job, seq := input, base+index
				err = replay.Submit(func(ctx context.Context) error {
					defer job.close()
					if err := ctx.Err(); err != nil {
						return err
					}
					out, err := writeFragment(w.spec, i/partitions, i%partitions, job, int64(seq))
					if err == nil {
						w.flushed[seq] = out
					}
					return err
				})
				if err != nil {
					return err
				}
				input = fragmentInput{}
				index++
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	if index != len(b.fragments) {
		return merr.WrapErrDataIntegrityMsg("missing rows in staged bucket %d", i)
	}
	return nil
}
