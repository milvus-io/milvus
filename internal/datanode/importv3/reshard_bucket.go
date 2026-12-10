// Licensed to the LF AI & Data foundation under one or more contributor
// license agreements. See the NOTICE file distributed with this work for
// additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

package importv3

import (
	"github.com/milvus-io/milvus/internal/datanode/importv2"
	"github.com/milvus-io/milvus/internal/storage"
)

type fragmentInput struct {
	readers      []storage.RecordReader
	rows         int64
	logicalBytes int64
}

// Each routing worker owns its buckets. A flush transfers the entire
// fragment to the writer, so the next append can start immediately.
type bucket struct{ fragmentInput }

func (in *fragmentInput) close() {
	for _, reader := range in.readers {
		_ = reader.Close()
	}
}

func (b *bucket) append(w *fragmentWriter, channel, partition int, src *importv2.RowBatch, rows []int) error {
	target := w.spec.bufferSize
	for len(rows) > 0 {
		if w.ctx.Err() != nil {
			return w.cancelErr()
		}
		remaining := target - b.logicalBytes
		selected, size := src.Select(rows, remaining)
		if size <= remaining || b.rows == 0 {
			record, err := src.Record(selected, w.spec.fragmentSchema, false)
			if err != nil {
				return err
			}
			b.readers = append(b.readers, storage.NewSingleRecordReader(record))
			b.logicalBytes += size
			b.rows += int64(len(selected))
			rows = rows[len(selected):]
		}
		if len(rows) > 0 || b.logicalBytes >= target {
			if err := b.flush(w, channel, partition); err != nil {
				return err
			}
		}
	}
	return nil
}

func (b *bucket) flush(w *fragmentWriter, channel, partition int) error {
	if b.rows == 0 {
		return nil
	}
	if w.ctx.Err() != nil {
		return w.cancelErr()
	}
	w.dispatch(channel, partition, b.fragmentInput)
	b.fragmentInput = fragmentInput{}
	return nil
}
