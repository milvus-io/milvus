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

// A routing worker fills this bucket while its previous fragment is
// sorted, encoded and uploaded. Other buckets have independent writers.
type bucket struct {
	storage.OutputBuffer
	commits storage.OutputCommits[*fragmentOutcome]
}

func (in *fragmentInput) close() {
	for _, reader := range in.readers {
		_ = reader.Close()
	}
}

func (b *bucket) append(w *fragmentWriter, channel, partition int, src *importv2.RowBatch, rows []int) error {
	send := b.sender(w, channel, partition)
	for len(rows) > 0 {
		if w.ctx.Err() != nil {
			return w.cancelErr()
		}
		selected, size := src.Select(rows, w.spill.Share-b.LogicalBytes)
		if err := b.Append(&w.spill, size, func() (storage.Record, error) {
			return src.Record(selected, false)
		}, send); err != nil {
			return err
		}
		rows = rows[len(selected):]
		if b.LogicalBytes >= w.spec.plan.GetFragmentSize() {
			if err := b.Flush(&w.spill, send); err != nil {
				return err
			}
		}
	}
	return nil
}

func (b *bucket) flush(w *fragmentWriter, channel, partition int) error {
	if w.ctx.Err() != nil {
		return w.cancelErr()
	}
	return b.Flush(&w.spill, b.sender(w, channel, partition))
}

func (b *bucket) sender(w *fragmentWriter, channel, partition int) func(storage.OutputBatch) error {
	return func(batch storage.OutputBatch) error {
		return w.upload(&b.commits, w.spec, channel, partition, batch)
	}
}

func (w *fragmentWriter) upload(commits *storage.OutputCommits[*fragmentOutcome], spec *writeSpec, channel, partition int, batch storage.OutputBatch) error {
	seq := w.sequence.Add(1) - 1
	return commits.Seal(func() (*fragmentOutcome, error) {
		input := fragmentInput{rows: batch.Rows, logicalBytes: batch.LogicalBytes}
		for _, record := range batch.Records {
			input.readers = append(input.readers, storage.NewSingleRecordReader(record))
		}
		return w.write(spec, channel, partition, input, seq)
	})
}

func (w *fragmentWriter) replay(bufferSize int64) error {
	spec := *w.spec
	spec.bufferSize = bufferSize
	partitions := len(spec.plan.GetPartitionIds())
	outputs := make([]*storage.OutputBuffer, len(w.buckets))
	for i := range w.buckets {
		outputs[i] = &w.buckets[i].OutputBuffer
	}
	outcomes, err := storage.ReplayOutputs(w.ctx, &w.spill, outputs,
		func(commits *storage.OutputCommits[*fragmentOutcome], i int, batch storage.OutputBatch) error {
			return w.upload(commits, &spec, i/partitions, i%partitions, batch)
		})
	if err != nil {
		return err
	}
	w.flushed = append(w.flushed, outcomes...)
	return w.cancelErr()
}
