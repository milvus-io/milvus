// Licensed to the LF AI & Data foundation under one or more contributor
// license agreements. See the NOTICE file distributed with this work for
// additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

package storage

import (
	"context"
	"runtime/debug"
	"sync"

	"github.com/apache/arrow/go/v17/arrow/ipc"

	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// OutputReplay lives between the last append and the last writer close.
// Independent writers share the IPC index. RecordAt supports concurrent reads.
type OutputReplay struct {
	spill   *OutputSpill
	reader  *ipc.FileReader
	writers sync.WaitGroup
	slots   chan struct{}
	cancel  context.CancelCauseFunc
	ctx     context.Context
}

// ReplayWriters calls schedule once, then drains all submitted writes before
// releasing the reader. The first read or write failure cancels the task.
func (s *OutputSpill) ReplayWriters(ctx context.Context, concurrency int, schedule func(*OutputReplay) error) (err error) {
	if s.file == nil || ctx.Err() != nil {
		return ctx.Err()
	}
	if concurrency <= 0 {
		return merr.WrapErrServiceInternalMsg("invalid writer concurrency %d", concurrency)
	}
	reader, err := s.openReader()
	if err != nil {
		return err
	}
	if reader != nil {
		defer reader.Close()
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	replay := &OutputReplay{
		spill: s, reader: reader, ctx: ctx, cancel: cancel,
		slots: make(chan struct{}, concurrency),
	}
	// The producer owns a slot while assembling the first input.
	replay.slots <- struct{}{}
	defer func() {
		if err != nil {
			cancel(err)
		}
		replay.writers.Wait()
		err = context.Cause(ctx)
	}()
	return schedule(replay)
}

// Submit transfers ownership on success. The callback must close or abort
// its writer before returning, including when a sibling failed.
func (r *OutputReplay) Submit(write func(context.Context) error) error {
	if err := r.ctx.Err(); err != nil {
		return err
	}
	r.writers.Go(func() {
		defer func() {
			if p := recover(); p != nil {
				mlog.Error(r.ctx, "output replay panicked", mlog.Any("panic", p), mlog.ByteString("stack", debug.Stack()))
				r.cancel(merr.WrapErrServiceInternalMsg("output replay panicked: %v", p))
			}
			<-r.slots
		}()
		if err := write(r.ctx); err != nil {
			r.cancel(err)
		}
	})
	// The worker now owns the current slot. Wait here so the producer
	// cannot assemble an extra sort input while every writer is busy.
	r.slots <- struct{}{}
	return nil
}

// ForEach visits the original buffer-sized pieces in destination order.
// The visitor borrows each batch until it returns.
func (r *OutputReplay) ForEach(b *OutputBuffer, visit func(OutputBatch) error) error {
	for i, piece := range b.spills {
		err := func() error {
			input := OutputBatch{More: i+1 < len(b.spills)}
			defer input.Release()
			if err := r.spill.read(r.ctx, r.reader, piece, &input); err != nil {
				return err
			}
			return visit(input)
		}()
		if err != nil {
			return err
		}
	}
	return r.ctx.Err()
}

// SliceRecord shares the underlying IPC allocation until the last fragment
// using it has finished. Offsets are relative to this record.
func SliceRecord(record Record, start, end int64) (Record, error) {
	if start == 0 && end == int64(record.Len()) {
		record.Retain()
		return record, nil
	}
	r, ok := record.(*simpleArrowRecord)
	if !ok {
		return nil, merr.WrapErrDataIntegrityMsg("cannot slice staged record %T", record)
	}
	return NewSimpleArrowRecord(r.r.NewSlice(start, end), r.field2Col), nil
}
