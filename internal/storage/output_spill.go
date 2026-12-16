// Licensed to the LF AI & Data foundation under one or more contributor
// license agreements. See the NOTICE file distributed with this work for
// additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

package storage

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"syscall"

	"github.com/apache/arrow/go/v17/arrow/ipc"
	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// OutputBatch owns the selected rows until the writer takes them or they
// have been copied to the local spill file.
type OutputBatch struct {
	Records            []Record
	Rows, LogicalBytes int64
}

func (b *OutputBatch) add(record Record, size int64) {
	b.Records = append(b.Records, record)
	b.Rows += int64(record.Len())
	b.LogicalBytes += size
}

func (b *OutputBatch) Release() {
	for _, record := range b.Records {
		record.Release()
	}
	*b = OutputBatch{}
}

// OutputBuffer has one producer per destination. A full buffer can still be
// the last one, so wait for overflow before spilling its first record.
type OutputBuffer struct {
	OutputBatch
	spills []spillRange
}

// Append makes room before gathering rows. A single oversized row is
// indivisible. An exact fit can wait for the next append if it might spill.
func (b *OutputBuffer) Append(s *OutputSpill, size int64, gather func() (Record, error), send func(OutputBatch) error) error {
	if size > s.Share-b.LogicalBytes {
		if err := b.flush(s, true, send); err != nil {
			return err
		}
	}
	record, err := gather()
	if err != nil {
		return err
	}
	b.add(record, size)
	if b.LogicalBytes > s.Share || (b.LogicalBytes == s.Share && !s.CanCombine()) {
		return b.flush(s, true, send)
	}
	return nil
}

// Flush transfers the batch to send on success. Once a destination spills,
// its tail must follow the earlier pieces through replay.
func (b *OutputBuffer) Flush(s *OutputSpill, send func(OutputBatch) error) error {
	return b.flush(s, false, send)
}

func (b *OutputBuffer) flush(s *OutputSpill, overflow bool, send func(OutputBatch) error) error {
	if b.Rows == 0 {
		return nil
	}
	if len(b.spills) > 0 || (overflow && s.CanCombine()) {
		piece, err := s.append(b.OutputBatch)
		if err != nil {
			return err
		}
		b.spills = append(b.spills, piece)
		b.Release()
		return nil
	}
	if err := send(b.OutputBatch); err != nil {
		return err
	}
	b.OutputBatch = OutputBatch{}
	return nil
}

// One range covers the consecutive IPC records of one bucket buffer.
type spillRange struct {
	begin, end         int
	rows, logicalBytes int64
}

// OutputSpill uses one scratch file per task. The task's destinations share
// a schema and field layout. Each destination owns its range order, so
// interleaved appends need no external sort or per-destination file.
type OutputSpill struct {
	Share, ReplayBatch int64
	mu                 sync.Mutex
	file               *os.File
	writer             *ipc.FileWriter
	field2Col          map[FieldID]int
	records            int
	err                error
}

func spillIOError(path string, err error) error {
	if errors.Is(err, syscall.ENOSPC) {
		return merr.Wrap(merr.ErrServiceResourceInsufficient, path+": "+err.Error())
	}
	return ToMilvusIoError(path, err)
}

func (s *OutputSpill) CanCombine() bool {
	return s.Share < s.ReplayBatch
}

// OutputSpillRoot is also swept at DataNode startup with the local merge runs.
func OutputSpillRoot() string {
	return filepath.Join(paramtable.Get().LocalStorageCfg.Path.GetValue(), "import_v3_spill")
}

// CleanOutputSpill removes abandoned routing and merge files at DataNode startup.
func CleanOutputSpill() {
	root := OutputSpillRoot()
	if err := os.RemoveAll(root); err != nil {
		mlog.Warn(context.TODO(), "failed to clean local output spill root", mlog.String("root", root), mlog.Err(err))
		return
	}
	mlog.Info(context.TODO(), "cleaned local output spill root", mlog.String("root", root))
}

func (s *OutputSpill) open(first *simpleArrowRecord) error {
	root := OutputSpillRoot()
	if err := os.MkdirAll(root, 0o755); err != nil {
		return spillIOError(root, err)
	}
	file, err := os.CreateTemp(root, "output-*.arrow")
	if err != nil {
		return spillIOError(root, err)
	}
	s.file = file
	s.writer, err = ipc.NewFileWriter(file, ipc.WithSchema(first.r.Schema()))
	if err != nil {
		return spillIOError(file.Name(), err)
	}
	s.field2Col = first.field2Col
	return nil
}

func (s *OutputSpill) append(input OutputBatch) (spillRange, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	piece := spillRange{begin: s.records, rows: input.Rows, logicalBytes: input.LogicalBytes}
	for _, record := range input.Records {
		r, ok := record.(*simpleArrowRecord)
		if !ok {
			return spillRange{}, merr.WrapErrServiceInternalMsg("cannot spill record %T", record)
		}
		if s.file == nil && s.err == nil {
			s.err = s.open(r)
		}
		if s.err != nil {
			return spillRange{}, s.err
		}
		if err := s.writer.Write(r.r); err != nil {
			s.err = spillIOError(s.file.Name(), err)
			return spillRange{}, s.err
		}
		s.records++
	}
	piece.end = s.records
	return piece, nil
}

func (s *OutputSpill) read(ctx context.Context, reader *ipc.FileReader, piece spillRange, input *OutputBatch) error {
	for i := piece.begin; i < piece.end; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		record, err := reader.RecordAt(i)
		if err != nil {
			return spillIOError(s.file.Name(), err)
		}
		r := NewSimpleArrowRecord(record, s.field2Col)
		input.Records = append(input.Records, r)
	}
	input.LogicalBytes += piece.logicalBytes
	input.Rows += piece.rows
	return nil
}

func (s *OutputSpill) Close() {
	if s.file == nil {
		return
	}
	if s.writer != nil && s.err == nil {
		_ = s.writer.Close()
	}
	_ = s.file.Close()
	if err := os.Remove(s.file.Name()); err != nil {
		mlog.Warn(context.Background(), "failed to remove output spill", mlog.Err(err))
	}
}

// ReplayOutputs runs after all direct writes have drained. One handoff
// across destinations overlaps the next read with the previous write.
// Always drain that write, including on cancellation or a failed read.
func ReplayOutputs[T any](ctx context.Context, s *OutputSpill, outputs []*OutputBuffer,
	send func(*OutputCommits[T], int, OutputBatch) error,
) ([]T, error) {
	var commits OutputCommits[T]
	err := s.replay(ctx, outputs, func(i int, input OutputBatch) error {
		return send(&commits, i, input)
	})
	results, writeErr := commits.Wait()
	if writeErr != nil {
		return nil, writeErr
	}
	if err != nil {
		return nil, err
	}
	return results, ctx.Err()
}

func (s *OutputSpill) replay(ctx context.Context, outputs []*OutputBuffer, send func(int, OutputBatch) error) error {
	if s.file == nil {
		return ctx.Err()
	}
	err := s.writer.Close()
	s.writer = nil
	if err != nil {
		return spillIOError(s.file.Name(), err)
	}
	reader, err := ipc.NewFileReader(s.file)
	if err != nil {
		return spillIOError(s.file.Name(), err)
	}
	defer reader.Close()

	var input OutputBatch
	defer input.Release()
	for i, output := range outputs {
		for j, piece := range output.spills {
			if err := s.read(ctx, reader, piece, &input); err != nil {
				return err
			}
			if j+1 < len(output.spills) && input.LogicalBytes+output.spills[j+1].logicalBytes <= s.ReplayBatch {
				continue
			}
			if err := send(i, input); err != nil {
				return err
			}
			input = OutputBatch{}
		}
	}
	return ctx.Err()
}
