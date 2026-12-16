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

	"github.com/apache/arrow/go/v17/arrow"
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
	More               bool // Replay has another batch for this destination.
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

// OutputBuffer has one producer per destination.
type OutputBuffer struct {
	OutputBatch
	spills []spillRange
}

// Append makes room before gathering rows. A single oversized row is
// indivisible. Passing nil for send stages each piece for ordered replay.
func (b *OutputBuffer) Append(s *OutputSpill, size int64, gather func() (Record, error), send func(OutputBatch) error) error {
	if size > s.Share-b.LogicalBytes {
		if err := b.Flush(s, send); err != nil {
			return err
		}
	}
	record, err := gather()
	if err != nil {
		return err
	}
	b.add(record, size)
	if b.LogicalBytes >= s.Share {
		return b.Flush(s, send)
	}
	return nil
}

// Flush stages the batch when send is nil. Otherwise send takes ownership on success.
func (b *OutputBuffer) Flush(s *OutputSpill, send func(OutputBatch) error) error {
	if b.Rows == 0 {
		return nil
	}
	if send == nil {
		if err := b.stage(s, b.OutputBatch); err != nil {
			return err
		}
		b.Release()
		return nil
	}
	if err := send(b.OutputBatch); err != nil {
		return err
	}
	b.OutputBatch = OutputBatch{}
	return nil
}

// StageRecord borrows a batch already sized by the destination builder.
func (b *OutputBuffer) StageRecord(s *OutputSpill, record Record, size int64) error {
	var input OutputBatch
	input.add(record, size)
	return b.stage(s, input)
}

func (b *OutputBuffer) stage(s *OutputSpill, input OutputBatch) error {
	piece, err := s.append(input)
	if err != nil {
		return err
	}
	b.spills = append(b.spills, piece)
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
	Share int64
	// Seal each IPC record with a task-local key for encrypted inputs or outputs.
	Encrypted bool
	sealed    *sealedSpill
	mu        sync.Mutex
	file      *os.File
	writer    *ipc.FileWriter
	field2Col map[FieldID]int
	records   int
	err       error
}

func spillIOError(path string, err error) error {
	if errors.Is(err, syscall.ENOSPC) {
		return merr.Wrap(merr.ErrServiceResourceInsufficient, path+": "+err.Error())
	}
	return ToMilvusIoError(path, err)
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
	if s.Encrypted {
		s.sealed, err = newSealedSpill()
	} else {
		s.writer, err = ipc.NewFileWriter(file, ipc.WithSchema(first.r.Schema()))
	}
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
		var err error
		if s.sealed != nil {
			err = s.sealed.write(s.file, r.r)
		} else {
			err = s.writer.Write(r.r)
		}
		if err != nil {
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
		var record arrow.Record
		var err error
		if s.sealed != nil {
			record, err = s.sealed.read(s.file, i)
		} else {
			record, err = reader.RecordAt(i)
		}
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

func (s *OutputSpill) openReader() (*ipc.FileReader, error) {
	if s.sealed != nil {
		return nil, nil
	}
	err := s.writer.Close()
	s.writer = nil
	if err != nil {
		return nil, spillIOError(s.file.Name(), err)
	}
	reader, err := ipc.NewFileReader(s.file)
	if err != nil {
		return nil, spillIOError(s.file.Name(), err)
	}
	return reader, nil
}

func (s *OutputSpill) Close() {
	s.sealed = nil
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
