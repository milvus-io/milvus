// Licensed to the LF AI & Data foundation under one or more contributor
// license agreements. See the NOTICE file distributed with this work for
// additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

package importv3

import (
	"context"
	"fmt"
	"math"
	"path"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/importv3pb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// fragmentOutcome carries what one fragment write produced: the manifest
// descriptor plus the observations the reshard summary log needs. The writer's
// uncompressed byte count travels alongside the descriptor so the run summary
// can report the packing metric next to the Sort timings.
type fragmentOutcome struct {
	descriptor          *importv3pb.FragmentDescriptor
	timings             *storage.SortTimings
	writtenUncompressed uint64
}

// fragmentWriter tracks asynchronous writes until every fragment can be published in sequence order.
type fragmentWriter struct {
	ctx     context.Context
	cancel  context.CancelFunc
	commits storage.OutputCommits[*fragmentOutcome]
	// mu guards err, flushed and flushWall: the routing side reads Err while
	// write goroutines store their results.
	mu        sync.Mutex
	err       error
	flushed   []*fragmentOutcome // indexed by sequence number
	flushWall time.Duration

	spec  *writeSpec
	spill *SpillManager
	sem   chan struct{}
	// Cut input belongs to its bucket worker until sorting and submission
	// finish. Storage retains the submitted Arrow buffers until the write completes.
	inflight atomic.Int64
}

func newFragmentWriter(ctx context.Context, spec *writeSpec, spill *SpillManager) *fragmentWriter {
	writeCtx, cancel := context.WithCancel(ctx)
	concurrency := max(int64(1), paramtable.Get().DataCoordCfg.ReshardFlushConcurrency.GetAsInt64())
	return &fragmentWriter{
		ctx:    writeCtx,
		cancel: cancel,
		spec:   spec,
		spill:  spill,
		sem:    make(chan struct{}, concurrency),
	}
}

// The bucket owner sorts the cut and submits its Arrow data before returning.
// Only finalization runs detached. Storage owns the submitted input from here.
func (w *fragmentWriter) dispatch(channel, partition int, input fragmentInput, seq int64) error {
	releaseInput := func() {
		input.releaseRecords()
		w.spill.Release(input.ranges())
		w.inflight.Add(-input.accounted)
	}
	if err := w.Err(); err != nil {
		releaseInput()
		return err
	}
	if err := w.ctx.Err(); err != nil {
		releaseInput()
		return err
	}
	select {
	case w.sem <- struct{}{}:
	case <-w.ctx.Done():
		releaseInput()
		return w.ctx.Err()
	}
	start := time.Now()
	finish, err := prepareFragment(w.spec, w.spill, channel, partition, input, seq)
	input.releaseRecords()
	w.spill.Release(input.ranges())
	if err != nil {
		<-w.sem
		w.inflight.Add(-input.accounted)
		return err
	}
	w.commits.Seal(func() (*fragmentOutcome, error) {
		defer func() {
			<-w.sem
			w.inflight.Add(-input.accounted)
		}()
		outcome, err := finish()
		w.mu.Lock()
		defer w.mu.Unlock()
		w.flushWall += time.Since(start)
		if err != nil && w.err == nil {
			w.err = err
			w.cancel()
		}
		return outcome, err
	})
	return nil
}

// Err returns the first detached write error, if any.
func (w *fragmentWriter) Err() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.err
}

// wait joins every detached write and returns the first write error, if any.
func (w *fragmentWriter) wait() error {
	outcomes, err := w.commits.Wait()
	if err != nil {
		return err
	}
	for _, outcome := range outcomes {
		seq := outcome.descriptor.GetSeq()
		for int64(len(w.flushed)) <= seq {
			w.flushed = append(w.flushed, nil)
		}
		w.flushed[seq] = outcome
	}
	return w.Err()
}

// close is the deferred cleanup: cancel the read/write side, then join every
// write before the spill manager is closed and its directory wiped.
func (w *fragmentWriter) close() {
	w.cancel()
	_ = w.wait()
}

// outcomes returns the seq-ordered fragment outcomes. It must only be called
// after wait, when no write goroutine can still be running.
func (w *fragmentWriter) outcomes() []*fragmentOutcome {
	return w.flushed
}

func (w *fragmentWriter) flushWallDuration() time.Duration {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.flushWall
}

// inflightBytes is the accounted bytes of the fragment inputs dispatched but not
// yet released by their write.
func (w *fragmentWriter) inflightBytes() int64 {
	return w.inflight.Load()
}

type finishFragment func() (*fragmentOutcome, error)

// prepareFragment submits sorted data and transfers the writer to its finalizer.
func prepareFragment(spec *writeSpec, spill *SpillManager, vchannelOrdinal, partitionOrdinal int, input fragmentInput, seq int64) (finishFragment, error) {
	req, plan := spec.req, spec.plan
	fragmentPath := path.Join(
		req.GetStorageConfig().GetRootPath(),
		metautil.BuildImportReshardOutputPath(req.GetJobId(), req.GetTaskId()),
		"fragments", strconv.Itoa(vchannelOrdinal), strconv.FormatInt(plan.GetPartitionIds()[partitionOrdinal], 10),
		fmt.Sprintf("%d_%d.parquet", req.GetRunId(), seq),
	)
	writer, err := newImportV3PackedRecordWriter(
		req.GetStorageConfig().GetBucketName(),
		[]string{fragmentPath},
		spec.fragmentSchema,
		spec.bufferSize,
		req.GetStorageConfig(),
		spec.pluginContext,
	)
	if err != nil {
		return nil, err
	}

	rows, timings, err := writeSortedFragment(spec, spill, input, writer)
	if err != nil {
		_ = writer.Close()
		return nil, err
	}
	// Capture only scalar metadata and the writer; cut inputs may be released now.
	expectedRows, logicalBytes := input.rows, input.logicalBytes
	return func() (*fragmentOutcome, error) {
		if err := writer.Close(); err != nil {
			return nil, err
		}
		if int64(rows) != expectedRows || writer.GetWrittenRowNum() != int64(rows) {
			return nil, merr.WrapErrDataIntegrityMsg("fragment row count mismatch: input=%d sorted=%d written=%d", expectedRows, rows, writer.GetWrittenRowNum())
		}
		// LogicalBytes publishes the fragment's normalized decoded bytes, the same
		// metric that cut this fragment out of its bucket (see bucket.append and
		// packFragments). Planning packs dataCoord.segment.maxSize against it; the
		// packed writer's uncompressed output runs below it by a schema-dependent
		// gap.
		return &fragmentOutcome{
			descriptor: &importv3pb.FragmentDescriptor{
				VchannelIndex: int32(vchannelOrdinal), PartitionId: plan.GetPartitionIds()[partitionOrdinal], Seq: seq,
				Path: writer.GetWrittenPaths(0), Rows: int64(rows), LogicalBytes: logicalBytes,
			},
			timings:             timings,
			writtenUncompressed: writer.GetWrittenUncompressed(),
		}, nil
	}, nil
}

// writeSortedFragment opens every piece in input as a RecordReader and sorts into writer.
func writeSortedFragment(spec *writeSpec, spill *SpillManager, input fragmentInput, writer storage.RecordWriter) (int, *storage.SortTimings, error) {
	fields := typeutil.GetAllFieldSchemas(spec.fragmentSchema)
	fieldIndex := make(map[int64]int, len(fields))
	for i, f := range fields {
		fieldIndex[f.GetFieldID()] = i
	}
	readers := make([]storage.RecordReader, 0, len(input.pieces))
	defer func() {
		for _, r := range readers {
			if r != nil {
				_ = r.Close()
			}
		}
	}()
	for _, p := range input.pieces {
		switch {
		case p.record != nil:
			p.record.Retain()
			readers = append(readers, storage.NewSimpleRecordsReader([]storage.Record{storage.NewSimpleArrowRecord(p.record, fieldIndex)}))
		case p.disk != nil:
			reader, err := spill.RangeReader(*p.disk)
			if err != nil {
				return 0, nil, err
			}
			readers = append(readers, reader)
		default:
			reader, err := storage.NewInsertDataRecordReader(p.mem, spec.fragmentSchema)
			if err != nil {
				return 0, nil, err
			}
			readers = append(readers, reader)
		}
	}
	batchSize := uint64(input.logicalBytes)
	if batchSize == 0 {
		batchSize = math.MaxUint32
	}
	return storage.Sort(batchSize, spec.fragmentSchema, readers, writer, nil, spec.sortFields)
}
