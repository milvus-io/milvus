// Licensed to the LF AI & Data foundation under one or more contributor
// license agreements. See the NOTICE file distributed with this work for
// additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

package importv3

import (
	"context"
	"fmt"
	"path"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/importv3pb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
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
	buckets []bucket
	spill   storage.OutputSpill
	// mu guards err and flushWall: the routing side reads Err while
	// write goroutines store their results.
	mu        sync.Mutex
	err       error
	flushed   []*fragmentOutcome // indexed by sequence number
	flushWall time.Duration

	spec     *writeSpec
	sequence atomic.Int64
}

func newFragmentWriter(ctx context.Context, spec *writeSpec, bucketCount int) *fragmentWriter {
	writeCtx, cancel := context.WithCancel(ctx)
	w := &fragmentWriter{
		ctx:     writeCtx,
		cancel:  cancel,
		spec:    spec,
		buckets: make([]bucket, bucketCount),
	}
	if spec != nil {
		w.spill.Share = spec.bufferSize
		w.spill.ReplayBatch = spec.replayBatchSize
	}
	return w
}

func (w *fragmentWriter) write(spec *writeSpec, channel, partition int, input fragmentInput, seq int64) (*fragmentOutcome, error) {
	defer input.close()
	if err := w.ctx.Err(); err != nil {
		return nil, err
	}
	start := time.Now()
	outcome, err := writeFragment(spec, channel, partition, input, seq)
	w.mu.Lock()
	defer w.mu.Unlock()
	w.flushWall += time.Since(start)
	if err != nil && w.err == nil {
		w.err = err
		w.cancel()
	}
	return outcome, err
}

// A failed upload cancels the producer. Preserve the upload error so callers
// can distinguish it from cancellation by the task owner.
func (w *fragmentWriter) cancelErr() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.err != nil {
		return w.err
	}
	return w.ctx.Err()
}

// Err returns the first detached write error, if any.
func (w *fragmentWriter) Err() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.err
}

// Routing assigns sequence numbers across buckets. Reassemble the results
// in that order only after the last handoff to each bucket.
func (w *fragmentWriter) wait() error {
	flushed := make([]*fragmentOutcome, w.sequence.Load())
	var firstErr error
	for i := range w.buckets {
		outcomes, err := w.buckets[i].commits.Wait()
		if firstErr == nil && err != nil {
			firstErr = err
		}
		for _, outcome := range outcomes {
			flushed[outcome.descriptor.GetSeq()] = outcome
		}
	}
	if err := w.Err(); err != nil {
		return err
	}
	if firstErr != nil {
		return firstErr
	}
	w.flushed = flushed
	return nil
}

// On an early return each bucket still owns its unsealed records.
func (w *fragmentWriter) close() {
	w.cancel()
	for i := range w.buckets {
		w.buckets[i].Release()
		_, _ = w.buckets[i].commits.Wait()
	}
	w.spill.Close()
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

func writeFragment(spec *writeSpec, vchannelOrdinal, partitionOrdinal int, input fragmentInput, seq int64) (*fragmentOutcome, error) {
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

	rows, timings, err := storage.Sort(uint64(spec.bufferSize), spec.fragmentSchema, input.readers, writer, nil, spec.sortFields, nil)
	if err != nil {
		_ = writer.Close()
		return nil, err
	}
	if err := writer.Close(); err != nil {
		return nil, err
	}
	if int64(rows) != input.rows || writer.GetWrittenRowNum() != int64(rows) {
		return nil, merr.WrapErrDataIntegrityMsg("fragment row count mismatch: input=%d sorted=%d written=%d", input.rows, rows, writer.GetWrittenRowNum())
	}
	// Planning uses normalized decoded bytes, independent of encoding.
	return &fragmentOutcome{
		descriptor: &importv3pb.FragmentDescriptor{
			VchannelIndex: int32(vchannelOrdinal), PartitionId: plan.GetPartitionIds()[partitionOrdinal], Seq: seq,
			Path: writer.GetWrittenPaths(0), Rows: int64(rows), LogicalBytes: input.logicalBytes,
		},
		timings:             timings,
		writtenUncompressed: writer.GetWrittenUncompressed(),
	}, nil
}
