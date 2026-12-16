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

// The order of the replay plan determines the manifest order, independently
// of the order in which the workers finish.
type fragmentWriter struct {
	ctx       context.Context
	spec      *writeSpec
	buckets   []bucket
	spill     storage.OutputSpill
	flushed   []*fragmentOutcome
	flushWall time.Duration
}

func newFragmentWriter(ctx context.Context, spec *writeSpec, bucketCount int) *fragmentWriter {
	return &fragmentWriter{
		ctx:     ctx,
		spec:    spec,
		buckets: make([]bucket, bucketCount),
		spill:   storage.OutputSpill{Share: spec.writers.Share},
	}
}

func (w *fragmentWriter) close() {
	for i := range w.buckets {
		w.buckets[i].Release()
	}
	w.spill.Close()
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
		spec.writers.Share,
		req.GetStorageConfig(),
		spec.pluginContext,
	)
	if err != nil {
		return nil, err
	}

	// Abort a failed sort before returning the writer slot to replay.
	closed := false
	defer func() {
		if !closed {
			_ = writer.Close()
		}
	}()
	rows, timings, err := storage.Sort(uint64(spec.writers.Share), spec.fragmentSchema, input.readers, writer, nil, spec.sortFields, nil)
	if err != nil {
		return nil, err
	}
	closed = true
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
